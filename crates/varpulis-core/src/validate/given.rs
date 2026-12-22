//! The names an event holds, where it is read.
//!
//! An event of the outside may carry any field, declared or not. After a
//! `.select()`, an `.aggregate()` or an `.emit()` with fields, an event holds
//! the names the operator gave and no other: for the operators after it, and
//! for the streams and the steps that read the stream by its name. A match
//! holds the fields of its steps under their aliases. A read of another name
//! has no value on any event: its `.where()` passes none, its `.emit()`
//! leaves the field out, and a window or an aggregate by a key that is not
//! there takes no event. Each is refused at load (E055), with the names the
//! event holds.
//!
//! [`super::shapes`] follows the names through the operators. Where it cannot
//! tell (an event of the outside, what a `.process()` gives), nothing is
//! refused. A type that a function of the program emits, and that nothing
//! declares, may also come from outside: a name no function gives it is warned
//! about (W055).

use super::calls::{At, Mode};
use super::shapes::{By, Given, Key, Names, Shape, Taken};
use super::suggest::{levenshtein, suggest};
use super::{Severity, Validator};
use crate::ast::Expr;
use crate::span::Span;

/// A name that no event read here holds.
const NOT_GIVEN: &str = "E055";
/// The same, where an event of the type may also come from outside: a
/// warning.
const NOT_EMITTED: &str = "W055";

/// The most names a message lists.
const LISTED: usize = 8;

/// The name `e` reads, `x` or `x.y`, where `at` says it is read. False when
/// `e` is another expression, whose parts are the walk's to visit.
pub(super) fn check(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) -> bool {
    match e {
        Expr::Ident(name) => check_name(v, name, at, span),
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            match expr.as_ref() {
                Expr::Ident(object) => check_member(v, object, member, at, span),
                // The alias of the source stands for the event: over a stream of
                // matches read as `m`, `m.a.x` is `a.x`.
                Expr::Member {
                    expr: alias,
                    member: object,
                } if matches!(
                    (alias.as_ref(), at.mode),
                    (Expr::Ident(alias), Mode::Event(event)) if event.alias == Some(alias.as_str())
                ) =>
                {
                    check_member(v, object, member, at, span);
                }
                _ => return false,
            }
        }
        _ => return false,
    }
    true
}

/// A bare name: a field of the event. An alias alone, or the event's type,
/// is not looked at.
pub(super) fn check_name(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) {
    if at.binds(name)
        || v.symbols.variables.contains_key(name)
        || matches!(name, "true" | "false" | "null")
    {
        return;
    }
    let event = match at.mode {
        Mode::Step(reads) if reads.alias(name).is_some() => return,
        Mode::Step(reads) => &*reads.event,
        Mode::Event(shape) => shape,
        Mode::Item(_) | Mode::AtLoad => return,
    };
    // `a.x` in backquotes is one name, which a step may read as two.
    let object = name.split_once('.').map_or(name, |(object, _)| object);
    if event.names_itself(object) || event.gives(name) {
        return;
    }
    if let Names::Given(given) = &event.names {
        let hint = how_to_read(name, name, event, given);
        refuse(v, name, given, hint, span);
    }
}

/// `object.member`: a field of a step's event, of the event itself, or the
/// entry of a map the event holds under `object`.
fn check_member(v: &mut Validator, object: &str, member: &str, at: At<'_, '_>, span: Span) {
    if at.binds(object) || v.symbols.variables.contains_key(object) {
        return;
    }
    let read = format!("{object}.{member}");
    let (event, step) = match at.mode {
        Mode::Step(reads) => {
            let step = reads.alias(object).map(|(_, step)| step);
            // A step read by the type of its event, or by an alias that is
            // not bound yet, is refused as such (E039, E022).
            let by_type = || reads.steps.iter().any(|step| step.event_type == object);
            if reads.refused_elsewhere(object, true) || (step.is_none() && by_type()) {
                return;
            }
            (&*reads.event, step)
        }
        Mode::Event(shape) => (shape, shape.step(object)),
        Mode::Item(_) | Mode::AtLoad => return,
    };
    if let Some(step) = step {
        if member != "LEN" && !step.event.gives(member) {
            if let Names::Given(given) = &step.event.names {
                // `m.a`, of `m.a.x`: the step `m` takes a match.
                let hint = match step.event.step(member) {
                    Some(_) => format!("the field `x` of its step `{member}` is `{read}_x`"),
                    None => how_to_read(&read, member, &step.event, given),
                };
                refuse(v, &read, given, hint, span);
            }
        }
        return;
    }
    let given_as = |name: &str| event.gives(name);
    if (event.names_itself(object) && given_as(member))
        || given_as(&read)
        || given_as(&format!("{object}_{member}"))
        || (!event.names_itself(object) && given_as(object))
    {
        return;
    }
    if let Names::Given(given) = &event.names {
        // A step read by the type of its event is refused as such (E039).
        let by_type = |step: &Taken<'_>| step.event_type == object;
        if matches!(given.by, By::Match) && event.matched.iter().any(by_type) {
            return;
        }
        let field = if event.names_itself(object) {
            member
        } else {
            object
        };
        let hint = how_to_read(&read, field, event, given);
        refuse(v, &read, given, hint, span);
    }
}

/// What to write for `read`, which reads the field `field` of `event`, that
/// does not hold it.
fn how_to_read(read: &str, field: &str, event: &Shape<'_>, given: &Given<'_>) -> String {
    let member = read.rsplit_once('.').map(|(_, member)| member);
    match &given.by {
        By::Match | By::MatchOf(_) => of_a_step(read, &event.matched),
        // `A.n` of the event before the operator, which gives `n`.
        _ if member.is_some_and(|member| event.gives(member)) => {
            format!("write `{}`", member.unwrap_or(read))
        }
        by => suggest(field, &given.names)
            // Two names of one letter are not near.
            .filter(|near| levenshtein(field, near) < field.len())
            .map_or_else(
                || match member {
                    // `b.x` of a match, which the operator gives as `x`.
                    Some(member) if member != field => by.add(member, read),
                    _ => by.add(field, field),
                },
                |near| format!("did you mean `{near}`?"),
            ),
    }
}

/// `read` reads a name that the event does not hold.
fn refuse(v: &mut Validator, read: &str, given: &Given<'_>, hint: String, span: Span) {
    let message = format!("`{read}` has no value here: {}", holds(given));
    // A name read twice in one expression is one mistake.
    let said = v
        .diagnostics
        .iter()
        .rev()
        .take_while(|last| last.span == span)
        .any(|last| last.message == message);
    if !said {
        let (severity, code) = how(given);
        v.emit_with_hint(severity, span, code, message, hint);
    }
}

/// Refused, or warned about where the event may come from outside.
const fn how(given: &Given<'_>) -> (Severity, &'static str) {
    match given.by {
        By::Functions(_) => (Severity::Warning, NOT_EMITTED),
        _ => (Severity::Error, NOT_GIVEN),
    }
}

/// What an event holds, for a message.
fn holds(given: &Given<'_>) -> String {
    // `_partition` is the key again, under a name of the engine's.
    let names: Vec<&str> = given
        .names
        .iter()
        .copied()
        .filter(|name| !name.starts_with('_'))
        .collect();
    let mut listed: Vec<String> = names
        .iter()
        .take(LISTED)
        .map(|name| format!("`{name}`"))
        .collect();
    if names.len() > LISTED {
        listed.push(format!("{} more", names.len() - LISTED));
    }
    let what = match listed.split_last() {
        None => "no field".to_string(),
        Some((one, [])) => format!("{one} and nothing else"),
        Some((last, others)) => format!("{} and {last}, and nothing else", others.join(", ")),
    };
    match &given.by {
        By::Operator(op) => format!("the `{op}` before gives {what}"),
        By::Streams(streams) => {
            let streams: Vec<String> = streams.iter().map(|s| format!("`{s}`")).collect();
            format!("the results of {} hold {what}", streams.join(" and "))
        }
        By::Match => "the match does not carry it".to_string(),
        By::MatchOf(stream) => format!("the matches of `{stream}` do not carry it"),
        By::Functions(event_type) => {
            format!("the events `{event_type}` that the program's functions emit hold {what}")
        }
        By::Timer => "an event of a timer has a `timestamp` and no field".to_string(),
        By::Pattern => "a `.pattern()` reads its parameter, constants and functions".to_string(),
    }
}

/// How to read a step's field, for `read`: a bare name, `B.x` with `B` the
/// type of a step's event, or `q.x` with no step `q`.
fn of_a_step(read: &str, steps: &[Taken<'_>]) -> String {
    let (of, field) = read.rsplit_once('.').unwrap_or(("", read));
    let aliases: Vec<String> = steps
        .iter()
        .filter_map(|s| s.alias.map(|a| format!("`{a}`")))
        .collect();
    let of_the_type = steps.iter().filter(|s| s.event_type == of);
    match of_the_type.chain(steps.iter().rev()).find_map(|s| s.alias) {
        Some(last) => format!(
            "a step's field is read through its alias, `{last}.{field}`; the steps are {}",
            aliases.join(", ")
        ),
        None => format!("end the step you mean with `as x` and read `x.{field}`"),
    }
}

/// The key of `.partition_by()`, which a window, an aggregate or a pattern
/// reads on each event it gets.
pub(super) fn check_key(v: &mut Validator, key: &Key<'_>, span: Span) {
    let Names::Given(given) = &key.event.names else {
        return;
    };
    if key.event.gives(key.field) {
        return;
    }
    let hint = match &given.by {
        // The key is one name, and a match holds `a.k`.
        By::MatchOf(stream) => {
            let alias = key.event.matched.iter().find_map(|step| step.alias);
            format!(
                "end `{stream}` with an `.emit()` that gives it: `{}: {}.{}`",
                key.field,
                alias.unwrap_or("a"),
                key.field
            )
        }
        _ => how_to_read(key.field, key.field, &key.event, given),
    };
    let (severity, code) = how(given);
    v.emit_with_hint(
        severity,
        span,
        code,
        format!(
            "{} takes the events by their `{}`, and {}: it takes none",
            key.reader,
            key.field,
            holds(given)
        ),
        hint,
    );
}
