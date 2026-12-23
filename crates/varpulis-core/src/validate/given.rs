//! The names an event holds, where it is read.
//!
//! An event of the outside may carry any field, declared or not. After a
//! `.select()`, an `.aggregate()` or an `.emit()` with fields, an event holds
//! the names the operator gave and no other: for the operators after it, and
//! for the streams and the steps that read the stream by its name. A match
//! holds the fields of its steps under their aliases. On a `merge()`, a name
//! is read of whichever branch gives it, and `Failed.tries` of the events
//! that come from the branch `Failed`. A read of another name has no value on
//! any event: a `.where()` on it passes none, an `.emit()` leaves the field
//! out, a `.to()` whose topic reads it sends nothing, and a window or an
//! aggregate by a key that is not there takes no event. Each is refused at
//! load (E055), with the names the event holds.
//!
//! So is an alias read alone, as in `is_valid(o)` and `a == b`: it stands for
//! an event, which is read by its fields, or whole as `first(o)` after a
//! sequence. An event of the outside may carry a field of that name: where
//! one may be meant, as in `order == order.id`, nothing is refused.
//!
//! [`super::shapes`] follows the names through the operators. Where it cannot
//! tell (an event of the outside, what a `.process()` gives), nothing is
//! refused. A type that a function of the program emits, and that nothing
//! declares, may also come from outside: a name no function gives it is warned
//! about (W055). So is a `var` that a stream or a function reads, and a field
//! that the program's own `.emit as T(...)` leaves out of the type it names. A
//! constant whose value is computed is refused at its declaration
//! ([`super::constants::is_read`]).
//!
//! A result may have the name of a constant, and a reader may take the name for
//! either. `varpulis-parser` alone says where that is: it puts the value of a
//! constant in the place of its name, and leaves the name there. So the name
//! of a constant that a stream still reads, and that nothing closer binds, is
//! refused (E018), whether or not it is known here who gives the result.
//! `None` and `True` are names of fields, where `null` and `true` are meant
//! (E055).

use std::collections::BTreeSet;
use std::rc::Rc;

use super::args::{self, render, TopicPart};
use super::calls::{At, Bind, Mode, Use};
use super::checks::{bare_in_an_aggregate, one_name};
use super::kinds::quoted;
use super::shapes::{is_no_string, By, Given, Key, Names, Shape, Taken, OF_A_MATCH};
use super::suggest::suggest;
use super::{constants, Severity, Validator};
use crate::ast::{Arg, BinOp, ConnectorParam, Expr, Program};
use crate::constant;
use crate::event::{every_event_has, TIME_KEY};
use crate::span::Span;

/// A name that no event read here holds.
const NOT_GIVEN: &str = "E055";
/// The same, where the event may also come from outside: a warning.
const MAY_BE_CARRIED: &str = "W055";
/// A field that the type of the event is not declared with.
const UNDECLARED_FIELD: &str = "W034";
/// A topic that is the topic of no event.
const NOT_A_TOPIC: &str = "E061";

/// The most names a message lists.
const LISTED: usize = 8;

/// The names that `given` says an event holds, by what gave them.
type Origins<'g, 'p> = &'g [Rc<Given<'p>>];

/// The name `e` reads, `x` or `x.y`, where `at` says it is read. False when
/// `e` is another expression, whose parts are the walk's to visit.
pub(super) fn check(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) -> bool {
    let read = match e {
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => expr,
        e => e,
    };
    if matches!(read, Expr::Ident(name) if a_constant_too(v, name, at, span)) {
        return true;
    }
    let missing = |(event, field): &(&Shape<'_>, &str)| event.left_out(field).is_some();
    if let Some((event, field)) = at.field(v, e).filter(missing) {
        left_out(v, &render(e), field, event, span);
    }
    let (of, member) = match e {
        Expr::Ident(name) => {
            let around = around(v, at, name);
            check_name(v, name, around, at, span);
            return true;
        }
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            (expr.as_ref(), member)
        }
        // `b[0]["x"]` is `b[0].x`.
        Expr::Index { expr, index } => match index.as_ref() {
            Expr::Str(key) if !matches!(**expr, Expr::Ident(_)) => (expr.as_ref(), key),
            _ => return false,
        },
        _ => return false,
    };
    // The event, where `e` is the alias of the source: `a.x` is its field
    // `x`, and over a stream of matches read as `m`, `m.a.x` is `a.x`.
    let the_source = |e: &Expr| match (e, at.mode) {
        (Expr::Ident(name), Mode::Event(event))
            if event.alias == Some(name.as_str()) && !at.binds(name) =>
        {
            Some(event)
        }
        _ => None,
    };
    match of {
        Expr::Ident(object) => match the_source(of) {
            Some(event) => check_own_field(v, object, member, event, span),
            None => check_member(v, object, member, at, span),
        },
        Expr::Member {
            expr,
            member: object,
        } if the_source(expr).is_some() => check_member(v, object, member, at, span),
        of => {
            if let Some(event) = at.event_of(v, of) {
                check_field_of(v, &render(of), member, event, span);
            }
            return false;
        }
    }
    true
}

/// E018 on the bare name `name`, where the parser left it and a constant of the
/// program has it too.
fn a_constant_too(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) -> bool {
    let constant = v.constants.get(name).copied();
    let Some(constant) = constant.filter(|_| at.leaves_a_constant(name)) else {
        return false;
    };
    let mut hint = "rename one of them".to_string();
    let other = match (at.mode, at.event().and_then(|event| event.giver(name))) {
        // Of what is read at load, a key alone is a name.
        (Mode::AtLoad, _) => {
            hint.push_str(": a key is the name of a field, and no constant is read there");
            "the field to partition by".to_string()
        }
        (_, Some(By::Operator(op))) => format!("what the `{op}` before gives"),
        (_, Some(By::Stream(stream, _))) => format!("a result of `{stream}`"),
        _ => "a result that the stream reads".to_string(),
    };
    let message = format!("`{name}` says two things here: a constant, and {other}");
    one_name(v, message, hint, span, constant.span);
    true
}

/// W055 on `read`, the field `field` of `event`, when a stream of the program
/// makes events of that type without it.
fn left_out(v: &mut Validator, read: &str, field: &str, event: &Shape<'_>, span: Span) {
    let (Some(stream), Some(event_type)) = (event.left_out(field), event.declared_type()) else {
        return;
    };
    let message = format!(
        "`{read}` has no value here for the events of `{stream}`: its `.emit as {event_type}(...)` \
         leaves out `{field}`, which `event {event_type}` declares"
    );
    let hint = format!(
        "give it there, `{field}: ...`, or end its type with `?` in `event {event_type}` if it \
         may be missing"
    );
    say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
}

/// The word of the language that `name` is written for.
pub(super) fn meant_for(name: &str) -> Option<&'static str> {
    match name {
        "True" | "TRUE" => Some("true"),
        "False" | "FALSE" => Some("false"),
        "None" | "NULL" | "Null" => Some("null"),
        _ => None,
    }
}

/// E055 on `name`, written for `word`, which is not a name.
fn another_word(v: &mut Validator, name: &str, word: &str, at: At<'_, '_>, span: Span) {
    let is_name = |e: &Expr| matches!(e, Expr::Ident(read) if read == name);
    let write = match at.held {
        Some((Expr::Binary { op, left, right }, _))
            if word == "null" && matches!(op, BinOp::Eq | BinOp::NotEq) =>
        {
            let other = if is_name(right) { left } else { right };
            let is = if *op == BinOp::Eq { "is" } else { "is not" };
            format!("{} {is} null", render(other))
        }
        _ => word.to_string(),
    };
    let message = format!("`{name}` has no value here: it is read as a field of the event");
    let hint = format!(
        "write `{write}`; a field that the event holds under the name `{name}` is read once \
         declared"
    );
    say(v, Severity::Error, NOT_GIVEN, message, hint, span);
}

/// What stands around a bare name: what it may be there, and what to write
/// when it is an alias.
#[derive(Clone, Copy)]
enum Around<'e> {
    /// A function of the program is given it.
    Function(&'e str),
    /// It is compared with another alias.
    Alias(&'e str, BinOp, &'e str),
    /// It is tested: `x is null`, `is_null(x)`.
    Tested,
    /// It is read by a key: `x["k"]`, `get(x, "k")`.
    Key(&'e str),
    /// It is read as a list: `x[0:2]`.
    List,
    /// It is computed with, compared, or given to a function of the engine.
    Operand,
    /// It is a value of its own: what an operator gives or shows, an element
    /// of a list.
    Value,
    /// It is given under its own name, or names a field by its place:
    /// `.emit(x: x)`, `.select(x)`.
    Field,
    /// `count`, `first` or `last` of an `.aggregate()` is given it, a step's
    /// alias.
    Window(&'e str),
    /// It names the field that a trend compares, `.increasing(x)`, and stands
    /// for nothing of the program.
    Trend,
    /// The checks of calls have looked at it.
    Looked,
}

/// What stands around the bare name `name`, read where `at` says.
fn around<'e>(v: &Validator, at: At<'e, '_>, name: &str) -> Around<'e> {
    let by_itself = || match at.used {
        Use::Read => Around::Operand,
        Use::Given(Some(given)) if given == name => Around::Field,
        Use::Given(_) => Around::Value,
    };
    let of_a_step = || match at.mode {
        // The step judged may take a match, whose steps have names too.
        Mode::Step(reads) => reads.alias(name).is_none() && reads.event.step(name).is_some(),
        Mode::Event(event) => event.step(name).is_some(),
        Mode::Item(_) | Mode::AtLoad => false,
    };
    let Some((held, refused)) = at.held else {
        return by_itself();
    };
    match held {
        _ if refused => Around::Looked,
        Expr::Call { func, args } => match (func.as_ref(), args.as_slice()) {
            (Expr::Ident(function), _) if v.symbols.functions.contains_key(function) => {
                Around::Function(function)
            }
            // The events the step took, or their number.
            (Expr::Ident(function), [_])
                if matches!(function.as_str(), "count" | "first" | "last" | "collect")
                    && of_a_step() =>
            {
                if at.of_the_window() {
                    Around::Window(function)
                } else {
                    Around::Looked
                }
            }
            (
                Expr::Ident(function)
                | Expr::Member {
                    member: function, ..
                },
                args,
            ) => match (function.as_str(), args) {
                ("get", [.., Arg::Positional(Expr::Str(key))]) => Around::Key(key),
                ("is_null", _) => Around::Tested,
                _ => Around::Operand,
            },
            _ => Around::Operand,
        },
        Expr::Index { index, .. } => match index.as_ref() {
            Expr::Str(key) => Around::Key(key),
            Expr::Ident(index) if index == name => Around::Operand,
            // One of the events the step took.
            _ if of_a_step() => Around::Looked,
            _ => Around::Operand,
        },
        Expr::Slice { .. } => Around::List,
        Expr::Binary { op, left, right } => match (left.as_ref(), op, right.as_ref()) {
            (_, BinOp::Is, _) => Around::Tested,
            (Expr::Ident(a), _, Expr::Ident(b))
                if a != b && stands_for(at, a).is_some() && stands_for(at, b).is_some() =>
            {
                Around::Alias(a, *op, b)
            }
            _ => Around::Operand,
        },
        _ => by_itself(),
    }
}

/// The event that a name stands for.
struct Stood<'a, 'p> {
    event: &'a Shape<'p>,
    /// The step that takes it.
    step: Option<&'a Taken<'p>>,
    /// It is the event the condition of the step is judged on, whose fields
    /// are read by their names.
    judged: bool,
}

impl Stood<'_, '_> {
    /// How to read a field of the event `name` stands for.
    fn field(&self, name: &str) -> String {
        let field = self.event.a_field();
        if self.judged {
            return field;
        }
        let read_by = self.step.map_or(name, |step| step.alias.unwrap_or("x"));
        format!("{read_by}.{field}")
    }
}

/// The event that `name`, alone, stands for where `at` says: `name` is an
/// alias, or, where something lists the fields of the event read, the name
/// of an event's type, of a stream or of a branch.
fn stands_for<'a, 'p>(at: At<'a, 'p>, name: &str) -> Option<Stood<'a, 'p>> {
    let (event, steps, judged) = match at.mode {
        Mode::Step(reads) => (&*reads.event, &reads.steps, Some(&reads.steps[reads.at])),
        Mode::Event(event) => (event, &event.matched, None),
        Mode::Item(_) | Mode::AtLoad => return None,
    };
    if at.binds(name) || event.holds(name) {
        return None;
    }
    let listed = event.listed();
    // In the condition of a step, one of the pattern, or of the match that
    // the step judged takes.
    let aliased = steps.iter().find(|step| step.alias == Some(name));
    let aliased = aliased.or_else(|| event.step(name));
    let by_type = || {
        let mut steps = steps.iter().filter(|_| listed);
        steps.find(|step| step.event_type == name)
    };
    if let Some(step) = aliased.or_else(by_type) {
        return Some(Stood {
            event: &step.event,
            step: Some(step),
            judged: judged.is_some_and(|judged| std::ptr::eq(judged, step) && !step.closure),
        });
    }
    let whole = |event| Stood {
        event,
        step: None,
        judged: judged.is_some(),
    };
    if event.alias == Some(name) || (listed && event.is_named(name)) {
        return Some(whole(event));
    }
    event.branch(name).filter(|_| listed).map(whole)
}

/// The field `name` that `.select(x)` names by its place.
pub(super) fn check_field(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) {
    named_by_its_place(v, name, Around::Field, at, span);
}

/// The field `name` of a trend, `.increasing(x)`.
pub(super) fn check_trend(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) {
    named_by_its_place(v, name, Around::Trend, at, span);
}

fn named_by_its_place(
    v: &mut Validator,
    name: &str,
    around: Around<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    if let Some(event) = at.event() {
        left_out(v, name, name, event, span);
    }
    check_name(v, name, around, at, span);
}

/// A bare name: a field of the event. An alias, or the name of the event's
/// type, stands for the event, which is no value.
fn check_name(v: &mut Validator, name: &str, around: Around<'_>, at: At<'_, '_>, span: Span) {
    if at.binds(name) || matches!(name, "true" | "false" | "null") {
        return;
    }
    let event = match at.mode {
        // The `.where()` of a step, on an alias it does not bind yet (E022).
        Mode::Step(reads) if reads.refused_elsewhere(name, false) => return,
        Mode::Step(reads) => &*reads.event,
        Mode::Event(shape) | Mode::Item(shape) => shape,
        Mode::AtLoad => return,
    };
    if let Some(stood) = stands_for(at, name) {
        return alone(v, name, around, event, &stood, at, span);
    }
    let of_a_trend = matches!(around, Around::Trend);
    if !of_a_trend && is_computed(v, name, event, at, span) {
        return;
    }
    if matches!(at.mode, Mode::Item(_)) {
        // A field that has the name of such a constant.
        if at.held.is_none() && v.computed.contains_key(name) {
            bare_in_an_aggregate(v, name, span);
        }
        return;
    }
    let named = event.holds(name) || v.symbols.variables.contains_key(name);
    if let Some(word) = meant_for(name).filter(|_| !named) {
        return another_word(v, name, word, at, span);
    }
    // `a.x` in backquotes is one name, which a step may read as two.
    let read_as_two = |object| {
        event.is_named(object) || event.step(object).is_some() || event.branch(object).is_some()
    };
    let two = name.split_once('.').is_some_and(|(o, _)| read_as_two(o));
    match &event.names {
        Names::Given(given) if !two && !event.gives(name) => {
            let of_the_program = of_the_program(v, name, at).filter(|_| !of_a_trend);
            let hint =
                of_the_program.unwrap_or_else(|| how_to_read(name, None, name, event, given));
            refuse(v, name, given, hint, span);
        }
        Names::Open if !of_a_trend => named_as_a_variable(v, name, name, event, at, span),
        Names::Given(_) | Names::Open => {}
    }
}

/// `name` alone, which stands for the event `stood`, read on `event`. An
/// event of the outside may carry a field of that name: where one may be
/// meant, nothing is refused.
fn alone(
    v: &mut Validator,
    name: &str,
    around: Around<'_>,
    event: &Shape<'_>,
    stood: &Stood<'_, '_>,
    at: At<'_, '_>,
    span: Span,
) {
    let field = stood.field(name);
    let the_event = matches!(
        around,
        Around::Function(_) | Around::Alias(..) | Around::Value
    );
    if matches!(around, Around::Looked) {
        return;
    }
    if !event.closed() && !the_event {
        if let Names::Given(given) = &event.names {
            refuse(v, name, given, format!("write `{field}`"), span);
        } else if let Some(event_type) = event.declared_type() {
            let message = format!("reference to undeclared field '{name}' on event '{event_type}'");
            let hint = format!("`{name}` stands for an event too: `{field}` is one of its fields");
            say(v, Severity::Warning, UNDECLARED_FIELD, message, hint, span);
        }
        return;
    }
    // On the match, the events of a step are read whole too.
    let alias = stood.step.and_then(|step| step.alias);
    let of_the_match = event.matched.iter();
    let whole = of_the_match
        .filter(|step| stood.step.is_some_and(|stood| std::ptr::eq(stood, *step)))
        .find_map(|step| Some(format!("first({})", step.alias?)));
    let mut hint = match (around, &whole) {
        _ if stood.step.is_some() && alias.is_none() && !stood.judged => {
            format!("end that step with `as x` and read its fields: `{field}`")
        }
        (Around::Alias(a, op, b), _) => {
            let of = |name| stands_for(at, name).map_or_else(String::new, |s| s.field(name));
            format!(
                "compare a field of each: `{} {} {}`",
                of(a),
                op.as_str(),
                of(b)
            )
        }
        (Around::Key(key), _) if stood.judged => format!("write `{key}`"),
        (Around::Key(key), _) => format!("write `{}.{key}`", alias.unwrap_or(name)),
        (Around::List, Some(_)) => {
            let alias = alias.unwrap_or(name);
            format!("`collect({alias})` is the list of the events `{alias}` took")
        }
        (Around::Window(function), Some(_)) => {
            let over = if function == "count" { "sum" } else { function };
            let alias = alias.unwrap_or(name);
            format!(
                "in an `.aggregate()`, `{function}` is over the matches: write \
                 `{over}({function}({alias}))`"
            )
        }
        (Around::Tested, Some(whole)) => format!(
            "`{whole} is null` holds when `{name}` took no event, and `{field} is null` when its \
             event has no such field"
        ),
        (Around::Function(function), None) => format!(
            "give `{function}` the fields it reads, each a parameter: `{function}({field})`"
        ),
        (_, Some(whole)) => {
            format!("`{whole}` is the event itself, and `{field}` one of its fields")
        }
        (_, None) => format!("read one of its fields: `{field}`"),
    };
    if !event.closed() {
        hint.push_str(&format!(
            "; a field the event holds under the name `{name}` is read once declared"
        ));
    }
    let message = format!(
        "`{name}` has no value here: alone, it stands for an event, which is read by its fields"
    );
    say(v, Severity::Error, NOT_GIVEN, message, hint, span);
}

/// `alias.member`, with the alias of the source: the field `member` of the
/// event, and no other.
fn check_own_field(v: &mut Validator, alias: &str, member: &str, event: &Shape<'_>, span: Span) {
    let Names::Given(given) = &event.names else {
        return;
    };
    if event.gives(member) {
        return;
    }
    let read = format!("{alias}.{member}");
    let mut hint = if event.step(alias).is_some() {
        format!(
            "`{alias}` is the match here, by the alias of its source: its step `{alias}` is read \
             as `{alias}.{read}`"
        )
    } else if event.step(member).is_some() {
        format!("`{member}` is a step of the match: write `count({member})`, `{member}.x`")
    } else {
        how_to_read(&read, None, member, event, given)
    };
    if event.holds(alias) {
        hint.push_str(&format!(
            "; the entry `{member}` of a map given as `{alias}` is `{alias}.{read}`"
        ));
    }
    refuse(v, &read, given, hint, span);
}

/// `object.member`: a field of a step's event, of the event itself, or the
/// entry of a map the event holds under `object`.
fn check_member(v: &mut Validator, object: &str, member: &str, at: At<'_, '_>, span: Span) {
    match at.bind(object) {
        Some(Bind::Event(event)) => return check_field_of(v, object, member, event, span),
        Some(Bind::Events(_) | Bind::Value) => return,
        None => {}
    }
    let read = format!("{object}.{member}");
    let (event, step) = match at.mode {
        Mode::Step(reads) => {
            // A step of the pattern, or of the match that this one takes.
            let step = reads.alias(object).map(|(_, step)| step);
            let step = step.or_else(|| reads.event.step(object));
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
        if member != "LEN" {
            check_field_of(v, object, member, &step.event, span);
        }
        return;
    }
    // What an operator gave, or the type declares, under one name.
    let held = |name: &str| match &event.names {
        Names::Given(_) => event.gives(name),
        Names::Open => event.holds(name),
    };
    if held(&read) || event.joins(object) {
        return;
    }
    // The name of a branch of a merge stands for the events that come from
    // it. One of another branch may hold a map under that name.
    let branch = event.branch(object);
    let of = branch.unwrap_or(event);
    let itself = of.is_of_type(object);
    if (itself && of.gives(member)) || ((!itself || branch.is_some()) && held(object)) {
        return;
    }
    if let Some(source) = event.declared_in_the_merge(object) {
        let message = format!(
            "`{read}` has no value here: the events of the branch `{object}` keep the name of \
             what they come from, `{source}`"
        );
        let hint = format!("write `{source}.{member}`");
        return say(v, Severity::Error, NOT_GIVEN, message, hint, span);
    }
    if !itself && branch.is_none() && is_computed(v, object, event, at, span) {
        return;
    }
    let Names::Given(given) = &of.names else {
        return named_as_a_variable(v, &read, object, event, at, span);
    };
    if is_type_of_a_step(object, event, given) {
        return;
    }
    let field = if itself { member } else { object };
    let hint = of_the_program(v, object, at)
        .unwrap_or_else(|| how_to_read(&read, branch.map(|_| object), field, of, given));
    refuse(v, &read, given, hint, span);
}

/// Whether `object` is the type of the event that a step of the match took,
/// in the match's own stream: `object.x` is refused as such in the expressions
/// of its operators (E039).
fn is_type_of_a_step(object: &str, event: &Shape<'_>, given: Origins<'_, '_>) -> bool {
    matches!(given, [given] if matches!(given.by, By::Match))
        && event.matched.iter().any(|step| step.event_type == object)
}

/// `object.member`, where `object` is `event` and nothing else: the alias of
/// a step, one of a list of events.
fn check_field_of(v: &mut Validator, object: &str, member: &str, event: &Shape<'_>, span: Span) {
    if event.gives(member) {
        return;
    }
    if let Names::Given(given) = &event.names {
        let read = format!("{object}.{member}");
        let hint = how_to_read(&read, Some(object), member, event, given);
        refuse(v, &read, given, hint, span);
    }
}

/// The names in braces in the text of an `.alert()`: each is read as an
/// expression reads it, and left as written where it has no value. The field
/// that has all of it for a name, `{J.Order.id}`, is read too.
pub(super) fn check_text(
    v: &mut Validator,
    program: &Program,
    text: &str,
    at: At<'_, '_>,
    span: Span,
) {
    let Mode::Event(event) = at.mode else {
        return;
    };
    for (_, name) in args::named_in(text) {
        let first = name.split('.').next().unwrap_or(name);
        if v.constants.contains_key(first) && at.leaves_a_constant(first) {
            match left_in_a_text(program, first, name) {
                Some((message, hint)) => say(v, Severity::Error, NOT_GIVEN, message, hint, span),
                None => {
                    a_constant_too(v, first, at, span);
                }
            }
            continue;
        }
        if event.holds(name) || every_event_has(name) {
            continue;
        }
        if let (Names::Given(given), Some((object, _))) = (&event.names, name.split_once('.')) {
            if event.step(object).is_none() && is_type_of_a_step(object, event, given) {
                let hint = how_to_read(name, None, object, event, given);
                refuse(v, name, given, hint, span);
                continue;
            }
        }
        let read = args::path(name, |first| Expr::Ident(first.to_string()));
        super::values::expr(v, &read, at.using(Use::Given(None)), span);
    }
}

/// Why the parser has not put its value in the place of `name` in a text, and
/// what to write: it reads the constant `first` of `program`, which has none by
/// that name, or whose text has a name in braces. `None` where it has one that
/// can stand there: a result has the name too.
fn left_in_a_text(program: &Program, first: &str, name: &str) -> Option<(String, String)> {
    let value = constants::declared(program, first)?;
    let read = args::path(name, |_| value.clone());
    let mut room = constant::MOST_VALUES;
    let (why, hint) = match constant::text(&read, &mut room) {
        Ok(text) => {
            let (_, named) = args::named_in(&text).next()?;
            (
                format!(
                    "the text of `{name}` names `{{{named}}}`, and what takes the place of a name \
                     is not read again"
                ),
                format!("write the text of `{name}` in the message"),
            )
        }
        Err(_) => (
            format!("`{first}` is {}", quoted(value)),
            "a map has a value for its keys, and nothing else has a value by a name".to_string(),
        ),
    };
    Some((format!("`{{{name}}}` has no value here: {why}"), hint))
}

/// The names that the topic of a `.to()` reads, each a field of the event it
/// takes: one the event does not hold gives no topic, nor does one joined by
/// `+` that holds no string (E061). A topic holds no expression, so a step's
/// field is read as the match holds it, `a_x`.
pub(super) fn check_topic(
    v: &mut Validator,
    params: &[ConnectorParam],
    at: At<'_, '_>,
    span: Span,
) {
    let Mode::Event(event) = at.mode else {
        return;
    };
    let Some(topic) = params.iter().find(|param| param.name == args::TOPIC) else {
        return;
    };
    // What is no topic is refused as such (E061), and so is a constant whose
    // value no topic can hold.
    let Ok(parts) = args::topic_parts(&topic.value) else {
        return;
    };
    for part in &parts {
        let TopicPart::Name(name) = part else {
            continue;
        };
        let constant = v.constants.get(&**name).copied();
        if constant.is_some_and(|c| !c.fits_a_parameter) || a_constant_too(v, name, at, span) {
            continue;
        }
        if v.symbols.variables.get(&**name).is_some_and(|c| !c.mutable) {
            // A constant whose name the parser left: an alias, or the name
            // of a type or a stream that is read here.
            if let Some(constant) = constant {
                let declared = constant.span;
                let message =
                    format!("`{name}` says two things here: a constant, and the name of an event");
                one_name(v, message, "rename one of them".to_string(), span, declared);
            }
            continue;
        }
        let no_string = if **name == *TIME_KEY {
            Some("the time of the event, an integer".to_string())
        } else {
            let ty = event.fields.declared_as(name, is_no_string);
            ty.map(|ty| format!("declared `{ty}`"))
        };
        if let (Some(what), true) = (no_string, parts.len() > 1) {
            let topic = args::render_config(&topic.value);
            let message = format!("`topic: {topic}`: `+` joins strings, and `{name}` is {what}");
            let hint = format!(
                "a topic calls no function: give its text a name in the operator before the \
                 `.to()`, `{name}_text: to_string({name})`, and join that name"
            );
            let at = super::outputs::written_at(v, &[args::TOPIC], span)[0];
            say(v, Severity::Error, NOT_A_TOPIC, message, hint, at);
            continue;
        }
        let Names::Given(given) = &event.names else {
            named_as_a_variable(v, name, name, event, at, span);
            continue;
        };
        if event.gives(name) {
            continue;
        }
        let hint = of_the_program(v, name, at).unwrap_or_else(|| match aliased(&event.matched) {
            Some(_) if event.step(name).is_some() => {
                format!("the field `x` of its step `{name}` is `{name}_x`")
            }
            Some(alias) => {
                format!("a match holds a step's field under its alias: `{alias}_{name}`")
            }
            None if !event.matched.is_empty() => {
                format!("end the step you mean with `as x` and write `x_{name}`")
            }
            None => how_to_read(name, None, name, event, given),
        });
        refuse(v, name, given, hint, span);
    }
}

/// Whether `name` is that of a constant whose value is computed, refused at its
/// declaration ([`constants::is_read`]), and no field of `event`. What an event
/// that a `.process()` gives holds is not known, and the value of another
/// constant may read any.
fn is_computed(
    v: &mut Validator,
    name: &str,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let known = event.known || at.is_in_a_body();
    known && !event.holds(name) && constants::is_read(v, name, span)
}

/// How to read `name`, which the program declares and which is not read where
/// `at` says: a constant that holds a literal has taken the place of its name,
/// and another is refused at its declaration.
fn of_the_program(v: &Validator, name: &str, at: At<'_, '_>) -> Option<String> {
    let declared = v.symbols.variables.get(name)?;
    Some(if declared.mutable && at.is_in_a_body() {
        format!(
            "a function reads no `var`, whose value changes, and keeps nothing from a call to \
             the next: declare it `let {name} = ...`, or count in an `.aggregate()`"
        )
    } else if declared.mutable {
        format!("a stream reads no `var`, whose value changes: declare it `let {name} = ...`")
    } else if !v.constants.contains_key(name) {
        return None;
    } else if at.is_in_a_body() {
        format!("the function gives `{name}` a value further down: rename one of the two")
    } else if at.names_an_event(name) {
        format!("`{name}` is the name of an event there: rename one of the two")
    } else {
        // `.select(x)`, where an event of the program declares `x`.
        format!(
            "`{name}` alone is the field that an event declares: for the constant, write \
             `{name}: {name}`"
        )
    })
}

/// W055 on `read`, a field of `event`, which comes from outside, when `name`
/// is one the program declares and the event's type does not.
fn named_as_a_variable(
    v: &mut Validator,
    read: &str,
    name: &str,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    if let Some(hint) = of_the_program(v, name, at) {
        may_be_carried(v, read, name, hint, event, at, span);
    }
}

/// W055 on `read`, the field `name` of `event`, when that comes from outside
/// and its type declares no such field. In the body of a function, what the
/// event holds is not looked at.
fn may_be_carried(
    v: &mut Validator,
    read: &str,
    name: &str,
    hint: String,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    if !event.holds(name) && (event.known || at.is_in_a_body()) {
        let message =
            format!("`{read}` has no value here unless the event carries a field `{name}`");
        say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
    }
}

/// What to write for `read`, which reads the field `field` of `event`, that
/// does not hold it. `object` stands for the event whole, `m` in `m.x`, where
/// the names of its own steps are not known.
fn how_to_read(
    read: &str,
    object: Option<&str>,
    field: &str,
    event: &Shape<'_>,
    given: Origins<'_, '_>,
) -> String {
    let member = read.rsplit_once('.').map(|(_, member)| member);
    if !event.matched.is_empty() {
        return match object {
            Some(object) => through(object, field, event),
            None => of_a_step(read, event),
        };
    }
    // `b.x`, which the operator gives as `b_x`.
    let one_name = read.replace('.', "_");
    if member.is_some() && event.holds(&one_name) {
        return format!("write `{one_name}`");
    }
    // `A.n` of the event before the operator, which gives `n`.
    if let Some(member) = member.filter(|member| object.is_none() && event.gives(member)) {
        return format!("write `{member}`");
    }
    let names: Vec<&str> = given.iter().flat_map(|g| g.names.iter().copied()).collect();
    match (suggest(field, &names), member) {
        (Some(near), _) => format!("did you mean `{near}`?"),
        // `b.x` of a match, which the operator gives as `x`.
        (None, Some(member)) if member != field => add(given, member, read),
        (None, _) => add(given, field, field),
    }
}

/// How to give an event `value` under the name `field`, for a hint.
fn add(given: Origins<'_, '_>, field: &str, value: &str) -> String {
    const AGGREGATE: &str = ".aggregate()";
    // The streams that end as the first does.
    let streams = || given.iter().filter_map(|given| given.by.stream());
    if let Some((_, first)) = streams().next() {
        let aggregates = first == AGGREGATE;
        let alike: Vec<&str> = streams()
            .filter(|(_, op)| (*op == AGGREGATE) == aggregates)
            .map(|(stream, _)| stream)
            .collect();
        let alike = listed(&alike).join(" or ");
        return if aggregates {
            format!("name it in the `.aggregate()` of {alike}: `{field}: last({value})`")
        } else {
            format!("give it in the last operator of {alike}: `{field}: {value}`")
        };
    }
    match given.first().map(|given| &given.by) {
        Some(By::Operator(AGGREGATE)) => {
            format!("name it in the `.aggregate()`: `.aggregate({field}: last({value}))`")
        }
        Some(By::Operator(op)) => format!("give it in the `{op}`: `{field}: {value}`"),
        Some(By::Functions(event_type)) => format!(
            "give it where a function emits `{event_type}`: `{field}: ...`; where such events \
             also come from outside, declare `event {event_type}:` with it"
        ),
        Some(By::Pattern(_)) => format!(
            "a `.pattern()` reads the events of its window through its parameter: \
             `events => events[0].{field} > 0`"
        ),
        Some(By::Timer) => "a timer's event has no field of its own".to_string(),
        Some(By::Match | By::MatchOf(_) | By::Stream(..)) | None => {
            "a step's field is read through its alias".to_string()
        }
    }
}

/// `read` reads a name that the event does not hold.
fn refuse(v: &mut Validator, read: &str, given: Origins<'_, '_>, hint: String, span: Span) {
    let message = format!("`{read}` has no value here: {}", holds(given));
    let (severity, code) = how(given);
    say(v, severity, code, message, hint, span);
}

/// Say `message`, once: a name read twice in one expression is one mistake.
fn say(
    v: &mut Validator,
    severity: Severity,
    code: &'static str,
    message: String,
    hint: String,
    span: Span,
) {
    let said = v
        .diagnostics
        .iter()
        .rev()
        .take_while(|last| last.span == span)
        .any(|last| last.message == message);
    if !said {
        v.emit_with_hint(severity, span, code, message, hint);
    }
}

/// Refused, or warned about where the event may come from outside.
fn how(given: Origins<'_, '_>) -> (Severity, &'static str) {
    if given.iter().any(|g| matches!(g.by, By::Functions(_))) {
        (Severity::Warning, MAY_BE_CARRIED)
    } else {
        (Severity::Error, NOT_GIVEN)
    }
}

/// `names` in backquotes, the first of them where they are many.
fn listed(names: &[&str]) -> Vec<String> {
    let shown = names.iter().take(LISTED).map(|name| format!("`{name}`"));
    let more = names.len().saturating_sub(LISTED);
    shown
        .chain((more > 0).then(|| format!("{more} more")))
        .collect()
}

/// What an event holds, for a message.
fn holds(given: Origins<'_, '_>) -> String {
    let mut seen = BTreeSet::new();
    // `_partition` is the key again, under a name of the engine's.
    let names: Vec<&str> = given
        .iter()
        .flat_map(|given| given.names.iter().copied())
        .filter(|name| !name.starts_with('_') && seen.insert(*name))
        .collect();
    let names = listed(&names);
    let what = match names.split_last() {
        None => "no field".to_string(),
        Some((one, [])) => format!("{one} and nothing else"),
        Some((last, others)) => format!("{} and {last}, and nothing else", others.join(", ")),
    };
    let mut streams = Vec::new();
    let mut types = Vec::new();
    for given in given {
        match given.by {
            By::Operator(op) => return format!("the `{op}` before gives {what}"),
            By::Match => return "the match does not carry it".to_string(),
            By::MatchOf(stream) => return format!("the matches of `{stream}` do not carry it"),
            By::Pattern(_) => {
                return "a `.pattern()` reads its parameter, constants and functions".to_string();
            }
            By::Stream(stream, _) => streams.push(stream),
            By::Functions(event_type) => types.push(event_type),
            By::Timer => {}
        }
    }
    let streams =
        (!streams.is_empty()).then(|| format!("the results of {}", listed(&streams).join(" and ")));
    let types = (!types.is_empty()).then(|| {
        format!(
            "the events {} that the program's functions emit",
            listed(&types).join(" and ")
        )
    });
    let who: Vec<String> = streams.into_iter().chain(types).collect();
    if who.is_empty() {
        return "an event of a timer has a `timestamp` and no field".to_string();
    }
    format!("{} hold {what}", who.join(" and "))
}

/// The alias of the last of `steps` that has one.
fn aliased<'p>(steps: &[Taken<'p>]) -> Option<&'p str> {
    steps.iter().rev().find_map(|step| step.alias)
}

/// The name a match holds that `name` is near, or the start of.
fn near_name_of_a_match(name: &str) -> Option<String> {
    let mut known = OF_A_MATCH.iter();
    let started = known.find(|known| name.len() > 5 && known.starts_with(name));
    started
        .map(ToString::to_string)
        .or_else(|| suggest(name, &OF_A_MATCH))
}

/// What reads what `read`, `_count_b`, `_first_b.x` or `_agg_sum_b_x`, looks
/// like: the events of the step `b`, their number, or an aggregate over them,
/// which are no field of the match.
fn of_its_events(read: &str, event: &Shape<'_>) -> Option<String> {
    const READ_BY: [(&str, &str); 4] = [
        ("_count_", "count"),
        ("_first_", "first"),
        ("_last_", "last"),
        ("_events_", "collect"),
    ];
    let (name, of_one) = read.split_at(read.find('.').unwrap_or(read.len()));
    let mut read_by = READ_BY.iter();
    let of_the_events = read_by.find_map(|(prefix, function)| {
        let step = name.strip_prefix(prefix)?;
        event.step(step)?;
        Some(format!("{function}({step}){of_one}"))
    });
    of_the_events.or_else(|| {
        let (function, of) = name.strip_prefix("_agg_")?.split_once('_')?;
        let function = match function {
            "sum" | "avg" | "min" | "max" => function,
            "distinct" => "distinct_count",
            _ => return None,
        };
        let mut aliases = event.matched.iter().filter_map(|step| step.alias);
        aliases.find_map(|alias| {
            let field = of.strip_prefix(alias)?.strip_prefix('_')?;
            Some(format!("{function}({alias}.{field})"))
        })
    })
}

/// How to read the field `field` of the match `object`: it holds those of
/// its steps under their aliases.
fn through(object: &str, field: &str, event: &Shape<'_>) -> String {
    if let Some(read) = of_its_events(field, event) {
        return format!("name it in a `.select()` before, `n: {read}`, and read `{object}.n`");
    }
    if event.step(field).is_some() {
        return format!("the field `x` of its step `{field}` is `{object}.{field}_x`");
    }
    if let Some(near) = near_name_of_a_match(field) {
        return format!("did you mean `{object}.{near}`?");
    }
    let steps: Vec<&str> = event.matched.iter().filter_map(|step| step.alias).collect();
    match steps.last() {
        Some(last) => format!(
            "a match holds a step's field under its alias, `{object}.{last}_{field}`; its steps \
             are {}",
            listed(&steps).join(", ")
        ),
        None => format!("end the step you mean with `as x` and read `{object}.x_{field}`"),
    }
}

/// How to read a step's field on the match `event`, for `read`: a bare name,
/// `B.x` with `B` the type of a step's event, `q.x` with no step `q`, or
/// `m.x` with `m` the alias of the source.
fn of_a_step(read: &str, event: &Shape<'_>) -> String {
    let steps = &event.matched;
    let (of, field) = read.rsplit_once('.').unwrap_or(("", read));
    if let Some(read) = of_its_events(read, event).or_else(|| of_its_events(field, event)) {
        return format!("write `{read}`");
    }
    if let Some(near) = near_name_of_a_match(read) {
        return format!("did you mean `{near}`?");
    }
    let aliases: Vec<&str> = steps.iter().filter_map(|step| step.alias).collect();
    let mut of_the_type = steps.iter().filter(|s| s.event_type == of).peekable();
    let alias = match of_the_type.peek() {
        Some(_) => of_the_type.find_map(|step| step.alias),
        None => aliased(steps),
    };
    match alias {
        Some(alias) => format!(
            "a step's field is read through its alias, `{alias}.{field}`; the steps are {}",
            listed(&aliases).join(", ")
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
    let field = key.field;
    if key.event.gives(field) {
        return;
    }
    let of_matches = given.iter().find_map(|given| match given.by {
        By::MatchOf(stream) => Some(stream),
        _ => None,
    });
    let hint = match of_matches {
        // The key is one name, and a match holds `a.k`.
        Some(stream) => {
            let mut steps = key.event.matched.iter();
            let alias = steps.find_map(|step| step.alias).unwrap_or("a");
            format!("end `{stream}` with an `.emit()` that gives it: `{field}: {alias}.{field}`")
        }
        None => how_to_read(field, None, field, &key.event, given),
    };
    let (severity, code) = how(given);
    v.emit_with_hint(
        severity,
        span,
        code,
        format!(
            "{} takes the events by their `{field}`, and {}: it takes none",
            key.reader,
            holds(given)
        ),
        hint,
    );
}
