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
//! The match of a join gives the fields of each source under the source's
//! name, `Payment.id`, and under their own those of the first source that
//! carries them. A name of no source, `Paymnt.id`, and a source's name alone,
//! as in `Payment is null`, have no value there. Where a source is an event
//! of the outside, that event may carry an object `Paymnt`: such a name is
//! warned about (W055).
//!
//! [`super::shapes`] follows the names through the operators. Where it cannot
//! tell (an event of the outside, what a `.process()` gives), nothing is
//! refused. A type that a function of the program emits, and that nothing
//! declares, may also come from outside: a name no function gives it is warned
//! about (W055). The body of a function reads the fields of each match of a
//! join it is called for ([`super::called`]).

use std::collections::BTreeSet;
use std::rc::Rc;

use super::args::{self, render, TopicPart};
use super::called::Events;
use super::calls::{At, Bind, Mode, Use};
use super::checks::undeclared_field;
use super::join::{free_name, JOIN_ON};
use super::shapes::{By, Given, Key, Names, Reads, Shape, Taken, Under, OF_A_MATCH};
use super::suggest::suggest;
use super::{RelatedSpan, Severity, Validator};
use crate::ast::{Arg, BinOp, ConnectorParam, Expr};
use crate::span::Span;

/// A name that no event read here holds.
const NOT_GIVEN: &str = "E055";
/// The same, where the event may also come from outside: a warning.
const MAY_BE_CARRIED: &str = "W055";
/// A field that the type of the event is not declared with.
const UNDECLARED_FIELD: &str = "W034";
/// A key of `.partition_by()` that is not one name.
const NO_NAME: &str = "E092";

/// The most names a message lists.
const LISTED: usize = 8;

/// The names that `given` says an event holds, by what gave them.
type Origins<'g, 'p> = &'g [Rc<Given<'p>>];

/// The name `e` reads, `x` or `x.y`, where `at` says it is read. False when
/// `e` is another expression, whose parts are the walk's to visit.
pub(super) fn check(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) -> bool {
    if let Some(events) = at.called {
        return check_on_each(v, e, at, events, span);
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
            Some(event) => check_own_field(v, object, member, event, at, span),
            None => check_member(v, object, member, at, span),
        },
        Expr::Member {
            expr,
            member: object,
        } if the_source(expr).is_some() => check_member(v, object, member, at, span),
        of => {
            if check_through(v, of, member, at, span) {
                return true;
            }
            if let Some(event) = at.event_of(v, of) {
                check_field_of(v, &render(of), member, event, at, span);
            }
            return false;
        }
    }
    true
}

/// [`check`] of `e`, in the body of a function, on each of the `events` it is
/// called for: a name that one of them gives has a value there. What is said
/// of the others is the least of it, a warning where one warns.
fn check_on_each(
    v: &mut Validator,
    e: &Expr,
    at: At<'_, '_>,
    events: &Events<'_>,
    span: Span,
) -> bool {
    if let Some(name) = root(e) {
        if v.symbols.variables.contains_key(name) {
            return true;
        }
    }
    let before = std::mem::take(&mut v.diagnostics);
    let mut said = Vec::new();
    let mut whole = false;
    for (event, call) in events {
        whole = check(v, e, at.on(event), span);
        let mut found = std::mem::take(&mut v.diagnostics);
        if found.is_empty() {
            said.clear();
            break;
        }
        let refused = |found: &[super::Diagnostic]| {
            let mut found = found.iter();
            found.any(|d| d.severity == Severity::Error)
        };
        if said.is_empty() || (refused(&said) && !refused(&found)) {
            for diagnostic in &mut found {
                diagnostic.related.push(RelatedSpan {
                    span: *call,
                    message: "the function is called here".to_string(),
                });
            }
            said = found;
        }
    }
    v.diagnostics = before;
    for diagnostic in said {
        if !is_said(v, &diagnostic.message, span) {
            v.diagnostics.push(diagnostic);
        }
    }
    whole
}

/// The name that `e` starts with: `x`, `x.y`.
fn root(e: &Expr) -> Option<&str> {
    match e {
        Expr::Ident(name) => Some(name),
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => root(expr),
        _ => None,
    }
}

/// `object.member`, as a program writes it.
fn member_of(object: &str, member: &str) -> String {
    render(&Expr::Member {
        expr: Box::new(Expr::Ident(object.to_string())),
        member: member.to_string(),
    })
}

/// The event that `e` stands for: the alias of a step, a source of the join,
/// the event read itself, or one of a list of events.
fn the_event<'a, 'p>(v: &Validator, e: &Expr, at: At<'a, 'p>) -> Option<&'a Shape<'p>> {
    let Expr::Ident(name) = e else {
        return at.event_of(v, e);
    };
    if at.binds(name) {
        return at.event_of(v, e);
    }
    let (event, step) = match at.mode {
        Mode::Step(reads) if reads.refused_elsewhere(name, true) => return None,
        Mode::Step(reads) => (&*reads.event, reads.alias(name).map(|(_, step)| step)),
        Mode::Event(event) => (event, event.step(name)),
        Mode::Item(_) | Mode::AtLoad => return None,
    };
    if let Some(step) = step {
        return Some(&step.event);
    }
    if let Some(under) = event.under(name) {
        return under.events.first().map(|(event, _)| *event);
    }
    event.is_named(name).then_some(event)
}

/// `m.Order.id`, for `of` the `m.Order` before the last dot, where `m` is the
/// match of a join: it gives the field under one name, `Order.id`, and
/// nothing under `Order`. False when `of` is something else.
fn check_through(v: &mut Validator, of: &Expr, member: &str, at: At<'_, '_>, span: Span) -> bool {
    let (Expr::Member {
        expr: whole,
        member: object,
    }
    | Expr::OptionalMember {
        expr: whole,
        member: object,
    }) = of
    else {
        return false;
    };
    let Some(event) = the_event(v, whole, at) else {
        return false;
    };
    let Some(&(source, _)) = event.under(object).as_ref().and_then(|u| u.events.first()) else {
        return false;
    };
    let through = render(of);
    if !source.gives(member) {
        check_field_of(v, &through, member, source, at, span);
        return true;
    }
    let field = member_of(object, member);
    let read_here = match at.mode {
        Mode::Event(event) => event.under(object),
        _ => None,
    };
    let is_read_here = read_here.is_some_and(|under| {
        let mut events = under.events.iter();
        events.any(|(event, _)| std::ptr::eq(*event, source))
    });
    let whole = render(whole);
    let hint = if is_read_here {
        format!("write `{field}`")
    } else if member == "timestamp" {
        give_the_time(object, event, &format!("read `{whole}.at`"))
    } else {
        format!("write {}", in_one_name(&whole, object, member))
    };
    let message = format!(
        "`{through}.{member}` has no value here: the match gives it under one name, `{field}`"
    );
    say(v, Severity::Error, NOT_GIVEN, message, hint, span);
    true
}

/// ``m.`Order.id` ``: the field `id` of the source `object`, of the match
/// `whole`.
fn in_one_name(whole: &str, object: &str, member: &str) -> String {
    format!("{whole}.`{object}.{member}`")
}

/// How to give the time of the source `object` a name, which it has not on
/// its match, `event`; `read` says how the name is read.
fn give_the_time(object: &str, event: &Shape<'_>, read: &str) -> String {
    let place = match event.stream() {
        Some(stream) => format!("in `{stream}`"),
        None => "before".to_string(),
    };
    format!("name the time {place}, `.select(at: {object}.timestamp, ...)`, and {read}")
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
    let of_a_step = || matches!(at.mode, Mode::Event(event) if event.step(name).is_some());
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
                Around::Looked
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
    /// The name is that of a source of the join whose match the event is.
    source: Option<Under<'a, 'p>>,
}

impl Stood<'_, '_> {
    /// How to read a field of the event `name` stands for.
    fn field(&self, name: &str) -> String {
        if let Some(under) = &self.source {
            let (source, field) = a_field_of(name, under);
            return member_of(source, &field);
        }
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
    let aliased = steps.iter().find(|step| step.alias == Some(name));
    let source = || event.under(name).filter(|_| aliased.is_none());
    if let Some(under) = source() {
        return Some(Stood {
            event,
            step: None,
            judged: false,
            source: Some(under),
        });
    }
    let by_type = || {
        let mut steps = steps.iter().filter(|_| listed);
        steps.find(|step| step.event_type == name)
    };
    if let Some(step) = aliased.or_else(by_type) {
        return Some(Stood {
            event: &step.event,
            step: Some(step),
            judged: judged.is_some_and(|judged| std::ptr::eq(judged, step) && !step.closure),
            source: None,
        });
    }
    let whole = |event| Stood {
        event,
        step: None,
        judged: judged.is_some(),
        source: None,
    };
    if event.alias == Some(name) || (listed && event.is_named(name)) {
        return Some(whole(event));
    }
    event.branch(name).filter(|_| listed).map(whole)
}

/// The field `name` that an operator names by its place: `.select(x)`,
/// `.increasing(x)`.
pub(super) fn check_field(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) {
    check_name(v, name, Around::Field, at, span);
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
        Mode::Event(shape) => shape,
        Mode::Item(_) | Mode::AtLoad => return,
    };
    if let Some(stood) = stands_for(at, name) {
        return alone(v, name, around, event, &stood, at, span);
    }
    // `a.x` in backquotes is one name, which a step may read as two.
    let two = name.split_once('.');
    let read_as_two = two.is_some_and(|(object, _)| {
        event.is_named(object) || event.step(object).is_some() || event.branch(object).is_some()
    });
    // The match of a join holds `Order.id` so.
    if let Some(two) = two.filter(|_| !read_as_two && event.is_joined()) {
        let time = "write it without the backquotes".to_string();
        return check_in_one_name(v, two, name, event, time, span);
    }
    match &event.names {
        Names::Given(given) if !read_as_two && !event.gives(name) => {
            let hint = of_the_program(v, name)
                .unwrap_or_else(|| how_to_read(name, None, name, event, given));
            refuse(v, name, given, hint, span);
        }
        Names::Given(_) => {}
        Names::Open => named_as_a_variable(v, name, name, event, span),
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
    if let Some(under) = &stood.source {
        let source = Source {
            read: name,
            name,
            under,
            event,
            through: None,
        };
        return source.alone(v, around, at, span);
    }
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
    let whole = match at.mode {
        Mode::Event(_) => alias.map(|alias| format!("first({alias})")),
        _ => None,
    };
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

/// The source that `name` is, or the first of those it could be, and a field
/// of it: the key it is joined by, which tells whether the match has an event
/// of it.
fn a_field_of<'u>(name: &'u str, under: &'u Under<'_, '_>) -> (&'u str, String) {
    match (&*under.events, &*under.either) {
        ([(event, key), ..], _) => (name, key.map_or_else(|| event.a_field(), str::to_string)),
        ([], [side, ..]) => {
            let key = side.key.clone();
            (side.source, key.unwrap_or_else(|| side.event.a_field()))
        }
        ([], []) => (name, "x".to_string()),
    }
}

/// The name and the key of the source of a join that `e` names, alone.
pub(super) fn key_of_a_source(v: &Validator, e: &Expr, at: At<'_, '_>) -> Option<(String, String)> {
    let at = match at.called {
        Some(events) => at.on(&events.first()?.0),
        None => at,
    };
    let (name, event, through) = match e {
        Expr::Ident(name) => {
            let stood = stands_for(at, name)?;
            let (source, field) = a_field_of(name, stood.source.as_ref()?);
            return Some((source.to_string(), member_of(source, &field)));
        }
        Expr::Member { expr, member } => (member, the_event(v, expr, at)?, render(expr)),
        _ => return None,
    };
    let under = event.under(name).filter(|_| !event.holds(name))?;
    let (source, field) = a_field_of(name, &under);
    Some((source.to_string(), in_one_name(&through, source, &field)))
}

/// The name of a source of a join read alone, `Payment`, or `m.Payment` on
/// the match `m`.
struct Source<'r, 'a, 'p> {
    /// As it is written.
    read: &'r str,
    name: &'r str,
    under: &'r Under<'a, 'p>,
    /// The match.
    event: &'r Shape<'p>,
    /// The match as the program names it, where a field of the source is
    /// read through it.
    through: Option<&'r str>,
}

impl Source<'_, '_, '_> {
    /// Whether the event it stands for may hold `field`.
    fn gives(&self, field: &str) -> bool {
        let events = self.under.events.iter().map(|(event, _)| *event);
        let first = self.under.either.first().map(|side| &*side.event);
        events.chain(first).any(|event| event.gives(field))
    }

    /// It stands for the event of the source, which is no value. An event of
    /// the outside may carry a field of that name: where one may be meant, a
    /// warning.
    fn alone(&self, v: &mut Validator, around: Around<'_>, at: At<'_, '_>, span: Span) {
        let Self { read, name, .. } = *self;
        let compared_with_null = matches!(
            at.held,
            Some((Expr::Binary { op: BinOp::Eq | BinOp::NotEq, left, right }, _))
                if matches!(**left, Expr::Null) || matches!(**right, Expr::Null)
        );
        // Said of the comparison (E064), or of the call.
        if compared_with_null || matches!(around, Around::Looked) {
            return;
        }
        let (source, key) = a_field_of(name, self.under);
        let field = |field: &str| match self.through {
            Some(whole) => in_one_name(whole, source, field),
            None => member_of(source, field),
        };
        let written = field(&key);
        let the_event = matches!(
            around,
            Around::Function(_)
                | Around::Alias(..)
                | Around::Tested
                | Around::Key(_)
                | Around::Value
        );
        if !self.event.closed() && !the_event {
            let message =
                format!("`{read}` has no value here unless an event carries a field `{name}`");
            let hint = format!(
                "`{name}` stands for an event too: {} is one of its fields",
                quoted(&written)
            );
            return say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
        }
        let is_a_key = self
            .under
            .events
            .first()
            .is_none_or(|(_, key)| key.is_some());
        let mut hint = match around {
            Around::Tested if is_a_key => format!(
                "test its key: {} holds where the match has no event of `{source}`",
                quoted(&format!("{written} is null"))
            ),
            Around::Alias(a, op, b) => {
                let of = |name| stands_for(at, name).map_or_else(String::new, |s| s.field(name));
                let compared = format!("{} {} {}", of(a), op.as_str(), of(b));
                format!("compare a field of each: `{compared}`")
            }
            Around::Function(function) => format!(
                "give `{function}` the fields it reads, each a parameter: {}",
                quoted(&format!("{function}({written})"))
            ),
            Around::Key(key) if self.gives(key) => format!("write {}", quoted(&field(key))),
            Around::Field => format!(
                "give a field of it a name: {}",
                quoted(&format!(
                    "{}: {written}",
                    own_name(source, &key, &|_| false)
                ))
            ),
            _ => format!("read one of its fields: {}", quoted(&written)),
        };
        if !self.event.closed() {
            hint.push_str(&format!(
                "; a field an event holds under the name `{name}` is read once declared"
            ));
        }
        let why = match &*self.under.either {
            [] => "alone, it stands for an event, which is read by its fields".to_string(),
            either => format!(
                "it could be {}, and a source is read by its own name",
                either_of(either.iter().map(|side| side.source))
            ),
        };
        let message = format!("`{read}` has no value here: {why}");
        say(v, Severity::Error, NOT_GIVEN, message, hint, span);
    }
}

/// `written` in backquotes, or as it is where it has some.
pub(super) fn quoted(written: &str) -> String {
    if written.contains('`') {
        written.to_string()
    } else {
        format!("`{written}`")
    }
}

/// `Big` or `Small`, in backquotes.
fn either_of<'n>(names: impl Iterator<Item = &'n str>) -> String {
    let names: Vec<String> = names.map(|name| format!("`{name}`")).collect();
    names.join(" or ")
}

/// A name for the field `member` of `object` where `taken` says which ones
/// an event has already: `payment_region` for `Payment.region`.
fn own_name(object: &str, member: &str, taken: &dyn Fn(&str) -> bool) -> String {
    let object = object.rsplit_once('.').map_or(object, |(_, last)| last);
    let name = format!("{}_{member}", object.to_lowercase());
    render(&Expr::Ident(free_name(&name, taken)))
}

/// Whether `m.Payment`, `name` in `object`, is a source of the join whose
/// match `event` is, alone: then it is said of.
fn is_a_source(
    v: &mut Validator,
    (object, name): (&str, &str),
    through: bool,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let Some(under) = event.under(name).filter(|_| !event.holds(name)) else {
        return false;
    };
    let read = format!("{object}.{name}");
    let source = Source {
        read: &read,
        name,
        under: &under,
        event,
        through: through.then_some(object),
    };
    let around = around(v, at, name);
    source.alone(v, around, at, span);
    true
}

/// `alias.member`, with the alias of the source: the field `member` of the
/// event, and no other.
fn check_own_field(
    v: &mut Validator,
    alias: &str,
    member: &str,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    if is_a_source(v, (alias, member), false, event, at, span) {
        return;
    }
    let Names::Given(given) = &event.names else {
        return;
    };
    if event.gives(member) {
        return;
    }
    let read = format!("{alias}.{member}");
    let given_as = format!("{alias}_{member}");
    let mut hint = if event.step(alias).is_some() {
        through(alias, member, event)
    } else if event.carries(&given_as) {
        format!("write `{given_as}`")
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

/// `object.member`: a field of a step's event, of a source of the join, of
/// the event itself, or the entry of a map the event holds under `object`.
fn check_member(v: &mut Validator, object: &str, member: &str, at: At<'_, '_>, span: Span) {
    match at.bind(object) {
        Some(Bind::Event(event)) => return check_field_of(v, object, member, event, at, span),
        Some(Bind::Events(_) | Bind::Value) => return,
        None => {}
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
        if member != "LEN" {
            check_field_of(v, object, member, &step.event, at, span);
        }
        return;
    }
    if let Some(under) = event.under(object) {
        if check_field_of_a_source(v, (object, member), &under, event, at, span) {
            return;
        }
    }
    // What an operator gave, or the type declares, under one name.
    let held = |name: &str| match &event.names {
        Names::Given(_) => event.gives(name),
        Names::Open => event.holds(name),
    };
    if held(&read) || held(&format!("{object}_{member}")) {
        return;
    }
    // The name of a branch of a merge stands for the events that come from
    // it. One of another branch may hold a map under that name.
    let branch = event.branch(object);
    let of = branch.unwrap_or(event);
    let itself = of.is_of_type(object);
    if itself && is_a_source(v, (object, member), false, of, at, span) {
        return;
    }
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
    if !itself && event.is_joined() {
        return no_source(v, &read, (object, member), event, span);
    }
    let Names::Given(given) = &of.names else {
        return named_as_a_variable(v, &read, object, event, span);
    };
    // A step read by the type of its event is refused as such (E039).
    let by_type = |step: &Taken<'_>| step.event_type == object;
    let of_a_match = matches!(&**given, [given] if matches!(given.by, By::Match));
    if of_a_match && event.matched.iter().any(by_type) {
        return;
    }
    let field = if itself { member } else { object };
    let hint = of_the_program(v, object)
        .unwrap_or_else(|| how_to_read(&read, branch.map(|_| object), field, of, given));
    refuse(v, &read, given, hint, span);
}

/// `object.member`, where `object` is `event` and nothing else: the alias of
/// a step, a source of the join, one of a list of events.
fn check_field_of(
    v: &mut Validator,
    object: &str,
    member: &str,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    if is_a_source(v, (object, member), true, event, at, span) || event.gives(member) {
        return;
    }
    if let Names::Given(given) = &event.names {
        let read = format!("{object}.{member}");
        let hint = how_to_read(&read, Some(object), member, event, given);
        refuse(v, &read, given, hint, span);
    }
}

/// `object.member`, the field `member` of what the match of a join, `event`,
/// gives fields `under` the name `object`. False where an event that is no
/// match may give it.
fn check_field_of_a_source(
    v: &mut Validator,
    (object, member): (&str, &str),
    under: &Under<'_, '_>,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    // The number of events of a step, in a match that is joined.
    if member == "LEN" {
        return true;
    }
    let Some(&(source, _)) = under.events.first() else {
        could_be_either(v, (object, member), under, span);
        return true;
    };
    if under.events.len() == 1 && is_a_source(v, (object, member), true, source, at, span) {
        return true;
    }
    if under.events.iter().any(|(source, _)| source.gives(member)) {
        undeclared_of_a_source(v, member, under, span);
        return true;
    }
    if event.is_joined() {
        check_field_of(v, object, member, source, at, span);
    }
    event.is_joined()
}

/// W034 on the field `member`, which no source it is read `under` is
/// declared with.
fn undeclared_of_a_source(v: &mut Validator, member: &str, under: &Under<'_, '_>, span: Span) {
    let holds = under.events.iter().any(|(source, _)| source.holds(member));
    if holds || member == "timestamp" {
        return;
    }
    let mut types = under.events.iter();
    let event_type = types.find_map(|(source, _)| source.fields.only_type());
    if let Some((message, hint)) = event_type.and_then(|ty| undeclared_field(v, ty, member)) {
        say(v, Severity::Warning, UNDECLARED_FIELD, message, hint, span);
    }
}

/// `object.member`, where two sources of the join read `object` and none is
/// named so.
fn could_be_either(
    v: &mut Validator,
    (object, member): (&str, &str),
    under: &Under<'_, '_>,
    span: Span,
) {
    // On the join itself, the check of its sources has said so.
    let mut said = v.diagnostics.iter();
    if said.any(|said| said.span == span && said.code == Some(JOIN_ON)) {
        return;
    }
    let names = either_of(under.either.iter().map(|side| side.source));
    let gives = under.either.iter().filter(|side| side.event.gives(member));
    let fields: Vec<String> = gives.map(|side| member_of(side.source, member)).collect();
    let hint = if fields.is_empty() {
        format!("read a field by the name of its source, {names}")
    } else {
        format!("write {}", either_of(fields.iter().map(String::as_str)))
    };
    let message = format!(
        "`{object}.{member}` has no value here: `{object}` could be {names}, and the match gives \
         the fields of each source under its own name"
    );
    say(v, Severity::Error, NOT_GIVEN, message, hint, span);
}

/// `object.member`, `read` in the program, on the match of a join, `event`:
/// `object` is no source of it, and no field it is known to hold. Where a
/// source is an event of the outside, that event may carry an object of that
/// name: then a name that is near a source's, that the program gives to
/// another event, or that no source is declared with is warned about.
fn no_source(
    v: &mut Validator,
    read: &str,
    (object, member): (&str, &str),
    event: &Shape<'_>,
    span: Span,
) {
    let names = event.names_of_sources();
    let gives = |name: &str| {
        let under = event.under(name);
        under.is_some_and(|under| under.events.iter().any(|(source, _)| source.gives(member)))
    };
    let near = suggest(object, &names);
    let computed = of_the_program(v, object);
    let is_near = near.is_some();
    let hint = computed.clone().or_else(|| {
        let near = near?;
        Some(if gives(&near) {
            format!("did you mean `{}`?", member_of(&near, member))
        } else {
            format!("did you mean the source `{near}`?")
        })
    });
    let hint = hint.unwrap_or_else(|| {
        let source = names.iter().find(|name| gives(name));
        let field = source.map(|source| member_of(source, member));
        format!(
            "a field is read by the name of its source, {}{}",
            either_of(event.sides().take(LISTED).map(|side| side.source)),
            field.map_or_else(String::new, |field| format!(": `{field}`"))
        )
    });
    if event.closed() {
        let message = format!(
            "`{read}` has no value here: `{object}` is no source of the join, and no field of one"
        );
        return say(v, Severity::Error, NOT_GIVEN, message, hint, span);
    }
    let of_the_program = v.symbols.events.contains_key(object)
        || v.symbols.streams.contains_key(object)
        || computed.is_some();
    if event.known && (is_near || of_the_program || event.listed()) {
        let message = format!(
            "`{read}` has no value here unless an event the join reads carries a field `{object}`"
        );
        say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
    }
}

/// The field `field` of the source `object`, in one name, `Order.id`: the
/// match of a join, `event`, holds it so. `read` is how the program writes
/// it. A time is no field: `time` says how to read it there.
fn check_in_one_name(
    v: &mut Validator,
    (object, field): (&str, &str),
    read: &str,
    event: &Shape<'_>,
    time: String,
    span: Span,
) {
    let name = format!("{object}.{field}");
    if event.is_given(&name) {
        return;
    }
    let Some(under) = event.under(object) else {
        return no_source(v, read, (object, field), event, span);
    };
    let Some(&(source, _)) = under.events.first() else {
        return could_be_either(v, (object, field), &under, span);
    };
    if event.carries(&name) {
        if !field.contains('.') {
            undeclared_of_a_source(v, field, &under, span);
        }
    } else if field == "timestamp" {
        let message = format!("`{read}` has no value here: the time of an event is no field of it");
        say(v, Severity::Error, NOT_GIVEN, message, time, span);
    } else if let Names::Given(given) = &source.names {
        let hint = how_to_read(&name, Some(object), field, source, given);
        refuse(v, read, given, hint, span);
    }
}

/// The fields that `{x}` names in the text of an `.alert()`: one the event
/// does not carry is left as written.
pub(super) fn check_text(v: &mut Validator, text: &str, at: At<'_, '_>, span: Span) {
    let Mode::Event(event) = at.mode else {
        return;
    };
    for name in named_in(text) {
        let read = format!("{{{name}}}");
        if event.is_joined() {
            if let Some(two) = name.split_once('.') {
                let time = give_the_time(two.0, event, "write `{at}`");
                check_in_one_name(v, two, &read, event, time, span);
                continue;
            }
            if let Some(under) = event.under(name).filter(|_| !event.holds(name)) {
                let (source, field) = a_field_of(name, &under);
                let hint = format!("write one of its fields, `{{{source}.{field}}}`");
                source_in_a_text(v, (name, &read), event, hint, span);
                continue;
            }
        }
        let Names::Given(given) = &event.names else {
            continue;
        };
        if event.carries(name) {
            continue;
        }
        let (object, member) = match name.rsplit_once('.') {
            Some((object, member)) => (Some(object), member),
            None => (None, name),
        };
        let hint = match object {
            _ if name == "timestamp" => own_time(given, "`{at}`"),
            // A match holds the field `x` of its step `a` as `a_x`.
            Some(object) if event.carries(&format!("{object}_{member}")) => {
                format!("write `{{{object}_{member}}}`")
            }
            Some(_) if event.carries(member) => format!("write `{{{member}}}`"),
            _ => match aliased(&event.matched) {
                Some(alias) => {
                    format!("a match holds a step's field under its alias: `{{{alias}_{member}}}`")
                }
                None => how_to_read(name, None, member, event, given),
            },
        };
        refuse(v, &read, given, hint, span);
    }
}

/// The name of a source of the join alone, `read` in a text or a topic:
/// `hint` says what to write there.
fn source_in_a_text(
    v: &mut Validator,
    (name, read): (&str, &str),
    event: &Shape<'_>,
    hint: String,
    span: Span,
) {
    let (severity, code, message) = if event.closed() {
        let why = "alone, it stands for an event, which is read by its fields";
        let message = format!("`{read}` has no value here: {why}");
        (Severity::Error, NOT_GIVEN, message)
    } else {
        let message =
            format!("`{read}` has no value here unless an event carries a field `{name}`");
        (Severity::Warning, MAY_BE_CARRIED, message)
    };
    say(v, severity, code, message, hint, span);
}

/// The names that the topic of a `.to()` reads, each a field of the event it
/// takes: one the event does not hold gives no topic. A topic holds no
/// expression, so a step's field is read as the match holds it, `a_x`.
pub(super) fn check_topic(
    v: &mut Validator,
    params: &[ConnectorParam],
    at: At<'_, '_>,
    span: Span,
) {
    let Mode::Event(event) = at.mode else {
        return;
    };
    let topic = params.iter().find(|param| param.name == args::TOPIC);
    // What is no topic is refused as such (E061), a constant that is no
    // literal among them.
    let Some(Ok(parts)) = topic.map(|topic| args::topic_parts(&topic.value)) else {
        return;
    };
    for part in &parts {
        let TopicPart::Name(name) = part else {
            continue;
        };
        if v.symbols.variables.get(&**name).is_some_and(|c| !c.mutable) {
            continue;
        }
        if let Some(under) = event.under(name).filter(|_| !event.holds(name)) {
            let (source, field) = a_field_of(name, &under);
            let given = own_name(source, &field, &|name| event.holds(name));
            let field = member_of(source, &field);
            let hint = format!(
                "a topic reads a field by its name alone: give it one before, \
                 `.select({given}: {field}, ...)`, and write `{given}`"
            );
            source_in_a_text(v, (name, name), event, hint, span);
            continue;
        }
        let Names::Given(given) = &event.names else {
            named_as_a_variable(v, name, name, event, span);
            continue;
        };
        if event.gives(name) {
            continue;
        }
        let hint = of_the_program(v, name).unwrap_or_else(|| match aliased(&event.matched) {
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

/// The names in braces in `text`, as an `.alert()` looks for them. Braces
/// around anything else are text.
fn named_in(text: &str) -> impl Iterator<Item = &str> {
    let is_a_name = |name: &&str| {
        name.split('.').all(|part| {
            let starts = |c: char| c.is_alphabetic() || c == '_';
            part.starts_with(starts) && part.chars().all(|c| c.is_alphanumeric() || c == '_')
        })
    };
    text.match_indices('{')
        .filter_map(move |(open, _)| Some(text[open + 1..].split_once('}')?.0))
        .filter(is_a_name)
}

/// How to read `name`, which the program declares and no stream reads: a
/// `let` or a `const` that holds a literal has taken the place of its name.
fn of_the_program(v: &Validator, name: &str) -> Option<String> {
    let declared = v.symbols.variables.get(name)?;
    Some(if declared.mutable {
        format!("a stream reads no `var`, whose value changes: declare it `let {name} = ...`")
    } else {
        format!(
            "a stream reads a `let` whose value is a literal, and `{name}` is computed: write the \
             expression in its place"
        )
    })
}

/// W055 on `read`, a field of `event`, which comes from outside, when `name`
/// is one the program declares and the event's type does not.
fn named_as_a_variable(v: &mut Validator, read: &str, name: &str, event: &Shape<'_>, span: Span) {
    if !event.known || event.holds(name) {
        return;
    }
    if let Some(hint) = of_the_program(v, name) {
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
    let two = read.rsplit_once('.');
    if !event.matched.is_empty() {
        return match object {
            Some(object) => through(object, field, event),
            None => of_a_step(read, &event.matched),
        };
    }
    // `A.n` of the event before the operator, which gives `n`; or of one of
    // the events of a match, where what the operator gives is that field.
    let of_it = two.filter(|_| object.is_none());
    if let Some(name) = of_it.and_then(|(of, member)| {
        let mut given = given.iter();
        given.find_map(|given| given.name_of(of, member))
    }) {
        return format!("write `{name}`");
    }
    let names: Vec<&str> = given.iter().flat_map(|g| g.names.iter().copied()).collect();
    match (suggest(field, &names), two) {
        (Some(near), _) => format!("did you mean `{near}`?"),
        // `b.x` of a match, which the operator gives as `x`; or as `b_x`,
        // where `x` is that of another event.
        (None, Some((of, member))) if member != field => {
            let taken = |name: &str| name == "timestamp" || names.contains(&name);
            if taken(member) {
                add(given, &own_name(of, member, &taken), read)
            } else {
                add(given, member, read)
            }
        }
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
    if !is_said(v, &message, span) {
        v.emit_with_hint(severity, span, code, message, hint);
    }
}

/// Whether `message` is among the last ones, of the expressions at `span`.
fn is_said(v: &Validator, message: &str, span: Span) -> bool {
    let of_the_span = v.diagnostics.iter().rev();
    let mut of_the_span = of_the_span.take_while(|last| last.span == span);
    of_the_span.any(|last| last.message == message)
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

/// How to read the field `field` of the match `object`: it holds those of
/// its steps under their aliases.
fn through(object: &str, field: &str, event: &Shape<'_>) -> String {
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

/// How to read a step's field, for `read`: a bare name, `B.x` with `B` the
/// type of a step's event, or `q.x` with no step `q`.
fn of_a_step(read: &str, steps: &[Taken<'_>]) -> String {
    let (of, field) = read.rsplit_once('.').unwrap_or(("", read));
    if let Some(near) = near_name_of_a_match(read) {
        return format!("did you mean `{near}`?");
    }
    // `Order.id`, of the match of a join that a step took as `m`.
    let of_a_join = |step: &Taken<'_>| {
        let under = step.event.under(of)?;
        let (source, _) = under.events.first()?;
        let alias = step.alias.filter(|_| source.gives(field))?;
        Some(if field == "timestamp" {
            give_the_time(of, &step.event, &format!("read `{alias}.at`"))
        } else {
            format!("write {}", in_one_name(alias, of, field))
        })
    };
    if let Some(hint) = steps.iter().rev().find_map(of_a_join) {
        return hint;
    }
    let aliases: Vec<&str> = steps.iter().filter_map(|step| step.alias).collect();
    let of_the_type = steps.iter().filter(|s| s.event_type == of);
    match of_the_type.chain(steps.iter().rev()).find_map(|s| s.alias) {
        Some(last) => format!(
            "a step's field is read through its alias, `{last}.{field}`; the steps are {}",
            listed(&aliases).join(", ")
        ),
        None => format!("end the step you mean with `as x` and read `x.{field}`"),
    }
}

/// How to give an event its time under a name, and read it: the time itself
/// is no field.
fn own_time(given: Origins<'_, '_>, read: &str) -> String {
    format!("{}, and write {read}", add(given, "at", "timestamp"))
}

/// The key of `.partition_by()`, which a window, an aggregate or a pattern
/// reads on each event it gets.
pub(super) fn check_key(v: &mut Validator, key: &Key<'_>, span: Span) {
    let field = key.field;
    if let Some(of) = key.of {
        return key_of_two_names(v, (of, field), &key.event, span);
    }
    if let Some(two) = field.split_once('.').filter(|_| key.event.is_joined()) {
        let time = give_the_time(two.0, &key.event, "write `.partition_by(at)`");
        return check_in_one_name(v, two, field, &key.event, time, span);
    }
    let Names::Given(given) = &key.event.names else {
        return;
    };
    if key.event.carries(field) {
        return;
    }
    let of_matches = given.iter().find_map(|given| match given.by {
        By::MatchOf(stream) => Some(stream),
        _ => None,
    });
    let time = field == "timestamp";
    let hint = match of_matches {
        // The key is one name, and a match holds `a.k`.
        Some(stream) => {
            let name = if time { "at" } else { field };
            let mut steps = key.event.matched.iter();
            let alias = steps.find_map(|step| step.alias).unwrap_or("a");
            format!("end `{stream}` with an `.emit()` that gives it: `{name}: {alias}.{field}`")
        }
        None if time => own_time(given, "`.partition_by(at)`"),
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

/// The key `of.field` over the match of a join, `event`: a key is one name,
/// and `field` alone may be that of another source.
fn key_of_two_names(v: &mut Validator, (of, field): (&str, &str), event: &Shape<'_>, span: Span) {
    let said = v.diagnostics.len();
    let source = match event.under(of) {
        Some(under) => {
            let reads = Reads::Event(Rc::new(event.clone()));
            check_field_of_a_source(v, (of, field), &under, event, At::of(&reads), span);
            a_field_of(of, &under).0.to_string()
        }
        None if event.closed() => {
            return no_source(v, &member_of(of, field), (of, field), event, span);
        }
        None => suggest(of, &event.names_of_sources()).unwrap_or_else(|| of.to_string()),
    };
    let refused = |d: &super::Diagnostic| d.severity == Severity::Error;
    if v.diagnostics[said..].iter().any(refused) {
        return;
    }
    let name = match field {
        "timestamp" => "at".to_string(),
        field => render(&Expr::Ident(field.to_string())),
    };
    let place = event.stream();
    let place = place.map_or_else(String::new, |stream| format!(" in `{stream}`"));
    v.emit_with_hint(
        Severity::Error,
        span,
        NO_NAME,
        format!(
            "`.partition_by()` takes the name of one field, and `{}` names a source and its field",
            member_of(of, field)
        ),
        format!(
            "give it a name first{place}, `.select({name}: {}, ...)`, then `.partition_by({name})`",
            member_of(&source, field)
        ),
    );
}
