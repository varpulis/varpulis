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
//! A name alone that is no field of the event at hand is the event it stands
//! for, `is_valid(o)`: the one that a step took, that of a source of a join,
//! the one that a stream reads ([`the_event_alone`] says which it is, and
//! [`super::alone`] tells the engine). An event of the outside may carry a
//! field of that name: where one may be meant, as in `order == order.id`, the
//! name is that field. The alias of a closure stands for several events, and
//! alone it is refused (E055), as is one that has taken no event by then. The
//! body of a function, which several events are read by, reads the fields of
//! each: there a name alone is no event, and one that would be is warned about
//! (W055, [`named_where_called`]).
//!
//! The match of a join gives the fields of each source under the source's
//! name, `Payment.id`, and under their own those of the first source that
//! carries them. A name of no source, `Paymnt.id`, has no value there. Where a
//! source is an event of the outside, that event may carry an object `Paymnt`:
//! such a name loads, and is warned about (W055) where it looks like a mistake.
//!
//! [`super::shapes`] follows the names through the operators. Where it cannot
//! tell (an event of the outside, what a `.process()` gives), nothing is
//! refused. A type that a function of the program emits, and that nothing
//! declares, may also come from outside: a name no function gives it is warned
//! about (W055). So is a `var` that a stream or a function reads, and a field
//! that the program's own `.emit as T(...)` leaves out of the type it names. A
//! constant whose value is computed is refused at its declaration
//! ([`super::constants::is_read`]). The body of a function reads the fields of
//! each match of a join it is called for ([`super::called`]).
//!
//! A result may have the name of a constant, and a reader may take the name for
//! either: [`super::clashes`] refuses it. `None` and `True` are names of fields,
//! where `null` and `true` are meant (E055).

use std::collections::BTreeSet;
use std::rc::Rc;

use super::alone::Read;
use super::args::{self, render, TopicPart};
use super::called::{Called, CalledFor};
use super::calls::{values_given, At, Bind, Mode, Use};
use super::checks::{bare_in_an_aggregate, of_a_constant, one_name, undeclared_field};
use super::join::{free_name, JOIN_ON};
use super::kinds::{self, Kinds};
use super::names::UNBOUND_ALIAS;
use super::shapes::{
    is_a_number, is_no_string, By, Given, Key, Names, Reads, Shape, StepReads, Taken, Under,
    OF_A_MATCH,
};
use super::suggest::suggest;
use super::{builtins, constants, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Arg, BinOp, ConnectorParam, Expr};
use crate::constant;
use crate::event::{every_event_has, TIME_KEY};
use crate::event_time::is_reserved;
use crate::span::Span;

/// A name that no event read here holds.
const NOT_GIVEN: &str = "E055";
/// The same, where the event may also come from outside: a warning.
pub(super) const MAY_BE_CARRIED: &str = "W055";
/// A field that the type of the event is not declared with.
const UNDECLARED_FIELD: &str = "W034";
/// A key of `.partition_by()` that is not one name.
const NO_NAME: &str = "E092";
/// A topic that is the topic of no event.
const NOT_A_TOPIC: &str = "E061";

/// Why the name of an event has no value.
const ALONE: &str = "it stands for an event";
/// Why the alias of a closure has none.
const SEVERAL: &str = "alone, it stands for all the events it took";
/// Why that of a step has none in the condition of the step.
const NOT_BOUND: &str = "it is the step's own alias, not bound while its event is judged";

/// The most names a message lists.
const LISTED: usize = 8;

/// The names that `given` says an event holds, by what gave them.
type Origins<'g, 'p> = &'g [Rc<Given<'p>>];

/// The name `e` reads, `x` or `x.y`, where `at` says it is read. False when
/// `e` is another expression, whose parts are the walk's to visit.
pub(super) fn check(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) -> bool {
    if let Some(calls) = at.calls {
        let said = v.diagnostics.len();
        let whole = check(v, e, at.where_called(None), span);
        if v.diagnostics.len() == said {
            // The walk does not come to the `m.Order` of `m.Order["x"]`.
            let (named, at) = match e {
                Expr::Index { expr, .. } if whole => (&**expr, at.within(v, e, false)),
                e => (e, at),
            };
            named_where_called(v, named, at, calls, span);
        }
        return whole;
    }
    if let Some(called) = at.called {
        return check_on_each(v, e, at, called, span);
    }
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
    check_read(v, e, at, span)
}

/// The name before the first dot of `e`, `B` in `B.x` and in `B.o.x`.
fn before_the_dots(e: &Expr) -> Option<&String> {
    let (Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }) = e else {
        return None;
    };
    match &**expr {
        Expr::Ident(name) => Some(name),
        expr => before_the_dots(expr),
    }
}

/// [`check`] of `e`, on what the event read there holds.
fn check_read(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) -> bool {
    let path = match e {
        Expr::Index { expr, .. } => expr,
        e => e,
    };
    if let (Some(name), Mode::Step(reads)) = (before_the_dots(path), at.mode) {
        if !at.binds(name) {
            if let Some(hint) = of_several(reads, name, path) {
                let place = reads.place();
                let message =
                    format!("{place} reads `{name}.`: more than one event has this name here");
                say(v, Severity::Error, UNBOUND_ALIAS, message, hint, span);
                return true;
            }
            // The event judged, by a name that the engine does not find it by.
            if reads.judges_through(name) {
                v.alone.keep(name, Read::AtHandBy);
            }
        }
    }
    if let Some(alone) = event_alone(v, e, at) {
        alone.keep(v);
        return true;
    }
    // `m.b`, whose events `count(m.b)`, `m.b[0]` and `m.b.LEN` read.
    if let Some((name, ..)) = step_by_two_names(v, e, at) {
        let is_counted = matches!(
            at.held,
            Some((Expr::Member { member, .. } | Expr::OptionalMember { member, .. }, _))
                if member == "LEN"
        );
        if is_counted || matches!(around(v, at, name), Around::Looked) {
            v.alone.keep(name, Read::Taken);
            return true;
        }
    }
    // `m.o.x`, a field of the event `m.o`, and `o["x"]`.
    if let Some((of, member, alone)) = field_of_one(v, e, at) {
        alone.keep(v);
        // `m["o"]`, where `m.o` is the event of the step `o`.
        if let (Expr::Index { .. }, Expr::Ident(of), Some(_)) = (e, of, alone.event.step(member)) {
            let (read, write) = (quoted(&render(e)), quoted(&member_of(of, member)));
            let message = format!("{read} has no value here: a step is no field of the match");
            say(
                v,
                Severity::Error,
                NOT_GIVEN,
                message,
                format!("write {write}"),
                span,
            );
            return true;
        }
        check_field_of(v, &render(of), member, alone.event, at, span);
        if alone.event.gives(member) {
            undeclared_of(v, member, alone.event.each(), span);
        }
        return true;
    }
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
    let is_a_step = |e: &Expr| match e {
        Expr::Ident(_) => true,
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            the_source(expr).is_some_and(|event| event.has_a_step(member))
        }
        _ => false,
    };
    let (of, member) = match e {
        Expr::Ident(name) => {
            let around = around(v, at, name);
            check_name(v, name, around, at, span);
            return true;
        }
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            (expr.as_ref(), member.as_str())
        }
        // `b[0]["x"]` is `b[0].x`. A step, `b` or `m.b`, has no key.
        Expr::Index { expr, index } => match index.literal() {
            Expr::Str(key) if !is_a_step(expr) => (expr.as_ref(), &**key),
            _ => return false,
        },
        _ => return false,
    };
    match of {
        Expr::Ident(object) => match the_source(of) {
            Some(event) => check_own_field(v, object, member, event, at, span),
            None => check_member(v, object, member, at, span),
        },
        Expr::Member {
            expr,
            member: object,
        }
        | Expr::OptionalMember {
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

/// [`check`] of `e`, in the body of a function, on each of the events it is
/// `called` for: a name that one of them gives has a value there. What is said
/// of the others is the least of it, a warning where one warns.
fn check_on_each(
    v: &mut Validator,
    e: &Expr,
    at: At<'_, '_>,
    called: CalledFor<'_, '_>,
    span: Span,
) -> bool {
    let again = at.names(called.again.iter().copied());
    let at = at.binding(&again);
    let before = std::mem::take(&mut v.diagnostics);
    let mut said = Vec::new();
    let mut whole = false;
    for (event, call) in called.events {
        whole = check_read(v, e, at.on(event), span);
        let mut found = std::mem::take(&mut v.diagnostics);
        if found.is_empty() {
            said.clear();
            break;
        }
        let refused = |found: &[Diagnostic]| {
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
        return under.events.first().map(|found| found.event);
    }
    event.is_named(name).then_some(event)
}

/// `m.Order.id`, for `of` the `m.Order` before the last dot, where `m` is the
/// match of a join: it gives the field under one name, `Order.id`, and
/// nothing under `Order`. So does the match of a sequence whose step took
/// such a match, `S.a_Order.id`. False when `of` is something else.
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
    let whole = render(whole);
    let read = OnAMatch {
        read: &dotted(&render(of), member),
        event,
        way: Way::Of(&whole),
        at,
        span,
    };
    if !event.is_of_a_join() {
        let field = format!("{object}.{member}");
        // An entry of an object that the event may hold is read so.
        if !event.gives_an_object(object) && event.is_of_a_step(&field) {
            let why = format!("the match gives it under one name, `{field}`");
            let hint = format!("write {}", quoted(&dotted(&whole, &field)));
            read.refuse(v, &why, hint);
            return true;
        }
        return false;
    }
    let Some(under) = event.under(object) else {
        // `m.meta.k`, the entry of a map, and m.`Order.meta`.k. An event that
        // is no match may hold any.
        let may_be_held = object.contains('.') || event.is_held(object);
        let looked_at = event.is_joined() && !may_be_held;
        return looked_at && read.no_source(v, (object, member), object);
    };
    let Some(source) = under.events.first().map(|found| found.event) else {
        read.could_be_either(v, (object, member), &under, &[object]);
        return true;
    };
    // Another event read here may hold an object of that name.
    let Some(severity) = read.severity(&[object], &under, true) else {
        return false;
    };
    let refused = severity == Severity::Error;
    if !under.gives(member) {
        if refused {
            check_field_of(v, &render(of), member, source, at, span);
        }
        return refused;
    }
    // The match of a sequence has the time of a step as a field, `b_timestamp`.
    let of_a_step = under.gives_as_a_step(member);
    let no_field = every_event_has(member) && !of_a_step;
    let hint = if is_read_here(object, event, at) {
        format!("write `{}`", member_of(object, member))
    } else if no_field {
        let read = |name: &str| format!("read `{whole}.{name}`");
        name_it((object, member), event, &read)
    } else {
        let field = read.way.write(object, member, of_a_step);
        format!("write {}", quoted(&field))
    };
    let why = |of: &str| {
        let field = match of_a_step {
            _ if no_field => return no_field_of_an_event(member),
            true => format!("{object}_{member}"),
            false => member_of(object, member),
        };
        format!("the match gives {of} under one name, `{field}`")
    };
    if refused {
        read.refuse(v, &why("it"), hint);
    } else {
        let why = why(&format!("that of `{object}`"));
        read.reads_a_field(v, object, &format!(": {why}"), &hint);
    }
    true
}

/// Whether what the match `event` gives fields under `name` has that name
/// too where `at` says.
fn is_read_here(name: &str, event: &Shape<'_>, at: At<'_, '_>) -> bool {
    let Mode::Event(read) = at.mode else {
        return false;
    };
    let source = |event: &Shape<'_>| {
        let under = event.under(name)?;
        let source = under.events.first()?.event;
        Some(std::ptr::from_ref(source).cast::<()>())
    };
    let source_here = source(read);
    source_here.is_some() && source_here == source(event)
}

/// `whole.name`, where `whole` is written already: m.`Order.id`.
fn dotted(whole: &str, name: &str) -> String {
    format!("{whole}.{}", written(name))
}

/// `name` as a program writes it: between backquotes where it is no plain name.
fn written(name: &str) -> String {
    render(&Expr::Ident(name.to_string()))
}

/// How to give the time of a source of the join whose match `event` is, or
/// its type, `Order.timestamp`, a name of its own, which the match does not;
/// `read` says how that name is read.
fn name_it(
    (source, member): (&str, &str),
    event: &Shape<'_>,
    read: &dyn Fn(&str) -> String,
) -> String {
    let (what, name) = what_every_event_has(member);
    let place = match event.stream() {
        Some(stream) => format!("in `{stream}`"),
        None => "before".to_string(),
    };
    let of_it = member_of(source, member);
    format!(
        "name the {what} {place}, `.select({name}: {of_it}, ...)`, and {}",
        read(name)
    )
}

/// Why a source's `timestamp`, or its `event_type`, is none of the fields that
/// the match has in one name.
fn no_field_of_an_event(name: &str) -> String {
    let (what, _) = what_every_event_has(name);
    format!("the {what} of an event is no field of it")
}

/// What `timestamp` or `event_type` reads of an event, and a name for it.
fn what_every_event_has(name: &str) -> (&'static str, &'static str) {
    if name == TIME_KEY {
        ("time", "at")
    } else {
        ("type", "kind")
    }
}

/// E018 on the key `name`, that of a constant too: no constant is read there.
fn a_constant_too(v: &mut Validator, name: &str, at: At<'_, '_>, span: Span) -> bool {
    let constant = v.constants.get(name).map(|constant| constant.span);
    let is_a_key = matches!(at.mode, Mode::AtLoad) && at.leaves_a_constant(name);
    let Some(constant) = constant.filter(|_| is_a_key) else {
        return false;
    };
    let message =
        format!("`{name}` says two things here: a constant, and the field to partition by");
    let hint = "rename one of them: a key is the name of a field, and no constant is read there";
    one_name(v, message, hint.to_string(), span, constant);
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
    /// It is tested: `x is null`, `is_null(x)`, `x ?? y`.
    Tested,
    /// It is read by a key: `x["k"]`, `get(x, "k")`.
    Key(&'e str),
    /// It is read as a list: `x[0]`, `x[0:2]`.
    List,
    /// It is computed with, or compared.
    Operand,
    /// A function of the engine that reads a map is given it, or is called on
    /// it; or it is a branch of what a function is given, or what a lambda gives.
    Called,
    /// The same of one that reads none, `upper(x)`.
    OfNoMap,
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
    /// It is in the text of an alert, or a topic, which write fields.
    Text,
    /// The checks of calls have looked at it.
    Looked,
}

/// What stands around the bare name `name`, read where `at` says.
fn around<'e>(v: &Validator, at: At<'e, '_>, name: &str) -> Around<'e> {
    let by_itself = || match at.used {
        Use::Read => Around::Operand,
        Use::Given(Some(given)) if given == name => Around::Field,
        Use::Given(_) => Around::Value,
        Use::Taken => Around::Called,
        Use::Field | Use::Text => Around::Text,
    };
    // A step of the match that is read, or of one that it joins: by its name,
    // or by the alias of the source and its name, `m.b`.
    let is_a_step = |e: &Expr| {
        let event = match at.mode {
            Mode::Step(reads) => &*reads.event,
            Mode::Event(event) => event,
            Mode::Item(_) | Mode::AtLoad => return false,
        };
        let is_named = match e {
            Expr::Ident(read) => read == name,
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                let of = |alias| matches!(&**expr, Expr::Ident(of) if of == alias);
                member == name && event.alias.is_some_and(of)
            }
            _ => false,
        };
        let of_another = || step_by_two_names(v, e, at).is_some_and(|(read, ..)| read == name);
        is_named && (event.has_a_step(name) || at.is_a_step_where_called(name)) || of_another()
    };
    // `last(m.o)` over the matches `m` is the event `m.o` of the last one.
    let is_one_of_a_match = |e: &Expr| {
        let step = at.event().and_then(|event| event.step(name));
        matches!(e, Expr::Member { .. }) && step.is_some_and(|step| !step.closure)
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
            (Expr::Ident(function), [Arg::Positional(of)])
                if matches!(function.as_str(), "count" | "first" | "last" | "collect")
                    && is_a_step(of)
                    && !(at.of_the_window() && is_one_of_a_match(of)) =>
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
            ) => {
                let last = match args {
                    [.., Arg::Positional(last)] => last.literal(),
                    _ => &Expr::Null,
                };
                match (function.as_str(), last) {
                    ("get", Expr::Str(key)) => Around::Key(key),
                    ("is_null", _) => Around::Tested,
                    (function, _) => {
                        let of_any = at.of_the_window() && builtins::is_of_any_value(function);
                        let takes_it = |given| of_any || builtins::takes_a_map(function, given);
                        let mut given = values_given(func, args).enumerate();
                        if given.any(|(given, e)| reads(e, name) && takes_it(given)) {
                            Around::Called
                        } else {
                            Around::OfNoMap
                        }
                    }
                }
            }
            _ => Around::Operand,
        },
        Expr::Index { expr, index } => match index.literal() {
            Expr::Str(key) => Around::Key(key),
            Expr::Ident(index) if index == name => Around::Operand,
            _ if is_a_step(expr) => Around::Looked,
            index if !kinds::of(v, index, at).meets(Kinds::STRING) => Around::List,
            _ => Around::Operand,
        },
        Expr::Slice { .. } => Around::List,
        Expr::Coalesce { .. } => Around::Tested,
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

/// Whether `e` is the name `name`, or `m.name`.
fn reads(e: &Expr, name: &str) -> bool {
    match e {
        Expr::Ident(read) => read == name,
        Expr::Member { member, .. } | Expr::OptionalMember { member, .. } => member == name,
        _ => false,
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
    /// The step has taken an event under the name by then.
    taken: bool,
    /// The name is that of a source of the join whose match the event is.
    source: Option<Under<'a, 'p>>,
    /// The name is that of a type, and nothing says what the event read holds:
    /// it is a field of it.
    undeclared: bool,
}

impl<'a, 'p> Stood<'a, 'p> {
    /// What `name` stands for on the match `event`: a step of it, or a source
    /// of the join.
    fn in_the_match(event: &'a Shape<'p>, name: &str) -> Option<Self> {
        if has(event, name) {
            return None;
        }
        let step = event.step(name);
        let source = event.under(name).filter(|_| step.is_none());
        (step.is_some() || source.is_some()).then(|| Self {
            event: step.map_or(event, |step| &step.event),
            step,
            judged: false,
            taken: step.is_some_and(|step| !step.negated),
            source,
            undeclared: false,
        })
    }

    /// Whether `name` is not the type of the event that another step took, which
    /// is read by the alias of that step.
    fn is_of(&self, name: &str) -> bool {
        self.judged || self.step.is_none_or(|step| step.alias == Some(name))
    }

    /// The one event that the name is, where it is one.
    fn one(&self) -> &'a Shape<'p> {
        let source = self.source.as_ref();
        let source = source.and_then(|under| under.events.first());
        source.map_or(self.event, |found| found.event)
    }

    /// How to read a field of the event `name` stands for.
    fn field(&self, name: &str) -> String {
        if let Some(under) = &self.source {
            let (source, field) = under.a_field_of(name);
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

/// Whether `event` is known to have the field `name`, its time or its type.
fn has(event: &Shape<'_>, name: &str) -> bool {
    every_event_has(name) || event.holds(name)
}

/// The event that `name`, alone, stands for where `at` says: `name` is an
/// alias, or, where something lists the fields of the event read, the name
/// of an event's type, of a stream or of a branch. It stands for none once an
/// operator has given other fields ([`the_event_before`]).
fn stands_for<'a, 'p>(at: At<'a, 'p>, name: &str) -> Option<Stood<'a, 'p>> {
    would_stand_for(at, name).filter(|stood| !stood.undeclared)
}

/// The same, with the name of a type also where nothing says what the event read
/// holds: a declaration makes it the event.
fn would_stand_for<'a, 'p>(at: At<'a, 'p>, name: &str) -> Option<Stood<'a, 'p>> {
    let (event, steps, judged) = match at.mode {
        Mode::Step(reads) if reads.key == Some(name) => return None,
        Mode::Step(reads) => (&*reads.event, &reads.steps, Some(&reads.steps[reads.at])),
        Mode::Event(event) => (event, &event.matched, None),
        Mode::Item(_) | Mode::AtLoad => return None,
    };
    if at.binds(name) || has(event, name) || event.is_of_an_operator() {
        return None;
    }
    let whole = |event, undeclared| Stood {
        event,
        step: None,
        judged: judged.is_some(),
        taken: true,
        source: None,
        undeclared,
    };
    // The alias of the source is the event read, also where that is a match and
    // one of its steps has the name: `a.x` is its field, and `a.a.x` the step's.
    if judged.is_none() && event.alias == Some(name) {
        return Some(whole(event, false));
    }
    let undeclared = !event.listed();
    let by_a_type = !(undeclared && event.closed());
    // In the condition of a step, one of the pattern, or of the match that
    // the step judged takes.
    let bound = match at.mode {
        Mode::Step(reads) => reads.alias(name).map(|(_, step)| step),
        Mode::Event(_) | Mode::Item(_) | Mode::AtLoad => None,
    };
    let aliased = bound.or_else(|| steps.iter().rfind(|step| step.alias == Some(name)));
    let aliased = aliased.or_else(|| event.step(name));
    let source = || event.under(name).filter(|_| aliased.is_none());
    if let Some(under) = source() {
        return Some(Stood {
            event,
            step: None,
            judged: false,
            taken: false,
            source: Some(under),
            undeclared: false,
        });
    }
    let is_the_event = matches!(at.mode, Mode::Step(reads) if reads.judges(name, false));
    let by_type = || {
        let of_the_type = |step: &&Taken<'_>| by_a_type && step.event_type == name;
        let judged = judged.filter(|_| by_a_type && is_the_event);
        judged.or_else(|| steps.iter().find(of_the_type))
    };
    if let Some(step) = aliased.or_else(by_type) {
        let is_judged = judged.is_some_and(|judged| std::ptr::eq(judged, step));
        return Some(Stood {
            undeclared: undeclared && aliased.is_none(),
            event: &step.event,
            step: Some(step),
            judged: is_judged,
            // The alias of a step is bound once it has taken its event, which its
            // condition judges. Alone, a name that is the type of the step too is
            // that event, also where it is the alias of a closure.
            taken: if is_judged {
                is_the_event || step.event_type == name
            } else {
                !step.negated
                    && !matches!(at.mode, Mode::Step(reads) if reads.refused_elsewhere(name, true))
            },
            source: None,
        });
    }
    // The match that the stream makes has the stream's name before a field.
    let is_made_here = event.is_made_by(name) && event.closed() && !event.gives(name);
    if event.is_itself(name, false) || is_made_here {
        return Some(whole(event, false));
    }
    let is_its_type = undeclared && event.is_of_type(name) && !event.is_made_by(name);
    let named = if is_its_type {
        Some(event)
    } else {
        event.branch(name)
    };
    let named = named.filter(|_| by_a_type);
    named.map(|event| whole(event, undeclared))
}

/// How the engine reads `name`, which stands for `stood` and is no field that
/// `event` is known to have, where it is the event it stands for. None where it
/// is a field, and where it is no one event. An event that nothing declares may
/// have a field of any name: compared, computed with, tested for null, read by a
/// key or given under its own name, the name is that field.
fn the_event_alone(
    name: &str,
    around: Around<'_>,
    event: &Shape<'_>,
    stood: &Stood<'_, '_>,
) -> Option<Read> {
    let asked = match around {
        Around::Looked | Around::Window(_) | Around::Trend => return None,
        Around::Text | Around::List | Around::OfNoMap => return None,
        around => is_asked_for(around),
    };
    let is_listed = event.listed() && may_be_either(around);
    if let Some(under) = &stood.source {
        // The match of a join has no field under the name of its source, and an
        // event that a `merge()` gives beside it may have one.
        let is_read = asked || is_listed || matches!(around, Around::Tested | Around::Key(_));
        let is_known = event.closed() || (is_read && !event.may_hold(&[name]));
        return (is_known && under.is_one() && !event.is_held(name)).then_some(Read::Named);
    }
    if !(asked || is_listed || event.closed()) {
        return None;
    }
    let by_its_alias = |step: &Taken<'_>| !step.closure && step.alias == Some(name);
    match stood.step {
        _ if stood.judged => stood.taken.then_some(Read::AtHand),
        Some(step) => (stood.taken && by_its_alias(step)).then_some(Read::Taken),
        None => Some(Read::Named),
    }
}

/// Whether a name that has `around` it is that of an event where the type of
/// the event read there is declared without it, and a field of it where nothing
/// says what the event holds.
const fn may_be_either(around: Around<'_>) -> bool {
    matches!(
        around,
        Around::Tested | Around::Key(_) | Around::Called | Around::Field
    )
}

/// Whether a name that has `around` it is to be an event, or another value that
/// is no field's: a function of the program is given it, it is compared with
/// another alias, or is a value under another name.
const fn is_asked_for(around: Around<'_>) -> bool {
    matches!(
        around,
        Around::Function(_) | Around::Alias(..) | Around::Value
    )
}

/// An event that is read by its name alone.
pub(super) struct EventAlone<'e, 'a, 'p> {
    /// The name, in the program.
    name: &'e String,
    read: Read,
    event: &'a Shape<'p>,
    /// It is the event that the condition of a step judges.
    judged: bool,
}

impl<'e, 'a, 'p> EventAlone<'e, 'a, 'p> {
    /// The event that `name` stands for on `event`, where it is one alone.
    fn new(
        name: &'e String,
        around: Around<'_>,
        event: &Shape<'_>,
        stood: &Stood<'a, 'p>,
    ) -> Option<Self> {
        Some(Self {
            name,
            read: the_event_alone(name, around, event, stood)?,
            event: stood.one(),
            judged: stood.judged,
        })
    }

    /// Keep that it is one.
    fn keep(&self, v: &mut Validator) {
        v.alone.keep(self.name, self.read);
    }

    /// One of its fields, for a hint: `o.x` for the event that `e` is.
    pub(super) fn a_field(&self, e: &Expr) -> Expr {
        let field = self.event.a_field();
        if self.judged {
            return Expr::Ident(field);
        }
        Expr::Member {
            expr: Box::new(e.clone()),
            member: field,
        }
    }
}

/// Whether what is read where `at` says is before a dot: `m.o` in `m.o.x`.
const fn is_before_a_dot(at: At<'_, '_>) -> bool {
    matches!(
        at.held,
        Some((Expr::Member { .. } | Expr::OptionalMember { .. }, _))
    )
}

/// Whether it is an entry of what is read there that is asked for: `B.v`,
/// `B["v"]`.
const fn is_read_into(around: Around<'_>, at: At<'_, '_>) -> bool {
    is_before_a_dot(at) || matches!(around, Around::Key(_))
}

/// The event that `e` is, where it is one, read by its name alone: `o`, or
/// `m.o`, by what names the match that has it. Before a dot, `m.o.x`, it is read
/// with what comes after ([`field_of_one`]). In the body of a function it is
/// none ([`named_where_called`]).
pub(super) fn event_alone<'e, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<EventAlone<'e, 'a, 'p>> {
    if is_before_a_dot(at) || at.is_in_a_body() {
        return None;
    }
    let (name, event, stood) = match e {
        Expr::Ident(name) => {
            let (event, stood) = (at.event()?, stands_for(at, name)?);
            // An alias comes before a constant of its name. Any other name that a
            // constant has too says two things.
            let is_an_alias = stood.step.is_some() || event.alias == Some(name);
            if !is_an_alias && v.constants.contains_key(name) {
                return None;
            }
            (name, event, stood)
        }
        e => of_a_match(v, e, at)?,
    };
    EventAlone::new(name, around(v, at, name), event, &stood)
}

/// `m.o`, by the name before the dot: the match that the name stands for, and
/// what `o` is there. A name that the program binds holds no match, but a
/// value, and one that two of the joined matches have is no one match.
fn of_a_match<'e, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<(&'e String, &'a Shape<'p>, Stood<'a, 'p>)> {
    let (Expr::Member { expr, member } | Expr::OptionalMember { expr, member }) = e else {
        return None;
    };
    let Expr::Ident(of) = &**expr else {
        return None;
    };
    let event = the_event(v, expr, at).filter(|_| !at.binds(of))?;
    let under = at.event().and_then(|at_hand| at_hand.under(of));
    let is_of_two = under.is_some_and(|under| {
        let first = under.events.first();
        !under.is_one() && first.is_some_and(|found| std::ptr::eq(found.event, event))
    });
    if is_of_two {
        return None;
    }
    Some((member, event, Stood::in_the_match(event, member)?))
}

/// The step `b` that `e` names as `m.b`, by what names the match that has it: a
/// step that took it, a source of the join, the stream. The name, the match and
/// the step. By the alias of the source, `m.b` is the `b` of the event at hand,
/// and in the body of a function a field ([`named_where_called`]).
pub(super) fn step_by_two_names<'e, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<(&'e String, &'a Shape<'p>, &'a Taken<'p>)> {
    if at.is_in_a_body() {
        return None;
    }
    let (name, of, stood) = of_a_match(v, e, at)?;
    let is_by_the_source = matches!(
        e,
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }
            if matches!(&**expr, Expr::Ident(m)
                if at.event().is_some_and(|event| event.alias == Some(m)))
    );
    let step = stood.step.filter(|_| stood.taken && !is_by_the_source)?;
    Some((name, of, step))
}

/// The field `x` that `e` is of an event read by its name alone, `m.o.x` or
/// `o["x"]`: that event, as it is written, and the name of the field.
fn field_of_one<'e: 'a, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<(&'e Expr, &'e str, EventAlone<'e, 'a, 'p>)> {
    let Expr::Index { expr, index } = e else {
        return member_of_one(v, e, at);
    };
    let key = match index.literal() {
        Expr::Str(key) if !is_reserved(key) => &**key,
        _ => return None,
    };
    let alone = event_alone(v, expr, at.within(v, e, false))?;
    Some((expr, key, alone))
}

/// The same for `m.o.x` alone. By the alias `m` of the source, `m.o.x` is
/// `o.x`, and how many events a step took is no field of one.
fn member_of_one<'e, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<(&'e Expr, &'e str, EventAlone<'e, 'a, 'p>)> {
    let (Expr::Member { expr: of, member } | Expr::OptionalMember { expr: of, member }) = e else {
        return None;
    };
    let (name, event, stood) = of_a_match(v, of, at)?;
    let the_source = at.event().and_then(|at_hand| at_hand.alias);
    let is_by_the_source = matches!(
        &**of,
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }
            if matches!(&**expr, Expr::Ident(of) if the_source == Some(of))
    );
    let is_a_field = member == "LEN" || matches!(at.used, Use::Text) || at.is_in_a_body();
    if is_by_the_source || is_a_field {
        return None;
    }
    // Of a closure, it is the last event that it took.
    let read = match stood.step {
        Some(step) if stood.taken && step.closure => Read::Taken,
        _ => the_event_alone(name, Around::Value, event, &stood)?,
    };
    let event = stood.one();
    let alone = EventAlone {
        name,
        read,
        event,
        judged: false,
    };
    Some((of, member, alone))
}

/// The event `m.o` that `e`, `m.o.x`, reads a field of, and that field.
pub(super) fn field_by_two_names<'e, 'a, 'p>(
    v: &Validator,
    e: &'e Expr,
    at: At<'a, 'p>,
) -> Option<(&'a Shape<'p>, &'e str)> {
    member_of_one(v, e, at).map(|(_, field, of)| (of.event, field))
}

/// Whether `e` is a number of the one event of a source `o` of a join, `o.x` or, `m`
/// a match of that join, `m.o.x`: its time, or a field declared with a type whose
/// values are numbers.
pub(super) fn a_number_of_a_source(v: &Validator, e: &Expr, at: At<'_, '_>) -> bool {
    let (Expr::Member { expr: of, member } | Expr::OptionalMember { expr: of, member }) = e else {
        return false;
    };
    let stood = match &**of {
        Expr::Ident(name) => stands_for(at, name),
        of => of_a_match(v, of, at).map(|(_, _, stood)| stood),
    };
    stood.is_some_and(|stood| {
        let declared = || stood.one().fields.declared_as(member, is_a_number);
        stood.source.is_some() && (member == TIME_KEY || declared().is_some())
    })
}

/// W055 on the name `e` alone, in the body of a function with these `calls`,
/// where it is that of an event for one of them, and no field that is known
/// there. The body reads the fields of the event that it is called for: another
/// event is given to it.
fn named_where_called(v: &mut Validator, e: &Expr, at: At<'_, '_>, calls: &Called<'_>, span: Span) {
    let mut each = calls.each(at);
    let named = each.find_map(|(at, call)| {
        // `B.x`, where a step that reads the stream `B` at its source calls the
        // function: its event has another type, and `B` is no name of it.
        let through = match (e, at.mode) {
            (Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }, Mode::Step(reads))
                if matches!(&**expr, Expr::Ident(name) if reads.judges_through(name)) =>
            {
                Some(expr)
            }
            _ => None,
        };
        let (e, at) = through.map_or((e, at), |of| (&**of, at.within(v, e, false)));
        Some((e, named_there(v, e, at)?, call))
    });
    let Some((e, there, call)) = named else {
        return;
    };
    let read = quoted(&render(e));
    let message = format!(
        "{read} is a field here, and not the event {read}: the body of a function reads the \
         fields of the event it is called for"
    );
    if is_said(v, &message, span) {
        return;
    }
    let function = calls.function;
    let mut functions = v.symbols.functions.get(function).into_iter();
    let others = functions.any(|function| function.param_count > 0);
    let before = if others { "..., " } else { "" };
    let give = |event| quoted(&format!("{function}({before}{event})"));
    let give: Vec<String> = there.give.iter().map(give).collect();
    let mut hint = if give.is_empty() {
        of_a_not(&render(e))
    } else {
        let named = if there.has_no_alias {
            "end the step with `as x`, and "
        } else {
            ""
        };
        let give = give.join(" or ");
        format!("{named}give the function the event as a parameter: {give}")
    };
    if let Some(field) = there.may_be_carried {
        let field = quoted(&written(field));
        hint.push_str(&format!(
            ", or declare the field {field} in the `event` that carries it"
        ));
    }
    v.diagnostics.push(Diagnostic {
        severity: Severity::Warning,
        span,
        message,
        code: Some(MAY_BE_CARRIED),
        hint: Some(hint),
        related: vec![RelatedSpan {
            span: call,
            message: "the function is called here".to_string(),
        }],
    });
}

/// What to say of `name`, the alias of a `NOT`.
fn of_a_not(name: &str) -> String {
    let name = quoted(name);
    format!("{name} is the alias of a `NOT`, which takes no event: there is nothing to read")
}

/// What a name alone in the body of a function stands for at one of its calls.
struct There<'e> {
    /// What to give the function for it: the event, one of those that a closure
    /// took, or nothing for the alias of a `.not()`.
    give: Vec<String>,
    /// It is the type of a step that has no alias, read by the alias `x`.
    has_no_alias: bool,
    /// The field that is meant, where the event read there may carry one.
    may_be_carried: Option<&'e str>,
}

/// What the name `e` stands for where `at` says, at a call of the function in
/// whose body it is: none where the program binds it, and where the event read
/// there is known to have a field of that name.
fn named_there<'e>(v: &Validator, e: &'e Expr, at: At<'_, '_>) -> Option<There<'e>> {
    let (first, of, name) = match e {
        Expr::Ident(name) => (name, None, name),
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => match &**expr {
            Expr::Ident(first) => (first, Some(&**expr), member),
            _ => return None,
        },
        _ => return None,
    };
    let at_hand = at.event()?;
    let of_the_program = at.owns(first)
        || v.symbols.variables.contains_key(first)
        || v.constants.contains_key(first);
    // `m.o.x`, by the alias of the source, is `o.x`.
    let by_the_source = of.is_some() && is_before_a_dot(at) && at_hand.alias == Some(first);
    let around = around(v, at, name);
    let looked_at = matches!(around, Around::Looked | Around::Window(_));
    if of_the_program || by_the_source || looked_at {
        return None;
    }
    let (event, stood) = match of {
        None => (at_hand, stands_for(at, name)),
        Some(of) => match the_event(v, of, at) {
            Some(event) => (event, Stood::in_the_match(event, name)),
            // `Q.o`, by the name of the pattern that the stream reads.
            None => {
                let is_a_step = at_hand.step(name).is_some() && !at_hand.gives(first);
                return (is_a_step && at_hand.closed()).then(|| There {
                    give: vec![written(name)],
                    has_no_alias: false,
                    may_be_carried: None,
                });
            }
        },
    };
    let of_one = || of_one_merged(event, name).filter(|_| !is_read_into(around, at));
    let stood = stood.or_else(|| Some(of_one()?.0));
    let judged = stood.as_ref().is_some_and(|stood| stood.judged);
    let step = stood.as_ref().and_then(|stood| stood.step);
    let give = match &stood {
        _ if step.is_some_and(|step| step.negated) || event.has_a_not(name) => Vec::new(),
        // In the condition that judges it, the event is read by its type.
        Some(stood) if judged && !stood.taken => {
            vec![step.filter(|_| event.listed())?.event_type.to_string()]
        }
        Some(stood) if !(stood.taken || judged || stood.source.is_some()) => return None,
        Some(_) => match step.filter(|_| !judged) {
            Some(step) if step.alias != Some(name) => vec![step.alias.unwrap_or("x").to_string()],
            Some(step) if step.closure => {
                let read = render(e);
                vec![format!("last({read})"), format!("collect({read})")]
            }
            _ => vec![render(e)],
        },
        None if event.may_leave_out(name) => vec![render(e)],
        None => return None,
    };
    Some(There {
        give,
        has_no_alias: !judged && step.is_some_and(|step| step.alias.is_none()),
        may_be_carried: (!event.closed()).then_some(name),
    })
}

/// `name`, where it is a field of one of the events that a `merge()` may give
/// and stands for an event of another, a match: that event, and the one that has
/// the field.
fn of_one_merged<'a, 'p>(
    event: &'a Shape<'p>,
    name: &str,
) -> Option<(Stood<'a, 'p>, &'a Shape<'p>)> {
    let each = event.each().into_iter();
    let (giving, others): (Vec<_>, Vec<_>) = each.partition(|event| event.holds(name));
    let mut others = others.into_iter();
    let giving = *giving.first()?;
    let stood = others.find_map(|event| Stood::in_the_match(event, name))?;
    Some((stood, giving))
}

/// Whether `name`, which the program writes `read`, is so. It is read as the
/// field, and where the event may be meant a W055 has how to write each; in the
/// body of a function, [`named_where_called`] has it.
fn is_of_one_merged(
    v: &mut Validator,
    (read, name): (&str, &str),
    way: Way<'_>,
    event: &Shape<'_>,
    around: Around<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let Some((stood, giving)) = of_one_merged(event, name) else {
        return false;
    };
    let may_be_an_event = is_asked_for(around) || may_be_either(around);
    if at.is_in_a_body() || is_read_into(around, at) || !may_be_an_event {
        return true;
    }
    let (what, (source, field, of_a_step)) = match &stood.source {
        Some(under) => {
            let (source, field) = under.a_field_of(name);
            let of_a_step = under.gives_as_a_step(&field);
            ("source", (source, field, of_a_step))
        }
        None => ("step", (name, stood.event.a_field(), true)),
    };
    let message =
        format!("`{read}` reads the field `{name}` of the events, and not the {what} `{name}`");
    let of_the_event = quoted(&way.write(source, &field, of_a_step));
    let its_stream = giving.names_of_itself().next();
    let the_field = match its_stream {
        Some(stream) if event.branch(stream).is_some() => {
            format!("the field is {}", quoted(&member_of(stream, name)))
        }
        _ => "give the field another name where a stream gives it".to_string(),
    };
    let hint = format!("read one of the fields of the event: {of_the_event}; {the_field}");
    say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
    true
}

/// The field `name` that `.select(x)` names by its place, or the event, as in
/// `.select(x: x)`.
pub(super) fn check_field(v: &mut Validator, name: &String, at: At<'_, '_>, span: Span) {
    let stood = at.event().zip(stands_for(at, name));
    let read = stood.and_then(|(event, stood)| the_event_alone(name, Around::Field, event, &stood));
    match read {
        Some(read) => v.alone.keep(name, read),
        None => named_by_its_place(v, name, Around::Field, at, span),
    }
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
    let is_a_value = matches!(name, "true" | "false" | "null");
    if at.binds(name) || is_a_value {
        return;
    }
    let event = match at.mode {
        // The `.where()` of a step, on an alias it does not bind yet (E022).
        Mode::Step(reads) if reads.refused_elsewhere(name, false) => return,
        Mode::Step(reads) => &*reads.event,
        Mode::Event(shape) | Mode::Item(shape) => shape,
        Mode::AtLoad => return,
    };
    let may_be_an_event = is_asked_for(around) || may_be_either(around);
    let stood = would_stand_for(at, name);
    if let Some(stood) = stood.filter(|stood| may_be_an_event || !stood.undeclared) {
        return alone(v, name, around, event, &stood, at, span);
    }
    let two = (name, name);
    if is_of_one_merged(v, two, Way::TwoNames, event, around, at, span) {
        return;
    }
    if event.may_leave_out(name) {
        is_a_source_too(v, two, Way::TwoNames, event, around, at, span);
        return;
    }
    let of_a_trend = matches!(around, Around::Trend);
    if !of_a_trend && is_computed(v, name, event, at.is_in_a_body(), span) {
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
    let two = name.split_once('.');
    // The match of a join holds `Order.id` so.
    if let Some(two) = two.filter(|_| event.is_joined()) {
        let read = OnAMatch {
            read: name,
            event,
            way: Way::TwoNames,
            at,
            span,
        };
        return read.in_one_name(v, two, "write it without the backquotes".to_string());
    }
    // `a.x` in backquotes is one name, which the last step may read as two.
    let read_as_two = two.is_some_and(|(object, _)| at.may_judge(object));
    match &event.names {
        Names::Given(given) if !read_as_two && !event.gives(name) => {
            let of_the_program = of_the_program(v, name, at).filter(|_| !of_a_trend);
            let of_two = || two.and_then(|two| without_backquotes(two, event));
            let hint = of_the_program
                .or_else(of_two)
                .or_else(|| event.has_a_not(name).then(|| of_a_not(name)))
                .or_else(|| the_event_before(name, event, given))
                .unwrap_or_else(|| how_to_read(name, None, name, None, event, given));
            refuse_field(v, name, (name, event), given, hint, span);
        }
        Names::Open if !of_a_trend => {
            let looked_at = matches!(around, Around::Looked) && at.is_a_step_where_called(name);
            if !looked_at && !reads_its_events(v, name, event, span) {
                named_as_a_variable(v, name, name, event, at, span);
            }
        }
        Names::Given(_) => undeclared_of_a_step(v, name, event, span),
        Names::Open => {}
    }
}

/// What to write for `name`, the event that a stream reads, where `event` is what
/// an operator made of it with the names `given`: the operator is to give it too.
fn the_event_before(name: &str, event: &Shape<'_>, given: Origins<'_, '_>) -> Option<String> {
    if !event.is_of_an_operator() || !event.is_named(name) {
        return None;
    }
    let got = given.iter().find_map(|given| given.got());
    if got.is_some_and(|got| got.is_itself(name, false)) {
        let field = own_name(name, "event", &|name| is_taken(given, name));
        let give = add(given, &field, &written(name));
        return Some(and_write(given, give, &quoted(&field)));
    }
    let field = member_of(name, &event.a_field());
    Some(format!("read one of its fields: {}", quoted(&field)))
}

/// W034 on `name`, one name with a dot, `l_source.ip`, which the match `event`
/// has of a step whose type is declared without the field `source.ip`, as on
/// the event of that step. An event that nothing declares may have it.
fn undeclared_of_a_step(v: &mut Validator, name: &str, event: &Shape<'_>, span: Span) {
    if !name.contains('.') || event.holds(name) {
        return;
    }
    let mut said = None;
    let may_have = event.answers(name, &mut |event, field| {
        if event.closed() {
            return event.holds(field).then_some(true);
        }
        let only_type = event.fields.only_type();
        match only_type.and_then(|ty| undeclared_field(v, ty, field)) {
            Some(undeclared) => {
                said.get_or_insert(undeclared);
                Some(false)
            }
            None => Some(true),
        }
    });
    if let Some((message, hint)) = said.filter(|_| !may_have) {
        say(v, Severity::Warning, UNDECLARED_FIELD, message, hint, span);
    }
}

/// What to say of `key`, a path of three names or more, `p.source.ip`, and how
/// to give a name to what it reads: a key is the name of one field, in a
/// sequence that of the event of each step. `is_a_step` tells those of a step.
pub(super) fn not_one_name(
    key: &Expr,
    in_sequence: bool,
    is_a_step: impl Fn(&str) -> bool,
) -> Option<(String, String)> {
    let is_a_path = |e: &&Expr| matches!(e, Expr::Member { .. } | Expr::OptionalMember { .. });
    let (Expr::Member { expr, member } | Expr::OptionalMember { expr, member }) = key else {
        return None;
    };
    let of = render(Some(&**expr).filter(is_a_path)?);
    let read = render(key);
    let why = format!(
        "`.partition_by()` takes the name of one field, and `{read}` reads `{member}` in `{of}`"
    );
    let name = plain(member);
    let of_a_step = read.split_once('.').filter(|(first, _)| is_a_step(first));
    let (place, value) = match of_a_step {
        _ if !in_sequence => (" first".to_string(), "..."),
        Some((step, value)) => (format!(" in what the step `{step}` takes"), value),
        None => (" in what the steps take".to_string(), "..."),
    };
    let select = quoted(&format!(".select({name}: {value})"));
    let hint = format!("give it a name{place}, {select}, then `.partition_by({name})`");
    Some((why, hint))
}

/// `name` where it is a plain one, and else one made of it, `c_ip` for `c-ip`:
/// a `.select()`, an `.aggregate()` and a function's `emit` give no other.
fn plain(name: &str) -> String {
    let is_plain = |name: &str| written(name) == name;
    if is_plain(name) {
        return name.to_string();
    }
    let kept = |c: char| if c.is_ascii_alphanumeric() { c } else { '_' };
    let kept: String = name.chars().map(kept).collect();
    // A number first, `2xx`, and a word of the language, `if`.
    let first = if is_plain(&format!("{kept}_")) {
        ""
    } else {
        "n"
    };
    let name = format!("{first}{kept}");
    if is_plain(&name) {
        name
    } else {
        format!("{name}_")
    }
}

/// What to write for `` `object.field` ``, one name in backquotes, where
/// `event` has no field of that name, and has the one that two names read.
fn without_backquotes((object, field): (&str, &str), event: &Shape<'_>) -> Option<String> {
    let itself = event.is_named(object) || event.branch(object).is_some();
    if itself && event.gives(field) {
        return Some(format!("write {}", quoted(&written(field))));
    }
    let steps = event.steps(object);
    let is_read = steps.iter().any(|step| step.event.gives(field));
    is_read.then(|| {
        let read = member_of(object, field);
        format!("write it without the backquotes: {}", quoted(&read))
    })
}

/// Whether `read` is one of the names by which nothing reads the events of a
/// step, `_count_b`, `_first_b.x`, on `event`, which holds or joins a match
/// that has the step, or may be one: then it is said what does. An event of the
/// outside may carry a field of that name.
fn reads_its_events(v: &mut Validator, read: &str, event: &Shape<'_>, span: Span) -> bool {
    let Some(write) = of_its_events(read, event) else {
        return false;
    };
    let hint = format!("write {}", quoted(&write));
    match &event.names {
        Names::Given(given) => refuse(v, read, given, hint, span),
        Names::Open => {
            let field = read.split('.').next().unwrap_or(read);
            let message = unless_carried(read, field);
            say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
        }
    }
    true
}

/// Why `read` may have no value on an event that comes from outside.
fn unless_carried(read: &str, field: &str) -> String {
    format!("`{read}` has no value here unless the event carries a field `{field}`")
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
        let read = OnAMatch {
            read: name,
            event,
            way: Way::TwoNames,
            at,
            span,
        };
        return read.alone(v, name, under, around);
    }
    if matches!(around, Around::Looked) {
        return;
    }
    let the_event = !stood.undeclared && (is_asked_for(around) || matches!(around, Around::Text));
    // The type of the event says that it has no such field.
    let declared = event.listed() && may_be_either(around);
    let no_event = no_event(name, around, stood, at);
    if let Some((why, hint)) = &no_event {
        if the_event || declared || event.closed() {
            let message = format!("`{name}` has no value here: {why}");
            return say(v, Severity::Error, NOT_GIVEN, message, hint.clone(), span);
        }
    }
    if !event.closed() && !the_event {
        if let Names::Given(given) = &event.names {
            refuse(v, name, given, format!("write `{field}`"), span);
        } else if let Some(event_type) = event.declared_type() {
            let message = format!("reference to undeclared field '{name}' on event '{event_type}'");
            let of_the_event = no_event.map_or_else(
                || {
                    format!(
                        "the event `{name}` is read by its fields, {}",
                        quoted(&field)
                    )
                },
                |(_, hint)| format!("for the event, {hint}"),
            );
            let hint = format!(
                "declare {} in `event {event_type}` to read that field; {of_the_event}",
                quoted(&written(name)),
            );
            say(v, Severity::Warning, UNDECLARED_FIELD, message, hint, span);
        } else if (is_asked_for(around) || may_be_either(around)) && !at.is_in_a_body() {
            let hint = no_event.map(|(_, hint)| hint);
            let hint = hint.unwrap_or_else(|| once_declared(v, name, around, event, stood));
            let message = unless_carried(name, name);
            say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
        }
        return;
    }
    let alias = stood.step.and_then(|step| step.alias);
    let mut hint = match (around, alias) {
        (Around::Alias(a, op, b), Some(_)) => {
            let of = |name| stands_for(at, name).map_or_else(String::new, |s| s.field(name));
            format!(
                "compare a field of each: `{} {} {}`",
                of(a),
                op.as_str(),
                of(b)
            )
        }
        // The type of the event that another step took: it is read by the alias.
        (around, _) if !stood.is_of(name) && !matches!(around, Around::Text) => {
            let end = alias.map_or("end that step with `as x`, and ", |_| "");
            let alias = alias.unwrap_or("x");
            format!("{end}write `{alias}` for its event, `{field}` for one of its fields")
        }
        (Around::Window(function), Some(alias)) => over_the_matches(function, alias),
        (Around::List, Some(alias)) if matches!(at.mode, Mode::Event(_)) => {
            format!("`collect({alias})` is the list of the events `{alias}` took")
        }
        (Around::Text, _) if matches!(at.used, Use::Text) => {
            let given = own_name(name, "event", &|name| event.holds(name));
            let read = written(alias.unwrap_or(name));
            format!(
                "write one of its fields, `{{{field}}}`, or give it a name first: \
                 `.select({given}: {read}, ...)`, then `{{{given}}}`"
            )
        }
        _ => format!("read one of its fields: `{field}`"),
    };
    if !event.closed() {
        hint.push_str(&format!(
            "; a field the event holds under the name `{name}` is read once declared"
        ));
    }
    let message = format!("`{name}` has no value here: {ALONE}");
    say(v, Severity::Error, NOT_GIVEN, message, hint, span);
}

/// Why `name`, the alias of a step, is no event there, and what to write: a
/// closure took several, and a step none while its event is judged.
fn no_event(
    name: &str,
    around: Around<'_>,
    stood: &Stood<'_, '_>,
    at: At<'_, '_>,
) -> Option<(&'static str, String)> {
    let step = stood.step.filter(|step| step.alias == Some(name))?;
    let of_the_last = || {
        let field = quoted(&member_of(name, &step.event.a_field()));
        format!("{field} is a field of the last of them")
    };
    if stood.judged {
        let (why, field) = if step.closure {
            (SEVERAL, of_the_last())
        } else {
            let field = quoted(&step.event.a_field());
            (NOT_BOUND, format!("{field} is a field of it"))
        };
        let is_listed = at.event().is_some_and(Shape::listed);
        let once = if is_listed {
            ""
        } else {
            ", once an `event` declares it"
        };
        let whole = format!("`{}`, its type, the event judged{once}", step.event_type);
        return (!stood.taken).then(|| (why, format!("{field}, and {whole}")));
    }
    if step.closure && !matches!(around, Around::Window(_) | Around::Trend) {
        // The condition of a step does not go over the events of a closure.
        let hint = match at.mode {
            Mode::Step(_) => of_the_last(),
            _ => format!(
                "`last({name})` is the last of them, `collect({name})` their list, and \
                 `count({name})` how many"
            ),
        };
        return Some((SEVERAL, hint));
    }
    if step.negated {
        return Some(("it stands for no event", of_a_not(name)));
    }
    (!stood.taken).then(|| {
        let hint = "a step reads the aliases of the steps before it: compare in the later step";
        ("it takes its event after this step", hint.to_string())
    })
}

/// What to write for `name`, which is read as a field of `event`, of which
/// nothing says what it holds: with a declaration, it is the event `stood`.
fn once_declared(
    v: &Validator,
    name: &str,
    around: Around<'_>,
    event: &Shape<'_>,
    stood: &Stood<'_, '_>,
) -> String {
    let field = stood.field(name);
    let read = match around {
        Around::Tested => format!("test one of its fields, `{field} is null`"),
        Around::Key(key) if stood.judged => format!("read its field {}", quoted(&written(key))),
        Around::Key(key) if stood.is_of(name) => {
            format!("read its field {}", quoted(&member_of(name, key)))
        }
        _ => format!("read one of its fields, `{field}`"),
    };
    if !stood.is_of(name) {
        return format!("it is the type of the event of another step: {read}");
    }
    let is_a_type =
        |name: &&str| event.alias != Some(*name) && !v.symbols.streams.contains_key(*name);
    let declare = match event.names_of_itself().find(is_a_type) {
        Some(event) => quoted(&format!("event {event}")),
        None => "the type of the event read".to_string(),
    };
    format!("declare {declare} for `{name}` to be the event, or {read}")
}

/// How an `.aggregate()` reads what `function` gives of the step `name` of
/// each match it goes over.
fn over_the_matches(function: &str, name: &str) -> String {
    let over = if function == "count" { "sum" } else { function };
    format!(
        "in an `.aggregate()`, `{function}` is over the matches: write \
         `{over}({function}({name}))`"
    )
}

/// The name and the key of the source of a join that `e` names, alone.
pub(super) fn key_of_a_source(v: &Validator, e: &Expr, at: At<'_, '_>) -> Option<(String, String)> {
    let at = match at.called {
        Some(called) => at.on(&called.events.first()?.0),
        None => at,
    };
    // On a match, it is null where the match has no event of the source, but in
    // the body of a function, where it is a field.
    if at.event().is_some_and(Shape::closed) && !at.is_in_a_body() {
        return None;
    }
    let whole;
    let (name, under, way) = match e {
        Expr::Ident(name) => (name, stands_for(at, name)?.source?, Way::TwoNames),
        Expr::Member { expr, member } => {
            let event = the_event(v, expr, at)?;
            whole = render(expr);
            let under = event.under(member).filter(|_| !event.holds(member))?;
            (member, under, Way::Of(&whole))
        }
        _ => return None,
    };
    let (source, field) = under.a_field_of(name);
    Some((
        source.to_string(),
        way.write(source, &field, under.gives_as_a_step(&field)),
    ))
}

/// How the program reads, on the match of a join, a field of its sources.
#[derive(Clone, Copy)]
enum Way<'r> {
    /// By its two names: `Order.id`.
    TwoNames,
    /// Of what the program names the match by, in one name: m.`Order.id`.
    Of(&'r str),
}

impl Way<'_> {
    /// The field `field` of the source `source`, or of that step of a match
    /// which is joined.
    fn write(self, source: &str, field: &str, of_a_step: bool) -> String {
        match self {
            Self::TwoNames => member_of(source, field),
            Self::Of(whole) => {
                let between = if of_a_step { '_' } else { '.' };
                dotted(whole, &format!("{source}{between}{field}"))
            }
        }
    }
}

/// A name read on the match of a join.
struct OnAMatch<'r, 'p> {
    /// As the program writes it.
    read: &'r str,
    /// The match.
    event: &'r Shape<'p>,
    /// How a field of a source is read there.
    way: Way<'r>,
    /// Where it is read.
    at: At<'r, 'p>,
    span: Span,
}

impl OnAMatch<'_, '_> {
    /// It has no value, and `why`.
    fn refuse(&self, v: &mut Validator, why: &str, hint: String) {
        let message = format!("{} has no value here: {why}", quoted(self.read));
        say(v, Severity::Error, NOT_GIVEN, message, hint, self.span);
    }

    /// It is the field `carried` of the events, which one of the outside may
    /// carry: a warning, with `why` it looks like a mistake and what to
    /// `write` for a field of a source.
    fn reads_a_field(&self, v: &mut Validator, carried: &str, why: &str, write: &str) {
        let field = quoted(&render(&Expr::Ident(carried.to_string())));
        let message = format!(
            "{} reads the field {field} of the events{why}",
            quoted(self.read)
        );
        let mut sides = self.event.sides();
        let declared = sides.find(|side| side.event.holds(carried));
        let its_own = |source| quoted(&self.way.write(source, carried, false));
        let hint = match declared {
            // No `event` declares a field whose name has a dot.
            _ if carried.contains('.') => write.to_string(),
            Some(side) if self.event.may_leave_out(carried) => format!(
                "{write}; an object {field} is read as {}: declare the type of that field for \
                 {field} to be one of the two",
                its_own(side.source)
            ),
            Some(side) => format!("{write}; the field is {}", its_own(side.source)),
            None => {
                format!("{write}, or declare the field {field} in the `event` that carries it")
            }
        };
        say(
            v,
            Severity::Warning,
            MAY_BE_CARRIED,
            message,
            hint,
            self.span,
        );
    }

    /// What is said of a name that the match gives fields `under`, where it is
    /// read as a field, one of `fields`. It is refused where no event read
    /// here can hold one: each gives its names, or gives none to an object of
    /// that name, which is what `an_object` reads. Else an event of the
    /// outside may carry it, whatever its type declares: a warning where
    /// nothing but a plain value is read so, where the types are declared
    /// without it, where one has it and does not say if it is an object, and
    /// where the name is that of two sources.
    fn severity(
        &self,
        fields: &[&str],
        under: &Under<'_, '_>,
        an_object: bool,
    ) -> Option<Severity> {
        let event = self.event;
        let may_hold = event.may_hold(fields);
        let of_two = event.is_of_one_join() && !under.either.is_empty();
        if fields.iter().any(|field| event.may_leave_out(field)) {
            Some(Severity::Warning)
        } else if an_object && !may_hold {
            Some(Severity::Error)
        } else if fields.iter().any(|field| event.is_held(field)) {
            None
        } else if event.closed() {
            Some(Severity::Error)
        } else {
            (!may_hold || of_two || event.listed()).then_some(Severity::Warning)
        }
    }

    /// It is `name`, which the match gives fields `under`, alone: it stands
    /// for the event of the source, which is no value.
    fn alone(&self, v: &mut Validator, name: &str, under: &Under<'_, '_>, around: Around<'_>) {
        let at = self.at;
        let compared_with_null = matches!(
            at.held,
            Some((Expr::Binary { op: BinOp::Eq | BinOp::NotEq, left, right }, _))
                if matches!(left.literal(), Expr::Null) || matches!(right.literal(), Expr::Null)
        );
        // Said of the comparison (E064), or of the call.
        if compared_with_null || matches!(around, Around::Looked) {
            return;
        }
        let event = self.event;
        // Said by [`named_where_called`].
        if at.is_in_a_body() && event.has_an_object_left_out(name) {
            return;
        }
        let (source, key) = under.a_field_of(name);
        let field = |field: &str| {
            let of_a_step = under.gives_as_a_step(field);
            self.way.write(source, field, of_a_step)
        };
        let written = field(&key);
        // In a body, `X ?? y` reads a field, and is `y` where no match holds it.
        let has_a_default =
            at.is_in_a_body() && matches!(at.held, Some((Expr::Coalesce { .. }, _)));
        let the_event = is_asked_for(around)
            || matches!(around, Around::Tested | Around::Key(_) | Around::Text) && !has_a_default;
        let Some(severity) = self.severity(&[name], under, the_event) else {
            return;
        };
        let refused = severity == Severity::Error;
        let is_a_key = under.events.first().is_none_or(|found| found.key.is_some());
        // On the match itself, the events of a closure are read whole too.
        let whole = refused
            && under.takes_several()
            && matches!(self.way, Way::TwoNames)
            && !matches!(around, Around::Text | Around::Window(_));
        // A constant has the name of the source, and is read by it alone.
        let is_a_constant = matches!(self.way, Way::TwoNames) && v.constants.contains_key(name);
        let renamed = of_the_program(v, name, at).filter(|_| is_a_constant);
        let mut hint = match around {
            _ if renamed.is_some() => renamed.unwrap_or_default(),
            Around::Window(function) => over_the_matches(function, name),
            Around::Tested if is_a_key => {
                let test = quoted(&format!("{written} is null"));
                if refused {
                    format!("test its key: {test} holds where the match has no event of `{source}`")
                } else {
                    format!("test its key: {test}")
                }
            }
            Around::Alias(a, op, b) => {
                let of = |name| stands_for(at, name).map_or_else(String::new, |s| s.field(name));
                let compared = format!("{} {} {}", of(a), op.as_str(), of(b));
                format!("compare a field of each: {}", quoted(&compared))
            }
            Around::Key(key) if under.gives(key) => format!("write {}", quoted(&field(key))),
            Around::Tested if whole => format!(
                "`first({name}) is null` holds when `{name}` took no event, and {} when the last \
                 of them has no such field",
                quoted(&format!("{written} is null"))
            ),
            _ if whole => format!(
                "`first({name})` is the first of them, `last({name})` the last, and {} a field \
                 of the last",
                quoted(&written)
            ),
            Around::Function(function) => format!(
                "give `{function}` the fields it reads, each a parameter: {}",
                quoted(&format!("{function}({written})"))
            ),
            Around::Field | Around::Trend => format!(
                "give a field of it a name: {}",
                quoted(&format!(
                    "{}: {written}",
                    own_name(source, &key, &|_| false)
                ))
            ),
            _ => format!("read one of its fields: {}", quoted(&written)),
        };
        if !refused {
            return self.reads_a_field(v, name, &not_the_event(name, under), &hint);
        }
        if !event.closed() {
            hint.push_str(&format!(
                "; a field an event holds under the name `{name}` is read once declared"
            ));
        }
        match &*under.either {
            [] => self.refuse(v, if whole { SEVERAL } else { ALONE }, hint),
            either => {
                let could_be = either_of(either.iter().map(|side| side.source));
                let why = format!("it could be {could_be}, and a source is read by its own name");
                self.refuse(v, &why, hint);
            }
        }
    }

    /// It is `name`, a source alone, in a topic or as a key, which read a
    /// field by its name: `write` says what gives one of its fields there.
    fn alone_as_a_field(&self, v: &mut Validator, name: &str, under: &Under<'_, '_>, write: &str) {
        match self.severity(&[name], under, false) {
            Some(Severity::Error) => self.refuse(v, ALONE, write.to_string()),
            Some(_) => self.reads_a_field(v, name, &not_the_event(name, under), write),
            None => {}
        }
    }

    /// How to write the field `field` of the source `name`, where it has one
    /// that is read so: its time and its type have only the two names.
    fn field_of(&self, name: &str, field: &str) -> Option<String> {
        let under = self.event.under(name)?;
        let is_read = !every_event_has(field) || matches!(self.way, Way::TwoNames);
        let of_a_step = under.gives_as_a_step(field);
        (is_read && under.gives(field)).then(|| self.way.write(name, field, of_a_step))
    }

    /// It is `object.member`, where two sources of the join read `object` and
    /// none is named so. It has a value where an event holds one of `fields`.
    fn could_be_either(
        &self,
        v: &mut Validator,
        (object, member): (&str, &str),
        under: &Under<'_, '_>,
        fields: &[&str],
    ) {
        // On the join itself, the check of its sources has said so.
        let mut said = v.diagnostics.iter();
        if said.any(|said| said.span == self.span && said.code == Some(JOIN_ON)) {
            return;
        }
        let names = either_of(under.either.iter().map(|side| side.source));
        let sources = under.either.iter().map(|side| side.source);
        let write = sources.filter_map(|source| self.field_of(source, member));
        let write: Vec<String> = write.map(|field| quoted(&field)).collect();
        let hint = if write.is_empty() {
            format!("read a field by the name of its source, {names}")
        } else {
            format!("write {}", write.join(" or "))
        };
        let why = format!("`{object}` could be {names}, and");
        match self.severity(fields, under, false) {
            Some(Severity::Error) => {
                let why =
                    format!("{why} the match gives the fields of each source under its own name");
                self.refuse(v, &why, hint);
            }
            Some(_) => {
                let why = format!(": {why} a source is read by its own name");
                self.reads_a_field(v, fields[0], &why, &hint);
            }
            None => {}
        }
    }

    /// It is `object.member`, where `object` is no source of the join, and no
    /// field the match is known to hold. An event of the outside may carry
    /// `carried`, which gives it a value, as `user.name` of an object `user`:
    /// then a warning, where `object` is the name of another event of the
    /// program, or near that of a source and written as one, with a capital
    /// or without. Whether something is said.
    fn no_source(&self, v: &mut Validator, (object, member): (&str, &str), carried: &str) -> bool {
        let event = self.event;
        let declared = of_the_program(v, object, self.at);
        let another =
            v.symbols.events.contains_key(object) || v.symbols.streams.contains_key(object);
        let mut seen = BTreeSet::new();
        let sources = event.sides().map(|side| side.source);
        let sources: Vec<&str> = sources.filter(|name| seen.insert(*name)).collect();
        let by_its_source = || {
            let sources = either_of(sources.iter().take(LISTED).copied());
            format!("a field is read by the name of its source, {sources}")
        };
        let mut names = event.names_of_sources();
        if event.closed() {
            let near = suggest(object, &names).map(|near| match self.field_of(&near, member) {
                Some(field) => format!("did you mean {}?", quoted(&field)),
                None => format!("did you mean the source `{near}`?"),
            });
            let hint = declared.or(near).unwrap_or_else(|| {
                // The one source that has such a field.
                let mut fields = sources.iter().filter_map(|s| self.field_of(s, member));
                match (fields.next(), fields.next()) {
                    (Some(field), None) if !another => {
                        format!("{}: {}", by_its_source(), quoted(&field))
                    }
                    _ => by_its_source(),
                }
            });
            let why = format!("`{object}` is no source of the join, and no field of one");
            self.refuse(v, &why, hint);
            return true;
        }
        if event.holds(carried) {
            return false;
        }
        if declared.is_some() {
            named_as_a_variable(v, self.read, object, event, self.at, self.span);
            return true;
        }
        let is_a_capital = |name: &str| name.starts_with(char::is_uppercase);
        names.retain(|name| is_a_capital(name) == is_a_capital(object));
        let near = suggest(object, &names);
        if near.is_none() && !another {
            return false;
        }
        let write = near.and_then(|near| self.field_of(&near, member));
        let write = write.map_or_else(by_its_source, |field| format!("write {}", quoted(&field)));
        let why = format!(": no source of the join is named `{object}`");
        self.reads_a_field(v, carried, &why, &write);
        true
    }

    /// It is the field `field` of the source `object` in one name,
    /// `Order.id`, as the match holds it. The time and the type of an event
    /// are no field: `write` says how to read them.
    fn in_one_name(&self, v: &mut Validator, (object, field): (&str, &str), write: String) {
        let event = self.event;
        let name = format!("{object}.{field}");
        if event.is_given(&name) || event.is_of_a_step(&name) {
            return;
        }
        let Some(under) = event.under(object) else {
            self.no_source(v, (object, field), &name);
            return;
        };
        let Some(source) = under.events.first().map(|found| found.event) else {
            return self.could_be_either(v, (object, field), &under, &[&name]);
        };
        // Another event read here may hold it, in one name.
        if event.may_hold(&[&name]) {
            return;
        }
        // A source answers to it, whatever step has its name: the match has
        // the field of a step under another.
        let of_a_source = event.of_a_source(&name).map(|(under, _)| under);
        if let Some(under) = of_a_source.filter(|under| under.has_a_field(field)) {
            return undeclared_of_a_source(v, field, &under, self.span);
        }
        if !under.gives(field) {
            if let Names::Given(given) = &source.names {
                let read = |name: &str| quoted(&self.way.write(object, name, under.is_a_step()));
                let hint = match field.rsplit_once('.') {
                    // An entry of an object, `who.name`, has a name of its own
                    // then.
                    Some((of, member)) => {
                        let mut items = given.iter().map(|given| given.item_of(of, member));
                        match items.find_map(|item| item) {
                            Some(name) => format!("write {}", read(name)),
                            None => give(given, field, (Some(of), member), &read),
                        }
                    }
                    None => {
                        let of_it = format!("{object}.{field}");
                        let hint = how_to_read(&of_it, Some(object), field, None, source, given);
                        let of_two = |name: &str| quoted(&dotted(object, name));
                        if hint != give(given, field, (None, field), &of_two) {
                            hint
                        } else if under.is_a_step() && written(field) == field {
                            format!("{hint}, and write {}", read(field))
                        } else {
                            give(given, field, (None, field), &read)
                        }
                    }
                };
                refuse_field(v, self.read, (field, source), given, hint, self.span);
            }
        } else if !under.has_a_field(field) {
            self.refuse(v, &no_field_of_an_event(field), write);
        } else {
            // That name is read in every place, as a key too.
            let name = format!("{object}_{field}");
            let why = format!("the match gives it under one name, `{name}`");
            let write = match self.way {
                Way::TwoNames => name,
                Way::Of(whole) => dotted(whole, &name),
            };
            self.refuse(v, &why, format!("write {}", quoted(&write)));
        }
    }
}

/// Why `name`, which the match of a join gives fields `under`, is no value of
/// the event it stands for.
fn not_the_event(name: &str, under: &Under<'_, '_>) -> String {
    if !under.either.is_empty() {
        let could_be = either_of(under.either.iter().map(|side| side.source));
        format!(": it could be {could_be}, and a source is read by its own name")
    } else if under.is_a_step() {
        format!(", and not the step `{name}`")
    } else {
        format!(", and not the source `{name}`")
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
    let name = plain(&format!("{}_{member}", object.to_lowercase()));
    free_name(&name, taken)
}

/// Whether `m.Payment`, `name` in `object`, is a source of the join whose
/// match `event` is, alone: then it is said of. `way` is how a field of the
/// source is read there.
fn is_a_source(
    v: &mut Validator,
    (object, name): (&str, &str),
    way: Way<'_>,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let read = format!("{object}.{name}");
    let around = around(v, at, name);
    if is_of_one_merged(v, (&read, name), way, event, around, at, span) {
        return true;
    }
    let is_a_field = event.holds(name) && !event.may_leave_out(name);
    !is_a_field && is_a_source_too(v, (&read, name), way, event, around, at, span)
}

/// Whether `name`, which the program writes `read`, is a source of the join
/// whose match `event` is, alone: then it is said of, whatever the match holds.
fn is_a_source_too(
    v: &mut Validator,
    (read, name): (&str, &str),
    way: Way<'_>,
    event: &Shape<'_>,
    around: Around<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let Some(under) = event.under(name) else {
        return false;
    };
    let read = OnAMatch {
        read,
        event,
        way,
        at,
        span,
    };
    read.alone(v, name, &under, around);
    true
}

/// Whether m.`Order.id`, `name` in `object`, is a field of a source in one
/// name, on the match of a join, `event`: then it is looked at.
fn is_in_one_name(
    v: &mut Validator,
    (object, name): (&str, &str),
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) -> bool {
    let Some(two) = name.split_once('.').filter(|_| event.is_joined()) else {
        return false;
    };
    let write = if is_read_here(two.0, event, at) {
        format!("write `{}`", member_of(two.0, two.1))
    } else {
        name_it(two, event, &|name| format!("read `{object}.{name}`"))
    };
    let read = OnAMatch {
        read: &dotted(object, name),
        event,
        way: Way::Of(object),
        at,
        span,
    };
    read.in_one_name(v, two, write);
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
    if is_a_source(v, (alias, member), Way::TwoNames, event, at, span)
        || is_in_one_name(v, (alias, member), event, at, span)
    {
        return;
    }
    let Names::Given(given) = &event.names else {
        reads_its_events(v, member, event, span);
        return;
    };
    if event.gives(member) {
        return undeclared_of_a_step(v, member, event, span);
    }
    let read = format!("{alias}.{member}");
    let is_a_step = event.step(member).is_some();
    let of_the_step = is_a_step.then(|| around(v, at, member));
    let mut hint = match of_the_step {
        Some(Around::Looked) => return,
        Some(Around::Window(function)) => over_the_matches(function, member),
        // The match, by the alias of its source, comes before a step of it that
        // has the same.
        Some(Around::Key(key)) => {
            format!("write {}", quoted(&dotted(&member_of(alias, member), key)))
        }
        Some(_) if alias == member => {
            format!("`{member}` is a step of the match: write `count({member})`, `{read}.x`")
        }
        Some(_) => a_step(member),
        None => match of_a_step_in_one_name(alias, member, event) {
            Some(read) => format!("write it without the backquotes: `{read}`"),
            None if event.step(alias).is_some() => format!(
                "`{alias}` is the match here, by the alias of its source: its step `{alias}` is \
                 read as `{alias}.{read}`"
            ),
            None => how_to_read(&read, None, member, None, event, given),
        },
    };
    if event.holds(alias) {
        hint.push_str(&format!(
            "; the entry `{member}` of a map given as `{alias}` is `{alias}.{read}`"
        ));
    }
    refuse_field(v, &read, (member, event), given, hint, span);
}

/// `m.b.x`, for `` m.`b.x` `` of a match read by the alias `m`, where its step
/// `b` has a field `x`.
fn of_a_step_in_one_name(alias: &str, member: &str, event: &Shape<'_>) -> Option<String> {
    let (step, field) = member.split_once('.')?;
    let is_read = event.step(step)?.event.gives(field);
    is_read.then(|| dotted(&member_of(alias, step), field))
}

/// How to read the step `name` of a match, for a hint.
fn a_step(name: &str) -> String {
    format!("`{name}` is a step of the match: write `count({name})`, `{name}.x`")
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
    let judged = matches!(at.mode, Mode::Step(reads) if reads.judges(object, true));
    let (event, step) = match at.mode {
        Mode::Step(reads) => {
            // An alias that is not bound yet is refused as such (E039, E022).
            if reads.refused_elsewhere(object, true) {
                return;
            }
            // A step of the pattern, or of the match that this one takes.
            let step = reads.alias(object).map(|(_, step)| step);
            let step = step.or_else(|| reads.event.step(object));
            // The type of another step is no event here, unless the one that is
            // judged holds something under the name: the event of a source of a
            // join, a field that it declares.
            let is_held = || {
                let event = &reads.event;
                event.under(object).is_some() || event.fields.declares(object)
            };
            let mut steps = reads.steps.iter();
            if step.is_none()
                && !judged
                && steps.any(|step| step.event_type == object)
                && !is_held()
            {
                // Between the operands of an `and` or an `or`, no step comes before
                // another: an object that the event carries has the name.
                if !reads.in_order {
                    return;
                }
                let message = format!(
                    "{} reads `{object}.`: `{object}` is an event type, and a step is read \
                     through its alias",
                    reads.place()
                );
                let hint = format!("end that step with `as x` and read `x.field`: `{object} as x`");
                return say(v, Severity::Error, UNBOUND_ALIAS, message, hint, span);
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
        return check_field_of_a_source(v, (object, member), &under, event, at, span);
    }
    // What an operator gave, or the type declares, under one name.
    if event.is_held(&read) {
        return;
    }
    // The name of a branch of a merge stands for the events that come from
    // it. One of another branch may hold a map under that name.
    let branch = event.branch(object);
    let of = branch.unwrap_or(event);
    let itself = judged || of.is_of_type(object);
    if itself
        && (is_a_source(v, (object, member), Way::TwoNames, of, at, span)
            || is_in_one_name(v, (object, member), of, at, span))
    {
        return;
    }
    if itself && of.gives(member) {
        return undeclared_of_a_step(v, member, of, span);
    }
    if event.is_held(object) {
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
    if !itself && branch.is_none() && is_computed(v, object, event, at.is_in_a_body(), span) {
        return;
    }
    if !itself && event.is_joined() {
        if reads_its_events(v, &read, event, span) {
            return;
        }
        let read = OnAMatch {
            read: &read,
            event,
            way: Way::TwoNames,
            at,
            span,
        };
        // `Order.meta`.k is an entry of the field `meta`.
        match object.split_once('.') {
            Some(two) => read.in_one_name(v, two, String::new()),
            None => {
                read.no_source(v, (object, member), object);
            }
        }
        return;
    }
    let Names::Given(given) = &of.names else {
        // A function may be called for a match that has such a step.
        if !at.is_an_event_where_called(object) && !reads_its_events(v, &read, event, span) {
            named_as_a_variable(v, &read, object, event, at, span);
        }
        return;
    };
    if is_type_of_a_step(object, event) {
        return;
    }
    let field = if itself { member } else { object };
    // `a_who.name` is an entry of the field `who` of the step `a`: that has none.
    let of_a_step = !itself && of.given_to_a_step(object).is_some();
    let read = if of_a_step { object } else { &read };
    let hint = of_the_program(v, object, at)
        .unwrap_or_else(|| how_to_read(read, branch.map(|_| object), field, None, of, given));
    refuse_field(v, read, (field, of), given, hint, span);
}

/// How to write `path`, `name.x`, for each of the events that have this name in the
/// condition `reads`: where the event judged has it, or the event of a source or of a
/// step of the match that this one is, and another event too. That is one of another
/// step, or the last that the closure itself took.
fn of_several(reads: &StepReads<'_>, name: &str, path: &Expr) -> Option<String> {
    let named = reads.named(name);
    let is_of_its_match = || {
        let event = &reads.event;
        let is_held = event.step(name).is_some() || event.under(name).is_some();
        named.other.is_some() && is_held && reads.alias(name).is_none()
    };
    if !(named.is_of_several() || is_of_its_match()) {
        return None;
    }
    let judged = &reads.steps[reads.at];
    let of = |object: Expr, member: String| Expr::Member {
        expr: Box::new(object),
        member,
    };
    // By the alias of the step, which it may have to be given.
    let by_alias = |step: &Taken<'_>| {
        let alias = step.alias.unwrap_or("x");
        read_as(path, &|x| of(Expr::Ident(alias.to_string()), x))
    };
    let mut each = Vec::new();
    each.push(if named.judged {
        format!("{} for the event judged", read_as(path, &Expr::Ident))
    } else {
        // By the name of the match, or by that of the field where the match has a name
        // of several events too.
        let read = if !reads.named(judged.source).is_of_several() {
            let of_the_match = of(Expr::Ident(judged.source.to_string()), name.to_string());
            read_as(path, &|x| of(of_the_match.clone(), x))
        } else if reads.event.step(name).is_some() {
            read_as(path, &|x| {
                Expr::Ident(if x == "LEN" {
                    format!("count({name})")
                } else {
                    format!("{name}_{x}")
                })
            })
        } else {
            let field = read_as(path, &|x| Expr::Ident(format!("{name}.{x}")));
            format!("{field}, one name in backquotes,")
        };
        format!("{read} for the one of the match judged")
    });
    let mut not_read = "";
    if let Some((i, step)) = named.other.map(|i| (i, &reads.steps[i])) {
        let read = by_alias(step);
        let last = if step.closure { "last " } else { "" };
        match step.alias {
            _ if !reads.is_bound(i, step) => {
                not_read = "; a `.not()` reads no event of the step that ends the match, nor of \
                            a later one";
            }
            Some(alias) => each.push(format!("{read} for the {last}one that `{alias}` took")),
            None => each.push(format!(
                "{read} for the {last}one of step '{name}', which ends with `as x`"
            )),
        }
    }
    if named.last {
        let read = by_alias(judged);
        each.push(match judged.alias {
            Some(_) if reads.moved => {
                format!("{read}, in the `where` of the closure, for the last one taken")
            }
            Some(_) => format!("{read} for the last one taken"),
            None => format!("{read} for the last one taken, once the closure ends with `as x`"),
        });
    }
    Some(format!("write {}{not_read}", each.join(", ")))
}

/// `path`, `T.x` or `T.x.y`, with what `first` makes of `x` in the place of `T.x`, for a
/// hint.
fn read_as(path: &Expr, first: &dyn Fn(String) -> Expr) -> String {
    fn put(path: &mut Expr, first: &dyn Fn(String) -> Expr) {
        if let Expr::Member { expr, member } | Expr::OptionalMember { expr, member } = path {
            if matches!(&**expr, Expr::Ident(_)) {
                *path = first(std::mem::take(member));
            } else {
                put(expr, first);
            }
        }
    }
    let mut path = path.clone();
    put(&mut path, first);
    quoted(&render(&path))
}

/// Whether `object` is the type of the event that a step of the match took,
/// in the match's own stream: `object.x` is refused as such in the expressions
/// of its operators (E039).
fn is_type_of_a_step(object: &str, event: &Shape<'_>) -> bool {
    event.is_made_here() && event.matched.iter().any(|step| step.event_type == object)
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
    if is_a_source(v, (object, member), Way::Of(object), event, at, span)
        || is_in_one_name(v, (object, member), event, at, span)
    {
        return;
    }
    if event.gives(member) {
        return undeclared_of_a_step(v, member, event, span);
    }
    if let Names::Given(given) = &event.names {
        let read = format!("{object}.{member}");
        // `m.b` of `m.b.x`: the field that is meant is that of `b`.
        let entry = match at.held {
            Some((Expr::Member { member, .. } | Expr::OptionalMember { member, .. }, _)) => {
                Some(member.as_str())
            }
            _ => None,
        };
        let hint = how_to_read(&read, Some(object), member, entry, event, given);
        refuse_field(v, &read, (member, event), given, hint, span);
    }
}

/// `object.member`, the field `member` of what the match of a join, `event`,
/// gives fields `under` the name `object`.
fn check_field_of_a_source(
    v: &mut Validator,
    (object, member): (&str, &str),
    under: &Under<'_, '_>,
    event: &Shape<'_>,
    at: At<'_, '_>,
    span: Span,
) {
    // The number of events that a step of a match it joins took.
    let of_a_step = under.events.iter().any(|found| found.of_a_step);
    if member == "LEN" && of_a_step {
        return;
    }
    // An event may hold an object of that name, or the field in one name.
    let fields = [object, &format!("{object}.{member}")];
    let Some(source) = under.events.first().map(|found| found.event) else {
        let read = OnAMatch {
            read: &member_of(object, member),
            event,
            way: Way::TwoNames,
            at,
            span,
        };
        return read.could_be_either(v, (object, member), under, &fields);
    };
    if event.may_hold(&fields) {
        return;
    }
    let of_a_match = under.events.len() == 1
        && (is_a_source(v, (object, member), Way::Of(object), source, at, span)
            || is_in_one_name(v, (object, member), source, at, span));
    if of_a_match {
        return;
    }
    if under.gives(member) {
        undeclared_of_a_source(v, member, under, span);
    } else {
        check_field_of(v, object, member, source, at, span);
    }
}

/// W034 on the field `member`, which no source it is read `under` is known to
/// have.
fn undeclared_of_a_source(v: &mut Validator, member: &str, under: &Under<'_, '_>, span: Span) {
    let events = under.events.iter().flat_map(|found| found.event.each());
    undeclared_of(v, member, events, span);
}

/// W034 on the field `member`, which none of `events` is known to have: the
/// type of one is declared without it, and the operators of another give it
/// other names.
fn undeclared_of<'a, 'p: 'a>(
    v: &mut Validator,
    member: &str,
    events: impl IntoIterator<Item = &'a Shape<'p>>,
    span: Span,
) {
    let mut said = None;
    for event in events {
        if event.closed() {
            if event.gives(member) {
                return;
            }
            continue;
        }
        let of_its_type = event.fields.only_type();
        let undeclared = of_its_type.and_then(|name| undeclared_field(v, name, member));
        let Some(undeclared) = undeclared else {
            return;
        };
        said.get_or_insert(undeclared);
    }
    if let Some((message, hint)) = said {
        say(v, Severity::Warning, UNDECLARED_FIELD, message, hint, span);
    }
}

/// The names in braces in the text of an `.alert()`: each is read as an
/// expression reads it, and left as written where it has no value. The field
/// that has all of it for a name, `{J.Order.id}`, is read too.
pub(super) fn check_text(v: &mut Validator, text: &str, at: At<'_, '_>, span: Span) {
    let Mode::Event(event) = at.mode else {
        return;
    };
    for (_, name) in args::named_in(text) {
        let first = name.split('.').next().unwrap_or(name);
        if v.constants.contains_key(first) && at.leaves_a_constant(first) {
            // The parser has put its value there, where it has a text.
            if let Some((message, hint)) = left_in_a_text(v, first, name) {
                say(v, Severity::Error, NOT_GIVEN, message, hint, span);
            }
            continue;
        }
        if event.holds(name) || every_event_has(name) {
            continue;
        }
        if let (Names::Given(given), Some((object, _))) = (&event.names, name.split_once('.')) {
            if event.step(object).is_none() && is_type_of_a_step(object, event) {
                let hint = how_to_read(name, None, object, None, event, given);
                refuse(v, name, given, hint, span);
                continue;
            }
        }
        super::values::expr(v, &path(name), at.using(Use::Text), span);
    }
}

/// `a.b.c`, each name read of what those before it read.
fn path(names: &str) -> Expr {
    args::read_by(names, |first| Expr::Ident(first.to_string()))
}

/// Why the parser has not put its value in the place of `name` in a text, and
/// what to write: it reads the constant `first`, which has none by that name, or
/// whose text has a name in braces. `None` where it has one that can stand there.
fn left_in_a_text(v: &Validator, first: &str, name: &str) -> Option<(String, String)> {
    let value = v.constants.get(first)?.held.literal();
    let read = args::read_by(name, |_| value.clone());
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
            format!("`{first}` is {}", super::kinds::quoted(value)),
            "a map has a value for its keys, and nothing else has a value by a name".to_string(),
        ),
    };
    Some((format!("`{{{name}}}` has no value here: {why}"), hint))
}

/// What the topic of a `.to()` is, for what is none.
const TOPIC_OF_A_TO: &str = "\
    a topic is a string, a number or a boolean, a name read on the event (`topic: region`, \
    `topic: Order.region`), or strings and names joined by `+` (`topic: \"events-\" + region`); \
    compute another value in a `.select()` or an `.emit()` before the `.to()`, and write its name";

/// The topic of a `.to()`, and the names that it reads: what is said of one in an
/// `.emit()` is said here. Refused (E061) are a value that is the topic of no event
/// ([`args::topic_parts`]), a name joined by `+` that holds no string, and that of
/// a constant, or the path from one, that has no text.
pub(super) fn check_topic(
    v: &mut Validator,
    params: &[ConnectorParam],
    at: At<'_, '_>,
    span: Span,
) {
    let Some(topic) = params.iter().find(|param| param.name == args::TOPIC) else {
        return;
    };
    let written_at = |v: &Validator| super::outputs::written_at(v, &[args::TOPIC], span)[0];
    let parts = match args::topic_parts(&topic.value) {
        Ok(parts) => parts,
        Err(why) => {
            let (hint, at) = (TOPIC_OF_A_TO.to_string(), written_at(v));
            return say(v, Severity::Error, NOT_A_TOPIC, why, hint, at);
        }
    };
    // Joined, each is an operand of a `+`.
    let used = match parts.len() {
        1 => Use::Field,
        _ => Use::Read,
    };
    let refuse = |v: &mut Validator, why: &str, hint: String| {
        let message = format!("{}: {why}", args::quoted_topic(&topic.value));
        say(
            v,
            Severity::Error,
            NOT_A_TOPIC,
            message,
            hint,
            written_at(v),
        );
    };
    // The names as the program holds them, where the marks are kept.
    let mut in_the_program = args::names_in(&topic.value).into_iter();
    for part in &parts {
        let Some(read) = part.read() else {
            continue;
        };
        let written = in_the_program.next();
        let (name, last) = match part {
            TopicPart::Path(names) => (&names[0], &names[names.len() - 1]),
            TopicPart::Name(name) | TopicPart::Text(name) => (name, name),
        };
        // A name that the event is known to have is read on it, as in an
        // `.emit()`. Another that a constant has too is meant for the constant.
        let of_the_event =
            at.names_an_event(name) || at.event().is_some_and(|event| event.is_given(name));
        let read_at = written_at(v);
        if !of_the_event
            && at
                .event()
                .is_some_and(|event| is_computed(v, name, event, false, read_at))
        {
            continue;
        }
        if let (Some(why), false) = (of_a_constant(v, part), of_the_event) {
            refuse(v, &why, TOPIC_OF_A_TO.to_string());
            continue;
        }
        if let TopicPart::Name(name) = part {
            if let Some(constant) = v.constants.get(&**name).map(|constant| constant.span) {
                // A constant whose name the parser left: an alias, or the name
                // of a type or a stream that is read here.
                let message =
                    format!("`{name}` says two things here: a constant, and the name of an event");
                let hint = "rename one of them".to_string();
                one_name(v, message, hint, span, constant);
                continue;
            }
        }
        if let (Some(what), true) = (no_string(v, &read, last, at), parts.len() > 1) {
            let read = render(&read);
            let hint = format!(
                "a topic calls no function: give its text a name in the operator before the \
                 `.to()`, `{last}_text: to_string({read})`, and join that name"
            );
            let why = format!("`+` joins strings, and `{read}` is {what}");
            refuse(v, &why, hint);
            continue;
        }
        super::values::expr(v, written.unwrap_or(&read), at.using(used), span);
    }
}

/// Whether `name` is that of a constant whose value is computed, refused at its
/// declaration ([`constants::is_read`]), and no field of `event`: neither one
/// that its type declares, of which a warning says that it is read, nor one that
/// a function may have given it. The body of a function reads no event.
fn is_computed(
    v: &mut Validator,
    name: &str,
    event: &Shape<'_>,
    in_a_body: bool,
    span: Span,
) -> bool {
    if event.fields.declares(name) && v.computed.contains_key(name) {
        let message = format!(
            "`{name}` says two things here: a constant, which is computed, and a field of the \
             event, which is the one read"
        );
        let hint = "rename one of them".to_string();
        say(
            v,
            Severity::Warning,
            constants::A_FIELD_TOO,
            message,
            hint,
            span,
        );
    }
    let is_given = event.holds(name) || (!in_a_body && event.may_be_given(name));
    !is_given && constants::is_read(v, name, span)
}

/// What the name `e`, whose last part is `last`, holds when it is never a
/// string.
fn no_string(v: &Validator, e: &Expr, last: &str, at: At<'_, '_>) -> Option<String> {
    let kinds = kinds::of(v, e, at);
    if kinds == Kinds::NUMBER && last == TIME_KEY {
        return Some("the time of the event, an integer".to_string());
    }
    if let Some(ty) = at.declared_as(v, e, is_no_string) {
        return Some(format!("declared `{ty}`"));
    }
    let known = kinds != Kinds::NEVER && !kinds.meets(Kinds::STRING);
    known.then(|| kinds.to_string())
}

/// How to give a field of the source `name`, which gives the match `event`
/// fields `under` that name, one of its own: `.select(b_k: B.k, ...)`, and that
/// name.
fn name_a_field_of(name: &str, under: &Under<'_, '_>, event: &Shape<'_>) -> (String, String) {
    let (source, field) = under.a_field_of(name);
    let given = own_name(source, &field, &|name| event.holds(name));
    let field = member_of(source, &field);
    (format!("`.select({given}: {field}, ...)`"), given)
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
        let message = unless_carried(read, name);
        say(v, Severity::Warning, MAY_BE_CARRIED, message, hint, span);
    }
}

/// What to write for `read`, which reads the field `field` of `event`, that
/// does not hold it. `object` stands for the event whole, `m` in `m.x`, where
/// the names of its own steps are not known. `entry` is what is read of the
/// field, `y` in `m.x.y`.
fn how_to_read(
    read: &str,
    object: Option<&str>,
    field: &str,
    entry: Option<&str>,
    event: &Shape<'_>,
    given: Origins<'_, '_>,
) -> String {
    let of_its_events = of_its_events(read, event).or_else(|| of_its_events(field, event));
    if let Some(read) = of_its_events {
        return match object {
            Some(object) => {
                let item = quoted(&format!("n: {read}"));
                format!("name it in a `.select()` before, {item}, and read `{object}.n`")
            }
            None => format!("write {}", quoted(&read)),
        };
    }
    if let Some(hint) = an_entry(read, field, event) {
        return hint;
    }
    // Of `m.x`, where `x` is a name with a dot, those of `x`.
    let of_the_field = field.contains('.') && read.ends_with(field);
    let two = if of_the_field { field } else { read }.rsplit_once('.');
    // `m.b_x` or `m.b`, where `m` is no name of the match nor of a step's event.
    let after = two.filter(|(of, _)| object.is_none() && !event.takes(of));
    if let Some((_, name)) = after {
        if event.is_of_a_step(name) {
            return format!("write `{name}`");
        }
        if !event.steps(name).is_empty() {
            return a_step(name);
        }
    }
    // How a name is read there.
    let write = |name: &str| {
        let name = object.map_or_else(|| written(name), |object| dotted(object, name));
        quoted(&name)
    };
    if !event.matched.is_empty() {
        return match object {
            Some(_) => through(&write, field, event),
            None => of_a_step(read, read == field, event),
        };
    }
    // `A.n` of the event before the operator, which gives `n`; or of one of
    // the events of a match, where what the operator gives is that field.
    let of_it = two.filter(|_| object.is_none());
    if let Some(name) = of_it.and_then(|of_it| name_of(given, of_it)) {
        return format!("write {}", write(name));
    }
    // `P.y`, one name, on the results of `P`: a field of that event.
    let of_itself = two.filter(|(of, _)| of_the_field && event.is_named(of));
    if let Some((_, member)) = of_itself {
        return if event.gives(member) {
            format!("write {}", write(member))
        } else {
            give(given, field, (None, member), &write)
        };
    }
    let names: Vec<&str> = given.iter().flat_map(|g| g.names.iter().copied()).collect();
    let near = suggest(field, &names).filter(|_| !of_the_field);
    let of_a_source = || near_a_source(field, object, event);
    if let Some(hint) = near.is_none().then(of_a_source).flatten() {
        return hint;
    }
    match (near, two) {
        (Some(near), _) => format!("did you mean {}?", quoted(&written(&near))),
        (None, Some((of, member))) if member != field => {
            give(given, field, (Some(of), member), &write)
        }
        (None, _) => {
            // An event is no value, and its field is.
            let was_an_event =
                |given: &Rc<Given<'_>>| given.got().is_some_and(|got| names_an_event(&got, field));
            let meant = match entry {
                Some(entry) if given.iter().any(was_an_event) => (Some(field), entry),
                _ => (None, field),
            };
            give(given, field, meant, &write)
        }
    }
}

/// `p.source.ip`, for `` p.`source.ip` ``: the name `field`, in one piece, that
/// `read` ends with, is an entry of an object that `event` may hold.
fn an_entry(read: &str, field: &str, event: &Shape<'_>) -> Option<String> {
    let (whole, _) = field.split_once('.')?;
    // `p.`, or `p.a_` where that is of the step `a`.
    let before = read.strip_suffix(field)?;
    let (of, step) = before.split_at(before.rfind('.').map_or(0, |dot| dot + 1));
    event.gives_an_object(whole).then(|| {
        let entry = render(&path(&format!("{step}{field}")));
        format!(
            "write it without the backquotes: {}",
            quoted(&format!("{of}{entry}"))
        )
    })
}

/// Where an operator finds a field on the event it got: in that event, or in
/// that of a step or of a source.
struct Found<'s, 'p> {
    event: &'s Shape<'p>,
    /// What is written before the field, `b` in `b.x`.
    of: Option<String>,
    field: String,
    /// The entry of the field, an object: `name` in `who.name`.
    entry: Option<String>,
}

impl Found<'_, '_> {
    /// Whether it may have a value there.
    fn is_given(&self) -> bool {
        let gives = match &self.entry {
            Some(_) => self.event.gives_an_object(&self.field),
            None => self.event.gives(&self.field),
        };
        gives || !self.event.closed()
    }

    /// How it is read there, where the field has the name `field`.
    fn read(&self, field: &str) -> String {
        let of = self.of.as_ref();
        let field = of.map_or_else(|| written(field), |of| dotted(of, field));
        match &self.entry {
            Some(entry) => format!("{field}.{}", render(&path(entry))),
            None => field,
        }
    }
}

/// Whether `name` stands for an event in what an operator got: that event, one of
/// a `merge()`, a source of a join, or a step, by its alias or its type.
fn names_an_event(got: &Shape<'_>, name: &str) -> bool {
    let is_read = got.is_itself(name, true) || got.branch(name).is_some();
    let is_a_step = || got.has_a_step(name) || got.takes(name);
    is_read || is_a_step() || got.under(name).is_some()
}

/// Where an operator that got the event `got` finds the field `field`, or that
/// of `of`: as they are written, or on a match, under the alias of the step that
/// is meant.
fn found_on<'s, 'p>(got: &'s Shape<'p>, (of, field): (Option<&str>, &str)) -> Found<'s, 'p> {
    let found = |event: &'s Shape<'p>, of: Option<&str>, field: &str| Found {
        event,
        of: of.map(|of| render(&path(of))),
        field: field.to_string(),
        entry: None,
    };
    // `P.x`, where `P` is what it got, or one of the events of a merge.
    let branch = of.and_then(|of| got.branch(of));
    let event = branch.unwrap_or(got);
    let itself = of.filter(|of| branch.is_some() || got.is_itself(of, true));
    let of = of.filter(|_| itself.is_none());
    let as_written = || match of {
        // `who.at.k`: of the field `who`.
        Some(of) => {
            let (object, more) = of.split_once('.').unwrap_or((of, ""));
            let entry = [more, field].into_iter().filter(|name| !name.is_empty());
            Found {
                entry: Some(entry.collect::<Vec<_>>().join(".")),
                ..found(event, None, object)
            }
        }
        None => found(event, itself, field),
    };
    if event.is_of_a_join() {
        let under = of.and_then(|of| event.under(of));
        let source = under.and_then(|under| Some(under.events.first()?.event));
        return source.map_or_else(as_written, |source| found(source, of, field));
    }
    let mut matches = event.each().into_iter();
    let Some(of_steps) = matches.find(|event| !event.matched.is_empty()) else {
        return as_written();
    };
    // `b`, alone, stands for an event: it is a field of that which is given.
    if let Some(step) = of_steps.step(field).filter(|_| of.is_none()) {
        return found(&step.event, step.alias, &step.event.a_field());
    }
    let by_type = of.is_some_and(|of| of_steps.takes(of));
    let by_alias = of.and_then(|of| of_steps.step(of)?.alias);
    if !by_type && by_alias.is_none() && as_written().is_given() {
        return as_written();
    }
    let read = of.map_or_else(|| field.to_string(), |of| format!("{of}.{field}"));
    let last = || {
        let last = aliased(&of_steps.matched).next_back();
        last.filter(|_| !by_type)
            .map(|(alias, _)| (alias, field.to_string()))
    };
    let of_an_alias = || {
        let named = aliased(&of_steps.matched).filter_map(|(alias, _)| {
            let field = field.strip_prefix(alias)?.strip_prefix('_')?;
            Some((alias, field.to_string()))
        });
        named.max_by_key(|(alias, _)| alias.len())
    };
    let meant = by_alias.map(|alias| (alias, field.to_string()));
    let meant = meant.or_else(|| of_an_alias().filter(|_| of.is_none()));
    let meant = meant.or_else(|| the_step_meant(&read, of.is_none(), of_steps).or_else(last));
    let Some((step, field)) = meant.and_then(|(alias, field)| Some((of_steps.step(alias)?, field)))
    else {
        return found(of_steps, None, field);
    };
    // A step that took a match has the fields of its steps, `b_x`.
    let event = &step.event;
    let of_a_match = !event.gives(&field) && !event.is_of_a_join();
    match the_step_meant(&field, true, event).filter(|_| of_a_match) {
        Some((alias, of_it)) => found(event, step.alias, &format!("{alias}_{of_it}")),
        None => found(event, step.alias, &field),
    }
}

/// How to give an event, which has no `field`, the one that is `meant`, a field
/// of what an operator got or `b.x`; and how it is read, where its name there is
/// another.
fn give(
    given: Origins<'_, '_>,
    field: &str,
    meant: (Option<&str>, &str),
    read: &dyn Fn(&str) -> String,
) -> String {
    match given_it(given, meant, MOST_OPERATORS) {
        (give, Some(name)) if name != field => and_write(given, give, &read(&name)),
        (give, _) => give,
    }
}

/// The operators in a row that a hint says to write in.
const MOST_OPERATORS: usize = 3;

/// The events of a `merge()` that a hint looks at, for one that can be given the
/// field.
const LOOKED_AT: usize = 32;

/// How to give an event the field that is `meant`, and the name it has then:
/// its own where no other has it, a plain one made of it where it is none.
/// Where what the operator got has none, the one before gives it first. No name
/// where no operator can.
fn given_it(
    given: Origins<'_, '_>,
    (of, member): (Option<&str>, &str),
    most: usize,
) -> (String, Option<String>) {
    let taken = |name: &str| is_taken(given, name);
    // `P.x` is the field `x` of what the last operator of `P` gives.
    let is_its = |of: &str| {
        let mut given = given.iter();
        given.find(|given| given.by.stream().is_some_and(|(stream, _)| stream == of))
    };
    let (looked_at, meant) = match of.and_then(is_its) {
        Some(its) => (std::slice::from_ref(its), (None, member)),
        None => (&given[..given.len().min(LOOKED_AT)], (of, member)),
    };
    let got: Vec<_> = looked_at.iter().map(|given| given.got()).collect();
    let each = looked_at.iter().zip(&got);
    let each = each.filter_map(|(given, got)| Some((given, found_on(got.as_deref()?, meant))));
    let each: Vec<_> = each.collect();
    let first = each
        .iter()
        .min_by_key(|(_, found)| (!found.is_given(), found.entry.is_some()));
    let Some((_, first)) = first else {
        return match given.first().map(|given| &given.by) {
            Some(By::Operator(_) | By::Stream(..) | By::Functions(_)) => {
                let name = free_name(&plain(member), &taken);
                (add(given, &name, &written(member)), Some(name))
            }
            _ => (add(given, &written(member), member), None),
        };
    };
    let name = match of {
        None if first.of.as_deref() == Some(member) => own_name(member, &first.field, &taken),
        None => free_name(&plain(member), &taken),
        Some(of) => {
            let name = Some(plain(member)).filter(|name| !taken(name));
            name.unwrap_or_else(|| own_name(of, member, &taken))
        }
    };
    let as_found = first.read(&first.field);
    let (before, value) = match &first.event.names {
        Names::Given(given) if !first.is_given() => match given_before(given, first, most) {
            Ok((before, value)) => (format!("{before}; then "), value),
            Err(why) => return (why, None),
        },
        _ => (String::new(), as_found.clone()),
    };
    // The streams whose last operators are to have the same item.
    let alike = each.iter().filter(|(_, found)| {
        let is_there = first.is_given() && found.is_given();
        let is_alike = found.entry.is_some() == first.entry.is_some();
        std::ptr::eq(found, first) || (is_there && is_alike && found.read(&found.field) == as_found)
    });
    let alike: Vec<_> = alike.map(|(given, _)| Rc::clone(given)).collect();
    (before + &add(&alike, &name, &value), Some(name))
}

/// What is to be done before an operator can write what it has `found` in an
/// event that has it not, whose names are those `given`; and how it writes it then.
/// `Err` is why nothing can be.
fn given_before(
    given: Origins<'_, '_>,
    found: &Found<'_, '_>,
    most: usize,
) -> Result<(String, String), String> {
    let as_found = || found.read(&found.field);
    match given.first().map(|given| &given.by) {
        Some(By::Match | By::MatchOf(_)) => {
            let before = "end the step you mean with `as x`".to_string();
            Ok((before, dotted("x", &found.field)))
        }
        Some(By::Operator(_) | By::Stream(..)) if most == 1 => {
            Ok(("give it in each operator before".to_string(), as_found()))
        }
        Some(By::Operator(_) | By::Stream(..)) => {
            // The entry of an object is given by itself.
            let meant = match &found.entry {
                Some(entry) => (Some(found.field.as_str()), entry.as_str()),
                None => (None, found.field.as_str()),
            };
            let (before, name) = given_it(given, meant, most - 1);
            let name = name.ok_or_else(|| before.clone())?;
            let value = match &found.entry {
                Some(_) => written(&name),
                None => found.read(&name),
            };
            Ok((before, value))
        }
        _ => Err(add(given, &found.field, &found.field)),
    }
}

/// `give`, how an event is given a field, and `read`, how to read it under the
/// name it has then. A timer and a match are given none.
fn and_write(given: Origins<'_, '_>, give: String, read: &str) -> String {
    let and = format!(", and write {read}");
    let gives = |given: &Rc<Given<'_>>| matches!(given.by, By::Operator(_) | By::Stream(..));
    if given.iter().any(gives) {
        return give + &and;
    }
    match given.first().map(|given| &given.by) {
        // An event of the outside is declared with the field itself.
        Some(By::Functions(_)) => give.replacen("; ", &format!("{and}; "), 1),
        _ => give,
    }
}

/// Whether an operator cannot give a field the name `name`: it is that of
/// something else.
fn is_taken(given: Origins<'_, '_>, name: &str) -> bool {
    every_event_has(name) || given.iter().any(|given| given.names.contains(&name))
}

/// The name that an operator gives to the field `member` of `of`, an event it
/// got.
fn name_of<'p>(given: Origins<'_, 'p>, (of, member): (&str, &str)) -> Option<&'p str> {
    given.iter().find_map(|given| given.name_of(of, member))
}

/// `steps`, each by its alias, with the event it reads.
fn aliased<'s, 'p>(
    steps: &'s [Taken<'p>],
) -> impl DoubleEndedIterator<Item = (&'p str, &'s Shape<'p>)> + Clone {
    let steps = steps.iter();
    steps.filter_map(|step| Some((step.alias?, &*step.event)))
}

/// The first of `steps` that takes a match with a step that `read` names, `a`,
/// `a.x` or `a_x`: its alias, and the name of that field in the match, `a_x`.
fn in_a_match<'s, 'p: 's>(
    mut steps: impl Iterator<Item = (&'p str, &'s Shape<'p>)>,
    read: &str,
) -> Option<(&'p str, String)> {
    steps.find_map(|(alias, event)| {
        let name = match event.step(read) {
            Some(named) => format!("{read}_{}", named.event.a_field()),
            None => read.replace('.', "_"),
        };
        event.is_of_a_step(&name).then_some((alias, name))
    })
}

/// The first of `steps` that is known to hold the field `field`, or else the
/// first that may: its alias, and that field.
fn holding<'s, 'p: 's>(
    steps: impl Iterator<Item = (&'p str, &'s Shape<'p>)> + Clone,
    field: &str,
) -> Option<(&'p str, String)> {
    in_a_match(steps.clone(), field).or_else(|| {
        let known = steps.clone().find(|(_, event)| event.holds(field));
        let holding = known.or_else(|| steps.clone().find(|(_, event)| event.gives(field)));
        holding.map(|(alias, _)| (alias, field.to_string()))
    })
}

/// The last of `steps` that holds the field `field`, by its alias, and that
/// field; where none does, one that the last of them has.
fn step_with<'p>(steps: &[Taken<'p>], field: &str) -> Option<(&'p str, String)> {
    holding(aliased(steps).rev(), field).or_else(|| {
        let (alias, event) = aliased(steps).next_back()?;
        Some((alias, event.a_field()))
    })
}

/// What to write for `name`, which is near the name of a source of the join
/// whose match `event` is. The program names the match `whole`, where it does.
fn near_a_source(name: &str, whole: Option<&str>, event: &Shape<'_>) -> Option<String> {
    let near = suggest(name, &event.names_of_sources())?;
    let under = event.under(&near)?;
    let (source, field) = under.a_field_of(&near);
    let way = whole.map_or(Way::TwoNames, Way::Of);
    let of_a_step = under.gives_as_a_step(&field);
    let field = quoted(&way.write(source, &field, of_a_step));
    Some(format!(
        "did you mean a field of the source `{near}`, such as {field}?"
    ))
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
    let message = format!("{} has no value here: {}", quoted(read), holds(given));
    let (severity, code) = how(given);
    say(v, severity, code, message, hint, span);
}

/// `read` reads the field `name` of `event`, to which `given` gives its names,
/// without it.
fn refuse_field(
    v: &mut Validator,
    read: &str,
    (name, event): (&str, &Shape<'_>),
    given: Origins<'_, '_>,
    hint: String,
    span: Span,
) {
    let (given, hint) = of_the_event_of_a_step(read, name, event).unwrap_or((given, hint));
    refuse(v, read, given, hint, span);
}

/// What gives its names to the event of a step of which `read` reads the field
/// `name`, `a_x`, and what to write. The program's functions may emit it: then
/// one of its type may come from outside with `x`, and the match has it.
fn of_the_event_of_a_step<'s, 'p>(
    read: &str,
    name: &str,
    event: &'s Shape<'p>,
) -> Option<(Origins<'s, 'p>, String)> {
    let (taken, field) = event.given_to_a_step(name)?;
    // An event of the outside that is read beside the match may hold `a_x`, and
    // `order_id` may be meant for that field of another step, `pay.order_id`.
    if taken.closed() && (!event.closed() || event.has_a_step_with(name)) {
        return None;
    }
    let Names::Given(given) = &taken.names else {
        return None;
    };
    // `a_`, or `m.a_`.
    let before = read.strip_suffix(field)?;
    let write = |name: &str| {
        quoted(&match before.rsplit_once('.') {
            Some((whole, step)) => dotted(whole, &format!("{step}{name}")),
            None => written(&format!("{before}{name}")),
        })
    };
    let names: Vec<&str> = given.iter().flat_map(|g| g.names.iter().copied()).collect();
    let hint = if let Some(hint) = an_entry(read, field, taken) {
        hint
    } else if !taken.matched.is_empty() {
        through(&write, field, taken)
    } else if let Some(near) = suggest(field, &names) {
        format!("did you mean {}?", write(&near))
    } else {
        give(given, field, (None, field), &write)
    };
    Some((given, hint))
}

/// Say `message`, once: a name read twice in one expression is one mistake.
pub(super) fn say(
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
    let of_a_match = |given: &&Rc<Given<'_>>| matches!(given.by, By::MatchOf(_));
    // `_partition` is the key again, under a name of the engine's.
    let names: Vec<&str> = given
        .iter()
        .filter(|given| !of_a_match(given))
        .flat_map(|given| given.names.iter().copied())
        .filter(|name| !name.starts_with('_') && seen.insert(*name))
        .collect();
    let names = listed(&names);
    let what = match names.split_last() {
        None => "no field".to_string(),
        Some((one, [])) => format!("{one} and nothing else"),
        Some((last, others)) => format!("{} and {last}, and nothing else", others.join(", ")),
    };
    let mut matches = Vec::new();
    let mut streams = Vec::new();
    let mut types = Vec::new();
    for given in given {
        match given.by {
            By::Operator(op) => return format!("the `{op}` before gives {what}"),
            By::Match => return "the match does not carry it".to_string(),
            By::MatchOf(stream) => matches.push(stream),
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
    let matches = (!matches.is_empty()).then(|| {
        let of = listed(&matches).join(" and ");
        format!("the matches of {of} do not carry it")
    });
    let who: Vec<String> = streams.into_iter().chain(types).collect();
    let others = (!who.is_empty()).then(|| format!("{} hold {what}", who.join(" and ")));
    match (matches, others) {
        (Some(matches), Some(others)) => format!("{matches}, and {others}"),
        (Some(one), None) | (None, Some(one)) => one,
        (None, None) => "an event of a timer has a `timestamp` and no field".to_string(),
    }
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
    if !name.starts_with('_') {
        return None;
    }
    let mut read_by = READ_BY.iter();
    let of_the_events = read_by.find_map(|(prefix, function)| {
        let step = name.strip_prefix(prefix)?;
        let is_a_step = event.has_a_step(step);
        let call = is_a_step.then(|| format!("{function}({step})"))?;
        Some(match of_one.strip_prefix('.') {
            Some(field) => dotted(&call, field),
            None => call,
        })
    });
    of_the_events.or_else(|| {
        let (function, of) = name.strip_prefix("_agg_")?.split_once('_')?;
        let function = match function {
            "sum" | "avg" | "min" | "max" => function,
            "distinct" => "distinct_count",
            _ => return None,
        };
        event.aliases().into_iter().find_map(|alias| {
            let field = of.strip_prefix(alias)?.strip_prefix('_')?;
            Some(format!("{function}({})", member_of(alias, field)))
        })
    })
}

/// How to read the field `field` of the match `event`, which holds those of
/// its steps under their aliases. `write` is how a name of the match is written
/// there: `m.b_x`.
fn through(write: &dyn Fn(&str) -> String, field: &str, event: &Shape<'_>) -> String {
    if let Some(step) = event.step(field) {
        let of_it = step.event.a_field();
        let read = write(&format!("{field}_{of_it}"));
        return format!("the field `{of_it}` of its step `{field}` is {read}");
    }
    if let Some(near) = near_name_of_a_match(field) {
        return format!("did you mean {}?", write(&near));
    }
    let steps: Vec<&str> = event.matched.iter().filter_map(|step| step.alias).collect();
    match step_with(&event.matched, field) {
        Some((alias, field)) => format!(
            "a match holds a step's field under its alias, {}; its steps are {}",
            write(&format!("{alias}_{field}")),
            listed(&steps).join(", ")
        ),
        None => format!(
            "end the step you mean with `as x` and read {}",
            write(&format!("x_{field}"))
        ),
    }
}

/// How to read a step's field on the match `event`, for `read`: a bare name,
/// `B.x` with `B` the type of a step's event, `q.x` with no step `q`, or
/// `m.x` with `m` the alias of the source; or a name with a dot, `in_one_name`.
fn of_a_step(read: &str, in_one_name: bool, event: &Shape<'_>) -> String {
    let steps = &event.matched;
    let (of, field) = read.rsplit_once('.').unwrap_or(("", read));
    if let Some(near) = near_name_of_a_match(read) {
        return format!("did you mean `{near}`?");
    }
    // `Order.id`, of the match of a join that a step took as `m`.
    if let Some((alias, joined, under)) = joined_step(steps, of, field) {
        return if every_event_has(field) {
            name_it((of, field), joined, &|name| {
                format!("read `{alias}.{name}`")
            })
        } else {
            let field = Way::Of(alias).write(of, field, under.gives_as_a_step(field));
            format!("write {}", quoted(&field))
        };
    }
    let aliases: Vec<&str> = steps.iter().filter_map(|step| step.alias).collect();
    let last = || aliased(steps).next_back().filter(|_| !event.takes(of));
    let such_as = || last().map(|(alias, event)| (alias, event.a_field()));
    match the_step_meant(read, in_one_name, event).or_else(such_as) {
        Some((alias, field)) => format!(
            "a step's field is read through its alias, {}; the steps are {}",
            quoted(&dotted(alias, &field)),
            listed(&aliases).join(", ")
        ),
        None => format!(
            "end the step you mean with `as x` and read {}",
            quoted(&dotted("x", field))
        ),
    }
}

/// The step of the match `event` whose field `read` is meant for, as
/// [`of_a_step`] has it: its alias, and that field. `None` where none may hold
/// it.
fn the_step_meant<'p>(
    read: &str,
    in_one_name: bool,
    event: &Shape<'p>,
) -> Option<(&'p str, String)> {
    let steps = &event.matched;
    let (of, field) = read.rsplit_once('.').unwrap_or(("", read));
    // `source.ip`, one name, is a field of that name, and `a.x` one of the step.
    let is_whole = in_one_name && event.step(of).is_none();
    let whole = if is_whole { read } else { field };
    let mut of_the_type = steps.iter().filter(|s| s.event_type == of).peekable();
    match of_the_type.peek() {
        Some(_) => of_the_type.find_map(|step| Some((step.alias?, field.to_string()))),
        None => {
            let of_a_match = in_a_match(aliased(steps).rev(), read);
            of_a_match.or_else(|| holding(aliased(steps).rev(), whole))
        }
    }
}

/// The last of `steps` that took the match of a join which gives `field`
/// under the name `of`: its alias, that match, and what `of` is there.
fn joined_step<'s, 'p>(
    steps: &'s [Taken<'p>],
    of: &str,
    field: &str,
) -> Option<(&'p str, &'s Shape<'p>, Under<'s, 'p>)> {
    steps.iter().rev().find_map(|step| {
        let under = step.event.under(of).filter(|under| under.gives(field))?;
        Some((step.alias?, &*step.event, under))
    })
}

/// The key of `.partition_by()`, which a window, an aggregate or a pattern
/// reads on each event it gets, or that `.on()` gives a source of a join.
pub(super) fn check_key(v: &mut Validator, key: &Key<'_>, span: Span) {
    let field = &*key.field;
    let at_load = Reads::AtLoad;
    let at = At::of(&at_load);
    if let Some(of) = key.of {
        return key_of_two_names(v, (of, field), &key.event, span);
    }
    if is_computed(v, field, &key.event, false, span) || key.reader.is_empty() {
        return;
    }
    // The key, once the field has the name `name`.
    let by = |name: &str| {
        quoted(&match key.on {
            Some(source) => member_of(source, name),
            None => format!(".partition_by({name})"),
        })
    };
    if let Some(two) = field.split_once('.').filter(|_| key.event.is_joined()) {
        let write = name_it(two, &key.event, &|name| format!("write {}", by(name)));
        let read = OnAMatch {
            read: field,
            event: &key.event,
            way: Way::TwoNames,
            at,
            span,
        };
        return read.in_one_name(v, two, write);
    }
    if let Some(under) = key.event.under(field) {
        let read = OnAMatch {
            read: field,
            event: &key.event,
            way: Way::TwoNames,
            at,
            span,
        };
        let (give, given) = name_a_field_of(field, &under, &key.event);
        let place = key.event.stream();
        let place = place.map_or_else(String::new, |stream| format!(" in `{stream}`"));
        let write = format!(
            "give a field of it a name first{place}, {give}, then {}",
            by(&given)
        );
        return read.alone_as_a_field(v, field, &under, &write);
    }
    let Names::Given(given) = &key.event.names else {
        return;
    };
    if key.event.gives(field) {
        return;
    }
    // Of the matches read here, one with a step that is known to hold it, or
    // else the first.
    let of_a_match = key.event.a_match_with(field);
    // `` `b.k` ``, for the field `k` of the step `b`.
    let of_a_step = field.split_once('.').and_then(|(alias, field)| {
        let steps = key.event.steps(alias);
        let is_given = steps.iter().any(|step| step.event.gives(field));
        is_given.then(|| format!("{alias}_{field}"))
    });
    let steps = key.event.steps(field);
    let named = steps.first().map(|step| step.event.a_field());
    let hint = match (of_a_match, of_a_step) {
        (_, Some(name)) => {
            format!(
                "the match gives it under one name, `{name}`: write {}",
                by(&name)
            )
        }
        _ if named.is_some() => {
            let name = format!("{field}_{}", named.unwrap_or_default());
            format!(
                "a key is one field, and `{field}` a step: write {}",
                by(&name)
            )
        }
        // The key is one name, and a match holds `a.k`.
        (Some((stream, steps)), None) => {
            let step = holding(aliased(&steps), field);
            let value =
                step.map_or_else(|| "...".to_string(), |(alias, of_it)| dotted(alias, &of_it));
            format!(
                "end `{stream}` with an `.emit()` that gives it: {}",
                quoted(&format!("{}: {value}", written(field)))
            )
        }
        (None, None) => how_to_read(field, None, field, None, &key.event, given),
    };
    let of_a_step = of_the_event_of_a_step(field, field, &key.event);
    let (given, hint) = of_a_step.unwrap_or((given, hint));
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
    let at_load = Reads::AtLoad;
    let at = At::of(&at_load);
    // The source meant, by a name near its own.
    let near = || {
        let near = suggest(of, &event.names_of_sources())?;
        event.under(&near)?.gives(field).then_some(near)
    };
    let source = match event.under(of) {
        Some(under) => {
            let reads = Reads::Event(Rc::new(event.clone()));
            check_field_of_a_source(v, (of, field), &under, event, At::of(&reads), span);
            under.a_field_of(of).0.to_string()
        }
        None => match near() {
            Some(near) => near,
            None if event.closed() => {
                let read = OnAMatch {
                    read: &member_of(of, field),
                    event,
                    way: Way::TwoNames,
                    at,
                    span,
                };
                read.no_source(v, (of, field), of);
                return;
            }
            None => of.to_string(),
        },
    };
    let refused = |d: &super::Diagnostic| d.severity == Severity::Error;
    if v.diagnostics[said..].iter().any(refused) {
        return;
    }
    let name = if every_event_has(field) {
        what_every_event_has(field).1.to_string()
    } else {
        render(&Expr::Ident(field.to_string()))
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
