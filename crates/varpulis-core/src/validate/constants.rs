//! What the constants of a program say of themselves, and the reads of one
//! that has no value to give.
//!
//! The parser puts what a `let` or a `const` holds in the place of its name, with
//! the name, when its text says what the value is: literals, other constants and
//! operators on them ([`crate::constant`]). One that is computed otherwise,
//! `let SITE = upper("eu")`, or `base + 1` where `base` is a `var`, has no value
//! where a stream, a function or an operator reads it: it is refused then, at
//! its declaration, which is what to change (E055). One that nothing reads is
//! left alone.
//!
//! The engine computes the value of each `let`, `var` and `:=` of the program
//! when it loads it, in the order they are written, and that of no `const`. One
//! that reads a name without a value yet is refused (E061), and so is one that
//! has no value (E062).

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use super::args::{self, render};
use super::kinds::quoted;
use super::shapes::Shape;
use super::suggest::did_you_mean;
use super::{given, values, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Expr, Program, Stmt};
use crate::constant::{self, cut_division, NoLiteral, MOST_VALUES};
use crate::span::Span;
use crate::types::Type;
use crate::Value;

/// A constant with no value where it is read.
const NOT_GIVEN: &str = "E055";
/// A name with no value yet when the program loads.
const NOT_AT_LOAD: &str = "E061";
/// An expression with no value.
const NO_VALUE: &str = "E062";
/// A constant that is no value of the type it is declared with.
const ONE_NAME: &str = "E018";
/// A constant with the name of a field.
pub(super) const A_FIELD_TOO: &str = "W018";
/// A fraction left out of what is read when the program loads.
const CUT_AT_LOAD: &str = "W063";

/// A `let` or a `const` that holds a literal.
#[derive(Debug)]
pub(super) struct Constant {
    /// Its declaration.
    pub(super) span: Span,
    /// The literal, and what the declaration writes for it.
    pub(super) held: Arc<constant::Constant>,
}

/// A `let` or a `const` whose text does not say what its value is.
#[derive(Debug)]
pub(super) struct Computed {
    /// Its declaration.
    span: Span,
    why: Why,
    /// An error is said of it already.
    said: bool,
}

#[derive(Debug, Clone)]
enum Why {
    /// It reads this name.
    Reads(String),
    /// It is this call, or holds it.
    Calls(String),
    Lambda,
    /// It is made of literals and has no value: what to say of it, and what to
    /// write.
    Without(String, &'static str),
}

/// The literal that `e` stands for ([`constant::work_out`]).
fn literal(e: &Expr) -> Result<Cow<'_, Expr>, NoLiteral<'_>> {
    let mut room = MOST_VALUES;
    constant::work_out(e, &mut room)
}

/// Takes in the constant `name`, which the program declares at `span`.
pub(super) fn declare(v: &mut Validator, name: &str, value: &Expr, span: Span) {
    let why = match literal(value) {
        Ok(literal) => {
            let held = match value {
                Expr::Constant(held) => Some(Arc::clone(held)),
                // One that a `var` has the name of too.
                _ => constant::Constant::new(literal.into_owned()).map(Arc::new),
            };
            if let Some(held) = held {
                v.constants
                    .insert(name.to_string(), Constant { span, held });
            }
            return;
        }
        Err(NoLiteral::Computed(Expr::Ident(read))) => Why::Reads(read.clone()),
        Err(NoLiteral::Computed(Expr::Lambda { .. })) => Why::Lambda,
        Err(NoLiteral::Computed(call)) => Why::Calls(quoted(call)),
        Err(NoLiteral::WithoutValue(part)) => without_a_value(part),
        // The parser refuses it.
        Err(NoLiteral::TooLarge) => return,
    };
    let computed = Computed {
        span,
        why,
        said: false,
    };
    v.computed.insert(name.to_string(), computed);
}

/// The division of integers that leaves a fraction out of `e`, read once when the
/// program loads, and the whole that holds it: `e`, or what the declaration of
/// the constant that `e` names writes.
pub(super) fn cut_in<'e>(v: &'e Validator, e: &'e Expr) -> Option<(&'e Expr, &'e Expr)> {
    let whole = match e {
        Expr::Constant(constant) => match constant.written() {
            Expr::Ident(name) => v.constants.get(name)?.held.written(),
            written => written,
        },
        e => e,
    };
    Some((cut_division(whole)?, whole))
}

/// W063 where a division of integers leaves a fraction out of `arg`, a duration or
/// a count of events that `written` reads once, when the program loads. It is
/// written there, or in the declaration of the constant that is written there.
pub(super) fn warn_of_a_cut(v: &mut Validator, arg: &Expr, written: &str, span: Span) {
    let Some((cut, whole)) = cut_in(v, arg) else {
        return;
    };
    let exact = exact(whole);
    let hint = match args::literal(&exact) {
        meant if meant == args::literal(whole) => return,
        // A number of events.
        Some(Expr::Float(n)) if n.fract() == 0.0 || n < 1.0 => format!("write `{}`", n.ceil()),
        Some(Expr::Float(n)) => format!("write `{}` or `{}`", n.floor(), n.ceil()),
        _ => format!("write {}", quoted(&exact)),
    };
    let value = args::literal(cut).unwrap_or_else(|| cut.clone());
    let message = format!(
        "`{}`: {} is {}, since two integers divide as integers",
        written.replace("{}", &render(whole)),
        quoted(cut),
        render(&value)
    );
    v.emit_with_hint(Severity::Warning, span, CUT_AT_LOAD, message, hint);
}

/// `e` with the fraction that its divisions of integers leave out:
/// `3 / 2.0 * 10s` for `3 / 2 * 10s`.
pub(super) fn exact(e: &Expr) -> Expr {
    let Expr::Binary { op, left, right } = e else {
        return e.clone();
    };
    let is_cut = cut_division(e).is_some_and(|cut| std::ptr::eq(cut, e));
    let right = match args::number(right) {
        Some(by) if is_cut && cut_division(right).is_none() => Expr::Float(by),
        _ => exact(right),
    };
    Expr::Binary {
        op: *op,
        left: Box::new(exact(left)),
        right: Box::new(right),
    }
}

/// E062 on `e`, the path to an entry that a literal does not hold, most often
/// that of a constant: `LIMITS.hihg`, `PORTS[9]`. It has no value on any event.
pub(super) fn no_entry(v: &mut Validator, e: &Expr, span: Span) {
    // That of an entry in turn is said where the walk comes to it.
    if !matches!(literal(e), Err(NoLiteral::WithoutValue(part)) if std::ptr::eq(part, e)) {
        return;
    }
    let (of, key) = match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            (expr, Some(Value::str(member)))
        }
        Expr::Index { expr, index } => (expr, constant::value(index, &mut 0).ok()),
        _ => return,
    };
    let whole = quoted(of);
    let mut room = MOST_VALUES;
    let (why, hint) = match (constant::value(of, &mut room), key) {
        (Ok(Value::Map(entries)), Some(Value::Str(key))) => {
            let names: Vec<&str> = entries.keys().map(|name| &**name).collect();
            let near = did_you_mean(&key, &names);
            (
                format!("{whole} has no entry `{key}`"),
                format!("its entries are `{}`{near}", names.join(", ")),
            )
        }
        (Ok(Value::Array(items)), Some(Value::Int(_))) => (
            format!("{whole} holds {} values", items.len()),
            "an index is a place in the list, from 0, or from the end below 0".to_string(),
        ),
        (Ok(value), _) => (
            format!("{whole} is {}", quoted(&constant::literal_of(&value))),
            "a map has a value for its keys, a list and a text for a place in them".to_string(),
        ),
        (Err(_), _) => return,
    };
    let message = format!("{} has no value: {why}", quoted(e));
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// What to say of `part`, made of literals, which has no value.
fn without_a_value(part: &Expr) -> Why {
    let hint = match part {
        Expr::Index { .. } => {
            "an index is a place in a list or a text, from 0, or from the end below 0, or a key \
             of a map"
        }
        Expr::Member { .. } | Expr::OptionalMember { .. } => "a map has a value for its keys alone",
        Expr::Slice { .. } => "a slice takes a list or a text, and integers",
        _ => "write an operation that has a value on these operands",
    };
    let why = values::of_two_kinds(part).map(|why| format!(": {why}"));
    let why = why.unwrap_or_default();
    Why::Without(format!("{} has no value{why}", quoted(part)), hint)
}

/// The most constants that a message goes through, from one to the one it
/// reads.
const GONE_THROUGH: usize = 32;

/// The constant `name`, whose value is computed, the one it reads, the one that
/// this one reads, and so on; and the place among them of the one that the last
/// reads again.
fn read_in_turn(v: &Validator, name: &str) -> (Vec<String>, Option<usize>) {
    let mut names = vec![name.to_string()];
    let mut last = name;
    while let Some(Why::Reads(read)) = v.computed.get(last).map(|computed| &computed.why) {
        let again = names.iter().position(|name| name == read);
        if again.is_some() {
            return (names, again);
        }
        if !v.computed.contains_key(read) || names.len() == GONE_THROUGH {
            break;
        }
        names.push(read.clone());
        last = read;
    }
    (names, None)
}

/// Refuses the constant `name`, read at `span`, when its text does not say what
/// its value is: once, at the declaration to change, its own or that of a
/// constant it reads (E055, or E062 on one that has no value). Whether it is
/// such a constant.
pub(super) fn is_read(v: &mut Validator, name: &str, span: Span) -> bool {
    if !v.computed.contains_key(name) {
        return false;
    }
    let (names, circle) = read_in_turn(v, name);
    let mut said = false;
    for name in &names {
        if let Some(computed) = v.computed.get_mut(name) {
            said |= std::mem::replace(&mut computed.said, true);
        }
    }
    if said {
        return true;
    }
    let to_change = &names[circle.unwrap_or(names.len() - 1)];
    let Computed {
        span: declared,
        why,
        ..
    } = &v.computed[to_change];
    let declared = *declared;
    let no_value = |it: &str| format!("`{to_change}` has no value where it is read: it {it}");
    let (code, message, hint) = match why {
        Why::Reads(read) => {
            let (reads, hint) = match circle {
                Some(first) => from_itself(&names[first..]),
                None => no_constant(v, read),
            };
            (NOT_GIVEN, no_value(&reads), hint)
        }
        Why::Calls(call) => {
            let is = format!(
                "is computed by {call}, and a constant is made of literals, of other constants \
                 and of operators"
            );
            let hint = format!(
                "write its value in its declaration, or the expression where `{to_change}` is read"
            );
            (NOT_GIVEN, no_value(&is), hint)
        }
        Why::Lambda => {
            let hint = format!(
                "write the lambda in the `.map()` or the `.filter()` that reads it; elsewhere, \
                 a function, `fn {to_change}(x: int) -> int:`, is called: `{to_change}(v)`"
            );
            (NOT_GIVEN, no_value("is a lambda"), hint)
        }
        Why::Without(what, hint) => (NO_VALUE, what.clone(), (*hint).to_string()),
    };
    let read = if to_change == name {
        format!("`{name}` is read here")
    } else {
        format!("`{name}`, which reads `{to_change}`, is read here")
    };
    v.diagnostics.push(Diagnostic {
        severity: Severity::Error,
        span: declared,
        message,
        code: Some(code),
        hint: Some(hint),
        related: vec![RelatedSpan {
            span,
            message: read,
        }],
    });
    true
}

/// Whether `name` is a constant that holds a lambda.
pub(super) fn is_a_lambda(v: &Validator, name: &str) -> bool {
    let computed = v.computed.get(name);
    computed.is_some_and(|of| matches!(of.why, Why::Lambda))
}

/// What the first of `names` reads, each of which reads the next, and the last
/// of which reads the first, and what to write.
fn from_itself(names: &[String]) -> (String, String) {
    let through: Vec<_> = names[1..].iter().map(|name| format!("`{name}`")).collect();
    if through.is_empty() {
        return ("reads itself".to_string(), "write its value".to_string());
    }
    (
        format!("reads itself, through {}", through.join(" and ")),
        "write the value of one of them".to_string(),
    )
}

/// What is read under `name`, which is no constant or is a computed one, and
/// what to write.
fn no_constant(v: &Validator, name: &str) -> (String, String) {
    if v.computed.contains_key(name) {
        return (
            format!("reads `{name}`, which is computed"),
            format!("write the value of `{name}` in its declaration"),
        );
    }
    if v.symbols.variables.contains_key(name) {
        return (
            format!("reads `{name}`, a `var`, whose value can change"),
            format!("declare `let {name} = ...`"),
        );
    }
    // The name of a stream, an event, a function...
    if v.symbols.is_declared(name) {
        return (
            format!("reads `{name}`, which is no constant"),
            "a declaration reads constants alone: write its value".to_string(),
        );
    }
    // One that has a value to give.
    let names: Vec<&str> = v.constants.keys().map(String::as_str).collect();
    let near = did_you_mean(name, &names);
    (
        format!("reads `{name}`, which nothing declares"),
        format!("a declaration reads constants, and no field: declare `{name}`{near}"),
    )
}

/// E061 on each `let`, `var` and `:=` of the program that reads a name without a
/// value when the engine computes it.
pub(super) fn check_order(v: &mut Validator, program: &Program) {
    let at_load = |stmt: &Stmt| match stmt {
        Stmt::VarDecl { name, .. } | Stmt::Assignment { name, .. } => Some(name.clone()),
        _ => None,
    };
    let statements = program.statements.iter();
    let all: HashSet<String> = statements.filter_map(|stmt| at_load(&stmt.node)).collect();
    let mut above = HashSet::new();
    for stmt in &program.statements {
        let (Stmt::VarDecl { name, value, .. } | Stmt::Assignment { name, value }) = &stmt.node
        else {
            continue;
        };
        let mut reads = constant::names(value).into_iter();
        // `None`, written for `null`, is said as such.
        let read = reads.find(|read| !above.contains(read) && given::meant_for(read).is_none());
        above.insert(name.as_str());
        let Some(read) = read else {
            continue;
        };
        let (names, circle) = read_in_turn(v, name);
        let (reads, hint) = if read == name || circle == Some(0) {
            from_itself(if read == name { &names[..1] } else { &names })
        } else if all.contains(read) {
            (
                format!("reads `{read}`, which has its value further down"),
                format!("write `{read}` above it"),
            )
        } else if v.computed.contains_key(read) {
            (
                format!("reads `{read}`, a `const` that is not computed then"),
                format!("declare `let {read} = ...` above it, or write the value of `{read}`"),
            )
        } else {
            no_constant(v, read)
        };
        let message = format!("`{name}` is computed when the program loads, and {reads}");
        v.emit_with_hint(Severity::Error, stmt.span, NOT_AT_LOAD, message, hint);
        if let Some(constant) = v.computed.get_mut(name) {
            constant.said = true;
        }
    }
}

/// The checks of `stmt`, a declaration or a `:=` of the program at `span`, once
/// those of its value are made, of which one refuses it when `refused`.
pub(super) fn check_declaration(v: &mut Validator, stmt: &Stmt, refused: bool, span: Span) {
    let (name, ty, value, at_load) = match stmt {
        Stmt::VarDecl {
            mutable,
            name,
            ty,
            value,
        } => (name, ty.as_ref().filter(|_| !mutable), value, true),
        Stmt::ConstDecl { name, ty, value } => (name, ty.as_ref(), value, false),
        Stmt::Assignment { name, value } => (name, None, value, true),
        _ => return,
    };
    // Its own constant, and not the first of two of one name.
    let computed = v.computed.get(name).filter(|of| of.span == span);
    let refused = refused || computed.is_some_and(|computed| computed.said);
    let without = match literal(value) {
        Ok(literal) => {
            if let Some(ty) = ty.filter(|ty| !refused && !may_be(v, &literal, ty, 0)) {
                let literal = quoted(&literal);
                let message = format!("`{name}` is declared `{ty}`, and {literal} is no `{ty}`");
                let hint = "write a value of that type, or take the type out".to_string();
                v.emit_with_hint(Severity::Error, span, ONE_NAME, message, hint);
            }
            return;
        }
        Err(NoLiteral::WithoutValue(part)) => Some(without_a_value(part)),
        Err(NoLiteral::Computed(e @ Expr::Lambda { .. })) => Some(Why::Without(
            format!("{} is a lambda, which has no value", quoted(e)),
            "write it where it is called, `xs.map(x => x + 1)`, or declare a function",
        )),
        Err(NoLiteral::Computed(_) | NoLiteral::TooLarge) => None,
    };
    // A `const` that nothing reads may have none.
    let without = without.filter(|_| at_load && !refused);
    if let Some(Why::Without(message, hint)) = &without {
        let (message, hint) = (message.clone(), (*hint).to_string());
        v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
    }
    let computed = v.computed.get_mut(name).filter(|of| of.span == span);
    if let (Some(computed), true) = (computed, refused || without.is_some()) {
        computed.said = true;
    }
}

/// Whether the number `e` has a fraction.
pub(super) fn is_a_fraction(e: &Expr) -> bool {
    matches!(args::literal(e), Some(Expr::Float(f)) if f.fract() != 0.0)
}

/// The most names of types that lead from one to the next: `type T = T` does
/// without end.
pub(super) const MOST_ALIASES: usize = 32;

/// Whether the literal `e` may be a value of type `ty`, to which `aliases` names
/// led. A number may be any number, a time or a duration, and a text a time or
/// a duration; `null` stands for no value. Nothing is said of a type that
/// nothing declares.
fn may_be(v: &Validator, e: &Expr, ty: &Type, aliases: usize) -> bool {
    let e = e.literal();
    let is = |e: &Expr, ty: &Type| may_be(v, e, ty, aliases);
    let number = matches!(e, Expr::Int(_) | Expr::Float(_) | Expr::Unary { .. });
    let text = matches!(e, Expr::Str(_));
    match (ty, e) {
        (_, Expr::Null) | (Type::Any | Type::Unknown | Type::Null | Type::Stream(_), _) => true,
        (Type::Optional(ty), e) => is(e, ty),
        // 5.0 is one, and 2.5 is not.
        (Type::Int, _) => number && !is_a_fraction(e),
        (Type::Float, _) => number,
        (Type::Bool, e) => matches!(e, Expr::Bool(_)),
        (Type::Str, _) => text,
        (Type::Timestamp, e) => number || text || matches!(e, Expr::Timestamp(_)),
        (Type::Duration, e) => number || text || matches!(e, Expr::Duration(_)),
        (Type::Array(ty), Expr::Array(items)) => items.iter().all(|item| is(item, ty)),
        (Type::Array(ty), Expr::Range { start, .. }) => is(start, ty),
        (Type::Tuple(types), Expr::Array(items)) => {
            items.iter().zip(types).all(|(item, ty)| is(item, ty))
        }
        (Type::Map(_, ty), Expr::Map(entries)) => entries.iter().all(|(_, item)| is(item, ty)),
        (Type::Record(_), Expr::Map(_)) => true,
        (Type::Array(_) | Type::Tuple(_) | Type::Map(..) | Type::Record(_), _) => false,
        (Type::Named(name), e) => match v.aliases.get(name) {
            Some(ty) => aliases == MOST_ALIASES || may_be(v, e, ty, aliases + 1),
            None => {
                let declared = v.symbols.types.contains_key(name) || v.declared.contains(name);
                !declared || matches!(e, Expr::Map(_))
            }
        },
    }
}

/// W018 on the constant `name`, once and at its declaration, where the program
/// reads it at `span` on `event`, whose type declares a field of that name, or
/// that of a source of the join whose match it is, or which holds under that name
/// the field of a step, `t_amount`: the constant is read. Whether an `.emit as T()`
/// gives the event on, as `is_given_on` says, and what is read has the type `T`.
pub(super) fn instead_of_a_field(
    v: &mut Validator,
    event: &Shape<'_>,
    is_given_on: bool,
    name: &str,
    span: Span,
) {
    let Some(&Constant { span: declared, .. }) = v.constants.get(name) else {
        return;
    };
    let said = |d: &Diagnostic| d.code == Some(A_FIELD_TOO) && d.span == declared;
    let declares = |event: &Shape<'_>| event.fields.declares(name);
    let side = event.sides().find(|side| declares(&side.event));
    let mut events = std::iter::once(event).chain(event.events_behind());
    let of = match side {
        Some(side) => Some(&*side.event),
        None => events.find(|event| declares(event)),
    };
    let step = event.held_of_a_step(name);
    if of.is_none() && step.is_none() || v.diagnostics.iter().any(said) {
        return;
    }
    let is = match (of.map(|of| of.fields.only_type()), step) {
        (Some(Some(ty)), _) => format!("a field of `event {ty}`"),
        (None, Some((alias, field))) => format!("the field `{field}` of the step `{alias}`"),
        _ => "a field of the event".to_string(),
    };
    let message =
        format!("`{name}` is a constant and {is}: a stream that reads `{name}` reads the constant");
    let mut hint = "rename one of them".to_string();
    match (side, of, step) {
        _ if is_given_on => {}
        (Some(side), ..) => hint += &format!("; `{}.{name}` gives the field", side.source),
        (_, None, Some((alias, field))) => {
            hint += &format!("; `{alias}.{field}` gives the field");
        }
        _ => {
            hint += &format!(
                "; `.select({name})` gives the field, and so does `e.{name}` where `e` is the \
                 alias of the event"
            );
        }
    }
    v.diagnostics.push(Diagnostic {
        severity: Severity::Warning,
        span: declared,
        message,
        code: Some(A_FIELD_TOO),
        hint: Some(hint),
        related: vec![RelatedSpan {
            span,
            message: format!("`{name}` is read here"),
        }],
    });
}

/// What a `name` alone, the value of a parameter of a connector, is when it is
/// that of no constant, and what to write. It may be a credential, and is
/// `said` in a topic alone.
pub(super) fn own_text(v: &Validator, name: &str, said: bool) -> (String, String) {
    let mut names: Vec<&str> = v.constants.keys().map(String::as_str).collect();
    names.sort_unstable();
    let near = did_you_mean(name, &names);
    if said {
        let text = quoted(&Expr::Str(name.into()));
        return (
            format!("nothing declares `{name}`, and the topic is the text `{name}`"),
            format!("write it between quotes, {text}{near}"),
        );
    }
    (
        "it holds a name that nothing declares, which is its own text".to_string(),
        format!("write the name between quotes{near}"),
    )
}
