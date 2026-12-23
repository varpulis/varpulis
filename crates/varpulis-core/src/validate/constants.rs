//! What the constants of a program say of themselves, and the reads of one
//! that has no value to give.
//!
//! The parser puts the value of a `let` or a `const` in the place of its name
//! when its text says what the value is: literals, other constants and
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
use std::collections::{BTreeSet, HashSet};

use super::args::{self, render};
use super::kinds::quoted;
use super::shapes::Shape;
use super::suggest::did_you_mean;
use super::{given, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Expr, Program, Stmt};
use crate::constant::{self, cut_division, NoLiteral, MOST_VALUES};
use crate::span::Span;
use crate::types::Type;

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
    /// The literal, which the parser has put in the place of its name.
    pub(super) value: Expr,
    /// What its declaration says, when a division there leaves a fraction out:
    /// `95 / 100`.
    cut: Option<Expr>,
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

/// The literal that `e` stands for ([`constant::literal`]).
fn literal(e: &Expr) -> Result<Cow<'_, Expr>, NoLiteral<'_>> {
    let mut room = MOST_VALUES;
    constant::literal(e, &mut room)
}

/// Takes in the constant `name`, which the program declares at `span`.
pub(super) fn declare(v: &mut Validator, name: &str, value: &Expr, span: Span) {
    let why = match literal(value) {
        Ok(literal) => {
            let constant = Constant {
                span,
                value: literal.into_owned(),
                cut: cut_division(value).map(|_| value.clone()),
            };
            v.constants.insert(name.to_string(), constant);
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

/// The constants that the text at `span` names, in the order it names them.
fn named_at(v: &Validator, span: Span) -> impl Iterator<Item = (&String, &Constant)> {
    named_in(v, v.snippet(span).unwrap_or_default())
}

/// Those that `text` names, each once.
fn named_in<'v>(
    v: &'v Validator,
    text: &'v str,
) -> impl Iterator<Item = (&'v String, &'v Constant)> {
    let mut seen = HashSet::new();
    let names = text.split(|c: char| !(c.is_alphanumeric() || c == '_'));
    let names = names.filter(move |name| seen.insert(*name));
    names.filter_map(|name| v.constants.get_key_value(name))
}

/// The division that leaves a fraction out of `second`, an argument of `name` in
/// the statement at `span`: it is written there, or in the declaration of the
/// constant that is written there. With the names it is written with.
pub(super) fn cut_argument(
    v: &Validator,
    name: &str,
    second: &Expr,
    span: Span,
) -> Option<(Expr, Expr)> {
    let (cut, at) = if let Some(cut) = cut_division(second) {
        (cut, span)
    } else {
        let text = v.snippet(span)?;
        let mut calls = text.match_indices(name).filter_map(|(at, _)| {
            let args = text[at + name.len()..].trim_start().strip_prefix('(')?;
            let mut open = 1;
            let end = args.find(|c| {
                open += i32::from(c == '(') - i32::from(c == ')');
                open == 0
            })?;
            let mut constants = named_in(v, &args[..end]);
            constants.find_map(|(_, of)| Some((cut_division(of.cut.as_ref()?)?, of)))
        });
        let (cut, of) = calls.find(|(_, of)| of.value == *second)?;
        (cut, of.span)
    };
    Some((cut.clone(), as_named(v, cut, at)))
}

/// W063 where a division of integers leaves a fraction out of `arg`, a duration or
/// a count of events that `written` reads once, when the program loads. It is
/// written there, or in the declaration of the constant that is written there.
pub(super) fn warn_of_a_cut(v: &mut Validator, arg: &Expr, written: &str, span: Span) {
    let there = cut_division(arg).map(|_| (arg, span));
    let held = || {
        let mut held = named_at(v, span).filter(|(_, of)| of.value == *arg);
        held.find_map(|(_, of)| Some((of.cut.as_ref()?, of.span)))
    };
    let Some((whole, at)) = there.or_else(held) else {
        return;
    };
    let Some(cut) = cut_division(whole) else {
        return;
    };
    let named = |cut: &Expr| as_named(v, cut, at);
    let meant = args::literal(&exact(whole, &Expr::clone));
    let hint = match meant {
        meant if meant == args::literal(whole) => return,
        // A number of events.
        Some(Expr::Float(n)) if n.fract() == 0.0 || n < 1.0 => format!("write `{}`", n.ceil()),
        Some(Expr::Float(n)) => format!("write `{}` or `{}`", n.floor(), n.ceil()),
        _ => format!("write {}", quoted(&exact(whole, &named))),
    };
    let value = args::literal(cut).unwrap_or_else(|| cut.clone());
    let message = format!(
        "`{}`: {} is {}, since two integers divide as integers",
        written.replace("{}", &render(whole)),
        quoted(&named(cut)),
        render(&value)
    );
    v.emit_with_hint(Severity::Warning, span, CUT_AT_LOAD, message, hint);
}

/// `e` with the fraction that its divisions of integers leave out:
/// `3 / 2.0 * 10s` for `3 / 2 * 10s`. `named` puts names in such a division.
fn exact(e: &Expr, named: &dyn Fn(&Expr) -> Expr) -> Expr {
    let Expr::Binary { op, left, right } = e else {
        return e.clone();
    };
    let side = |side: &Expr, whole: Expr| match cut_division(side) {
        Some(_) => exact(side, named),
        None => whole,
    };
    let is_cut = cut_division(e).is_some_and(|cut| std::ptr::eq(cut, e));
    let sides = match (named(e), args::number(right)) {
        (Expr::Binary { left: name, .. }, Some(by)) if is_cut => {
            (side(left, *name), side(right, Expr::Float(by)))
        }
        _ => (exact(left, named), exact(right, named)),
    };
    Expr::Binary {
        op: *op,
        left: Box::new(sides.0),
        right: Box::new(sides.1),
    }
}

/// `e`, an operation on two literals, with the names that the text at `span` has
/// in their place.
fn as_named(v: &Validator, e: &Expr, span: Span) -> Expr {
    let Expr::Binary { op, left, right } = e else {
        return e.clone();
    };
    let text = v.snippet(span).unwrap_or_default();
    let forms = |of: &Expr| -> Vec<Expr> {
        let named = named_in(v, text).filter(|(_, constant)| constant.value == *of);
        let named = named.map(|(name, _)| Expr::Ident(name.clone()));
        named.chain([of.clone()]).collect()
    };
    let rights = forms(right);
    let each = forms(left).into_iter().flat_map(|left| {
        let with = move |right: &Expr| Expr::Binary {
            op: *op,
            left: Box::new(left.clone()),
            right: Box::new(right.clone()),
        };
        rights.iter().map(with).collect::<Vec<_>>()
    });
    let mut each = each.filter(|e| text.contains(&render(e)));
    each.next().unwrap_or_else(|| e.clone())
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
            (expr, Expr::Str(member.as_str().into()))
        }
        Expr::Index { expr, index } => (expr, (**index).clone()),
        _ => return,
    };
    let written = as_written(v, of, e, span);
    let path = written.as_ref().unwrap_or(e);
    let whole = match path {
        Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. }
        | Expr::Index { expr, .. } => quoted(expr),
        _ => return,
    };
    let mut room = MOST_VALUES;
    let (why, hint) = match (constant::value(of, &mut room), &key) {
        (Ok(Expr::Map(entries)), Expr::Str(key)) => {
            let names: Vec<&str> = entries.iter().map(|(name, _)| name.as_str()).collect();
            let near = did_you_mean(key, &names);
            (
                format!("{whole} has no entry `{key}`"),
                format!("its entries are `{}`{near}", names.join(", ")),
            )
        }
        (Ok(Expr::Array(items)), Expr::Int(_)) => (
            format!("{whole} holds {} values", items.len()),
            "an index is a place in the list, from 0, or from the end below 0".to_string(),
        ),
        (Ok(value), _) => (
            format!("{whole} is {}", quoted(&value)),
            "a map has a value for its keys, a list and a text for a place in them".to_string(),
        ),
        (Err(_), _) => return,
    };
    let message = format!("{} has no value: {why}", quoted(path));
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// `e`, a path from the literal `of`, as the statement at `span` writes it when a
/// constant holds `of`: `LIMITS.hihg`, `SITES.eu.prot`.
fn as_written(v: &Validator, of: &Expr, e: &Expr, span: Span) -> Option<Expr> {
    /// The path from `at`, which holds `value`, to `of`.
    fn path_to(of: &Expr, value: &Expr, at: Expr) -> Option<Expr> {
        if value == of {
            return Some(at);
        }
        let next = |value: &Expr, key: Expr| {
            let expr = Box::new(at.clone());
            let at = match key {
                Expr::Str(member) => Expr::Member {
                    expr,
                    member: member.to_string(),
                },
                index => Expr::Index {
                    expr,
                    index: Box::new(index),
                },
            };
            path_to(of, value, at)
        };
        match value {
            Expr::Map(entries) => {
                let mut entries = entries.iter();
                entries.find_map(|(key, value)| next(value, Expr::Str(key.as_str().into())))
            }
            Expr::Array(items) => {
                let mut items = items.iter().zip(0..);
                items.find_map(|(value, place)| next(value, Expr::Int(place)))
            }
            _ => None,
        }
    }
    let paths = named_at(v, span).filter_map(|(name, constant)| {
        let whole = path_to(of, &constant.value, Expr::Ident(name.clone()))?;
        let mut path = e.clone();
        if let Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. }
        | Expr::Index { expr, .. } = &mut path
        {
            **expr = whole;
        }
        Some(path)
    });
    // Of two that hold the same, the one whose path the text has.
    let text = v.snippet(span).unwrap_or_default();
    paths.min_by_key(|path| !text.contains(&render(path)))
}

/// Whether a parameter of a connector can hold the literal `e`: neither null, a
/// timestamp nor a range, nor a list or a map of them.
pub(super) fn fits_a_parameter(e: &Expr) -> bool {
    let mut fits = !matches!(e, Expr::Null | Expr::Timestamp(_) | Expr::Range { .. });
    e.each_child(&mut |child| fits &= fits_a_parameter(child));
    fits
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
    Why::Without(format!("{} has no value", quoted(part)), hint)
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

/// W018, once and at its declaration, on each constant that the text at `span`
/// names bare, where `event` is read and its type declares a field of that name:
/// the constant is read. Not on one of `kept`, the names of a `.select(k)`.
pub(super) fn instead_of_a_field(v: &mut Validator, event: &Shape<'_>, kept: &[&str], span: Span) {
    let text = v.snippet(span).unwrap_or_default();
    let mut kept = kept.to_vec();
    let read = bare_names(text).into_iter().filter(|name| {
        // The field, once.
        if let Some(field) = kept.iter().position(|kept| kept == name) {
            kept.swap_remove(field);
            return false;
        }
        event.fields.declares(name) && v.constants.contains_key(*name)
    });
    let read: BTreeSet<String> = read.map(String::from).collect();
    for name in read {
        let declared = v.constants[&name].span;
        let said = |d: &Diagnostic| d.code == Some(A_FIELD_TOO) && d.span == declared;
        if v.diagnostics.iter().any(said) {
            continue;
        }
        let read = render(&Expr::Ident(name));
        let of = event.fields.only_type();
        let of = of.map_or_else(|| "the event".to_string(), |ty| format!("`event {ty}`"));
        let message = format!(
            "`{read}` is a constant and a field of {of}: a stream that reads `{read}` reads the \
             constant"
        );
        let hint = format!(
            "rename one of them; `.select({read})` gives the field, and so does `e.{read}` where \
             `e` is the alias of the event"
        );
        v.diagnostics.push(Diagnostic {
            severity: Severity::Warning,
            span: declared,
            message,
            code: Some(A_FIELD_TOO),
            hint: Some(hint),
            related: vec![RelatedSpan {
                span,
                message: format!("`{read}` is read here"),
            }],
        });
    }
}

/// The names that `text` reads alone: not `k` in `e.k`, in `k: e.k`, in a text or
/// in a comment.
fn bare_names(text: &str) -> Vec<&str> {
    let is_name = |c: char| c.is_alphanumeric() || c == '_';
    let mut names = Vec::new();
    let mut before = ' ';
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        let up_to = |end: Option<usize>| end.map_or(rest.len(), |end| end + first.len_utf8());
        let inside = &rest[first.len_utf8()..];
        let length = match first {
            '"' | '\'' => up_to(inside.find(first)) + usize::from(inside.contains(first)),
            '#' => up_to(inside.find('\n')),
            _ if is_name(first) => {
                let length = rest.find(|c| !is_name(c)).unwrap_or(rest.len());
                let is_given = rest[length..].trim_start().starts_with(':');
                if before != '.' && !is_given {
                    names.push(&rest[..length]);
                }
                length
            }
            _ => first.len_utf8(),
        };
        if !first.is_whitespace() {
            before = first;
        }
        rest = &rest[length..];
    }
    names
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
