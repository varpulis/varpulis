//! What the constants of a program say of themselves, and the reads of one
//! that has no value to give.
//!
//! The parser puts the value of a `let` or a `const` in the place of its name
//! when its text says what the value is: literals, other constants and
//! operators on them ([`crate::constant`]). One that is computed otherwise,
//! `let SITE = upper("eu")`, or `base + 1` where `base` is a `var`, has no value
//! where a stream, a function or an operator reads it: it is refused then, at
//! its declaration, which is what to change (E055). One that nothing reads may
//! be anything.
//!
//! The engine computes the value of each `let`, `var` and `:=` of the program
//! when it loads it, in the order they are written, and that of no `const`. One
//! that reads a name without a value yet is refused (E061), and so is one that
//! has no value (E062).

use std::borrow::Cow;
use std::collections::HashSet;

use super::args::render;
use super::kinds::quoted;
use super::suggest::did_you_mean;
use super::{given, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{Expr, Program, Stmt};
use crate::constant::{self, NoLiteral, MOST_VALUES};
use crate::span::{Span, Spanned};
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
const A_FIELD_TOO: &str = "W018";

/// A `let` or a `const` that holds a literal.
#[derive(Debug, Clone, Copy)]
pub(super) struct Constant {
    /// Its declaration.
    pub(super) span: Span,
    /// Whether a parameter of a connector can hold its value: not null, a
    /// timestamp nor a range, nor a list or a map of them.
    pub(super) fits_a_parameter: bool,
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
            let fits_a_parameter = fits_a_parameter(&literal);
            let constant = Constant {
                span,
                fits_a_parameter,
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

/// What the declaration of the constant `name` in `program` gives it.
pub(super) fn declared<'p>(program: &'p Program, name: &str) -> Option<&'p Expr> {
    let of_the_name = |stmt: &'p Spanned<Stmt>| match &stmt.node {
        Stmt::VarDecl {
            mutable: false,
            name: declared,
            value,
            ..
        }
        | Stmt::ConstDecl {
            name: declared,
            value,
            ..
        } => (declared == name).then_some(value),
        _ => None,
    };
    program.statements.iter().find_map(of_the_name)
}

/// Whether a parameter of a connector can hold the literal `e`.
fn fits_a_parameter(e: &Expr) -> bool {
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
                "write the lambda where `{to_change}` is read, or a function, \
                 `fn {to_change}(x: int) -> int:`"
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
    let mut names: Vec<&str> = v.symbols.variables.keys().map(String::as_str).collect();
    names.sort_unstable();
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

/// The most names of types that lead from one to the next: `type T = T` does
/// without end.
const MOST_ALIASES: usize = 32;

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
        (Type::Int | Type::Float, _) => number,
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

/// W018 on each constant with the name of a field that an event declares: a
/// stream reads the constant under it.
pub(super) fn named_as_a_field(v: &mut Validator, program: &Program) {
    let mut said = HashSet::new();
    for stmt in &program.statements {
        let Stmt::EventDecl { name, fields, .. } = &stmt.node else {
            continue;
        };
        for field in fields {
            let constant = v.constants.get(&field.name).map(|constant| constant.span);
            let Some(span) = constant.filter(|_| said.insert(&field.name)) else {
                continue;
            };
            let read = render(&Expr::Ident(field.name.clone()));
            let message = format!(
                "`{read}` is a constant and a field of `event {name}`: a stream that reads \
                 `{read}` reads the constant"
            );
            let hint = format!(
                "rename one of them; `.select({read})` gives the field, and so does `e.{read}` \
                 after `{name} as e`"
            );
            v.emit_with_hint(Severity::Warning, span, A_FIELD_TOO, message, hint);
        }
    }
}

/// What a `name` alone, the value of a parameter of a connector, is when it is
/// that of no constant, and what to write. It may be a credential, and is
/// `said` in a topic alone.
pub(super) fn own_text(v: &Validator, name: &str, said: bool) -> (String, String) {
    let mut names: Vec<&str> = v.constants.keys().map(String::as_str).collect();
    names.sort_unstable();
    let near = did_you_mean(name, &names);
    if said {
        let text = quoted(&Expr::Str(name.to_string()));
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
