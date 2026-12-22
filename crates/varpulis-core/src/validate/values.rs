//! The walk over every expression of a program, and the expressions whose
//! value is known at load to be none.
//!
//! Every statement, source, operator and expression is visited: a kind of
//! one added to the syntax does not compile until the walk says what it
//! holds. The calls are checked on the way ([`super::calls`]), where
//! [`super::shapes`] says what an expression can read.
//!
//! An operation on two literals that has no value has none on every event:
//! `9223372036854775807 + 1` is past the 64-bit integers,
//! `1.0e200 * 1.0e200` is past the floats, `1 / 0` divides by zero,
//! `1 << 64` shifts out every bit, `5s + 1` adds a number to a duration.
//! The constant folder leaves it as written, and at run time it drops every
//! event in a `.where()` and leaves its field out of every `.emit()`. It is
//! refused here (E062), with why.
//!
//! `is` compares with `null` and nothing else (E063): `x is null` holds when
//! `x` is null or the event does not carry it. `x == null` and `x != null`
//! are refused (E064): for an event without `x` they have no value, and a
//! `.where()` drops the event; an outer join leaves out every field of a
//! side with no match but its key, so `Payment.status == null` holds for no
//! unmatched order.

use super::calls::{self, At, Use};
use super::shapes::{Reads, Shapes};
use super::{args, called, given, Severity, Validator};
use crate::ast::{
    Arg, BinOp, Expr, FollowedByClause, Program, SelectItem, Stmt, StreamOp, UnaryOp,
};
use crate::span::Span;
use crate::{arith, Value};

/// An operation on literals that has no value.
pub(super) const NO_VALUE: &str = "E062";
/// The hint on a number that is read as an integer and equals none.
pub(super) const WRITE_AN_INTEGER: &str =
    "write an integer, here or in the constant that gives this value";
/// `is` with anything but `null` on its right.
const IS_TAKES_NULL: &str = "E063";
/// `==` or `!=` with `null`.
const COMPARED_WITH_NULL: &str = "E064";

/// The checks of every expression of `program`.
pub(super) fn check_program(v: &mut Validator, program: &Program) {
    let shapes = Shapes::of(program, &v.declared);
    let called = called::for_events(program, &shapes);
    // A statement of the program is read for no event, and a function may be
    // called for any: what a name of theirs holds is not looked at, but in
    // the body of a function called for the matches of a join.
    let anywhere = Reads::anywhere();
    let at = At::of(&anywhere);
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::FnDecl {
                name, params, body, ..
            } if called.contains_key(name.as_str()) => {
                let names = at.names(called::bound(params, body).into_iter());
                let at = at.called_for(&called[name.as_str()]);
                block(v, &shapes, body, at.binding(&names));
            }
            node => statement(v, &shapes, node, stmt.span, at),
        }
    }
}

/// The checks of `stmt`, whose expressions are read where `at` says, but for
/// those of a stream or a pattern.
fn statement(v: &mut Validator, shapes: &Shapes<'_>, stmt: &Stmt, span: Span, at: At<'_, '_>) {
    let given = |name| at.using(Use::Given(name));
    match stmt {
        Stmt::VarDecl { value, .. }
        | Stmt::ConstDecl { value, .. }
        | Stmt::Assignment { value, .. }
        | Stmt::Expr(value)
        | Stmt::Return(Some(value)) => expr(v, value, given(None), span),
        Stmt::FnDecl { body, .. } => block(v, shapes, body, at),
        Stmt::While { cond, body } => {
            expr(v, cond, at, span);
            block(v, shapes, body, at);
        }
        Stmt::For { var, iter, body } => {
            expr(v, iter, at, span);
            if is_no_integer(iter) {
                let number = args::render(iter);
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    NO_VALUE,
                    format!(
                        "`for {var} in {number}` runs no pass: `{number}` is no 64-bit integer, \
                         and a loop counts to one"
                    ),
                    WRITE_AN_INTEGER.to_string(),
                );
            }
            block(v, shapes, body, at);
        }
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => {
            expr(v, cond, at, span);
            for (c, _) in elif_branches {
                expr(v, c, at, span);
            }
            block(v, shapes, then_branch, at);
            for (_, branch) in elif_branches {
                block(v, shapes, branch, at);
            }
            if let Some(branch) = else_branch {
                block(v, shapes, branch, at);
            }
        }
        Stmt::Emit { fields, .. } => {
            for field in fields {
                expr(v, &field.value, given(Some(&field.name)), span);
            }
        }
        Stmt::StreamDecl {
            name,
            source,
            ops,
            op_spans,
            ..
        } => {
            let reads = shapes.stream(name, source, ops);
            for (e, reads) in &reads.source {
                expr(v, e, At::of(reads), span);
            }
            for key in &reads.keys {
                let written = key.at.and_then(|at| op_spans.get(at));
                given::check_key(v, key, written.copied().unwrap_or(span));
            }
            for (i, (op, reads)) in ops.iter().zip(&reads.ops).enumerate() {
                let op_span = op_spans.get(i).copied().unwrap_or(span);
                let at = At::of(reads);
                match op {
                    StreamOp::Select(items) => {
                        for item in items {
                            match item {
                                SelectItem::Field(field) => {
                                    given::check_field(v, field, at, op_span);
                                }
                                SelectItem::Alias(name, e) => {
                                    expr(v, e, at.using(Use::Given(Some(name))), op_span);
                                }
                            }
                        }
                    }
                    StreamOp::Emit { fields, .. } => {
                        for field in fields {
                            let at = at.using(Use::Given(Some(&field.name)));
                            expr(v, &field.value, at, op_span);
                        }
                    }
                    StreamOp::Print(_) | StreamOp::Log(_) | StreamOp::Tap(_) => {
                        for e in op.expressions() {
                            expr(v, e, at.using(Use::Given(None)), op_span);
                        }
                    }
                    op => {
                        for e in op.expressions() {
                            expr(v, e, at, op_span);
                        }
                    }
                }
                match op {
                    StreamOp::Aggregate(items) => {
                        for item in items {
                            by_zero(v, &item.expr, op_span);
                        }
                    }
                    StreamOp::FollowedBy(FollowedByClause {
                        monotonic: Some(trend),
                        ..
                    }) => given::check_field(v, trend.field(), at, op_span),
                    StreamOp::Alert(args) => {
                        for arg in args {
                            if let ("message", Expr::Str(text)) = (arg.name.as_str(), &arg.value) {
                                given::check_text(v, text, at, op_span);
                            }
                        }
                    }
                    StreamOp::To { params, .. } => given::check_topic(v, params, at, op_span),
                    _ => {}
                }
            }
        }
        Stmt::PatternDecl {
            expr: pattern,
            within,
            partition_by,
            ..
        } => {
            for (filter, reads) in &shapes.pattern(pattern) {
                expr(v, filter, At::of(reads), span);
            }
            for item in pattern.items() {
                if let Some(trend) = &item.monotonic {
                    let event = Reads::Event(shapes.event(&item.event_type));
                    given::check_field(v, trend.field(), At::of(&event), span);
                }
            }
            for e in within.iter().chain(partition_by.iter()) {
                expr(v, e, At::of(&Reads::AtLoad), span);
            }
        }
        Stmt::ConnectorDecl { .. }
        | Stmt::ContextDecl { .. }
        | Stmt::EventDecl { .. }
        | Stmt::TypeDecl { .. }
        | Stmt::Config { .. }
        | Stmt::Import { .. }
        | Stmt::ImportWasmFn { .. }
        | Stmt::Return(None)
        | Stmt::Break
        | Stmt::Continue => {}
    }
}

fn block(
    v: &mut Validator,
    shapes: &Shapes<'_>,
    body: &[crate::span::Spanned<Stmt>],
    at: At<'_, '_>,
) {
    for s in body {
        statement(v, shapes, &s.node, s.span, at);
    }
}

/// A literal's value, for an operation on literals.
fn literal(e: &Expr) -> Option<Value> {
    Some(match e {
        Expr::Int(n) => Value::Int(*n),
        Expr::Float(f) => Value::Float(*f),
        Expr::Str(s) => Value::Str(s.as_str().into()),
        Expr::Bool(b) => Value::Bool(*b),
        Expr::Null => Value::Null,
        Expr::Duration(ns) => Value::Duration(*ns),
        Expr::Timestamp(ns) => Value::Timestamp(*ns),
        _ => return None,
    })
}

const fn is_arithmetic(op: BinOp) -> bool {
    matches!(
        op,
        BinOp::Add
            | BinOp::Sub
            | BinOp::Mul
            | BinOp::Div
            | BinOp::Mod
            | BinOp::Pow
            | BinOp::BitAnd
            | BinOp::BitOr
            | BinOp::BitXor
            | BinOp::Shl
            | BinOp::Shr
    )
}

/// Whether `e` is a number that equals no 64-bit integer.
pub(super) fn is_no_integer(e: &Expr) -> bool {
    number(e).is_some_and(|number| number.as_exact_int().is_none())
}

/// The number that a literal, or arithmetic on some, gives.
fn number(e: &Expr) -> Option<Value> {
    use BinOp::{Add, Div, Mod, Mul, Pow, Sub};
    match e {
        Expr::Int(_) | Expr::Float(_) => literal(e),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => arith::negate(&number(expr)?),
        Expr::Binary {
            op: op @ (Add | Sub | Mul | Div | Mod | Pow),
            left,
            right,
        } => arith::binary(*op, &number(left)?, &number(right)?),
        _ => None,
    }
}

/// Why `left op right`, two literals, has no value.
fn why(op: BinOp, left: &Value, right: &Value) -> &'static str {
    use BinOp::{BitAnd, BitOr, BitXor, Shl, Shr};
    if matches!(op, BitAnd | BitOr | BitXor | Shl | Shr) {
        return match (left.as_exact_int(), right.as_exact_int()) {
            (Some(_), Some(by)) if matches!(op, Shl | Shr) && !(0..64).contains(&by) => {
                "an integer shifts by 0 to 63 places"
            }
            (Some(_), Some(_)) => "the result is past the 64-bit integers",
            _ => "the bit operators take two integers",
        };
    }
    match (op, left, right) {
        (BinOp::Div | BinOp::Mod, _, Value::Int(0)) => "a division by zero has no value",
        (BinOp::Div | BinOp::Mod, _, Value::Float(f)) if *f == 0.0 => {
            "a division by zero has no value"
        }
        (BinOp::Div | BinOp::Mod, _, Value::Duration(0)) => "a division by zero has no value",
        (BinOp::Pow, Value::Int(0), Value::Int(exponent)) if *exponent < 0 => {
            "zero to a power below zero has no value"
        }
        (_, Value::Int(_), Value::Int(_)) => "the result is past the 64-bit integers",
        // `powf` of a number below zero to a power that is not whole.
        (BinOp::Pow, base, Value::Float(exponent))
            if base.as_float().is_some_and(|b| b < 0.0) && exponent.fract() != 0.0 =>
        {
            "a number below zero to a power that is not whole is not a number"
        }
        (_, Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => {
            "the result is past the floats"
        }
        (_, Value::Timestamp(_), _) | (_, _, Value::Timestamp(_)) => {
            "a timestamp takes no arithmetic: compare it with another"
        }
        (_, Value::Duration(_), _) | (_, _, Value::Duration(_)) => {
            "a duration adds to a duration, and multiplies or divides by a number; the \
             result is not below zero nor past 292 years"
        }
        (BinOp::Add, _, _) => "`+` takes two numbers, two durations or two strings",
        _ => "the operator takes two numbers",
    }
}

/// E062 on a division by a literal zero in an aggregate's expression,
/// `count() / 0` or `sum(x / 0)`: it has no value on any window (M18).
/// It was 0 between two integers, and NaN with a float.
fn by_zero(v: &mut Validator, e: &Expr, span: Span) {
    match e {
        Expr::Binary { op, left, right } => {
            let zero = match literal(right) {
                Some(Value::Int(n)) => n == 0,
                Some(Value::Float(f)) => f == 0.0,
                _ => false,
            };
            // Between two literals, `expr` above refuses it already.
            if matches!(op, BinOp::Div | BinOp::Mod) && zero && literal(left).is_none() {
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    NO_VALUE,
                    format!(
                        "`{}` has no value: a division by zero has no value",
                        args::render(e)
                    ),
                    "an aggregate with no value is left out of every result".to_string(),
                );
            }
            by_zero(v, left, span);
            by_zero(v, right, span);
        }
        Expr::Unary { expr, .. } => by_zero(v, expr, span),
        Expr::Call { args, .. } => {
            for arg in args {
                let (Arg::Positional(e) | Arg::Named(_, e)) = arg;
                by_zero(v, e, span);
            }
        }
        _ => {}
    }
}

/// E063 on `e`, an `is` or an `is not` with something but `null` on its
/// right.
fn is_takes_null(v: &mut Validator, e: &Expr, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        IS_TAKES_NULL,
        format!("`{}`: `is` compares with `null` only", args::render(e)),
        "write `x is null` or `x is not null`; to compare two values, use `==`".to_string(),
    );
}

/// What to write in place of a comparison of `tested` with `null`, where
/// `at` says. A source of a join has no value on its own: its key says
/// whether the match has an event of it.
fn is_null(v: &Validator, tested: &Expr, is: &str, at: At<'_, '_>) -> String {
    if let Some((source, key)) = given::key_of_a_source(v, tested, at) {
        return format!(
            "write {}: `{source}` is a source of the join, and its key is null where the match \
             has no event of it",
            given::quoted(&format!("{key} {is} null"))
        );
    }
    let written = args::render(tested);
    format!(
        "write `{written} {is} null`: `is` holds or fails on every event, and `{written} is null` \
         holds when the event does not carry it"
    )
}

/// The checks of `e`, read where `at` says, and of every expression it
/// holds.
fn expr(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) {
    let said = v.diagnostics.len();
    calls::check(v, e, at, span);
    let refused = v.diagnostics.len() > said;
    if given::check(v, e, at, span) {
        return;
    }
    let within = at.within(v, e, refused);
    match e {
        Expr::Binary { op, left, right } => {
            if is_arithmetic(*op) {
                if let (Some(l), Some(r)) = (literal(left), literal(right)) {
                    if arith::binary(*op, &l, &r).is_none() {
                        v.emit_with_hint(
                            Severity::Error,
                            span,
                            NO_VALUE,
                            format!("`{}` has no value: {}", args::render(e), why(*op, &l, &r)),
                            "an expression with no value drops every event in a `.where()` \
                             and leaves its field out of every `.emit()`"
                                .to_string(),
                        );
                    }
                }
            }
            if matches!(op, BinOp::Eq | BinOp::NotEq)
                && (matches!(**left, Expr::Null) || matches!(**right, Expr::Null))
            {
                let tested = if matches!(**right, Expr::Null) {
                    left
                } else {
                    right
                };
                let is = if *op == BinOp::Eq { "is" } else { "is not" };
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    COMPARED_WITH_NULL,
                    format!(
                        "`{}`: for an event that does not carry the value, `==` and `!=` with \
                         `null` have no value, and a `.where()` drops the event",
                        args::render(e)
                    ),
                    is_null(v, tested, is, at),
                );
            }
            if *op == BinOp::Is && !matches!(**right, Expr::Null) {
                is_takes_null(v, e, span);
            }
            expr(v, left, within, span);
            expr(v, right, within, span);
        }
        // `x is not 3` is `not (x is 3)`: quoted as written.
        Expr::Unary {
            op: UnaryOp::Not,
            expr: inner,
        } if matches!(&**inner, Expr::Binary { op: BinOp::Is, right, .. } if !matches!(**right, Expr::Null)) =>
        {
            is_takes_null(v, e, span);
            if let Expr::Binary { left, right, .. } = &**inner {
                expr(v, left, within, span);
                expr(v, right, within, span);
            }
        }
        Expr::Unary { op, expr: inner } => {
            let none = match (op, literal(inner)) {
                (UnaryOp::Neg, Some(value)) => arith::negate(&value).is_none(),
                (UnaryOp::BitNot, Some(value)) => arith::bit_not(&value).is_none(),
                _ => false,
            };
            if none {
                let what = match op {
                    UnaryOp::Neg => {
                        "`-` negates an integer or a float, and the least integer has no negation"
                    }
                    _ => "`~` takes an integer",
                };
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    NO_VALUE,
                    format!("`{}` has no value: {what}", args::render(e)),
                    "an expression with no value drops every event in a `.where()` and \
                     leaves its field out of every `.emit()`"
                        .to_string(),
                );
            }
            expr(v, inner, within, span);
        }
        Expr::Call { func, args } => {
            match func.as_ref() {
                // A method, of the value before the dot.
                Expr::Member { expr: of, .. } | Expr::OptionalMember { expr: of, .. } => {
                    expr(v, of, within, span);
                }
                // The name of the function.
                Expr::Ident(_) => {}
                func => expr(v, func, within, span),
            }
            for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                expr(v, arg, within, span);
            }
        }
        Expr::Member { expr: inner, .. } | Expr::OptionalMember { expr: inner, .. } => {
            expr(v, inner, within, span);
        }
        Expr::Index { expr: inner, index } => {
            expr(v, inner, within, span);
            expr(v, index, within, span);
        }
        Expr::Slice {
            expr: inner,
            start,
            end,
        } => {
            expr(v, inner, within, span);
            for bound in start.iter().chain(end.iter()) {
                expr(v, bound, within, span);
            }
        }
        Expr::Array(items) => {
            for item in items {
                expr(v, item, within, span);
            }
        }
        Expr::Map(entries) => {
            for (key, value) in entries {
                expr(v, value, within.using(Use::Given(Some(key))), span);
            }
        }
        Expr::Lambda { params, body } => {
            let bound = at.parameters(v, params);
            expr(v, body, within.binding(&bound), span);
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            expr(v, cond, within.using(Use::Read), span);
            expr(v, then_branch, within, span);
            expr(v, else_branch, within, span);
        }
        Expr::Coalesce {
            expr: inner,
            default,
        } => {
            expr(v, inner, within, span);
            expr(v, default, within, span);
        }
        Expr::Range { start, end, .. } => {
            expr(v, start, within, span);
            expr(v, end, within, span);
        }
        Expr::Block { stmts, result } => {
            let bound = within.names(stmts.iter().map(|(name, ..)| name.as_str()));
            for (_, _, value, _) in stmts {
                expr(v, value, within.binding(&bound), span);
            }
            expr(v, result, within.binding(&bound), span);
        }
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}
    }
}
