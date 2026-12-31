//! The walk over every expression of a program, and the expressions whose
//! value is known at load to be none.
//!
//! Every statement, source, operator and expression is visited: a kind of
//! one added to the syntax does not compile until the walk says what it
//! holds. The calls are checked on the way ([`super::calls`]), where
//! [`super::shapes`] says what an expression can read, and so are the
//! conditions, the operands and the operations, by what each can be
//! ([`super::kinds`]). The statements of a function are read by
//! [`super::bodies`].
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

use std::collections::{BTreeMap, BTreeSet};

use super::called::{self, Called};
use super::calls::{self, At, Mode, Use};
use super::clashes::Clashes;
use super::kinds::{LeftOut, WITHOUT_A_VALUE};
use super::shapes::{Reads, Shapes};
use super::{args, bodies, constants, given, kinds, names, Severity, Validator};
use crate::ast::{
    Arg, BinOp, Expr, FollowedByClause, MonotonicOp, Program, SelectItem, Stmt, StreamOp,
    StreamSource, UnaryOp,
};
use crate::span::{Span, Spanned};
use crate::{arith, beside, constant, Value};

/// An operation that has no value.
pub(super) const NO_VALUE: &str = "E062";
/// The hint on a number that is read as an integer and equals none.
pub(super) const WRITE_AN_INTEGER: &str =
    "write an integer, here or in the constant that gives this value";
/// `is` with anything but `null` on its right.
const IS_TAKES_NULL: &str = "E063";
/// `==` or `!=` with `null`.
const COMPARED_WITH_NULL: &str = "E064";
/// Two values under one name, of which one is kept ([`super::outputs`]).
const GIVEN_TWICE: &str = "E049";

/// The functions of the program that reach an `emit`, each with the one whose
/// `emit` it is ([`super::results::functions_that_emit`]).
type Emitting<'p> = BTreeMap<&'p str, &'p str>;

/// The checks of the value of each `let`, `const` and `var` of `program`, before
/// those of what reads them: what is wrong in one is told at its declaration.
pub(super) fn check_declarations(v: &mut Validator, program: &Program, emitting: &Emitting<'_>) {
    for stmt in &program.statements {
        if let Stmt::ConstDecl { value, .. } | Stmt::VarDecl { value, .. } = &stmt.node {
            declaration(v, emitting, stmt, value);
        }
    }
}

/// The checks of every other expression of `program`.
pub(super) fn check_program<'p>(
    v: &mut Validator,
    program: &'p Program,
    shapes: &Shapes<'p>,
    emitting: &Emitting<'_>,
) {
    let called = called::of_functions(v, program, shapes);
    let mut clashes = Clashes::of(v, program, shapes);
    for stmt in &program.statements {
        statement(v, shapes, &mut clashes, emitting, &called, stmt);
    }
}

/// The checks of `value`, that of the declaration or of the `:=` that `stmt` is.
/// It is computed for no event: what a name there holds is not looked at.
fn declaration(v: &mut Validator, emitting: &Emitting<'_>, stmt: &Spanned<Stmt>, value: &Expr) {
    let said = v.diagnostics.len();
    let anywhere = Reads::anywhere();
    let at = At::of(&anywhere).unheard(emitting);
    // What the declaration of a constant writes.
    let value = match value {
        Expr::Constant(constant) => constant.written(),
        value => value,
    };
    expr(v, value, at.using(Use::Given(None)), stmt.span);
    let refused = is_refused(v, said);
    constants::check_declaration(v, &stmt.node, refused, stmt.span);
}

/// The checks of `stmt`, a statement of the program, where the functions of
/// `emitting` reach an `emit`: a `.process()` gives its event, and nothing
/// else does. `called` says where each is called.
fn statement<'p>(
    v: &mut Validator,
    shapes: &Shapes<'p>,
    clashes: &mut Clashes<'p>,
    emitting: &Emitting<'_>,
    called: &BTreeMap<&str, Called<'_>>,
    stmt: &'p Spanned<Stmt>,
) {
    let span = stmt.span;
    match &stmt.node {
        // Their values are checked before ([`check_declarations`]).
        Stmt::VarDecl { .. } | Stmt::ConstDecl { .. } => {}
        Stmt::Assignment { value, .. } => declaration(v, emitting, stmt, value),
        Stmt::FnDecl {
            name, params, body, ..
        } => {
            let named = params.iter().map(|p| p.name.as_str());
            bodies::parameters(v, &format!("function '{name}'"), named, span);
            let called = called.get(name.as_str());
            bodies::check(v, params, body, emitting, called);
        }
        Stmt::StreamDecl {
            name,
            source,
            ops,
            op_spans,
            ..
        } => {
            let reads = shapes.stream(v, name, source, ops);
            let events = names::of_the_events(source, ops);
            let is_off = kinds::turned_off(v, source, ops);
            for (e, reads) in &reads.source {
                let at = At::of(reads).left_out_when(is_off).over(&events);
                let at = at.unheard(emitting);
                let place = match (reads, source) {
                    (Reads::Step(step), _) => step.place(),
                    (Reads::Event(_), StreamSource::IdentWithFilterAndAlias { name, .. }) => {
                        format!("the `where` of '{name}'")
                    }
                    (Reads::Event(_), _) => "the `.where()` of a branch".to_string(),
                    (Reads::Item(_) | Reads::AtLoad, _) => {
                        expr(v, e, at, span);
                        continue;
                    }
                };
                filter(v, clashes, e, at, &place, span);
            }
            for key in &reads.keys {
                let written = key.at.and_then(|at| op_spans.get(at));
                given::check_key(v, key, written.copied().unwrap_or(span));
            }
            // The events that the first operator gets: of a join, its matches.
            let matched = reads.gets.first().cloned().map(Reads::Event);
            for (i, op) in ops.iter().enumerate() {
                let op_span = op_spans.get(i).copied().unwrap_or(span);
                let read_as = |reads| {
                    let at = At::of(reads).left_out_when(is_off).over(&events);
                    match op {
                        StreamOp::Process(_) => at,
                        _ => at.unheard(emitting),
                    }
                };
                let (all, reads) = (&reads, reads.of(i));
                let at = read_as(reads);
                match op {
                    StreamOp::Select(items) => {
                        for item in items {
                            match item {
                                SelectItem::Field(field) => {
                                    if !clashes.refuse_field(v, field, at, op_span) {
                                        given::check_field(v, field, at, op_span);
                                    }
                                }
                                SelectItem::Alias(name, e) => {
                                    let at = at.using(Use::Given(Some(name)));
                                    read(v, clashes, e, at, op_span);
                                }
                            }
                        }
                    }
                    StreamOp::Emit { fields, .. } => {
                        for field in fields {
                            let at = at.using(Use::Given(Some(&field.name)));
                            read(v, clashes, &field.value, at, op_span);
                        }
                    }
                    StreamOp::Print(_) | StreamOp::Log(_) | StreamOp::Tap(_) => {
                        for e in op.expressions() {
                            read(v, clashes, e, at.using(Use::Given(None)), op_span);
                        }
                    }
                    StreamOp::Where(e) => {
                        let place = match reads {
                            Reads::Step(step) => step.place(),
                            _ => "the `.where()`".to_string(),
                        };
                        filter(v, clashes, e, at.filtering(), &place, op_span);
                    }
                    StreamOp::Having(e) => {
                        filter(v, clashes, e, at, "the `.having()`", op_span);
                    }
                    StreamOp::To { params, .. } => {
                        if !clashes.refuse_in_a_topic(v, params, at, op_span) {
                            given::check_topic(v, params, at, op_span);
                        }
                    }
                    StreamOp::Alert(args) => {
                        for arg in args {
                            if clashes.refuse(v, &arg.value, at, op_span) {
                                continue;
                            }
                            expr(v, &arg.value, at, op_span);
                            let text = args::message(arg);
                            let text =
                                text.filter(|text| !clashes.refuse_in_a_text(v, text, at, op_span));
                            if let Some(text) = text {
                                given::check_text(v, text, at, op_span);
                            }
                        }
                    }
                    StreamOp::Enrich(spec) => {
                        read(v, clashes, &spec.key_expr, at, op_span);
                        // Those are read when the program loads.
                        let others = [&spec.cache_ttl, &spec.timeout, &spec.fallback];
                        for e in others.into_iter().flatten() {
                            expr(v, e, at, op_span);
                        }
                    }
                    op => {
                        for e in op.expressions() {
                            let reads = all.of_the(e, i);
                            let at = read_as(reads);
                            match reads {
                                // The `where` of a `->`, of an `until` or of a `.not()`.
                                Reads::Step(step) => {
                                    filter(v, clashes, e, at, &step.place(), op_span);
                                }
                                _ => read(v, clashes, e, at, op_span),
                            }
                        }
                    }
                }
                // `.on()` is read on no event, and its fields are those of the
                // sources: what they are declared says how the keys are read
                // ([`super::join::key_time`]).
                if let (StreamOp::On(on), Some(matched)) = (op, &matched) {
                    on_keys(v, on, At::of(matched));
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
                    }) => check_trend(v, trend, at, op_span),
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
            let events = names::of_the_steps(pattern);
            let is_off = kinds::never_matches(v, pattern);
            for (e, reads) in &shapes.pattern(pattern, partition_by.as_ref()) {
                if let Reads::Step(step) = reads {
                    let at = At::of(reads).left_out_when(is_off).over(&events);
                    filter(v, clashes, e, at.unheard(emitting), &step.place(), span);
                }
            }
            for item in pattern.items() {
                if let Some(trend) = &item.monotonic {
                    let event = Reads::Event(shapes.event(&item.event_type));
                    check_trend(v, trend, At::of(&event).over(&events), span);
                }
            }
            for e in within.iter().chain(partition_by.iter()) {
                expr(v, e, At::of(&Reads::AtLoad).over(&events), span);
            }
        }
        Stmt::ConnectorDecl { .. }
        | Stmt::ContextDecl { .. }
        | Stmt::EventDecl { .. }
        | Stmt::TypeDecl { .. }
        | Stmt::Config { .. }
        | Stmt::Import { .. }
        | Stmt::ImportWasmFn { .. } => {}
        // The grammar reads these in the body of a function alone.
        Stmt::Expr(_)
        | Stmt::If { .. }
        | Stmt::For { .. }
        | Stmt::While { .. }
        | Stmt::Return(_)
        | Stmt::Break
        | Stmt::Continue
        | Stmt::Emit { .. } => {
            bodies::check(v, &[], std::slice::from_ref(stmt), emitting, None);
        }
    }
}

/// The checks of `trend`, `.increasing(x)`, whose field is read where `at` says.
fn check_trend(v: &mut Validator, trend: &MonotonicOp, at: At<'_, '_>, span: Span) {
    given::check_trend(v, trend.field(), at, span);
    let field = Expr::Ident(trend.field().to_string());
    if let Some(declared) = kinds::declared_time(v, &field, at) {
        v.of_times.keep_trend(trend, declared);
    }
}

/// The checks of `e`, read by an operator of a stream: of one that names a
/// result by the name of a constant, nothing more is said.
fn read<'p>(v: &mut Validator, clashes: &mut Clashes<'p>, e: &Expr, at: At<'_, 'p>, span: Span) {
    if !clashes.refuse(v, e, at, span) {
        expr(v, e, at, span);
    }
}

/// The checks of `e`, the condition of `place` ([`kinds::filter`]).
fn filter<'p>(
    v: &mut Validator,
    clashes: &mut Clashes<'p>,
    e: &Expr,
    at: At<'_, 'p>,
    place: &str,
    span: Span,
) {
    let said = v.diagnostics.len();
    read(v, clashes, e, at, span);
    if !is_refused(v, said) {
        kinds::filter(v, e, at, place, span);
    }
}

/// Whether an error is one of the diagnostics from `said` on.
fn is_refused(v: &Validator, said: usize) -> bool {
    let mut since = v.diagnostics[said..].iter();
    since.any(|d| d.severity == Severity::Error)
}

/// A literal's value, for an operation on literals.
fn literal(e: &Expr) -> Option<Value> {
    Some(match e.literal() {
        Expr::Int(n) => Value::Int(*n),
        Expr::Float(f) => Value::Float(*f),
        Expr::Str(s) => Value::Str(s.clone()),
        Expr::Bool(b) => Value::Bool(*b),
        Expr::Null => Value::Null,
        Expr::Duration(ns) => Value::Duration(*ns),
        Expr::Timestamp(ns) => Value::Timestamp(*ns),
        _ => return None,
    })
}

pub(super) const fn is_arithmetic(op: BinOp) -> bool {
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

/// Whether `e` is a number past the 64-bit integers.
pub(super) fn is_past_the_integers(e: &Expr) -> bool {
    number(e).is_some_and(|number| number.as_int().is_none())
}

/// The number that a literal, or arithmetic on some, gives.
fn number(e: &Expr) -> Option<Value> {
    use BinOp::{Add, Div, Mod, Mul, Pow, Sub};
    match e.literal() {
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

/// Why `e`, an operation on two literals of two kinds (`5 + 2s`), is refused.
pub(super) fn of_two_kinds(e: &Expr) -> Option<&'static str> {
    let Expr::Binary { op, left, right } = e else {
        return None;
    };
    let (left, right) = (constant::written_out(left)?, constant::written_out(right)?);
    beside::is_of_two_kinds(*op, &left, &right).then(|| why(*op, &left, &right))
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
        (BinOp::Add, Value::Str(_), Value::Duration(_) | Value::Timestamp(_))
        | (BinOp::Add, Value::Duration(_) | Value::Timestamp(_), Value::Str(_)) => {
            "`+` joins two strings: give the other to `to_string()`"
        }
        (
            BinOp::Add | BinOp::Sub,
            Value::Int(_) | Value::Float(_),
            Value::Duration(_) | Value::Timestamp(_),
        )
        | (
            BinOp::Add | BinOp::Sub,
            Value::Duration(_) | Value::Timestamp(_),
            Value::Int(_) | Value::Float(_),
        ) => "the number has no unit: write it as a duration, `5s` or `500ms`",
        (_, Value::Timestamp(_), _) | (_, _, Value::Timestamp(_)) => {
            "a duration is added to a timestamp or taken from it, and a timestamp is taken from \
             another; the result is within the years 1677 to 2262"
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

/// The checks of the sides of an `is` that [`is_takes_null`] refuses: a name
/// on its right, `None` in `x is None`, is said with it.
fn compared_with_another(
    v: &mut Validator,
    (left, right): (&Expr, &Expr),
    left_out: &LeftOut,
    within: At<'_, '_>,
    span: Span,
) {
    part(v, left, left_out, within, span);
    if !matches!(right, Expr::Ident(_)) {
        part(v, right, left_out, within, span);
    }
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

/// E049 on the key `key` of a map, given twice.
fn given_twice(v: &mut Validator, key: &str, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        GIVEN_TWICE,
        format!("a map gives its key `{key}` twice, and keeps the last"),
        "take one out, or give it another name".to_string(),
    );
}

/// E062 on `e`, the operation `left op right`, when it has a value on no
/// event: arithmetic on two literals is computed, and any other is judged by
/// what its operands can be.
fn operation(
    v: &mut Validator,
    e: &Expr,
    (left, op, right): (&Expr, BinOp, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    let of_literals = literal(left).zip(literal(right));
    let Some((l, r)) = of_literals.filter(|_| is_arithmetic(op)) else {
        kinds::operation(v, e, (left, op, right), within, span);
        on_times(v, (left, op, right), within);
        return;
    };
    if beside::is_of_two_kinds(op, &l, &r) || arith::binary(op, &l, &r).is_none() {
        v.emit_with_hint(
            Severity::Error,
            span,
            NO_VALUE,
            format!("`{}` has no value: {}", args::render(e), why(op, &l, &r)),
            WITHOUT_A_VALUE.to_string(),
        );
    }
}

/// [`on_times`] of each equality of `on`, the condition of a join, read on its
/// match.
fn on_keys(v: &mut Validator, on: &Expr, matched: At<'_, '_>) {
    // As written: a program checked a second time has its marks.
    let Expr::Binary { op, left, right } = on.as_written() else {
        return;
    };
    if *op == BinOp::And {
        on_keys(v, left, matched);
        on_keys(v, right, matched);
    } else {
        on_times(v, (left, *op, right), matched);
    }
}

/// Keep `left op right` as an operation on times when a side is a field declared to hold
/// one, and an `==` of a field, `x` or `a.x`, when a side may be one: the field that it holds
/// may be written in several ways, but where both sides are durations alone, or dates.
fn on_times(v: &mut Validator, (left, op, right): (&Expr, BinOp, &Expr), within: At<'_, '_>) {
    let declared = kinds::declared_times(v, (left, op, right), within);
    let may_be_one = |v: &Validator| {
        let is_a_field = |e: &Expr| match e {
            Expr::Member { expr, .. } => matches!(**expr, Expr::Ident(_)),
            e => matches!(e, Expr::Ident(_)),
        };
        let mut sides = [left, right].into_iter();
        op == BinOp::Eq
            && within.calls.is_none()
            && sides.clone().any(is_a_field)
            && sides.any(|side| kinds::may_be_a_time(v, side, within))
    };
    if (declared.iter().any(Option::is_some) || may_be_one(v))
        && !kinds::are_written_one_way(v, [left, right], within)
    {
        v.of_times.keep(left, declared);
    }
}

/// The checks of `e`, read where `at` says, and of every expression it
/// holds.
pub(super) fn expr(v: &mut Validator, e: &Expr, at: At<'_, '_>, span: Span) {
    part(v, e, &LeftOut::of(v, e), at, span);
}

/// The same, of `e` in an expression of which the constants leave `left_out` out.
fn part(v: &mut Validator, e: &Expr, left_out: &LeftOut, at: At<'_, '_>, span: Span) {
    let at = at.left_out_when(left_out.has(e));
    let said = v.diagnostics.len();
    calls::check(v, e, at, span);
    let refused = v.diagnostics.len() > said;
    if given::check(v, e, at, span) {
        return;
    }
    let within = at.within(v, e, refused);
    match e {
        Expr::Binary { op, left, right } => {
            // `"a" & 1.5` is refused for the number, once.
            if !refused {
                operation(v, e, (left, *op, right), within, span);
            }
            if matches!(op, BinOp::And | BinOp::Or) {
                kinds::operands(v, e, *op, at, span);
            }
            let is_null_there = |side: &Expr| matches!(side.literal(), Expr::Null);
            if matches!(op, BinOp::Eq | BinOp::NotEq)
                && (is_null_there(left) || is_null_there(right))
            {
                let tested = if is_null_there(right) { left } else { right };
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
            if *op == BinOp::Is && !is_null_there(right) {
                is_takes_null(v, e, span);
                return compared_with_another(v, (left, right), left_out, within, span);
            }
            part(v, left, left_out, within, span);
            part(v, right, left_out, within, span);
        }
        Expr::OfTimes { operation, .. } => part(v, operation, left_out, at, span),
        // `x is not 3` is `not (x is 3)`: quoted as written.
        Expr::Unary {
            op: UnaryOp::Not,
            expr: inner,
        } if matches!(&**inner, Expr::Binary { op: BinOp::Is, right, .. } if !matches!(right.literal(), Expr::Null)) =>
        {
            is_takes_null(v, e, span);
            if let Expr::Binary { left, right, .. } = &**inner {
                compared_with_another(v, (left, right), left_out, within, span);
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
                    WITHOUT_A_VALUE.to_string(),
                );
            } else if *op == UnaryOp::Not {
                kinds::negated(v, inner, within, span);
            } else {
                kinds::unary(v, e, (*op, inner), within, span);
            }
            part(v, inner, left_out, within, span);
        }
        Expr::Call { func, args } => {
            if let (Mode::Item(_), Expr::Ident(name), Some(Arg::Positional(value))) =
                (at.mode, func.as_ref(), args.first())
            {
                kinds::aggregate(v, e, (name, value), within, span);
            }
            // `contains(list, at)` is `at in list`, but for a function of that name.
            let is_own =
                matches!(&**func, Expr::Ident(name) if v.symbols.functions.contains_key(name));
            if let Some((value, whole)) = e.searched().filter(|_| !is_own) {
                on_times(v, (value, BinOp::In, whole), within);
            }
            match func.as_ref() {
                // A method, of the value before the dot.
                Expr::Member { expr: of, .. } | Expr::OptionalMember { expr: of, .. } => {
                    part(v, of, left_out, within, span);
                }
                // The name of the function.
                Expr::Ident(_) => {}
                func => part(v, func, left_out, within, span),
            }
            for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                part(v, arg, left_out, within, span);
            }
        }
        Expr::Member { expr: inner, .. } | Expr::OptionalMember { expr: inner, .. } => {
            if at.needs_a_value() {
                constants::no_entry(v, e, span);
            }
            part(v, inner, left_out, within, span);
        }
        Expr::Index { expr: inner, index } => {
            if at.needs_a_value() {
                constants::no_entry(v, e, span);
            }
            part(v, inner, left_out, within, span);
            part(v, index, left_out, within, span);
        }
        Expr::Slice {
            expr: inner,
            start,
            end,
        } => {
            part(v, inner, left_out, within, span);
            for bound in start.iter().chain(end.iter()) {
                part(v, bound, left_out, within, span);
            }
        }
        Expr::Array(items) => {
            for item in items {
                part(v, item, left_out, within, span);
            }
        }
        Expr::Map(entries) => {
            let mut keys = BTreeSet::new();
            for (key, value) in entries {
                if !keys.insert(key) {
                    given_twice(v, key, span);
                }
                part(
                    v,
                    value,
                    left_out,
                    within.using(Use::Given(Some(key))),
                    span,
                );
            }
        }
        Expr::Lambda { params, body } => {
            bodies::parameters(v, "a lambda", params.iter().map(String::as_str), span);
            let bound = at.parameters(v, params);
            let within = within.binding(&bound);
            if let Some(place) = at.condition_of_a_lambda() {
                kinds::test(v, body, within, place, span);
            }
            part(v, body, left_out, within, span);
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            let tested = within.using(Use::Read).answered_as(at);
            kinds::test(v, cond, tested, "the `if`", span);
            part(v, cond, left_out, tested, span);
            part(v, then_branch, left_out, within, span);
            part(v, else_branch, left_out, within, span);
        }
        Expr::Coalesce {
            expr: inner,
            default,
        } => {
            part(v, inner, left_out, within, span);
            part(v, default, left_out, within, span);
        }
        Expr::Range { start, end, .. } => {
            kinds::range(v, e, (start, end), within, span);
            part(v, start, left_out, within, span);
            part(v, end, left_out, within, span);
        }
        Expr::Block { stmts, result } => {
            // Each name is bound from its `let` on.
            let mut bound = within.names(std::iter::empty());
            let kept = within.using(Use::Taken);
            for (name, _, value, _) in stmts {
                part(v, value, left_out, kept.binding(&bound), span);
                bound.bind(name);
            }
            part(v, result, left_out, within.binding(&bound), span);
        }
        // What a constant holds is checked at its declaration, which writes out the
        // lists and the maps in it.
        Expr::Constant(constant) => {
            let literal = constant.literal();
            if std::ptr::eq(constant.written(), literal) {
                part(v, literal, left_out, within, span);
            }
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
