//! What an expression can be, whatever the event: a number, a string, true
//! or false.
//!
//! A condition holds when its value is `true`, and on nothing else. `and` and
//! `or` read an operand that is neither true nor false as false, `not` of one
//! has no value, and an operation on values it does not take has none. Where
//! the text of an expression says that it is never true nor false
//! (`"denied"`, `len(xs)`, `x + 1`, `null`), it tests nothing as a condition or
//! as an operand, and is refused there (E060). So is an operation that has a
//! value on no event (E062): `b.timestamp - a.timestamp <= 5s` orders a number
//! and a duration. So is one that says the same of every event that has what
//! it reads, `n != "none"` of a number `n`, and a `for` over what gives it no
//! pass.
//!
//! `not` of a value that is missing is true: `not len(xs)` keeps the events
//! without `xs`, and no other. It is warned about (W060).
//!
//! [`Kinds`] is the set of the kinds of value an expression can have ([`of`]).
//! A field can have any of them, and so can what a function of the program
//! gives, and `null` in an operation, which a constant holds to say that there
//! is no value: nothing is refused for want of those. The name of a
//! `.select()`, an `.aggregate()` or an `.emit()` has those of its expression.
//!
//! The checker reads the literals that the constants of the program stand
//! for, and a program may leave an expression out by a constant:
//! `LIMIT == "none" or n * 2 > LIMIT` orders a number and a string when
//! `LIMIT` is `"none"`, and then nothing reads the comparison. In a statement
//! that holds such a test ([`decided`]), the filters alone are judged.

use super::args::{self, render};
use super::calls::{values_given, At, Mode, Use};
use super::values::{is_no_integer, NO_VALUE, WRITE_AN_INTEGER};
use super::{builtins, Severity, Validator};
use crate::ast::{Arg, BinOp, Expr, Stmt, StreamOp, UnaryOp};
use crate::span::{Span, Spanned};
use crate::types::Type;

/// A condition, or an operand of `and`, `or` or `not`, that is neither true
/// nor false on any event.
const NO_TRUTH: &str = "E060";
/// `not` of a value that is neither true nor false: it holds where there is
/// none.
const NOT_OF_A_VALUE: &str = "W060";
/// A field alone as a condition: it holds on `true` alone.
const BARE_FIELD: &str = "W061";

/// What comes of an expression with no value, for a hint.
pub(super) const WITHOUT_A_VALUE: &str = "an expression with no value drops every event in a \
                                          `.where()` and leaves its field out of every `.emit()`";

/// The most characters of an expression that a message quotes: a constant
/// may hold a list of thousands.
const QUOTED: usize = 160;

/// A set of kinds of value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Kinds(u8);

impl Kinds {
    /// None of them: the expression never has a value.
    pub(super) const NEVER: Self = Self(0);
    pub(super) const TRUTH: Self = Self(1);
    pub(super) const NUMBER: Self = Self(1 << 1);
    pub(super) const STRING: Self = Self(1 << 2);
    pub(super) const LIST: Self = Self(1 << 3);
    pub(super) const MAP: Self = Self(1 << 4);
    pub(super) const DURATION: Self = Self(1 << 5);
    pub(super) const TIME: Self = Self(1 << 6);
    /// Any of them, or `null`.
    pub(super) const ANY: Self = Self(0x7f);

    const NAMES: [(Self, &'static str); 7] = [
        (Self::TRUTH, "true or false"),
        (Self::NUMBER, "a number"),
        (Self::STRING, "a string"),
        (Self::LIST, "a list"),
        (Self::MAP, "a map"),
        (Self::DURATION, "a duration"),
        (Self::TIME, "a timestamp"),
    ];

    pub(super) const fn or(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Whether a value can be of both.
    pub(super) const fn meets(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }

    const fn is_never(self) -> bool {
        self.0 == 0
    }
}

impl std::fmt::Display for Kinds {
    /// "a number", "a number, a string or a duration".
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named: Vec<_> = Self::NAMES
            .iter()
            .filter(|(kind, _)| self.meets(*kind))
            .map(|(_, name)| *name)
            .collect();
        match named.split_last() {
            Some((last, others)) if !others.is_empty() => {
                write!(f, "{} or {last}", others.join(", "))
            }
            _ => f.write_str(&named.concat()),
        }
    }
}

/// What `e`, read where `at` says, can be.
pub(super) fn of(v: &Validator, e: &Expr, at: At<'_, '_>) -> Kinds {
    let inner = |held: &Expr| of(v, held, at.within(v, e, false));
    match e {
        Expr::Bool(_) => Kinds::TRUTH,
        Expr::Int(_) | Expr::Float(_) => Kinds::NUMBER,
        Expr::Str(_) => Kinds::STRING,
        Expr::Array(_) => Kinds::LIST,
        // `port in 1..1024` starts at no number: refused itself ([`range`]).
        Expr::Range { start, .. } if inner(start).meets(Kinds::NUMBER) => Kinds::LIST,
        Expr::Range { .. } => Kinds::NEVER,
        Expr::Map(_) => Kinds::MAP,
        Expr::Duration(_) => Kinds::DURATION,
        Expr::Timestamp(_) => Kinds::TIME,
        Expr::Lambda { .. } => Kinds::NEVER,
        Expr::Null | Expr::Index { .. } => Kinds::ANY,
        Expr::Slice { .. } => Kinds::LIST.or(Kinds::STRING),
        Expr::Ident(_) | Expr::Member { .. } | Expr::OptionalMember { .. } => at.kinds_of(v, e),
        Expr::Binary { op, left, right } => {
            // `and`, `==`: true or false whatever the operands are.
            match of_operation(*op, Kinds::NEVER, Kinds::NEVER) {
                Kinds::NEVER => of_operation(*op, inner(left), inner(right)),
                kinds => kinds,
            }
        }
        Expr::Unary {
            op: UnaryOp::Not, ..
        } => Kinds::TRUTH,
        Expr::Unary { expr, .. } if inner(expr).meets(Kinds::NUMBER) => Kinds::NUMBER,
        Expr::Unary { .. } => Kinds::NEVER,
        Expr::If {
            then_branch: one,
            else_branch: other,
            ..
        }
        | Expr::Coalesce {
            expr: one,
            default: other,
        } => inner(one).or(inner(other)),
        Expr::Block { stmts, result } => {
            let within = at.within(v, e, false);
            let bound = within.names(stmts.iter().map(|(name, ..)| name.as_str()));
            of(v, result, within.binding(&bound))
        }
        Expr::Call { func, args } => {
            let name = match func.as_ref() {
                Expr::Ident(name)
                    if v.symbols.functions.contains_key(name) || v.host.knows_aggregate(name) =>
                {
                    return Kinds::ANY;
                }
                Expr::Ident(name) | Expr::Member { member: name, .. } => name.as_str(),
                _ => return Kinds::ANY,
            };
            // The first of its arguments that has a value, and, in an
            // `.aggregate()`, the value of one of the events.
            let one_of_them = name == "coalesce"
                || (matches!(name, "first" | "last") && matches!(at.mode, Mode::Item(_)));
            if one_of_them {
                let given = values_given(func, args).map(inner);
                return given.fold(Kinds::NEVER, Kinds::or);
            }
            given_by(name)
        }
    }
}

/// What the built-in `name`, a function, a method or an aggregate, gives.
fn given_by(name: &str) -> Kinds {
    match name {
        "contains" | "starts_with" | "ends_with" | "regex_match" | "is_null" | "is_int"
        | "is_float" | "is_string" | "is_bool" | "is_array" | "is_map" => Kinds::TRUTH,
        "abs" | "sqrt" | "floor" | "ceil" | "round" | "log" | "log10" | "exp" | "pow" | "sin"
        | "cos" | "tan" | "min" | "max" | "clamp" | "len" | "sum" | "avg" | "variance"
        | "to_int" | "to_float" | "count" | "distinct_count" | "count_distinct" | "stddev"
        | "median" | "p50" | "p95" | "p99" | "percentile" | "ema" => Kinds::NUMBER,
        "trim" | "lower" | "lowercase" | "upper" | "uppercase" | "replace" | "join"
        | "substring" | "to_string" | "type_of" => Kinds::STRING,
        "split" | "push" | "pop" | "sort" | "unique" | "range" | "keys" | "values" | "flatten"
        | "sliding_pairs" | "collect" | "filter" | "map" => Kinds::LIST,
        "reverse" => Kinds::LIST.or(Kinds::STRING),
        "set" => Kinds::LIST.or(Kinds::MAP),
        // `first`, `last` and `get` give what a value holds.
        _ if builtins::signature(name).is_some() => Kinds::ANY,
        // No function has the name: the call is refused (E050).
        _ => Kinds::NEVER,
    }
}

/// What `left op right` can be: nothing, for kinds the operator does not
/// take together. For the arithmetic, what [`crate::arith`] gives.
fn of_operation(op: BinOp, left: Kinds, right: Kinds) -> Kinds {
    let both = |kind| left.meets(kind) && right.meets(kind);
    let given = |cases: &[(bool, Kinds)]| {
        let held = cases.iter().filter(|(holds, _)| *holds);
        held.fold(Kinds::NEVER, |all, (_, kinds)| all.or(*kinds))
    };
    let numbers = (both(Kinds::NUMBER), Kinds::NUMBER);
    let durations = (both(Kinds::DURATION), Kinds::DURATION);
    let strings = (both(Kinds::STRING), Kinds::STRING);
    let scaled = left.meets(Kinds::DURATION) && right.meets(Kinds::NUMBER);
    match op {
        // For any two values: `==` of two kinds is false, and `!=` true.
        BinOp::And | BinOp::Or | BinOp::Xor | BinOp::Is | BinOp::Eq | BinOp::NotEq => Kinds::TRUTH,
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let ordered = numbers.0 || durations.0 || strings.0 || both(Kinds::TIME);
            given(&[(ordered, Kinds::TRUTH)])
        }
        BinOp::In | BinOp::NotIn => {
            let of_a_string = right.meets(Kinds::MAP.or(Kinds::STRING));
            let looked_for = (right.meets(Kinds::LIST) && !left.is_never())
                || (left.meets(Kinds::STRING) && of_a_string);
            given(&[(looked_for, Kinds::TRUTH)])
        }
        BinOp::Add => given(&[numbers, durations, strings]),
        BinOp::Sub => given(&[numbers, durations]),
        BinOp::Mul => {
            let scaled = scaled || (left.meets(Kinds::NUMBER) && right.meets(Kinds::DURATION));
            given(&[numbers, (scaled, Kinds::DURATION)])
        }
        BinOp::Div => given(&[
            numbers,
            (scaled, Kinds::DURATION),
            (durations.0, Kinds::NUMBER),
        ]),
        BinOp::Mod
        | BinOp::Pow
        | BinOp::BitAnd
        | BinOp::BitOr
        | BinOp::BitXor
        | BinOp::Shl
        | BinOp::Shr => given(&[numbers]),
        BinOp::FollowedBy => Kinds::ANY,
    }
}

/// `e` as a message quotes it.
pub(super) fn quoted(e: &Expr) -> String {
    let text = render(e);
    match text.char_indices().nth(QUOTED) {
        Some((end, _)) => format!("`{}...`", &text[..end]),
        None => format!("`{text}`"),
    }
}

/// Whether `e`, which can be `kinds`, is never true nor false. A lambda has
/// no value; an operation that never has one is refused as such.
fn tests_nothing(e: &Expr, kinds: Kinds) -> bool {
    let of_a_kind = !kinds.is_never() || matches!(e, Expr::Lambda { .. });
    matches!(e, Expr::Null) || (!kinds.meets(Kinds::TRUTH) && of_a_kind)
}

/// E060 on `e`, which can be `kinds`, and what comes of it.
fn no_truth(v: &mut Validator, e: &Expr, kinds: Kinds, so: String, hint: String, span: Span) {
    let what = match e {
        Expr::Null => String::new(),
        Expr::Lambda { .. } => "a lambda, ".to_string(),
        _ => format!("{kinds}, "),
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        NO_TRUTH,
        format!("{} is {what}neither true nor false: {so}", quoted(e)),
        hint,
    );
}

/// The condition `e` of `place` (``the `.where()` ``), by which a stream
/// keeps an event or drops it.
pub(super) fn filter(v: &mut Validator, e: &Expr, at: At<'_, '_>, place: &str, span: Span) {
    let kinds = of(v, e, at);
    if tests_nothing(e, kinds) {
        never_holds(v, e, kinds, place, span);
    } else if kinds == Kinds::ANY {
        bare_field(v, e, at, place, span);
    }
}

/// The condition `e` of an `if`, a `while` or a `.filter()`: `place`.
pub(super) fn test(v: &mut Validator, e: &Expr, at: At<'_, '_>, place: &str, span: Span) {
    let kinds = of(v, e, at);
    if at.judged() && tests_nothing(e, kinds) {
        never_holds(v, e, kinds, place, span);
    }
}

fn never_holds(v: &mut Validator, e: &Expr, kinds: Kinds, place: &str, span: Span) {
    let hint = test_of(e, kinds, true);
    no_truth(v, e, kinds, format!("{place} never holds"), hint, span);
}

/// W061 on a field alone as the condition of `place`: it holds when the field
/// is `true`, which one declared `bool` can be.
fn bare_field(v: &mut Validator, e: &Expr, at: At<'_, '_>, place: &str, span: Span) {
    let what = match e {
        Expr::Ident(name) if !matches!(name.as_str(), "true" | "false") => {
            format!("a bare identifier '{name}'")
        }
        Expr::Member { expr, member } => match expr.as_ref() {
            Expr::Ident(object) => format!("a field access '{object}.{member}'"),
            _ => return,
        },
        _ => return,
    };
    if at.declared_as(v, e, |ty| is_a(ty, &[Type::Bool])).is_some() {
        return;
    }
    let field = render(e);
    v.emit_with_hint(
        Severity::Warning,
        span,
        BARE_FIELD,
        format!("the condition of {place} is {what}, expected a boolean expression"),
        format!("use a comparison like {field} > value or {field} == value"),
    );
}

/// Whether `ty`, or what it is an option of, is one of `types`.
fn is_a(ty: &Type, types: &[Type]) -> bool {
    match ty {
        Type::Optional(inner) => is_a(inner, types),
        ty => types.contains(ty),
    }
}

/// The operands of `e`, an `and` or an `or` (`op`), and of those beside it
/// (`a or b or c`): one that is never true nor false is read as false.
pub(super) fn operands(v: &mut Validator, e: &Expr, op: BinOp, at: At<'_, '_>, span: Span) {
    // An operand of a chain is judged with the whole.
    let of_a_chain = matches!(at.held, Some((Expr::Binary { op: outer, .. }, _)) if *outer == op);
    if of_a_chain || !at.judged() {
        return;
    }
    let Some((chain, idle, kinds)) = idle_operand(v, e, op, at) else {
        return;
    };
    let hint = match meant(v, e, op, (&chain, idle), at) {
        Some(meant) => format!("write {}", quoted(&meant)),
        None => test_of(chain[idle], kinds, true),
    };
    let so = format!("`{}` reads it as false", op.as_str());
    no_truth(v, chain[idle], kinds, so, hint, span);
}

/// The operands of the chain of `op` that `e` is, with the place of the first
/// that is never true nor false and what it can be.
fn idle_operand<'e>(
    v: &Validator,
    e: &'e Expr,
    op: BinOp,
    at: At<'_, '_>,
) -> Option<(Vec<&'e Expr>, usize, Kinds)> {
    let mut chain = Vec::new();
    flatten(e, op, &mut chain);
    let within = at.within(v, e, false);
    let mut kinds = chain.iter().map(|operand| of(v, operand, within));
    let (idle, kinds) = kinds
        .by_ref()
        .enumerate()
        .find(|(i, kinds)| tests_nothing(chain[*i], *kinds))?;
    Some((chain, idle, kinds))
}

/// The operands of the chain of `op` that `e` is.
fn flatten<'e>(e: &'e Expr, op: BinOp, chain: &mut Vec<&'e Expr>) {
    match e {
        Expr::Binary {
            op: inner,
            left,
            right,
        } if *inner == op => {
            flatten(left, op, chain);
            flatten(right, op, chain);
        }
        e => chain.push(e),
    }
}

/// The operand `e` of a `not`: refused when it is there on every event, and
/// warned about when the event may not carry what it reads. `not null` is
/// true.
pub(super) fn negated(v: &mut Validator, e: &Expr, within: At<'_, '_>, span: Span) {
    let kinds = of(v, e, within);
    if !within.judged() || matches!(e, Expr::Null) || !tests_nothing(e, kinds) {
        return;
    }
    let hint = test_of(e, kinds, false);
    if reads_nothing(v, e, &mut false) {
        no_truth(v, e, kinds, "`not` of it has no value".into(), hint, span);
        return;
    }
    let written = quoted(e);
    let not = quoted(&Expr::Unary {
        op: UnaryOp::Not,
        expr: Box::new(e.clone()),
    });
    let message = format!(
        "{not} is true where {written} has no value, and has none itself on every other event"
    );
    v.emit_with_hint(Severity::Warning, span, NOT_OF_A_VALUE, message, hint);
}

fn binary(op: BinOp, left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        func: Box::new(Expr::Ident(name.to_string())),
        args: args.into_iter().map(Arg::Positional).collect(),
    }
}

/// `if e then 1 else 0`.
fn one_or_zero(e: &Expr) -> Expr {
    Expr::If {
        cond: Box::new(e.clone()),
        then_branch: Box::new(Expr::Int(1)),
        else_branch: Box::new(Expr::Int(0)),
    }
}

/// Whether `e` is a literal of one value.
fn is_plain(e: &Expr) -> bool {
    match e {
        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Duration(_) | Expr::Timestamp(_) => {
            true
        }
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => matches!(**expr, Expr::Int(_) | Expr::Float(_)),
        _ => false,
    }
}

const fn compares(op: BinOp) -> bool {
    matches!(
        op,
        BinOp::Eq
            | BinOp::NotEq
            | BinOp::Lt
            | BinOp::Le
            | BinOp::Gt
            | BinOp::Ge
            | BinOp::In
            | BinOp::NotIn
    )
}

/// A test on `e`, which is none, for a hint: one that `holds` where `e` would,
/// or, for a `not` of it, one that does not.
fn test_of(e: &Expr, kinds: Kinds, holds: bool) -> String {
    let x = || Expr::Ident("x".to_string());
    let (left, does, does_not, right) = match e {
        Expr::Lambda { .. } => {
            return "write the condition alone, on the fields of the event: `x > 5`".to_string();
        }
        Expr::Null => return "write `x is null`".to_string(),
        Expr::Array(_) | Expr::Map(_) | Expr::Range { .. } => {
            (x(), BinOp::In, BinOp::NotIn, e.clone())
        }
        _ if is_plain(e) => (x(), BinOp::Eq, BinOp::NotEq, e.clone()),
        _ if kinds.meets(Kinds::NUMBER) => (e.clone(), BinOp::Gt, BinOp::Eq, Expr::Int(0)),
        _ if kinds.meets(Kinds::LIST.or(Kinds::MAP)) => {
            let len = call("len", vec![e.clone()]);
            (len, BinOp::Gt, BinOp::Eq, Expr::Int(0))
        }
        _ if kinds.meets(Kinds::DURATION) => {
            let some = Expr::Duration(5_000_000_000);
            (e.clone(), BinOp::Gt, BinOp::Le, some)
        }
        _ => {
            let some = Expr::Str("...".to_string());
            (e.clone(), BinOp::Eq, BinOp::NotEq, some)
        }
    };
    let test = binary(if holds { does } else { does_not }, left, right);
    format!("write a test of it: {}", quoted(&test))
}

/// What the chain `whole` of `op` means, whose operand `chain[idle]` is a
/// literal, where what stands beside it says so.
fn meant(
    v: &Validator,
    whole: &Expr,
    op: BinOp,
    (chain, idle): (&[&Expr], usize),
    at: At<'_, '_>,
) -> Option<Expr> {
    let literals = chain[idle..].iter().take_while(|e| is_plain(e));
    let values: Vec<Expr> = literals.map(|e| (*e).clone()).collect();
    let ends = !values.is_empty() && idle + values.len() == chain.len();
    if let Some(before) = idle.checked_sub(1).map(|i| chain[i]) {
        return match before {
            // `status == "failed" or null`.
            Expr::Binary {
                op: compared, left, ..
            } if compares(*compared) && op == BinOp::Or && matches!(chain[idle], Expr::Null) => {
                let missing = binary(BinOp::Is, (**left).clone(), Expr::Null);
                Some(binary(op, before.clone(), missing))
            }
            // `status == "failed" or "denied"`.
            Expr::Binary {
                op: compared,
                left,
                right,
            } if compares(*compared) && !values.is_empty() => {
                // `x > 1 or "denied"` does not mean `x > "denied"`.
                let within = at.within(v, whole, false);
                let compared_to = of(v, right, within);
                let alike = |value: &Expr| of(v, value, within).meets(compared_to);
                values.iter().all(alike).then(|| {
                    let values = std::iter::once((**right).clone()).chain(values);
                    compared_with(op, *compared, left, values, at.narrow)
                })
            }
            // `user or "unknown"`, as a value.
            _ if op == BinOp::Or && ends && !is_tested(at) => {
                let fields = |e: &&Expr| {
                    matches!(
                        e,
                        Expr::Ident(_) | Expr::Member { .. } | Expr::OptionalMember { .. }
                    )
                };
                chain[..idle].iter().all(fields).then(|| {
                    let given = chain[..=idle].iter().map(|e| (*e).clone());
                    call("coalesce", given.collect())
                })
            }
            _ => None,
        };
    }
    // `user in ("ann" or "bob")`, `user == ("ann" or "bob")`.
    let Some((Expr::Binary { op, left, right }, _)) = at.held else {
        return None;
    };
    if !ends || !std::ptr::eq(right.as_ref(), whole) {
        return None;
    }
    match op {
        BinOp::Eq | BinOp::NotEq => {
            let values = values.into_iter();
            Some(compared_with(BinOp::Or, *op, left, values, at.narrow))
        }
        BinOp::In | BinOp::NotIn => Some(binary(*op, (**left).clone(), Expr::Array(values))),
        _ => None,
    }
}

/// Whether the value read where `at` says is tested: it is a condition, or
/// an operand of one.
fn is_tested(at: At<'_, '_>) -> bool {
    matches!(at.used, Use::Read)
        && match at.held {
            None => true,
            Some((Expr::Binary { op, .. }, _)) => matches!(op, BinOp::And | BinOp::Or),
            Some((Expr::Unary { op, .. }, _)) => *op == UnaryOp::Not,
            Some((e, _)) => matches!(e, Expr::If { .. }),
        }
}

/// `left compared value` for each of `values`, joined by `op`: as a list for
/// an equality, unless the place is `narrow` ([`At::narrow`]).
fn compared_with(
    op: BinOp,
    compared: BinOp,
    left: &Expr,
    values: impl Iterator<Item = Expr>,
    narrow: bool,
) -> Expr {
    let (listed, op) = match compared {
        BinOp::Eq => (Some(BinOp::In), BinOp::Or),
        BinOp::NotEq => (Some(BinOp::NotIn), BinOp::And),
        _ => (None, op),
    };
    match listed.filter(|_| !narrow) {
        Some(listed) => binary(listed, left.clone(), Expr::Array(values.collect())),
        None => values
            .map(|value| binary(compared, left.clone(), value))
            .reduce(|all, one| binary(op, all, one))
            .unwrap_or(Expr::Null),
    }
}

/// E062 on `e`, the operation `left op right`, when it has a value on no
/// event, or compares for equality two values that are never of one kind, or
/// looks for one in a list of others.
pub(super) fn operation(
    v: &mut Validator,
    e: &Expr,
    (left, op, right): (&Expr, BinOp, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    if !within.judged() {
        return;
    }
    let (on_left, on_right) = (of(v, left, within), of(v, right, within));
    // A field declared a number is one beside a duration: no event of the
    // outside carries a duration, and one of the program may.
    let beside = |e: &Expr, kinds: Kinds, other: Kinds| {
        let a_number = |ty: &Type| is_a(ty, &[Type::Int, Type::Float]);
        let declared = within.field(v, e).is_some_and(|(event, field)| {
            !event.made_here && event.fields.declared_as(field, a_number).is_some()
        });
        if other == Kinds::DURATION && declared {
            Kinds::NUMBER
        } else {
            kinds
        }
    };
    let on_left = beside(left, on_left, on_right);
    let on_right = beside(right, on_right, on_left);
    // The values that `left` is compared with, one or those of a list. Nothing
    // is said of an empty one, which a constant holds to be filled.
    let listed = match (op, right) {
        (BinOp::In | BinOp::NotIn, Expr::Array(items)) => {
            let kinds = items.iter().map(|item| of(v, item, within));
            Some(kinds.fold(Kinds::NEVER, Kinds::or)).filter(|kinds| !kinds.is_never())
        }
        (BinOp::Eq | BinOp::NotEq, _) => Some(on_right),
        _ => None,
    };
    let fits = match listed {
        Some(kinds) => on_left.meets(kinds),
        None => !of_operation(op, on_left, on_right).is_never(),
    };
    // What never has a value is refused itself, and so is `"ann" or "bob"`.
    let refused = |e: &Expr, kinds: Kinds| match e {
        Expr::Binary {
            op: op @ (BinOp::And | BinOp::Or),
            ..
        } => idle_operand(v, e, *op, within).is_some(),
        _ => kinds.is_never(),
    };
    if fits || refused(left, on_left) || refused(right, on_right) {
        return;
    }
    let on_right = listed.unwrap_or(on_right);
    let known: Vec<_> = [(left, on_left), (right, on_right)]
        .iter()
        .filter(|(_, kinds)| *kinds != Kinds::ANY)
        .map(|(e, kinds)| match e {
            Expr::Array(_) if listed.is_some() && std::ptr::eq(*e, right) => {
                format!("each value of {} is {kinds}", quoted(e))
            }
            e => format!("{} is {kinds}", quoted(e)),
        })
        .collect();
    let known = known.join(" and ");
    let written = quoted(e);
    let message = if listed.is_some() {
        // For an event without what it reads, it has no value.
        let on = match op {
            BinOp::Eq | BinOp::In => "true on no event",
            _ => "true on every event",
        };
        format!("{written} is {on}: {known}")
    } else {
        format!("{written} has no value: {known}, where {}", taken_by(op))
    };
    let hint = instead((left, on_left), op, (right, on_right), within.narrow);
    let hint = hint.unwrap_or_else(|| {
        if listed.is_some() {
            "compare two values of one kind".to_string()
        } else {
            WITHOUT_A_VALUE.to_string()
        }
    });
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// E062 on `e`, `-x` or `~x` (`op`) of an `operand` that is never a number.
pub(super) fn unary(
    v: &mut Validator,
    e: &Expr,
    (op, operand): (UnaryOp, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    let kinds = of(v, operand, within);
    if !within.judged() || kinds.meets(Kinds::NUMBER) || kinds.is_never() {
        return;
    }
    let hint = if op == UnaryOp::BitNot && kinds == Kinds::TRUTH {
        let not = Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(operand.clone()),
        };
        format!("write {}", quoted(&not))
    } else {
        WITHOUT_A_VALUE.to_string()
    };
    let takes = if op == UnaryOp::Neg {
        "a number"
    } else {
        "an integer"
    };
    let message = format!(
        "{} has no value: {} is {kinds}, where `{}` takes {takes}",
        quoted(e),
        quoted(operand),
        op.as_str()
    );
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// E062 on `e`, what the `for` of `var` goes through, when that is a list, a
/// map or an integer on no event: the `for` runs no pass.
pub(super) fn gone_through(v: &mut Validator, var: &str, e: &Expr, at: At<'_, '_>, span: Span) {
    let written = quoted(e);
    let what = format!("`for {var} in {}` runs no pass", written.trim_matches('`'));
    if is_no_integer(e) {
        let message = format!("{what}: {written} is no 64-bit integer, and a loop counts to one");
        let hint = WRITE_AN_INTEGER.to_string();
        v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
        return;
    }
    let kinds = of(v, e, at);
    let taken = Kinds::LIST.or(Kinds::MAP).or(Kinds::NUMBER);
    if !at.judged() || kinds.meets(taken) || kinds.is_never() {
        return;
    }
    let hint = if kinds == Kinds::STRING {
        let i = || Expr::Ident("i".to_string());
        let places = Expr::Range {
            start: Box::new(Expr::Int(0)),
            end: Box::new(call("len", vec![e.clone()])),
            inclusive: false,
        };
        let next = binary(BinOp::Add, i(), Expr::Int(1));
        let one = call("substring", vec![e.clone(), i(), next]);
        format!(
            "for each of its characters, write `for i in {}:` and read {}",
            args::render(&places),
            quoted(&one)
        )
    } else {
        "a `for` goes through a list, `for x in xs:`, or counts, `for i in 0..10:`".to_string()
    };
    let message =
        format!("{what}: {written} is {kinds}, where a `for` takes a list, a map or an integer");
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// The last test `x in y` of `e`: `port in 1` of `on and port in 1`.
fn last_in(e: &Expr) -> Option<(BinOp, &Expr, &Expr)> {
    match e {
        Expr::Binary {
            op: op @ (BinOp::In | BinOp::NotIn),
            left,
            right,
        } => Some((*op, left, right)),
        Expr::Binary {
            op: BinOp::And | BinOp::Or,
            right: last,
            ..
        }
        | Expr::Unary {
            op: UnaryOp::Not,
            expr: last,
        } => last_in(last),
        _ => None,
    }
}

/// The operands of `e` under `and`, `or`, `not` and `in`.
pub(super) fn parts<'e>(e: &'e Expr, all: &mut Vec<&'e Expr>) {
    match e {
        Expr::Binary {
            op: BinOp::And | BinOp::Or | BinOp::In | BinOp::NotIn,
            left,
            right,
        } => {
            parts(left, all);
            parts(right, all);
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => parts(expr, all),
        e => all.push(e),
    }
}

/// E062 on the range `e` from `start`, when it starts at no number: `on and
/// port in 1..1024` is the range from `on and port in 1`. Whether it is
/// refused.
pub(super) fn range(
    v: &mut Validator,
    e: &Expr,
    start: &Expr,
    within: At<'_, '_>,
    span: Span,
) -> bool {
    let kinds = of(v, start, within);
    let test = last_in(start);
    let of_a_number = kinds.meets(Kinds::NUMBER) || (kinds.is_never() && test.is_none());
    if of_a_number || !within.judged() {
        return false;
    }
    let hint = match (test, e) {
        (Some((op, value, from)), Expr::Range { end, inclusive, .. }) => {
            let mut to = Vec::new();
            parts(end, &mut to);
            let range = Expr::Range {
                start: Box::new(from.clone()),
                end: Box::new(to[0].clone()),
                inclusive: *inclusive,
            };
            let test = binary(op, value.clone(), range);
            format!("put the range in parentheses: {}", quoted(&test))
        }
        _ => "a range goes from an integer to another: `1..10`".to_string(),
    };
    let message = format!(
        "{} has no value: it is the range from {} on, which is no number",
        quoted(e),
        quoted(start)
    );
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
    true
}

/// What `op` takes, for a message.
fn taken_by(op: BinOp) -> String {
    let takes = match op {
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            "takes two numbers, two strings, two durations or two timestamps"
        }
        BinOp::In | BinOp::NotIn => "looks in a list, or for a string in a map or a string",
        BinOp::Add => "takes two numbers, two durations or two strings",
        BinOp::Sub => "takes two numbers or two durations",
        BinOp::Mul => "takes two numbers, or a duration and a number",
        BinOp::Div => "takes two numbers, two durations, or a duration and a number",
        BinOp::BitAnd | BinOp::BitOr | BinOp::BitXor | BinOp::Shl | BinOp::Shr => {
            "takes two integers"
        }
        _ => "takes two numbers",
    };
    format!("`{}` {takes}", op.as_str())
}

/// What to write for `left op right`, which does nothing.
fn instead(
    (left, on_left): (&Expr, Kinds),
    op: BinOp,
    (right, on_right): (&Expr, Kinds),
    narrow: bool,
) -> Option<String> {
    let write = |e: Expr| Some(format!("write {}", quoted(&e)));
    let again = |left: &Expr, right: &Expr| binary(op, left.clone(), right.clone());
    let orders = |op: BinOp| matches!(op, BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge);
    // `(port > 1000) & (tries > 2)`.
    let of_truths = match op {
        BinOp::BitAnd => Some(BinOp::And),
        BinOp::BitOr => Some(BinOp::Or),
        BinOp::BitXor => Some(BinOp::NotEq),
        _ => None,
    };
    if let Some(op) = of_truths {
        let both = on_left.meets(Kinds::TRUTH) && on_right.meets(Kinds::TRUTH);
        return both
            .then(|| write(binary(op, left.clone(), right.clone())))
            .flatten();
    }
    // `len(tags) in ["1", "2"]`.
    if let (BinOp::In | BinOp::NotIn, Expr::Array(items)) = (op, right) {
        let number = |item| as_a_number(item, left).filter(|_| on_left == Kinds::NUMBER);
        let numbers = items.iter().map(number).collect::<Option<Vec<_>>>()?;
        let (beside, why) = (numbers[0].beside, numbers[0].why.clone());
        let numbers = numbers.into_iter().map(|meant| meant.number).collect();
        let test = again(beside, &Expr::Array(numbers));
        return Some(format!("{why}write {}", quoted(&test)));
    }
    // `user in "ann"`.
    if let BinOp::In | BinOp::NotIn = op {
        let equals = if op == BinOp::In {
            BinOp::Eq
        } else {
            BinOp::NotEq
        };
        let one = is_plain(right) && on_left.meets(on_right);
        return one
            .then(|| write(binary(equals, left.clone(), right.clone())))
            .flatten();
    }
    // `"seen " + len(xs)`.
    let text = |e: &Expr| call("to_string", vec![e.clone()]);
    if op == BinOp::Add && on_left == Kinds::STRING {
        return write(again(left, &text(right)));
    }
    if op == BinOp::Add && on_right == Kinds::STRING {
        return write(again(&text(left), right));
    }
    // A number beside another kind, on either side.
    if on_left == Kinds::NUMBER {
        if let Some(meant) = as_a_number(right, left) {
            let test = again(meant.beside, &meant.number);
            return Some(format!("{}write {}", meant.why, quoted(&test)));
        }
    } else if on_right == Kinds::NUMBER {
        if let Some(meant) = as_a_number(left, right) {
            let test = again(&meant.number, meant.beside);
            return Some(format!("{}write {}", meant.why, quoted(&test)));
        }
    }
    match left {
        // `(1 < x) < 10`.
        Expr::Binary {
            op: first,
            right: middle,
            ..
        } if orders(op) && orders(*first) => {
            write(binary(BinOp::And, left.clone(), again(middle, right)))
        }
        _ if !narrow && (on_left == Kinds::TRUTH || on_right == Kinds::TRUTH) => {
            let truth = if on_left == Kinds::TRUTH { left } else { right };
            Some(format!("{} is a number", quoted(&one_or_zero(truth))))
        }
        _ => None,
    }
}

/// The number that a duration, a timestamp or a string is likely meant for.
struct AsANumber<'e> {
    number: Expr,
    /// What to compare it with.
    beside: &'e Expr,
    /// What a hint says first.
    why: String,
}

/// `e`, a duration, a timestamp or a string beside the number `beside`, as
/// the number it is likely meant for.
fn as_a_number<'e>(e: &Expr, beside: &'e Expr) -> Option<AsANumber<'e>> {
    let meant = |number, beside, why: &str| {
        let why = why.to_string();
        Some(AsANumber {
            number,
            beside,
            why,
        })
    };
    let evaluated = args::literal(e);
    match evaluated.as_ref().unwrap_or(e) {
        Expr::Duration(ns) => {
            let (beside, unit, why) = match (unit(beside), difference(beside)) {
                (Some(MS), _) => (beside, MS, "a time is a number of milliseconds: ".into()),
                // `/` of two integers gives no fraction of a unit.
                (Some(unit), _) if !ns.is_multiple_of(unit) => match beside {
                    Expr::Binary { left, .. } if self::unit(left) == Some(MS) => {
                        (&**left, MS, "compare the milliseconds: ".into())
                    }
                    _ => return None,
                },
                (Some(unit), _) => {
                    let of = match unit / MS {
                        1_000 => "seconds".to_string(),
                        60_000 => "minutes".to_string(),
                        3_600_000 => "hours".to_string(),
                        _ => quoted(&Expr::Duration(unit)),
                    };
                    (
                        beside,
                        unit,
                        format!("the time there is a number of {of}: "),
                    )
                }
                (None, Some(time)) => (time, MS, "compare the milliseconds: ".into()),
                (None, None) => {
                    let why = "a number has no unit; for one of milliseconds, ";
                    (beside, MS, why.to_string())
                }
            };
            let number = if ns.is_multiple_of(unit) {
                Expr::Int(i64::try_from(ns / unit).ok()?)
            } else {
                Expr::Float(*ns as f64 / unit as f64)
            };
            meant(number, beside, &why)
        }
        Expr::Timestamp(ns) if unit(beside) == Some(MS) => {
            let number = Expr::Int(ns / i64::try_from(MS).ok()?);
            meant(
                number,
                beside,
                "a time is a number of milliseconds since 1970: ",
            )
        }
        Expr::Str(text) => {
            let number = text.parse().map(Expr::Int).ok();
            let number = number.or_else(|| {
                let float: f64 = text.parse().ok()?;
                float.is_finite().then_some(Expr::Float(float))
            });
            meant(number?, beside, "")
        }
        _ => None,
    }
}

/// A millisecond, in nanoseconds.
const MS: u64 = 1_000_000;

/// How long one of `e` is, in nanoseconds, when `e` is the time of an event,
/// the time a match took, or a number made of those: a millisecond for
/// `b.timestamp - a.timestamp`, a second for a thousandth of it.
fn unit(e: &Expr) -> Option<u64> {
    let whole = |e: &Expr| u64::try_from(args::count(e)?).ok().filter(|n| *n > 0);
    match e {
        Expr::Ident(name)
        | Expr::Member { member: name, .. }
        | Expr::OptionalMember { member: name, .. } => {
            matches!(name.as_str(), "timestamp" | "match_duration_ms").then_some(MS)
        }
        Expr::Unary { expr, .. } => unit(expr),
        Expr::Binary { op, left, right } => match op {
            BinOp::Add | BinOp::Sub => match (unit(left), unit(right)) {
                (Some(one), Some(other)) => (one == other).then_some(one),
                (Some(unit), None) => args::literal(right).map(|_| unit),
                (None, Some(unit)) => args::literal(left).map(|_| unit),
                (None, None) => None,
            },
            BinOp::Div => unit(left)?.checked_mul(whole(right)?),
            _ => None,
        },
        Expr::Call { func, args } => match (&**func, args.first()?) {
            (Expr::Ident(name), Arg::Positional(of))
                if matches!(
                    name.as_str(),
                    "abs" | "round" | "floor" | "ceil" | "min" | "max" | "to_int" | "to_float"
                ) =>
            {
                unit(of)
            }
            _ => None,
        },
        _ => None,
    }
}

/// The first difference of two times, in milliseconds, that `e` holds.
fn difference(e: &Expr) -> Option<&Expr> {
    let of_two_times = |left, right| unit(left) == Some(MS) && unit(right) == Some(MS);
    match e {
        Expr::Binary {
            op: BinOp::Sub,
            left,
            right,
        } if of_two_times(left, right) => return Some(e),
        _ => {}
    }
    let mut found = None;
    e.each_child(&mut |child| found = found.or_else(|| difference(child)));
    found
}

/// E062 on `e`, a call of the aggregate `name` over `value`, when that is a
/// number on no event: `sum(x > 7)`.
pub(super) fn aggregate(
    v: &mut Validator,
    e: &Expr,
    (name, value): (&str, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    let of_numbers = builtins::is_aggregate_function(name)
        && !matches!(name, "count" | "count_distinct" | "first" | "last")
        && !v.host.knows_aggregate(name);
    let kinds = of(v, value, within);
    if !of_numbers || !within.judged() || kinds.meets(Kinds::NUMBER) || kinds.is_never() {
        return;
    }
    let hint = if kinds == Kinds::TRUTH && name == "sum" {
        let counted = call("sum", vec![one_or_zero(value)]);
        format!("{} counts the events where it holds", quoted(&counted))
    } else {
        "an aggregate with no value is left out of every result".to_string()
    };
    let message = format!(
        "{} has no value: {} is {kinds}, where `{name}` takes numbers",
        quoted(e),
        quoted(value)
    );
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// Whether the constants of the program decide a condition in `stmt`, and
/// may leave out what stands beside it or after it: two of them are compared
/// (`"none" == "none"`), or one that is `true` or `false` says alone what an
/// `and`, an `or`, an `if` or a filter gives.
pub(super) fn decided(v: &Validator, stmt: &Stmt) -> bool {
    let decides = |e: &Expr| {
        let mut found = false;
        reads_nothing(v, e, &mut found);
        found
    };
    let one_of = |body: &[Spanned<Stmt>]| body.iter().any(|s| decided(v, &s.node));
    let tests = |e: &Expr| matches!(e, Expr::Bool(_)) || decides(e);
    match stmt {
        Stmt::StreamDecl { source, ops, .. } => {
            let drops_all = |op: &StreamOp| {
                matches!(
                    op,
                    StreamOp::Where(Expr::Bool(false)) | StreamOp::Having(Expr::Bool(false))
                )
            };
            source.expressions().into_iter().any(decides)
                || ops
                    .iter()
                    .any(|op| drops_all(op) || op.expressions().into_iter().any(decides))
        }
        Stmt::PatternDecl { expr, .. } => {
            let mut filters = expr.items().into_iter().filter_map(|i| i.filter.as_ref());
            filters.any(decides)
        }
        Stmt::VarDecl { value, .. }
        | Stmt::ConstDecl { value, .. }
        | Stmt::Assignment { value, .. }
        | Stmt::Expr(value)
        | Stmt::Return(Some(value)) => decides(value),
        Stmt::Emit { fields, .. } => fields.iter().any(|field| decides(&field.value)),
        Stmt::FnDecl { body, .. } => one_of(body),
        Stmt::For { iter, body, .. } => decides(iter) || one_of(body),
        // `while true` leaves nothing out.
        Stmt::While { cond, body } => decides(cond) || one_of(body),
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => {
            tests(cond)
                || one_of(then_branch)
                || elif_branches
                    .iter()
                    .any(|(cond, branch)| tests(cond) || one_of(branch))
                || else_branch.as_deref().is_some_and(one_of)
        }
        _ => false,
    }
}

/// Whether `e` reads nothing of an event; `found` says whether a condition
/// in it is decided.
fn reads_nothing(v: &Validator, e: &Expr, found: &mut bool) -> bool {
    // The name of a built-in is no value.
    let built_in = match e {
        Expr::Call { func, .. } => match func.as_ref() {
            Expr::Ident(name) if !v.symbols.functions.contains_key(name) => Some(&**func),
            _ => None,
        },
        _ => None,
    };
    let mut nothing = !matches!(e, Expr::Ident(_) | Expr::Lambda { .. } | Expr::Block { .. });
    e.each_child(&mut |child| {
        if !built_in.is_some_and(|name| std::ptr::eq(name, child)) {
            nothing &= reads_nothing(v, child, found);
        }
    });
    let is = |e: &Expr, value: bool| matches!(e, Expr::Bool(b) if *b == value);
    *found |= match e {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => is(left, false) || is(right, false),
        Expr::Binary {
            op: BinOp::Or,
            left,
            right,
        } => is(left, true) || is(right, true),
        Expr::Binary { op, .. } => nothing && (compares(*op) || *op == BinOp::Is),
        Expr::Call { func, .. } => match func.as_ref() {
            Expr::Ident(name) | Expr::Member { member: name, .. } => {
                nothing && given_by(name) == Kinds::TRUTH
            }
            _ => false,
        },
        Expr::If { cond, .. } => matches!(**cond, Expr::Bool(_)),
        _ => false,
    };
    nothing
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{arith, Value};

    /// A value of each kind, and of a number both an integer and a float.
    fn samples() -> Vec<(Value, Kinds)> {
        vec![
            (Value::Bool(true), Kinds::TRUTH),
            (Value::Int(2), Kinds::NUMBER),
            (Value::Float(1.5), Kinds::NUMBER),
            (Value::Str("a".into()), Kinds::STRING),
            (Value::array(vec![Value::Int(1)]), Kinds::LIST),
            (Value::map(crate::value::FxIndexMap::default()), Kinds::MAP),
            (Value::Duration(5), Kinds::DURATION),
            (Value::Timestamp(5), Kinds::TIME),
        ]
    }

    fn kind_of(value: &Value) -> Kinds {
        let sample = samples()
            .into_iter()
            .find(|(s, _)| std::mem::discriminant(s) == std::mem::discriminant(value));
        sample.expect("a sample of each kind").1
    }

    /// The table of the arithmetic is that of `arith`: an operation can be
    /// what it gives for a pair of samples of its operands, and nothing else.
    #[test]
    fn the_arithmetic_has_the_kinds_of_its_values() {
        use BinOp::*;
        for op in [
            Add, Sub, Mul, Div, Mod, Pow, BitAnd, BitOr, BitXor, Shl, Shr,
        ] {
            for (_, left) in samples() {
                for (_, right) in samples() {
                    let of = |kind: Kinds| {
                        let all = samples().into_iter();
                        all.filter(move |(_, k)| *k == kind).map(|(value, _)| value)
                    };
                    let given = of(left)
                        .flat_map(|l| of(right).map(move |r| (l.clone(), r)))
                        .filter_map(|(l, r)| arith::binary(op, &l, &r))
                        .fold(Kinds::NEVER, |all, value| all.or(kind_of(&value)));
                    let text = format!("{left} {} {right}", op.as_str());
                    assert_eq!(of_operation(op, left, right), given, "{text}");
                }
            }
        }
    }

    #[test]
    fn a_set_reads_as_the_kinds_it_holds() {
        assert_eq!(Kinds::TRUTH.to_string(), "true or false");
        let three = Kinds::LIST.or(Kinds::STRING).or(Kinds::NUMBER);
        assert_eq!(three.to_string(), "a number, a string or a list");
        for (kind, _) in Kinds::NAMES {
            assert!(Kinds::ANY.meets(kind), "{kind}");
            assert_eq!(kind.or(Kinds::NEVER), kind);
        }
    }

    /// A list of thousands is quoted by its start, cut between two
    /// characters.
    #[test]
    fn a_long_expression_is_quoted_by_its_start() {
        let long = Expr::Array(vec![Expr::Str("é".into()); 10_000]);
        let text = quoted(&long);
        assert!(text.starts_with("`[\"é\", \"é\""), "{text}");
        assert!(text.ends_with("...`"), "{text}");
        assert_eq!(text.chars().count(), QUOTED + 5);
    }
}
