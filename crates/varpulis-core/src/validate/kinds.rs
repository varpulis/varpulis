//! What an expression can be, whatever the event: a number, a string, true
//! or false.
//!
//! A condition holds when its value is `true`, and on nothing else. `and` and
//! `or` read an operand that is neither true nor false as false, `not` of one
//! has no value, and an operation on values it does not take has none. Where
//! the text of an expression says that it is never true nor false
//! (`"denied"`, `len(xs)`, `x + 1`, `null`), it tests nothing as a condition or
//! as an operand, and is refused there (E060). So is an operation that has a
//! value on no event (E062): `len(xs) > "3"` orders a number and a string. So is
//! one that says the same of every event that has what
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
//! A constant is judged as the literal it holds, but for this: a program may
//! leave an expression out by a constant. `LIMIT == "none" or n * 2 > LIMIT`
//! orders a number and a string when `LIMIT` is `"none"`, and then nothing reads
//! the comparison. A condition on constants alone is not judged, nor is what
//! nothing reads for what it gives ([`leaves_out`]). All the rest is, in the
//! same expression and beside it.

use std::borrow::Cow;
use std::collections::BTreeSet;

use super::args::{self, render};
use super::calls::{values_given, At, Mode, Use};
use super::given::event_alone;
use super::shapes::{may_be_a_list, Held, Shape};
use super::values::{is_no_integer, NO_VALUE, WRITE_AN_INTEGER};
use super::{builtins, constants, Severity, Validator};
use crate::ast::{Arg, BinOp, Expr, SasePatternExpr, StreamOp, StreamSource, UnaryOp};
use crate::beside::{self, Time};
use crate::constant::{self, NoLiteral};
use crate::span::Span;
use crate::types::Type;
use crate::Value;

/// A condition, or an operand of `and`, `or` or `not`, that is neither true
/// nor false on any event.
const NO_TRUTH: &str = "E060";
/// `not` of a value that is neither true nor false: it holds where there is
/// none.
const NOT_OF_A_VALUE: &str = "W060";
/// A field alone as a condition: it holds on `true` alone.
const BARE_FIELD: &str = "W061";
/// A range read as what lies between its two ends.
const IS_A_LIST: &str = "W062";

/// What comes of an expression with no value, for a hint.
pub(super) const WITHOUT_A_VALUE: &str = "an expression with no value drops every event in a \
                                          `.where()` and leaves its field out of every `.emit()`";

/// The most characters of an expression that a message quotes: a program may
/// write a list of thousands.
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

    /// Those that are `other` too.
    const fn among(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /// Those that are not `other`.
    const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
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
    let e = e.literal();
    let inner = |held: &Expr| of(v, held, at.within(v, e, false));
    match e {
        Expr::Bool(_) => Kinds::TRUTH,
        Expr::Int(_) | Expr::Float(_) => Kinds::NUMBER,
        Expr::Str(_) => Kinds::STRING,
        Expr::Array(_) => Kinds::LIST,
        // From or to no number, it is refused itself ([`range`]).
        Expr::Range { start, end, .. } => {
            let number = |side: &Expr| inner(side).meets(Kinds::NUMBER);
            if number(start) && number(end) {
                Kinds::LIST
            } else {
                Kinds::NEVER
            }
        }
        Expr::Map(_) => Kinds::MAP,
        Expr::Duration(_) => Kinds::DURATION,
        Expr::Timestamp(_) => Kinds::TIME,
        Expr::Lambda { .. } => Kinds::NEVER,
        Expr::Null | Expr::Index { .. } => Kinds::ANY,
        // A part of a list is one, and a part of a text is one.
        Expr::Slice { expr, .. } => match inner(expr).among(Kinds::LIST.or(Kinds::STRING)) {
            Kinds::NEVER => Kinds::LIST.or(Kinds::STRING),
            kinds => kinds,
        },
        Expr::Ident(_) | Expr::Member { .. } | Expr::OptionalMember { .. } => at.kinds_of(v, e),
        // `literal` has read through it.
        Expr::Constant(_) => Kinds::ANY,
        Expr::Binary { op, left, right } => {
            // `and`, `==`: true or false whatever the operands are.
            match of_operation(*op, Kinds::NEVER, Kinds::NEVER) {
                Kinds::NEVER => {
                    let sides = [left, right].map(|side| (&**side, inner(side)));
                    // Beside a number, a field declared one is a number. A field that
                    // nothing declares may be a date, and so is the sum then.
                    let is_a_number = |(side, kinds): &(&Expr, Kinds)| {
                        let of_a_number =
                            |ty: &Type| matches!(v.declared.followed(ty), Type::Int | Type::Float);
                        let is_declared = || {
                            let at = at.within(v, e, false);
                            at.declared_as(v, side.literal(), of_a_number).is_some()
                        };
                        *kinds == Kinds::NUMBER || (kinds.meets(Kinds::NUMBER) && is_declared())
                    };
                    let is_a_sum = matches!(op, BinOp::Add | BinOp::Sub);
                    if is_a_sum && sides.iter().all(is_a_number) {
                        Kinds::NUMBER
                    } else {
                        of_operands(*op, sides[0], sides[1])
                    }
                }
                kinds => kinds,
            }
        }
        Expr::OfTimes { operation, .. } => inner(operation),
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

/// A duration or a date: what an operator reads a number and a string beside
/// ([`crate::beside`]).
const TIMES: Kinds = Kinds::DURATION.or(Kinds::TIME);

/// [`of_operation`] on two operands with the kinds of each.
fn of_operands(op: BinOp, left: (&Expr, Kinds), right: (&Expr, Kinds)) -> Kinds {
    let given = met(left, right).map(|(left, right)| of_operation(op, left, right));
    given[0].or(given[1])
}

/// The kinds that an operator reads of two operands together, with the kinds of
/// each: of a string that the program writes out, the string beside another value
/// than a duration or a date, and beside one of these the one that it writes, or
/// nothing.
fn met((left, on_left): (&Expr, Kinds), (right, on_right): (&Expr, Kinds)) -> [(Kinds, Kinds); 2] {
    let written = |e: &Expr| match e.literal() {
        Expr::Str(text) => Some(match beside::written(text) {
            Some(Value::Duration(_)) => Kinds::DURATION,
            Some(_) => Kinds::TIME,
            None => Kinds::NEVER,
        }),
        _ => None,
    };
    match (written(left), written(right)) {
        (Some(time), None) => [
            (on_left, on_right.without(TIMES)),
            (time, on_right.among(TIMES)),
        ],
        (None, Some(time)) => [
            (on_left.without(TIMES), on_right),
            (on_left.among(TIMES), time),
        ],
        _ => [(on_left, on_right), (Kinds::NEVER, Kinds::NEVER)],
    }
}

/// Whether a value of `left` can be equal to one of `right`, two operands with the
/// kinds of each.
fn may_be_equal(left: (&Expr, Kinds), right: (&Expr, Kinds)) -> bool {
    let read = Kinds::NUMBER.or(Kinds::STRING);
    met(left, right).into_iter().any(|(left, right)| {
        left.meets(right)
            || (left.meets(TIMES) && right.meets(read))
            || (left.meets(read) && right.meets(TIMES))
    })
}

/// What `left op right` can be: nothing, for kinds the operator does not
/// take together. For the arithmetic, what [`crate::arith`] gives.
fn of_operation(op: BinOp, left: Kinds, right: Kinds) -> Kinds {
    let both = |kind| left.meets(kind) && right.meets(kind);
    // One of each, on either side.
    let beside = |one, other| {
        (left.meets(one) && right.meets(other)) || (left.meets(other) && right.meets(one))
    };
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
            let read = beside(TIMES, Kinds::NUMBER.or(Kinds::STRING));
            let ordered = numbers.0 || durations.0 || strings.0 || both(Kinds::TIME) || read;
            given(&[(ordered, Kinds::TRUTH)])
        }
        BinOp::In | BinOp::NotIn => {
            let of_a_string = right.meets(Kinds::MAP.or(Kinds::STRING));
            let looked_for = (right.meets(Kinds::LIST) && !left.is_never())
                || (left.meets(Kinds::STRING) && of_a_string);
            given(&[(looked_for, Kinds::TRUTH)])
        }
        // A string is read as a duration or as a date.
        BinOp::Add => {
            let of_a_date = Kinds::NUMBER.or(Kinds::DURATION).or(Kinds::STRING);
            given(&[
                numbers,
                durations,
                strings,
                (beside(Kinds::NUMBER, Kinds::DURATION), Kinds::NUMBER),
                (beside(Kinds::STRING, Kinds::DURATION), TIMES),
                (beside(of_a_date, Kinds::TIME), Kinds::TIME),
            ])
        }
        BinOp::Sub => {
            let from_a_date = Kinds::NUMBER.or(Kinds::DURATION).or(Kinds::STRING);
            let less_a_date = Kinds::NUMBER.or(Kinds::STRING).or(Kinds::TIME);
            let of_a_string = left.meets(Kinds::STRING) && right.meets(Kinds::DURATION);
            given(&[
                numbers,
                durations,
                (beside(Kinds::NUMBER, Kinds::DURATION), Kinds::NUMBER),
                (beside(Kinds::STRING, Kinds::DURATION), Kinds::DURATION),
                (of_a_string, Kinds::TIME),
                (
                    left.meets(Kinds::TIME) && right.meets(from_a_date),
                    Kinds::TIME,
                ),
                (
                    left.meets(Kinds::TIME) && right.meets(Kinds::STRING),
                    Kinds::NUMBER,
                ),
                (
                    left.meets(less_a_date) && right.meets(Kinds::TIME),
                    Kinds::NUMBER,
                ),
            ])
        }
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

/// Cuts each part of `text` between backticks, what a program writes or a value,
/// to the length that [`quoted`] gives one: a list may hold thousands.
pub(super) fn cut_what_is_quoted(text: &mut String) {
    // As many bytes as characters, at least.
    if text.len() <= QUOTED {
        return;
    }
    let mut parts: Vec<Cow<'_, str>> = text.split('`').map(Cow::Borrowed).collect();
    let mut cut = false;
    for part in parts.iter_mut().skip(1).step_by(2) {
        if let Some((end, _)) = part.char_indices().nth(QUOTED) {
            *part = Cow::Owned(format!("{}...", &part[..end]));
            cut = true;
        }
    }
    if cut {
        *text = parts.join("`");
    }
}

/// Whether `e`, which can be `kinds`, is never true nor false. A lambda has
/// no value; an operation that never has one is refused as such.
fn tests_nothing(e: &Expr, kinds: Kinds) -> bool {
    let of_a_kind = !kinds.is_never() || matches!(e, Expr::Lambda { .. });
    matches!(e.literal(), Expr::Null) || (!kinds.meets(Kinds::TRUTH) && of_a_kind)
}

/// E060 on `e`, which can be `kinds`, and what comes of it.
fn no_truth(v: &mut Validator, e: &Expr, kinds: Kinds, so: String, hint: String, span: Span) {
    let what = match e.literal() {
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
    if !at.judged() {
        return;
    }
    if tests_nothing(e, kinds) {
        never_holds(v, e, at, kinds, place, span);
    } else if kinds == Kinds::ANY {
        bare_field(v, e, at, place, span);
    }
}

/// The condition `e` of an `if`, a `while` or a `.filter()`: `place`.
pub(super) fn test(v: &mut Validator, e: &Expr, at: At<'_, '_>, place: &str, span: Span) {
    let kinds = of(v, e, at);
    if at.judged() && tests_nothing(e, kinds) {
        never_holds(v, e, at, kinds, place, span);
    }
}

fn never_holds(v: &mut Validator, e: &Expr, at: At<'_, '_>, kinds: Kinds, place: &str, span: Span) {
    let hint = test_of(v, e, at, kinds, true);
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
        None => test_of(v, chain[idle], at.within(v, e, false), kinds, true),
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
    // An operand that says alone what the chain gives may leave the others out.
    let leaves_one_out = |operand: &&Expr| leaves_out(v, operand, op == BinOp::And);
    if chain.iter().any(leaves_one_out) {
        return None;
    }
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
    if !within.judged() || matches!(e.literal(), Expr::Null) || !tests_nothing(e, kinds) {
        return;
    }
    let hint = test_of(v, e, within, kinds, false);
    if reads_nothing(v, e) {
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
    match e.literal() {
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

const fn is_in(op: BinOp) -> bool {
    matches!(op, BinOp::In | BinOp::NotIn)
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
fn test_of(v: &Validator, e: &Expr, at: At<'_, '_>, kinds: Kinds, holds: bool) -> String {
    let x = || Expr::Ident("x".to_string());
    let (left, does, does_not, right) = match e.literal() {
        Expr::Lambda { .. } => {
            return "write the condition alone, on the fields of the event: `x > 5`".to_string();
        }
        Expr::Null => return "write `x is null`".to_string(),
        // An event is there or it is not.
        e if event_alone(v, e, at).is_some() => {
            let not = if holds { "not " } else { "" };
            return format!("write a test of it: `{} is {not}null`", render(e));
        }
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
            let some = Expr::Str("...".into());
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
            } if compares(*compared)
                && op == BinOp::Or
                && matches!(chain[idle].literal(), Expr::Null) =>
            {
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
                    compared_with(op, *compared, left, values)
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
            Some(compared_with(BinOp::Or, *op, left, values))
        }
        BinOp::In | BinOp::NotIn => Some(binary(*op, (**left).clone(), Expr::Array(values))),
        _ => None,
    }
}

/// Whether the value read where `at` says is tested: it is a condition, or
/// an operand of one.
fn is_tested(at: At<'_, '_>) -> bool {
    matches!(at.used, Use::Read | Use::Taken)
        && match at.held {
            None => true,
            Some((Expr::Binary { op, .. }, _)) => matches!(op, BinOp::And | BinOp::Or),
            Some((Expr::Unary { op, .. }, _)) => *op == UnaryOp::Not,
            Some((e, _)) => matches!(e, Expr::If { .. }),
        }
}

/// `left compared value` for each of `values`, joined by `op`: as a list for
/// an equality.
fn compared_with(
    op: BinOp,
    compared: BinOp,
    left: &Expr,
    values: impl Iterator<Item = Expr>,
) -> Expr {
    let listed = match compared {
        BinOp::Eq => BinOp::In,
        BinOp::NotEq => BinOp::NotIn,
        _ => {
            let each = values.map(|value| binary(compared, left.clone(), value));
            let all = each.reduce(|all, one| binary(op, all, one));
            return all.unwrap_or(Expr::Null);
        }
    };
    binary(listed, left.clone(), Expr::Array(values.collect()))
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
    if !within.judged() || equals_a_range(v, e, (left, op, right), within, span) {
        return;
    }
    looked_up_in_a_range(v, e, (left, op, right), within, span);
    let (on_left, on_right) = (of(v, left, within), of(v, right, within));
    let sides = [(left, on_left), (right, on_right)];
    if reads_another_unit(v, e, op, sides, within, span) {
        return;
    }
    // The values that `left` is compared with, one or those of a list. Nothing
    // is said of an empty one, which a constant holds to be filled.
    let listed = match (op, right.literal()) {
        (BinOp::In | BinOp::NotIn, list @ Expr::Array(items)) => {
            let place = std::ptr::from_ref(list);
            let known = v.listed.get(&place).copied();
            let kinds = known.unwrap_or_else(|| {
                let kinds = items.iter().map(|item| of(v, item, within));
                kinds.fold(Kinds::NEVER, Kinds::or)
            });
            // That of a constant, once for all that read it.
            if !std::ptr::eq(right, list) {
                v.listed.insert(place, kinds);
            }
            Some(kinds).filter(|kinds| !kinds.is_never())
        }
        (BinOp::Eq | BinOp::NotEq, _) => Some(on_right),
        _ => None,
    };
    let fits = match (listed, right.literal()) {
        // A string of the list may write the duration or the date looked for.
        (Some(kinds), Expr::Array(items))
            if op != BinOp::Eq && op != BinOp::NotEq && kinds.meets(Kinds::STRING) =>
        {
            let mut items = items.iter().map(|item| (item, of(v, item, within)));
            items.any(|item| may_be_equal((left, on_left), item))
        }
        (Some(kinds), _) => may_be_equal((left, on_left), (right, kinds)),
        (None, _) => !of_operands(op, (left, on_left), (right, on_right)).is_never(),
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
        .map(|(e, kinds)| match e.literal() {
            Expr::Array(_) if is_in(op) && std::ptr::eq(*e, right) => {
                format!("each value of {} is {kinds}", quoted(e))
            }
            _ => format!("{} is {kinds}", quoted(e)),
        })
        .collect();
    let known = known.join(" and ");
    let written = quoted(e);
    // `==` has none for a duration or a date beside a string that writes neither.
    let is_unread =
        |time: Kinds, text| time.without(TIMES).is_never() && text == Kinds::STRING && !is_in(op);
    let is_unread = is_unread(on_left, on_right) || is_unread(on_right, on_left);
    let message = if listed.is_some() && !is_unread {
        // For an event without what it reads, it has no value.
        let on = match op {
            BinOp::Eq | BinOp::In => "true on no event",
            _ => "true on every event",
        };
        format!("{written} is {on}: {known}")
    } else {
        format!("{written} has no value: {known}, where {}", taken_by(op))
    };
    // An event is compared, and computed with, by its fields.
    let a_field = |e: &Expr| event_alone(v, e, within).map(|event| event.a_field(e));
    let hint = match (a_field(left), a_field(right)) {
        (None, None) => instead((left, on_left), op, (right, on_right)),
        (l, r) => {
            let fields = if l.is_some() && r.is_some() {
                "compare a field of each"
            } else {
                "read one of its fields"
            };
            let l = l.unwrap_or_else(|| left.clone());
            let test = binary(op, l, r.unwrap_or_else(|| right.clone()));
            Some(format!("{fields}: {}", quoted(&test)))
        }
    };
    let hint = hint.unwrap_or_else(|| {
        if listed.is_some() {
            "compare two values of one kind".to_string()
        } else {
            WITHOUT_A_VALUE.to_string()
        }
    });
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
}

/// What the sides of `left op right` are declared to hold, for an operator that
/// reads a time beside a number or a string. Nothing beside a duration or a date:
/// the operator reads a string there whatever is declared. But a comparison with one of
/// the time that `b.at` is declared to hold says so: it is one for all the events of a
/// closure that hold this time ([`Expr::alias_reads_of_times`]).
pub(super) fn declared_times(
    v: &Validator,
    (left, op, right): (&Expr, BinOp, &Expr),
    within: At<'_, '_>,
) -> [Option<Time>; 2] {
    use BinOp::{Add, Eq, Ge, Gt, In, Le, Lt, NotEq, NotIn, Sub};
    let of_an_event = |e: &Expr| matches!(e, Expr::Member { .. }) && !matches!(op, Add | Sub);
    let declared = |e: &Expr, other: &Expr| {
        let written = match other.literal() {
            Expr::Duration(_) => Time::Duration,
            Expr::Timestamp(_) => Time::Date,
            _ => return declared_time(v, e, within),
        };
        let is_so = |time: &Time| *time == written;
        let time = declared_time(v, e, within).filter(is_so);
        time.filter(|_| of_an_event(e))
    };
    match op {
        Eq | NotEq | Lt | Le | Gt | Ge | Add | Sub => {
            [declared(left, right), declared(right, left)]
        }
        In | NotIn => [declared(left, right), None],
        _ => [None, None],
    }
}

/// The time that `e` is declared to hold, when it is a field that each event that has it
/// declares one.
pub(super) fn declared_time(v: &Validator, e: &Expr, within: At<'_, '_>) -> Option<Time> {
    match held(v, e, within)? {
        Held::Time(time) => Some(time),
        Held::Milliseconds | Held::Another => None,
    }
}

/// Whether the value of `e` may be a duration or a date that the program makes. A field of an
/// event of the outside is a text or a number there, which an operator may read as a time.
pub(super) fn may_be_a_time(v: &Validator, e: &Expr, at: At<'_, '_>) -> bool {
    let from_outside = |(event, _): (&Shape<'_>, _)| event.is_of_the_outside();
    of(v, e, at).meets(TIMES)
        && v.made_times.may_be_in(e)
        && !at.field(v, e).is_some_and(from_outside)
}

/// Whether both `sides` are durations and nothing else, or dates: two that `==` holds equal
/// are then one value.
pub(super) fn are_written_one_way(v: &Validator, sides: [&Expr; 2], at: At<'_, '_>) -> bool {
    let [left, right] = sides.map(|side| of(v, side, at));
    left == right && (left == Kinds::DURATION || left == Kinds::TIME)
}

/// What `e` is declared to hold, when it is a field that events have. In the body of a
/// function, those are the events that it is called for.
fn held(v: &Validator, e: &Expr, within: At<'_, '_>) -> Option<Held> {
    let Some(calls) = within.calls else {
        return declared_there(v, e, within);
    };
    let mut of = e;
    while let Some((object, _)) = entry(of) {
        of = object;
    }
    if matches!(of, Expr::Ident(name) if within.owns(name)) {
        return None;
    }
    let mut on_each = calls
        .each(within)
        .filter_map(|(at, _)| declared_there(v, e, at));
    let held = on_each.next()?;
    on_each.all(|other| other == held).then_some(held)
}

/// What the events that `within` reads and that have `e` are declared to hold in it: a
/// field of the event, or of the struct that one is declared.
fn declared_there(v: &Validator, e: &Expr, within: At<'_, '_>) -> Option<Held> {
    let named = by_names(e);
    let mut field = named.as_ref().unwrap_or(e);
    // Those read in the field, the last first.
    let mut names: Vec<&str> = Vec::new();
    let mut another = None;
    loop {
        let held = within.held(v, field, |ty| {
            let mut names = names.iter().rev();
            let ty = names.try_fold(ty, |ty, name| v.declared.field_in(ty, name))?;
            time_of(v, ty)
        });
        match held {
            Some(Held::Another) => another = held,
            Some(_) => return held,
            None => {}
        }
        let Some((object, name)) = entry(field) else {
            return another;
        };
        names.push(name);
        field = object;
    }
}

/// What `e` reads an entry of, and the name of the entry: `who` and `born`, for
/// `who.born` and for `who["born"]`.
fn entry(e: &Expr) -> Option<(&Expr, &str)> {
    match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            Some((expr, member))
        }
        Expr::Index { expr, index } => match index.literal() {
            Expr::Str(member) => Some((expr, member)),
            _ => None,
        },
        _ => None,
    }
}

/// `e`, when it reads an entry by its key, as it reads it by its name: `a.who.born`
/// for `a["who"]["born"]`.
fn by_names(e: &Expr) -> Option<Expr> {
    let (object, name) = entry(e)?;
    let named = by_names(object);
    if named.is_none() && !matches!(e, Expr::Index { .. }) {
        return None;
    }
    Some(Expr::Member {
        expr: Box::new(named.unwrap_or_else(|| object.clone())),
        member: name.into(),
    })
}

/// The time that a value of type `ty` is, the one that it is an option of, or that
/// its name stands for.
fn time_of<'t>(v: &'t Validator, mut ty: &'t Type) -> Option<Time> {
    // `type T = T` leads to itself.
    for _ in 0..=constants::MOST_ALIASES {
        ty = match ty {
            Type::Timestamp => return Some(Time::Date),
            Type::Duration => return Some(Time::Duration),
            Type::Optional(inner) => inner,
            Type::Named(name) => v.aliases.get(name)?,
            _ => return None,
        };
    }
    None
}

/// E062 on `e`, which reads as milliseconds, beside a duration or a date, a
/// number of seconds, of minutes, of hours or of days that is made of times:
/// `(b.timestamp - a.timestamp) / 1000 < 5s`. Whether it is one.
fn reads_another_unit(
    v: &mut Validator,
    e: &Expr,
    op: BinOp,
    sides: [(&Expr, Kinds); 2],
    within: At<'_, '_>,
    span: Span,
) -> bool {
    use BinOp::{Add, Eq, Ge, Gt, Le, Lt, NotEq, Sub};
    if !matches!(op, Eq | NotEq | Lt | Le | Gt | Ge | Add | Sub) {
        return false;
    }
    let [left, right] = sides;
    let counts = |(number, kinds): (&Expr, Kinds), (_, other): (&Expr, Kinds)| {
        let is_beside = !other.is_never() && other.or(TIMES) == TIMES;
        if !is_beside || !kinds.meets(Kinds::NUMBER) {
            return None;
        }
        let of = unit(v, number, within)?;
        // Half of a time, or its share of 500 events, is still a time.
        let named = match of / MS {
            1_000 => "seconds",
            60_000 => "minutes",
            3_600_000 => "hours",
            86_400_000 => "days",
            _ => return None,
        };
        Some((of, named))
    };
    let (is_left, (of, named)) = match (counts(left, right), counts(right, left)) {
        (Some(unit), _) => (true, unit),
        (_, Some(unit)) => (false, unit),
        _ => return false,
    };
    let (number, time) = if is_left {
        (left, right)
    } else {
        (right, left)
    };
    let message = format!(
        "{} reads {} as milliseconds, beside {}, and it is a number of {named}",
        quoted(e),
        quoted(number.0),
        time.1
    );
    let with = |number: &Expr, time: &Expr| {
        let (left, right) = if is_left {
            (number, time)
        } else {
            (time, number)
        };
        quoted(&binary(op, left.clone(), right.clone()))
    };
    let hint = match (number.0, time.0.literal()) {
        (Expr::Binary { left: ms, .. }, _) if unit(v, ms, within) == Some(MS) => {
            format!("compare the milliseconds: write {}", with(ms, time.0))
        }
        (_, Expr::Duration(ns)) if ns.is_multiple_of(of) => {
            let count = Expr::Int(i64::try_from(ns / of).unwrap_or(i64::MAX));
            format!("write {}", with(number.0, &count))
        }
        _ => "give a number of milliseconds".to_string(),
    };
    v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
    true
}

/// What to say of `e`, the equality of a value and a range, which is the list of
/// its integers: an error (E062) where the program says that the value is no
/// list, and a warning (W062) where nothing says what it is. Whether it is one
/// or the other.
fn equals_a_range(
    v: &mut Validator,
    e: &Expr,
    (left, op, right): (&Expr, BinOp, &Expr),
    within: At<'_, '_>,
    span: Span,
) -> bool {
    let is_in = match op {
        BinOp::Eq => true,
        BinOp::NotEq => false,
        _ => return false,
    };
    let (range, value) = match (left.literal(), right.literal()) {
        (_, Expr::Range { .. }) => (right, left),
        (Expr::Range { .. }, _) => (left, right),
        _ => return false,
    };
    let kinds = of(v, value, within);
    let is_a_list = kinds != Kinds::ANY && kinds.meets(Kinds::LIST);
    if is_a_list || within.declared_as(v, value, may_be_a_list).is_some() {
        return false;
    }
    let unknown = kinds == Kinds::ANY && within.declared_as(v, value, |_| true).is_none();
    let (severity, code) = if unknown {
        (Severity::Warning, IS_A_LIST)
    } else {
        (Severity::Error, NO_VALUE)
    };
    let message = format!(
        "{} compares {} with a whole list, that of the integers of {}",
        quoted(e),
        quoted(value),
        quoted(range)
    );
    let meant = if no_integer(v, value, range, within).is_some() {
        between(value, is_in, range)
    } else {
        let op = if is_in { BinOp::In } else { BinOp::NotIn };
        binary(op, value.clone(), range.clone())
    };
    let hint = format!("write {}", quoted(&meant));
    v.emit_with_hint(severity, span, code, message, hint);
    true
}

/// Why `value` or an end of `range` is no integer, where the program says it:
/// what lies between the two ends is meant, and a range is the list of its
/// integers.
fn no_integer(v: &Validator, value: &Expr, range: &Expr, within: At<'_, '_>) -> Option<String> {
    let Expr::Range { start, end, .. } = range.literal() else {
        return None;
    };
    let ends = [start, end];
    let fraction = ends.into_iter().find(|end| constants::is_a_fraction(end));
    match fraction {
        Some(end) => Some(format!("{} is no integer", quoted(end))),
        None => is_a_float(v, value, within).then(|| format!("{} is a float", quoted(value))),
    }
}

/// `value` between the two ends of `range`, or out of them when not `is_in`:
/// `value >= 1 and value < 8` for `1..8`.
fn between(value: &Expr, is_in: bool, range: &Expr) -> Expr {
    let Expr::Range {
        start,
        end,
        inclusive,
    } = range.literal()
    else {
        return range.clone();
    };
    let (join, low, high) = match (is_in, *inclusive) {
        (true, false) => (BinOp::And, BinOp::Ge, BinOp::Lt),
        (true, true) => (BinOp::And, BinOp::Ge, BinOp::Le),
        (false, false) => (BinOp::Or, BinOp::Lt, BinOp::Ge),
        (false, true) => (BinOp::Or, BinOp::Lt, BinOp::Gt),
    };
    let than = |op: BinOp, end: &Expr| binary(op, value.clone(), end.clone());
    binary(join, than(low, start), than(high, end))
}

/// W062 on `e`, which looks `left` up in a range or in a list that holds one,
/// where the range is taken for what lies between its two ends: it is the list of
/// its integers, which holds no 2500.5, and one value of a list that holds it.
fn looked_up_in_a_range(
    v: &mut Validator,
    e: &Expr,
    (left, op, right): (&Expr, BinOp, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    let is_in = match op {
        BinOp::In => true,
        BinOp::NotIn => false,
        _ => return,
    };
    let joined =
        |all: Expr, one: Expr| binary(if is_in { BinOp::Or } else { BinOp::And }, all, one);
    let (message, hint) = match right.literal() {
        // A list of thousands that a constant holds is not gone through.
        _ if matches!(right, Expr::Constant(constant) if constant.value().is_some()) => return,
        Expr::Range { .. } => {
            let Some(why) = no_integer(v, left, right, within) else {
                return;
            };
            let message = format!(
                "{} looks for an integer: a range is the list of its integers, and {why}",
                quoted(e)
            );
            (message, between(left, is_in, right))
        }
        Expr::Array(items) => {
            let is_a_range = |item: &&Expr| matches!(item.literal(), Expr::Range { .. });
            let Some(range) = items.iter().find(is_a_range) else {
                return;
            };
            let (ranges, values): (Vec<_>, Vec<_>) = items.iter().partition(is_a_range);
            let of_the_values = match values.as_slice() {
                [] => None,
                [one] => {
                    let op = if is_in { BinOp::Eq } else { BinOp::NotEq };
                    Some(binary(op, left.clone(), (*one).clone()))
                }
                all => {
                    let all = all.iter().map(|value| (*value).clone()).collect();
                    Some(binary(op, left.clone(), Expr::Array(all)))
                }
            };
            let of_the_ranges = ranges.into_iter();
            let of_the_ranges = of_the_ranges.map(|range| binary(op, left.clone(), range.clone()));
            let mut each = of_the_values.into_iter().chain(of_the_ranges);
            let Some(first) = each.next() else {
                return;
            };
            let message = format!(
                "{} looks for {} among the values of the list, and {} is one of them, a list \
                 itself",
                quoted(e),
                quoted(left),
                quoted(range)
            );
            (message, each.fold(first, joined))
        }
        _ => return,
    };
    let hint = format!("write {}", quoted(&hint));
    v.emit_with_hint(Severity::Warning, span, IS_A_LIST, message, hint);
}

/// Whether `e` is a float for what the program says: a field declared one, an
/// average, a result that is one, or arithmetic on one.
fn is_a_float(v: &Validator, e: &Expr, at: At<'_, '_>) -> bool {
    gives_a_float(e, &|read| {
        let is_one = |ty: &Type| is_a(ty, &[Type::Float]);
        let is_computed = |(event, field): (&Shape<'_>, &str)| {
            event.is_computed_as(field, &|e| gives_a_float(e, &|_| false))
        };
        at.declared_as(v, read, is_one).is_some() || at.field(v, read).is_some_and(is_computed)
    })
}

/// Whether `e` gives a float, `is_one` saying it of what is no operation.
fn gives_a_float(e: &Expr, is_one: &dyn Fn(&Expr) -> bool) -> bool {
    match e.literal() {
        Expr::Float(_) => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => gives_a_float(expr, is_one),
        Expr::Binary {
            op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div,
            left,
            right,
        } => gives_a_float(left, is_one) || gives_a_float(right, is_one),
        Expr::Call { func, .. } => matches!(&**func, Expr::Ident(name) if matches!(
            name.as_str(),
            "avg" | "stddev" | "variance" | "median" | "percentile" | "p50" | "p95" | "p99"
                | "ema" | "to_float" | "sqrt" | "log" | "log10" | "exp" | "sin" | "cos" | "tan"
        )),
        e => is_one(e),
    }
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

/// E062 on the range `e` when one of its `sides`, where it starts and where it
/// ends, is never a number.
pub(super) fn range(
    v: &mut Validator,
    e: &Expr,
    sides: (&Expr, &Expr),
    within: At<'_, '_>,
    span: Span,
) {
    if !within.judged() {
        return;
    }
    for side in [sides.0, sides.1] {
        let kinds = of(v, side, within);
        if kinds.meets(Kinds::NUMBER) || kinds.is_never() {
            continue;
        }
        let message = format!(
            "{} has no value: {} is {kinds}, where a range goes from an integer to another",
            quoted(e),
            quoted(side)
        );
        let hint = "write its two ends as integers: `1..10`".to_string();
        v.emit_with_hint(Severity::Error, span, NO_VALUE, message, hint);
        return;
    }
}

/// What `op` takes, for a message.
fn taken_by(op: BinOp) -> String {
    let takes = match op {
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            "takes two numbers, two strings, two durations or two timestamps, and reads a number \
             beside a duration or a timestamp as milliseconds, a string as the one that it writes"
        }
        BinOp::Eq | BinOp::NotEq => {
            "reads a string beside a duration or a timestamp as the one that it writes"
        }
        BinOp::In | BinOp::NotIn => "looks in a list, or for a string in a map or a string",
        BinOp::Add => {
            "takes two numbers, two durations or two strings, and a duration or a number beside a \
             timestamp"
        }
        BinOp::Sub => {
            "takes two numbers, two durations or two timestamps, and a duration or a number from a \
             timestamp"
        }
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
    if let (BinOp::In | BinOp::NotIn, Expr::Array(items)) = (op, right.literal()) {
        let number = |item| written_in(item, op).filter(|_| on_left == Kinds::NUMBER);
        let numbers = items.iter().map(number).collect::<Option<Vec<_>>>()?;
        return write(again(left, &Expr::Array(numbers)));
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
        if let Some(number) = written_in(right, op) {
            return write(again(left, &number));
        }
    } else if on_right == Kinds::NUMBER {
        if let Some(number) = written_in(left, op) {
            return write(again(&number, right));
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
        _ if on_left == Kinds::TRUTH || on_right == Kinds::TRUTH => {
            let truth = if on_left == Kinds::TRUTH { left } else { right };
            Some(format!("{} is a number", quoted(&one_or_zero(truth))))
        }
        _ => None,
    }
}

/// What `e`, a string that `op` has beside a number, writes: a number, or a duration
/// or a date where `op` reads one beside a number.
fn written_in(e: &Expr, op: BinOp) -> Option<Expr> {
    let evaluated = args::literal(e);
    let Expr::Str(text) = evaluated.as_ref().unwrap_or_else(|| e.literal()) else {
        return None;
    };
    let int = text.parse().map(Expr::Int).ok();
    let float = || text.parse().ok().filter(|f: &f64| f.is_finite());
    let time = || match beside::written(text)? {
        Value::Duration(ns) => Some(Expr::Duration(ns)),
        // A program writes a date at a whole second.
        Value::Timestamp(ns) if ns % 1_000_000_000 == 0 => Some(Expr::Timestamp(ns)),
        _ => None,
    };
    let reads_a_time = compares(op) || matches!(op, BinOp::Add | BinOp::Sub);
    int.or_else(|| float().map(Expr::Float))
        .or_else(|| time().filter(|_| reads_a_time))
}

/// A millisecond, in nanoseconds.
const MS: u64 = 1_000_000;

/// How long one of `e` is, in nanoseconds, when `e` is the time of an event,
/// the time a match took, a field declared a duration or a date, or a number made
/// of those: a millisecond for `b.timestamp - a.timestamp`, a second for a
/// thousandth of it.
fn unit(v: &Validator, e: &Expr, within: At<'_, '_>) -> Option<u64> {
    let unit = |e: &Expr| unit(v, e, within);
    let whole = |e: &Expr| u64::try_from(args::count(e)?).ok().filter(|n| *n > 0);
    match e {
        Expr::Ident(name)
        | Expr::Member { member: name, .. }
        | Expr::OptionalMember { member: name, .. }
            if matches!(name.as_str(), "timestamp" | "match_duration_ms")
                && of(v, e, within) == Kinds::NUMBER =>
        {
            Some(MS)
        }
        Expr::Ident(_) | Expr::Member { .. } | Expr::OptionalMember { .. } | Expr::Index { .. } => {
            match held(v, e, within)? {
                Held::Time(_) | Held::Milliseconds => Some(MS),
                Held::Another => None,
            }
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
        && !builtins::is_of_any_value(name)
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

/// What the constants of the program say alone of a condition.
#[derive(Clone, Copy, PartialEq)]
enum Decided {
    /// It is `true` on every event, or `false` on every one.
    To(bool),
    /// It is the same on every event, and not worked out: `is_null(LIMIT)`.
    ToOne,
}

/// The parts of an expression that the constants of the program decide, as
/// `LIMIT == "none"`, and those that such a condition leaves out: the other side
/// of its `and` or of its `or`, and the branch that its `if` does not take.
#[derive(Default)]
pub(super) struct LeftOut(BTreeSet<*const Expr>);

impl LeftOut {
    pub(super) fn of(v: &Validator, e: &Expr) -> Self {
        let mut parts = Self::default();
        parts.look(v, e);
        parts
    }

    pub(super) fn has(&self, e: &Expr) -> bool {
        self.0.contains(&std::ptr::from_ref(e))
    }

    /// Looks at `e` and at all that it holds. What the constants say of `e`: of a
    /// condition that reads nothing of an event, and of an `and` or an `or` of
    /// which one side says alone what it gives. `None` for what an event decides,
    /// and for what is no condition.
    fn look(&mut self, v: &Validator, e: &Expr) -> Option<Decided> {
        let said = match e {
            Expr::Binary {
                op: op @ (BinOp::And | BinOp::Or),
                left,
                right,
            } => {
                let is_and = *op == BinOp::And;
                let (of_left, of_right) = (self.look(v, left), self.look(v, right));
                self.read_where(left, of_right, is_and);
                self.read_where(right, of_left, is_and);
                let alone = Decided::To(!is_and);
                match (of_left, of_right) {
                    (Some(said), _) | (_, Some(said)) if said == alone => Some(alone),
                    (Some(Decided::ToOne), Some(_)) => Some(Decided::ToOne),
                    (Some(_), right) => right,
                    (None, _) => None,
                }
            }
            Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => self.look(v, expr).map(|said| match said {
                Decided::To(said) => Decided::To(!said),
                Decided::ToOne => Decided::ToOne,
            }),
            Expr::If {
                cond,
                then_branch,
                else_branch,
            } => {
                let said = self.look(v, cond);
                for (branch, given) in [(then_branch, true), (else_branch, false)] {
                    self.look(v, branch);
                    self.read_where(branch, said, given);
                }
                None
            }
            e => {
                e.each_child(&mut |child| {
                    self.look(v, child);
                });
                decided(v, e)
            }
        };
        if said.is_some() {
            self.0.insert(e);
        }
        said
    }

    /// `part` is read where a condition, of which the constants say `said`, gives
    /// `given` alone.
    fn read_where(&mut self, part: &Expr, said: Option<Decided>, given: bool) {
        if is_never(said, given) {
            self.0.insert(part);
        }
    }
}

/// Whether a condition of which the constants say `said` may never be `given`.
fn is_never(said: Option<Decided>, given: bool) -> bool {
    said.is_some_and(|said| said != Decided::To(given))
}

/// What the constants say of `e`, a test that reads nothing of an event.
fn decided(v: &Validator, e: &Expr) -> Option<Decided> {
    let tests = match e {
        Expr::Binary { op, .. } => compares(*op) || matches!(op, BinOp::Is | BinOp::Xor),
        Expr::Call { func, .. } => match &**func {
            Expr::Ident(name) | Expr::Member { member: name, .. } => given_by(name) == Kinds::TRUTH,
            _ => false,
        },
        e => matches!(e.literal(), Expr::Bool(_)),
    };
    if !tests || !reads_nothing(v, e) {
        return None;
    }
    match constant::value(e, &mut 0) {
        Ok(Value::Bool(said)) => Some(Decided::To(said)),
        // What has no value is refused there (E062): an entry that a constant does
        // not hold, a text that is ordered with a number.
        Err(NoLiteral::WithoutValue(_)) => None,
        _ => Some(Decided::ToOne),
    }
}

/// Whether the constants may leave out what is read where `e` gives `given`
/// alone: the other side of an `or`, where it gives `false`, and what a
/// `.where()` keeps, where it gives `true`.
pub(super) fn leaves_out(v: &Validator, e: &Expr, given: bool) -> bool {
    is_never(LeftOut::default().look(v, e), given)
}

/// Whether the constants turn a stream off, of which each event meets a condition
/// that they decide. It gives nothing, and is written for another value of them.
pub(super) fn turned_off(v: &Validator, source: &StreamSource, ops: &[StreamOp]) -> bool {
    let of_the_source = match source {
        // Of a branch alone, or of the event that ends a closure.
        StreamSource::Merge(_) | StreamSource::AllWithAlias { .. } => Vec::new(),
        source => source.expressions(),
    };
    let of_the_ops = ops.iter().filter_map(|op| match op {
        StreamOp::Where(e) | StreamOp::Having(e) => Some(e),
        StreamOp::FollowedBy(step) => step.filter.as_ref(),
        _ => None,
    });
    let mut all = of_the_source.into_iter().chain(of_the_ops);
    all.any(|e| leaves_out(v, e, true))
}

/// Whether the constants leave `pattern` without a match.
pub(super) fn never_matches(v: &Validator, pattern: &SasePatternExpr) -> bool {
    match pattern {
        SasePatternExpr::Seq(steps) => {
            let mut filters = steps.iter().filter_map(|step| step.filter.as_ref());
            filters.any(|e| leaves_out(v, e, true))
        }
        SasePatternExpr::FollowedBy(parts) | SasePatternExpr::And(parts) => {
            parts.iter().any(|part| never_matches(v, part))
        }
        SasePatternExpr::Or(parts) => parts.iter().all(|part| never_matches(v, part)),
    }
}

/// Whether `e` reads nothing of an event: it is made of literals, of constants
/// and of calls of built-ins.
fn reads_nothing(v: &Validator, e: &Expr) -> bool {
    match e {
        Expr::Ident(_) | Expr::Lambda { .. } | Expr::Block { .. } => false,
        Expr::Call { func, args } => {
            let called = match &**func {
                Expr::Ident(name) => !v.symbols.functions.contains_key(name),
                func => reads_nothing(v, func),
            };
            let mut args = args.iter();
            called && args.all(|(Arg::Positional(e) | Arg::Named(_, e))| reads_nothing(v, e))
        }
        e => {
            let mut nothing = true;
            e.each_child(&mut |child| nothing = nothing && reads_nothing(v, child));
            nothing
        }
    }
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
            (Value::Str("5s".into()), Kinds::STRING),
            (Value::Str("2026-01-01T00:00:00Z".into()), Kinds::STRING),
            (Value::array(vec![Value::Int(1)]), Kinds::LIST),
            (Value::map(crate::value::FxIndexMap::default()), Kinds::MAP),
            (Value::Duration(5), Kinds::DURATION),
            (Value::Duration(60_000_000_000), Kinds::DURATION),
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
