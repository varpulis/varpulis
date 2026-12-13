//! What an argument the engine reads once, at load, evaluates to.
//!
//! A duration argument (`.within()`, a `.window()` size, slide or session
//! gap, `.watermark(out_of_order: ...)`, `.allowed_lateness()`, the period
//! and `initial_delay` of a `timer()`, the `within` of a named pattern) is
//! read when the program loads and never again. It used to be read only when
//! it was a duration literal: anything else became five minutes, one minute,
//! one second or zero, with no word. The validator and the engine now both
//! call [`duration_ns`], so what `varpulis check` accepts is what the engine
//! runs, and what it refuses the engine refuses.
//!
//! Accepted: a duration literal (`5s`), a `let` or `const` that holds one
//! (the parser has put its value in place of the name by then), and an
//! expression of those that load can evaluate (`2 * 5s`, `2s + 3s`,
//! `1h / 4`). Refused: a number with no unit (there is no implicit one), a
//! name that is still a name after the parser substituted the constants (a
//! `var`, whose value can change at run time, or an event field), a value
//! below zero or past what the engine holds, and anything else.

use crate::ast::{Arg, BinOp, Expr, StreamSource, UnaryOp};

/// The longest duration the engine holds, in nanoseconds: an `i64`, about
/// 292 years. Several places compute with signed nanoseconds.
pub const MAX_DURATION_NS: u64 = i64::MAX as u64;

/// The deepest context `.forecast(max_depth: ...)` takes.
///
/// The forecaster holds a context of that length, allocated when the
/// program loads, and adds up to that many nodes to its tree an event, so
/// the depth is a size the program sets: `max_depth: 100000000000` aborted
/// the process at load. The modes use 3 and 5.
pub const FORECAST_MAX_DEPTH: i64 = 32;

/// What a whole-number argument takes, as a refusal says it: "a whole
/// number from 0 up", or "from 0 to 32".
pub fn whole_number(takes: &std::ops::RangeInclusive<i64>) -> String {
    if *takes.end() == i64::MAX {
        format!("a whole number from {} up", takes.start())
    } else {
        format!("a whole number from {} to {}", takes.start(), takes.end())
    }
}

/// Why an expression is not a duration load can evaluate.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotADuration {
    /// A number with no unit: `5`, `2.5`, `2 * 5`, or a duration and a
    /// number added together (`5s + 1`).
    NoUnit,
    /// A name: a `var`, an event field, or a `let` / `const` whose value is
    /// not a literal.
    Name(String),
    /// A value below zero.
    Negative,
    /// More than [`MAX_DURATION_NS`].
    TooLarge,
    /// Anything else: a string, a call, a comparison, a duration times a
    /// duration.
    NotConstant,
}

impl std::fmt::Display for NotADuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoUnit => write!(f, "a number with no unit is not a duration"),
            Self::Name(name) => write!(
                f,
                "`{name}` has no value at load: a `var` can change, a field has a value \
                 per event, and a constant read here holds a duration or arithmetic on one"
            ),
            Self::Negative => write!(f, "a duration cannot be below zero"),
            Self::TooLarge => write!(
                f,
                "the duration is longer than the engine holds (292 years)"
            ),
            Self::NotConstant => write!(
                f,
                "the engine cannot evaluate this expression at load: only durations, numbers \
                 and + - * / between them are"
            ),
        }
    }
}

/// What a duration argument holds, in nanoseconds.
///
/// See the module documentation for what is accepted.
pub fn duration_ns(expr: &Expr) -> Result<u64, NotADuration> {
    match eval(expr)? {
        Quantity::Duration(ns) if ns < 0 => Err(NotADuration::Negative),
        Quantity::Duration(ns) => u64::try_from(ns)
            .ok()
            .filter(|ns| *ns <= MAX_DURATION_NS)
            .ok_or(NotADuration::TooLarge),
        Quantity::Int(_) | Quantity::Float(_) => Err(NotADuration::NoUnit),
    }
}

/// The literal a constant expression evaluates to, as a duration argument
/// is read.
///
/// A duration when one takes part (`2 * 5s` is `10s`), a number otherwise
/// (`95 / 100.0` is `0.95`). The parser puts it in place of a constant's
/// name, as it does a literal's.
///
/// `None` for what load cannot evaluate, and for a duration below zero or
/// past what the engine holds: the argument that reads the constant then
/// refuses it, with why.
pub fn literal(expr: &Expr) -> Option<Expr> {
    match eval(expr).ok()? {
        Quantity::Duration(ns) => u64::try_from(ns)
            .ok()
            .filter(|ns| *ns <= MAX_DURATION_NS)
            .map(Expr::Duration),
        Quantity::Int(n) => i64::try_from(n).ok().map(Expr::Int),
        Quantity::Float(f) => f.is_finite().then_some(Expr::Float(f)),
    }
}

/// What a constant expression evaluates to on the way to a duration.
#[derive(Debug, Clone, Copy)]
enum Quantity {
    /// Nanoseconds.
    Duration(i128),
    Int(i128),
    Float(f64),
}

impl Quantity {
    fn as_f64(self) -> f64 {
        match self {
            Self::Duration(n) | Self::Int(n) => n as f64,
            Self::Float(f) => f,
        }
    }
}

/// Nanoseconds from a float computation, rounded, or `TooLarge`.
fn rounded(ns: f64) -> Result<Quantity, NotADuration> {
    if !ns.is_finite() || ns.abs() > MAX_DURATION_NS as f64 {
        return Err(NotADuration::TooLarge);
    }
    Ok(Quantity::Duration(ns.round() as i128))
}

/// An integer result, or `TooLarge` past what a duration could hold.
fn checked(n: Option<i128>) -> Result<i128, NotADuration> {
    n.filter(|n| n.unsigned_abs() <= u128::from(MAX_DURATION_NS) * 1_000_000)
        .ok_or(NotADuration::TooLarge)
}

fn eval(expr: &Expr) -> Result<Quantity, NotADuration> {
    use Quantity::{Duration, Float, Int};
    match expr {
        Expr::Duration(ns) => Ok(Duration(i128::from(*ns))),
        Expr::Int(n) => Ok(Int(i128::from(*n))),
        Expr::Float(f) if f.is_finite() => Ok(Float(*f)),
        Expr::Ident(name) => Err(NotADuration::Name(name.clone())),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match eval(expr)? {
            Duration(n) => Ok(Duration(-n)),
            Int(n) => Ok(Int(-n)),
            Float(f) => Ok(Float(-f)),
        },
        Expr::Binary { op, left, right } => {
            let (l, r) = (eval(left)?, eval(right)?);
            match (op, l, r) {
                (BinOp::Add, Duration(a), Duration(b)) => Ok(Duration(checked(a.checked_add(b))?)),
                (BinOp::Sub, Duration(a), Duration(b)) => Ok(Duration(checked(a.checked_sub(b))?)),
                (BinOp::Add | BinOp::Sub, Duration(_), _)
                | (BinOp::Add | BinOp::Sub, _, Duration(_)) => Err(NotADuration::NoUnit),
                (BinOp::Mul, Duration(d), Int(n)) | (BinOp::Mul, Int(n), Duration(d)) => {
                    Ok(Duration(checked(d.checked_mul(n))?))
                }
                (BinOp::Mul, Duration(d), Float(f)) | (BinOp::Mul, Float(f), Duration(d)) => {
                    rounded(d as f64 * f)
                }
                // By an integer, exact, as the engine divides a duration.
                (BinOp::Div, Duration(d), Int(n)) => Ok(Duration(
                    crate::arith::rounded_quotient(d, n).ok_or(NotADuration::NotConstant)?,
                )),
                (BinOp::Div, Duration(d), Float(f)) if f != 0.0 => rounded(d as f64 / f),
                (BinOp::Div, Duration(a), Duration(b)) if b != 0 => Ok(Float(a as f64 / b as f64)),
                (_, Duration(_), _) | (_, _, Duration(_)) => Err(NotADuration::NotConstant),
                // Numbers on both sides: a number, which only becomes a
                // duration when a duration takes part.
                (BinOp::Add, Int(a), Int(b)) => Ok(Int(checked(a.checked_add(b))?)),
                (BinOp::Sub, Int(a), Int(b)) => Ok(Int(checked(a.checked_sub(b))?)),
                (BinOp::Mul, Int(a), Int(b)) => Ok(Int(checked(a.checked_mul(b))?)),
                (BinOp::Add, a, b) => Ok(Float(a.as_f64() + b.as_f64())),
                (BinOp::Sub, a, b) => Ok(Float(a.as_f64() - b.as_f64())),
                (BinOp::Mul, a, b) => Ok(Float(a.as_f64() * b.as_f64())),
                (BinOp::Div, a, b) if b.as_f64() != 0.0 => Ok(Float(a.as_f64() / b.as_f64())),
                _ => Err(NotADuration::NotConstant),
            }
        }
        _ => Err(NotADuration::NotConstant),
    }
}

/// `ns` written with the largest unit that divides it: `5s`, `1500ms`.
pub fn format_duration(ns: u64) -> String {
    DurationText(ns).to_string()
}

/// A duration in nanoseconds, written as [`format_duration`] writes it,
/// without building a string: what writes it can measure it first.
#[derive(Debug, Clone, Copy)]
pub struct DurationText(pub u64);

impl std::fmt::Display for DurationText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const UNITS: [(u64, &str); 7] = [
            (86_400_000_000_000, "d"),
            (3_600_000_000_000, "h"),
            (60_000_000_000, "m"),
            (1_000_000_000, "s"),
            (1_000_000, "ms"),
            (1_000, "us"),
            (1, "ns"),
        ];
        let ns = self.0;
        if ns == 0 {
            return f.write_str("0s");
        }
        for (size, unit) in UNITS {
            if ns.is_multiple_of(size) {
                return write!(f, "{}{unit}", ns / size);
            }
        }
        write!(f, "{ns}ns")
    }
}

/// A stream source, shortened for a message: `merge(...)`, `T.from(...)`,
/// or the names it reads.
pub fn source_text(source: &StreamSource) -> String {
    match source {
        StreamSource::Merge(_) => "merge(...)".to_string(),
        StreamSource::Join(_) => "join(...)".to_string(),
        StreamSource::Sequence(_) => "sequence(...)".to_string(),
        StreamSource::Timer(_) => "timer(...)".to_string(),
        StreamSource::FromConnector { event_type, .. } => format!("{event_type}.from(...)"),
        StreamSource::Ident(name)
        | StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. }
        | StreamSource::AllWithAlias { name, .. } => name.clone(),
    }
}

/// `expr` as VPL reads it back, for a message.
///
/// A float is a float literal (`1.0e200`), and an operand is in
/// parentheses where the grammar would read it otherwise
/// (`(-8.0) ** 0.5`, `(a + b) * c`). A name is between backticks where the
/// grammar reads it only that way (`` `cs-uri` ``, `` x.`if` ``), and the
/// least integer, which has no literal, is `(-9223372036854775807 - 1)`. A
/// lambda, a block, a range and a coalescing are `...`.
pub fn render(expr: &Expr) -> String {
    match expr {
        Expr::Int(i64::MIN) => "(-9223372036854775807 - 1)".to_string(),
        Expr::Int(n) => n.to_string(),
        Expr::Float(f) => float_literal(*f),
        Expr::Duration(ns) => format_duration(*ns),
        Expr::Str(s) => string_literal(s),
        Expr::Bool(b) => b.to_string(),
        Expr::Null => "null".to_string(),
        Expr::Ident(name) => name_literal(name),
        Expr::Member { expr, member } => {
            format!("{}.{}", operand(expr, ATOM), name_literal(member))
        }
        Expr::OptionalMember { expr, member } => {
            format!("{}?.{}", operand(expr, ATOM), name_literal(member))
        }
        Expr::Index { expr, index } => format!("{}[{}]", operand(expr, ATOM), render(index)),
        Expr::Slice { expr, start, end } => {
            let bound = |b: &Option<Box<Expr>>| {
                b.as_deref().map_or(String::new(), |b| operand(b, ADDITIVE))
            };
            format!("{}[{}:{}]", operand(expr, ATOM), bound(start), bound(end))
        }
        Expr::Call { func, args } => {
            let args: Vec<String> = args
                .iter()
                .map(|arg| match arg {
                    Arg::Positional(e) => render(e),
                    Arg::Named(name, e) => format!("{name}: {}", render(e)),
                })
                .collect();
            format!("{}({})", operand(func, ATOM), args.join(", "))
        }
        Expr::Array(items) => {
            let items: Vec<String> = items.iter().map(render).collect();
            format!("[{}]", items.join(", "))
        }
        Expr::Map(entries) => {
            let entries: Vec<String> = entries
                .iter()
                .map(|(key, value)| format!("{}: {}", string_literal(key), render(value)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => format!(
            "if {} then {} else {}",
            render(cond),
            render(then_branch),
            render(else_branch)
        ),
        // `is not` is `not (... is ...)`.
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => match &**expr {
            Expr::Binary {
                op: BinOp::Is,
                left,
                right,
            } => format!(
                "{} is not {}",
                operand(left, COMPARISON + 1),
                operand(right, COMPARISON + 1)
            ),
            inner => format!("not {}", operand(inner, COMPARISON)),
        },
        // `-(-1)`, `-(a + b)`: as the operator reads them.
        Expr::Unary { op, expr } => {
            let inner = render(expr);
            if inner.starts_with('-') || tightness(expr) < ATOM {
                format!("{}({inner})", op.as_str())
            } else {
                format!("{}{inner}", op.as_str())
            }
        }
        Expr::Timestamp(ns) => crate::Value::Timestamp(*ns).to_string(),
        Expr::Binary { op, left, right } => {
            // How tightly each side must hold: `**` takes a postfix
            // expression on its left and a unary one on its right, a
            // comparison takes no comparison on either side, and the other
            // operators read from left to right.
            let at = op_tightness(*op);
            let (on_left, on_right) = match at {
                POWER => (ATOM, UNARY),
                COMPARISON => (COMPARISON + 1, COMPARISON + 1),
                _ => (at, at + 1),
            };
            format!(
                "{} {} {}",
                operand(left, on_left),
                op.as_str(),
                operand(right, on_right)
            )
        }
        _ => "...".to_string(),
    }
}

// How tightly an expression holds together as the grammar reads it, from
// the loosest to an operand that needs nothing around it.
const LOOSEST: u8 = 0;
const OR: u8 = 1;
const AND: u8 = 2;
const NOT: u8 = 3;
const COMPARISON: u8 = 4;
const BIT_OR: u8 = 5;
const BIT_XOR: u8 = 6;
const BIT_AND: u8 = 7;
const SHIFT: u8 = 8;
const ADDITIVE: u8 = 9;
const MULTIPLICATIVE: u8 = 10;
const UNARY: u8 = 11;
const POWER: u8 = 12;
const ATOM: u8 = 13;

const fn op_tightness(op: BinOp) -> u8 {
    match op {
        BinOp::Or | BinOp::Xor => OR,
        BinOp::And => AND,
        BinOp::Eq
        | BinOp::NotEq
        | BinOp::Lt
        | BinOp::Le
        | BinOp::Gt
        | BinOp::Ge
        | BinOp::In
        | BinOp::NotIn
        | BinOp::Is => COMPARISON,
        BinOp::BitOr => BIT_OR,
        BinOp::BitXor => BIT_XOR,
        BinOp::BitAnd => BIT_AND,
        BinOp::Shl | BinOp::Shr => SHIFT,
        BinOp::Add | BinOp::Sub => ADDITIVE,
        BinOp::Mul | BinOp::Div | BinOp::Mod => MULTIPLICATIVE,
        BinOp::Pow => POWER,
        BinOp::FollowedBy => LOOSEST,
    }
}

/// How tightly `e` holds together: a number below zero is written with its
/// sign, so it holds as a `-` before a number does.
fn tightness(e: &Expr) -> u8 {
    match e {
        Expr::Binary { op, .. } => op_tightness(*op),
        Expr::Unary {
            op: UnaryOp::Not, ..
        } => NOT,
        Expr::Unary { .. } => UNARY,
        // In parentheses of its own.
        Expr::Int(i64::MIN) => ATOM,
        Expr::Int(n) if *n < 0 => UNARY,
        Expr::Float(f) if f.is_sign_negative() => UNARY,
        Expr::If { .. }
        | Expr::Lambda { .. }
        | Expr::Range { .. }
        | Expr::Block { .. }
        | Expr::Coalesce { .. } => LOOSEST,
        _ => ATOM,
    }
}

/// `e` rendered, in parentheses when it holds less tightly than `at`.
fn operand(e: &Expr, at: u8) -> String {
    let text = render(e);
    if tightness(e) < at {
        format!("({text})")
    } else {
        text
    }
}

/// `f` as a float literal: the shortest digits that give `f` back, with a
/// point before an exponent (`1.0e200`; `1e200` does not parse).
fn float_literal(f: f64) -> String {
    let text = format!("{f:?}");
    match text.split_once('e') {
        Some((mantissa, exponent)) if !mantissa.contains('.') => {
            format!("{mantissa}.0e{exponent}")
        }
        _ => text,
    }
}

/// `name` as an expression reads it: as it is when it is an identifier,
/// and between backticks when it is not one (`` `cs-uri` ``), or when the
/// grammar reads the word as something else: `if`, `then` and `else`, the
/// literals `true`, `false` and `null`, and the operators `not`, `and`,
/// `or`, `in` and `is`.
fn name_literal(name: &str) -> String {
    let mut chars = name.chars();
    let identifier = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    let word = matches!(
        name,
        "if" | "then" | "else" | "true" | "false" | "null" | "not" | "and" | "or" | "in" | "is"
    );
    if identifier && !word {
        name.to_string()
    } else {
        format!("`{name}`")
    }
}

/// `s` as a string literal: in double quotes, which keep a backslash and
/// the character after it as written; in single quotes, with `''` for a
/// quote, when double quotes would not give `s` back (a `"` alone, a
/// backslash at the end).
fn string_literal(s: &str) -> String {
    let mut chars = s.chars();
    let mut double = true;
    while let Some(c) = chars.next() {
        match c {
            '\\' if chars.next().is_none() => double = false,
            '"' => double = false,
            _ => {}
        }
    }
    if double {
        format!("\"{s}\"")
    } else {
        format!("'{}'", s.replace('\'', "''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bin(op: BinOp, left: Expr, right: Expr) -> Expr {
        Expr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    const S: u64 = 1_000_000_000;

    #[test]
    fn literals_constants_and_their_arithmetic_are_durations() {
        assert_eq!(duration_ns(&Expr::Duration(5 * S)), Ok(5 * S));
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Duration(5 * S));
        assert_eq!(duration_ns(&ten), Ok(10 * S));
        let five = bin(BinOp::Add, Expr::Duration(2 * S), Expr::Duration(3 * S));
        assert_eq!(duration_ns(&five), Ok(5 * S));
        let quarter = bin(BinOp::Div, Expr::Duration(3600 * S), Expr::Int(4));
        assert_eq!(duration_ns(&quarter), Ok(900 * S));
        let half = bin(BinOp::Mul, Expr::Float(0.5), Expr::Duration(S));
        assert_eq!(duration_ns(&half), Ok(S / 2));
        // By an integer, exact: 2^53 + 1 ns, which no float holds, and the
        // largest duration, which a float rounds past.
        for ns in [(1 << 53) + 1, MAX_DURATION_NS] {
            let by_one = bin(BinOp::Div, Expr::Duration(ns), Expr::Int(1));
            assert_eq!(duration_ns(&by_one), Ok(ns));
        }
        let rounded = bin(BinOp::Div, Expr::Duration(3), Expr::Int(2));
        assert_eq!(duration_ns(&rounded), Ok(2));
    }

    #[test]
    fn a_number_a_name_or_a_negative_is_not() {
        assert_eq!(duration_ns(&Expr::Int(5)), Err(NotADuration::NoUnit));
        assert_eq!(duration_ns(&Expr::Float(2.5)), Err(NotADuration::NoUnit));
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Int(5));
        assert_eq!(duration_ns(&ten), Err(NotADuration::NoUnit));
        let mixed = bin(BinOp::Add, Expr::Duration(S), Expr::Int(1));
        assert_eq!(duration_ns(&mixed), Err(NotADuration::NoUnit));
        assert_eq!(
            duration_ns(&Expr::Ident("w".into())),
            Err(NotADuration::Name("w".into()))
        );
        let below = bin(BinOp::Sub, Expr::Duration(S), Expr::Duration(5 * S));
        assert_eq!(duration_ns(&below), Err(NotADuration::Negative));
        let square = bin(BinOp::Mul, Expr::Duration(S), Expr::Duration(S));
        assert_eq!(duration_ns(&square), Err(NotADuration::NotConstant));
        assert_eq!(
            duration_ns(&Expr::Str("5s".into())),
            Err(NotADuration::NotConstant)
        );
        let huge = bin(BinOp::Mul, Expr::Duration(MAX_DURATION_NS), Expr::Int(2));
        assert_eq!(duration_ns(&huge), Err(NotADuration::TooLarge));
        let by_negative = bin(BinOp::Div, Expr::Duration(S), Expr::Int(-2));
        assert_eq!(duration_ns(&by_negative), Err(NotADuration::Negative));
        let by_zero = bin(BinOp::Div, Expr::Duration(S), Expr::Int(0));
        assert_eq!(duration_ns(&by_zero), Err(NotADuration::NotConstant));
    }

    #[test]
    fn a_constant_expression_is_a_literal() {
        let ten = bin(BinOp::Mul, Expr::Int(2), Expr::Duration(5 * S));
        assert_eq!(literal(&ten), Some(Expr::Duration(10 * S)));
        let quantile = bin(BinOp::Div, Expr::Int(95), Expr::Float(100.0));
        assert_eq!(literal(&quantile), Some(Expr::Float(0.95)));
        let below = bin(BinOp::Sub, Expr::Duration(S), Expr::Duration(5 * S));
        assert_eq!(literal(&below), None);
        assert_eq!(literal(&Expr::Ident("w".into())), None);
        let call = Expr::Call {
            func: Box::new(Expr::Ident("now".into())),
            args: Vec::new(),
        };
        assert_eq!(literal(&bin(BinOp::Mul, Expr::Int(2), call)), None);
    }

    #[test]
    fn a_duration_is_written_with_its_largest_unit() {
        assert_eq!(format_duration(5 * S), "5s");
        assert_eq!(format_duration(1_500_000_000), "1500ms");
        assert_eq!(format_duration(120 * S), "2m");
    }

    fn name(n: &str) -> Expr {
        Expr::Ident(n.to_string())
    }

    fn call(f: &str, args: Vec<Arg>) -> Expr {
        Expr::Call {
            func: Box::new(name(f)),
            args,
        }
    }

    /// An expression is written as VPL reads it back: a float as a float
    /// literal, and an operand in parentheses where the grammar would
    /// otherwise read it differently.
    #[test]
    fn an_expression_is_written_as_it_reads_back() {
        let neg = |e: Expr| Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(e),
        };
        let not = |e: Expr| Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(e),
        };
        let cases = [
            (Expr::Float(1e200), "1.0e200"),
            (Expr::Float(-1e200), "-1.0e200"),
            (Expr::Float(1.5e-7), "1.5e-7"),
            (Expr::Float(0.1), "0.1"),
            (Expr::Float(100.0), "100.0"),
            (
                bin(BinOp::Mul, Expr::Float(1e200), Expr::Float(1e200)),
                "1.0e200 * 1.0e200",
            ),
            // `-8.0 ** 0.5` is `-(8.0 ** 0.5)`.
            (
                bin(BinOp::Pow, Expr::Float(-8.0), Expr::Float(0.5)),
                "(-8.0) ** 0.5",
            ),
            (bin(BinOp::Pow, Expr::Int(2), Expr::Int(-1)), "2 ** -1"),
            (
                bin(
                    BinOp::Pow,
                    bin(BinOp::Pow, Expr::Int(2), Expr::Int(3)),
                    Expr::Int(2),
                ),
                "(2 ** 3) ** 2",
            ),
            (
                bin(
                    BinOp::Pow,
                    Expr::Int(2),
                    bin(BinOp::Pow, Expr::Int(3), Expr::Int(2)),
                ),
                "2 ** 3 ** 2",
            ),
            (bin(BinOp::Pow, neg(name("x")), Expr::Int(2)), "(-x) ** 2"),
            (neg(bin(BinOp::Pow, name("x"), Expr::Int(2))), "-(x ** 2)"),
            (
                bin(BinOp::Mul, bin(BinOp::Add, name("a"), name("b")), name("c")),
                "(a + b) * c",
            ),
            (
                bin(BinOp::Sub, bin(BinOp::Sub, name("a"), name("b")), name("c")),
                "a - b - c",
            ),
            (
                bin(BinOp::Sub, name("a"), bin(BinOp::Sub, name("b"), name("c"))),
                "a - (b - c)",
            ),
            (
                bin(BinOp::Lt, bin(BinOp::Lt, name("a"), name("b")), name("c")),
                "(a < b) < c",
            ),
            (
                bin(BinOp::And, bin(BinOp::Or, name("a"), name("b")), name("c")),
                "(a or b) and c",
            ),
            (not(bin(BinOp::And, name("a"), name("b"))), "not (a and b)"),
            (
                bin(BinOp::Div, call("count", Vec::new()), Expr::Int(0)),
                "count() / 0",
            ),
            (
                call(
                    "round",
                    vec![
                        Arg::Positional(name("x")),
                        Arg::Named("n".to_string(), Expr::Int(2)),
                    ],
                ),
                "round(x, n: 2)",
            ),
            (
                Expr::Member {
                    expr: Box::new(bin(BinOp::Add, name("a"), name("b"))),
                    member: "x".to_string(),
                },
                "(a + b).x",
            ),
            (
                Expr::Index {
                    expr: Box::new(name("xs")),
                    index: Box::new(Expr::Int(-1)),
                },
                "xs[-1]",
            ),
            (
                Expr::Slice {
                    expr: Box::new(name("s")),
                    start: None,
                    end: Some(Box::new(Expr::Int(-1))),
                },
                "s[:-1]",
            ),
            (
                Expr::Map(vec![("a".to_string(), Expr::Int(1))]),
                "{\"a\": 1}",
            ),
            (
                Expr::Array(vec![Expr::Int(1), Expr::Float(2.5)]),
                "[1, 2.5]",
            ),
            (Expr::Str("ab".to_string()), "\"ab\""),
            // A quote alone, or a backslash at the end, needs single quotes.
            (Expr::Str("a\"b".to_string()), "'a\"b'"),
            (Expr::Str("it's\\".to_string()), "'it''s\\'"),
            // A name that is not an identifier, or that the grammar reads
            // as something else, is between backticks; one that is an
            // identifier is as it is.
            (name("cs-uri"), "`cs-uri`"),
            (name("if"), "`if`"),
            (name("true"), "`true`"),
            (name("not"), "`not`"),
            (name("éte"), "`éte`"),
            (name("input"), "input"),
            (name("_x2"), "_x2"),
            (
                call("sum", vec![Arg::Positional(name("cs-uri"))]),
                "sum(`cs-uri`)",
            ),
            (
                Expr::Member {
                    expr: Box::new(name("r")),
                    member: "sc-status".to_string(),
                },
                "r.`sc-status`",
            ),
            (
                Expr::Member {
                    expr: Box::new(name("r")),
                    member: "else".to_string(),
                },
                "r.`else`",
            ),
            (
                Expr::OptionalMember {
                    expr: Box::new(name("r")),
                    member: "cs-uri".to_string(),
                },
                "r?.`cs-uri`",
            ),
            // The least integer has no literal: 9223372036854775808 is past
            // the integers.
            (Expr::Int(i64::MIN), "(-9223372036854775807 - 1)"),
            (
                bin(BinOp::Sub, Expr::Int(i64::MIN), Expr::Int(1)),
                "(-9223372036854775807 - 1) - 1",
            ),
            (neg(Expr::Int(i64::MIN)), "-(-9223372036854775807 - 1)"),
        ];
        for (expr, written) in cases {
            assert_eq!(render(&expr), written, "{expr:?}");
        }
    }
}
