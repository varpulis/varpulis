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

use crate::ast::{BinOp, Expr, StreamSource, UnaryOp};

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
                (BinOp::Div, Duration(d), Int(n)) if n != 0 => rounded(d as f64 / n as f64),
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

/// A short rendering of `expr` for a message: literals, names, and
/// arithmetic between them. Anything else is `...`.
pub fn render(expr: &Expr) -> String {
    match expr {
        Expr::Int(n) => n.to_string(),
        Expr::Float(f) => format!("{f:?}"),
        Expr::Duration(ns) => format_duration(*ns),
        Expr::Str(s) => format!("\"{s}\""),
        Expr::Bool(b) => b.to_string(),
        Expr::Null => "null".to_string(),
        Expr::Ident(name) => name.clone(),
        Expr::Member { expr, member } => format!("{}.{member}", render(expr)),
        // `is not` is `not (... is ...)`.
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => match &**expr {
            Expr::Binary {
                op: BinOp::Is,
                left,
                right,
            } => format!("{} is not {}", render(left), render(right)),
            inner => format!("not {}", render(inner)),
        },
        // `-(-1)`, `-(a + b)`: as the operator reads them.
        Expr::Unary { op, expr } => {
            let inner = render(expr);
            if inner.starts_with('-') || matches!(**expr, Expr::Binary { .. }) {
                format!("{}({inner})", op.as_str())
            } else {
                format!("{}{inner}", op.as_str())
            }
        }
        Expr::Timestamp(ns) => crate::Value::Timestamp(*ns).to_string(),
        Expr::Binary { op, left, right } => {
            format!("{} {} {}", render(left), op.as_str(), render(right))
        }
        Expr::Call { func, .. } => format!("{}(...)", render(func)),
        _ => "...".to_string(),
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
}
