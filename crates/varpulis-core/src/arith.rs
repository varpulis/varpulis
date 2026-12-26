//! The arithmetic of VPL values: one definition for the evaluator, the
//! constant folder and the checks the validator makes at load.
//!
//! An operation has a value or none. It has none, rather than a value made
//! up, where the result is not a value of its type: an integer past 64
//! bits, a float that is not finite, a division by zero, a shift by 64 or
//! more, a duration below zero. An expression without a value makes a
//! `.where()` drop the event (counted in `filters_without_value`), and
//! leaves an `.emit()` field out (counted in `values_left_out`).
//!
//! - Integers: `+ - * / %` are exact. `/` truncates toward zero and `%`
//!   takes the sign of its left side (`7 / 2` is 3, `-7 % 3` is -1).
//!   `a ** b` is an integer for `b` from 0 up, and a float for `b` below 0
//!   (`2 ** -1` is 0.5).
//! - An integer and a float: a float. `/` and `%` by zero have no value.
//! - A power that is a float is [`math::pow`], whether its exponent is an
//!   integer or a float: the same bits in every build.
//! - Floats: a result past the floats or not a number has no value
//!   ([`finite`]): `1.0e200 * 1.0e200`, `2.0 ** 4294967297`,
//!   `(-8.0) ** 0.5`. A float is an integer ([`whole`]) when it is finite
//!   and within the integers, truncated toward zero.
//! - Bits, on integers, a float that equals one ([`Value::as_exact_int`])
//!   among them: `& | ^ ~`, and `<< >>` by 0 to 63 places.
//!   `>>` keeps the sign. `a << b` is `a * 2 ** b`, exact as `*`: none when
//!   a bit would pass the top (`3 << 62`).
//! - Durations, as an argument read at load evaluates them
//!   ([`crate::validate::args`]): a duration plus or minus a duration, a
//!   duration times or divided by a number, and a duration divided by a
//!   duration, which is a float.
//! - `+` and `-` of a duration or a date and a value of another kind, and two
//!   dates subtracted: what [`beside::added`] reads.
//! - Two strings: `+` joins them.

use std::cmp::Ordering;

use crate::ast::BinOp;
use crate::validate::args::MAX_DURATION_NS;
use crate::value::joined;
use crate::{beside, math, Value};

/// `left op right`, for the arithmetic and bit operators. `None` when the
/// result has no value, and for any other operator.
///
/// `+ - * / %` on two integers or two floats are written out here, the
/// most common operations by far, so that the evaluator computes them in
/// place: the call to the general case costs more than they do. Each arm
/// is what `ints` and `floats` give for its case.
// `#[inline]` alone left `binary` out of line in a release build, which
// kept half of the cost the fast path removes (measured on the review of
// #332).
#[allow(clippy::inline_always)]
#[inline(always)]
pub fn binary(op: BinOp, left: &Value, right: &Value) -> Option<Value> {
    match (op, left, right) {
        (BinOp::Add, Value::Int(a), Value::Int(b)) => a.checked_add(*b).map(Value::Int),
        (BinOp::Sub, Value::Int(a), Value::Int(b)) => a.checked_sub(*b).map(Value::Int),
        (BinOp::Mul, Value::Int(a), Value::Int(b)) => a.checked_mul(*b).map(Value::Int),
        (BinOp::Div, Value::Int(a), Value::Int(b)) => a.checked_div(*b).map(Value::Int),
        (BinOp::Mod, Value::Int(a), Value::Int(b)) => remainder(*a, *b).map(Value::Int),
        (BinOp::Add, Value::Float(a), Value::Float(b)) => finite(a + b),
        (BinOp::Sub, Value::Float(a), Value::Float(b)) => finite(a - b),
        (BinOp::Mul, Value::Float(a), Value::Float(b)) => finite(a * b),
        (BinOp::Div, Value::Float(a), Value::Float(b)) if *b != 0.0 => finite(a / b),
        _ => binary_rest(op, left, right),
    }
}

/// A float as a value: none when it is not finite (an infinity or not a
/// number).
///
/// Every float that the operators of this module, the evaluator's
/// built-ins, a trend's aggregates and the `sum`, `avg`, `min` and `max` a
/// match carries of a closure's events compute goes through it. The other
/// aggregates are held to the same rule where they are given: a window
/// leaves a float that is not finite out of its result, an aggregate field
/// that combines aggregates has no value when one of them is not finite,
/// and an aggregate of a closure's events has none either.
#[allow(clippy::inline_always)]
#[inline(always)]
pub fn finite(f: f64) -> Option<Value> {
    if f.is_finite() {
        Some(Value::Float(f))
    } else {
        None
    }
}

/// [`binary`], for every case it does not write out.
#[inline(never)]
fn binary_rest(op: BinOp, left: &Value, right: &Value) -> Option<Value> {
    use BinOp::{BitAnd, BitOr, BitXor, Shl, Shr};
    if matches!(op, BitAnd | BitOr | BitXor | Shl | Shr) {
        return ints(op, left.as_exact_int()?, right.as_exact_int()?);
    }
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => ints(op, *a, *b),
        (Value::Float(a), Value::Float(b)) => floats(op, *a, *b),
        (Value::Int(a), Value::Float(b)) => floats(op, *a as f64, *b),
        (Value::Float(a), Value::Int(b)) => floats(op, *a, *b as f64),
        (Value::Duration(_), Value::Duration(_)) => durations(op, left, right),
        (Value::Duration(_) | Value::Timestamp(_), _)
        | (_, Value::Duration(_) | Value::Timestamp(_))
            if matches!(op, BinOp::Add | BinOp::Sub) =>
        {
            beside::added(op, left, right)
        }
        (Value::Duration(_), _) | (_, Value::Duration(_)) => durations(op, left, right),
        (Value::Str(a), Value::Str(b)) if op == BinOp::Add => Some(Value::Str(joined(&[a, b]))),
        _ => None,
    }
}

/// `-value`: an integer or a float. The least integer has no negation.
#[inline]
pub fn negate(value: &Value) -> Option<Value> {
    match value {
        Value::Int(n) => n.checked_neg().map(Value::Int),
        Value::Float(f) => finite(-f),
        _ => None,
    }
}

/// `~value`, on an integer.
#[inline]
pub fn bit_not(value: &Value) -> Option<Value> {
    value.as_exact_int().map(|n| Value::Int(!n))
}

/// `|n|`, on an integer or a float. The least integer has none.
#[inline]
pub fn abs(value: &Value) -> Option<Value> {
    match value {
        Value::Int(n) => n.checked_abs().map(Value::Int),
        Value::Float(f) => finite(f.abs()),
        _ => None,
    }
}

/// `base ** exponent` on integers.
#[inline]
pub fn int_pow(base: i64, exponent: i64) -> Option<Value> {
    if exponent < 0 {
        return finite(math::pow(base as f64, exponent as f64));
    }
    match u32::try_from(exponent) {
        Ok(e) => base.checked_pow(e).map(Value::Int),
        // Past `u32`: only 0, 1 and -1 stay within the integers.
        Err(_) => match base {
            0 | 1 => Some(Value::Int(base)),
            -1 => Some(Value::Int(if exponent % 2 == 0 { 1 } else { -1 })),
            _ => None,
        },
    }
}

/// The integer a float truncates to, toward zero, when the float is finite
/// and within the integers: 2.9 gives 2 and -2.9 gives -2. None for a NaN,
/// an infinity or a float past the integers.
///
/// [`Value::as_int`], `floor`, `ceil`, `round` and `to_int` go through it.
#[inline]
pub const fn whole(f: f64) -> Option<i64> {
    // `i64::MAX as f64` is 2^63, which no i64 holds.
    if f.is_finite() && f >= i64::MIN as f64 && f < i64::MAX as f64 {
        Some(f as i64)
    } else {
        None
    }
}

/// Whether `value` is one of the integers of `start..end`, or of `start..=end`
/// when `inclusive`.
///
/// It is when `==` holds with one of them: 3 and 3.0 are in `1..5`, 3.5 and
/// `"3"` are not. The two ends are read, however far apart they are.
pub fn in_range(value: &Value, (start, end, inclusive): (i64, i64, bool)) -> bool {
    let within = |n| start <= n && (n < end || (inclusive && n == end));
    match value.as_exact_int() {
        Some(n) => within(n),
        // A duration or a date: its number of milliseconds, as `==` reads one.
        None => beside::out(value).is_some_and(|ms| ms.as_exact_int().is_some_and(within)),
    }
}

/// The integer a float equals, when it has no fraction and an `i64` holds it.
/// [`whole`] truncates.
#[inline]
pub(crate) fn integral(f: f64) -> Option<i64> {
    // Truncated, and held within the integers: 2^63, the float nearest to the
    // largest of them, is no integer.
    let n = f as i64;
    (n as f64 == f && f < 9_223_372_036_854_775_808.0).then_some(n)
}

/// How an integer and a float are ordered, by the numbers they are, with no
/// rounding: `Equal` when they are one. `None` for a NaN.
#[inline]
pub(crate) fn order(n: i64, f: f64) -> Option<Ordering> {
    // The float nearest to `n` is `f`, or is on the side of `f` that `n` is on.
    match (n as f64).partial_cmp(&f)? {
        Ordering::Equal => Some(integral(f).map_or(Ordering::Less, |whole| n.cmp(&whole))),
        side => Some(side),
    }
}

/// `a % b`: none by zero. It is 0 for `i64::MIN % -1`, of which the quotient
/// alone is past the integers.
#[inline]
fn remainder(a: i64, b: i64) -> Option<i64> {
    (b != 0).then(|| a.wrapping_rem(b))
}

#[inline]
fn ints(op: BinOp, a: i64, b: i64) -> Option<Value> {
    let n = match op {
        BinOp::Add => a.checked_add(b),
        BinOp::Sub => a.checked_sub(b),
        BinOp::Mul => a.checked_mul(b),
        // By zero, and `i64::MIN / -1`, have none. `i64::MIN % -1` is 0.
        BinOp::Div => a.checked_div(b),
        BinOp::Mod => remainder(a, b),
        BinOp::Pow => return int_pow(a, b),
        BinOp::BitAnd => Some(a & b),
        BinOp::BitOr => Some(a | b),
        BinOp::BitXor => Some(a ^ b),
        // Exact, as `*`: `checked_shl` checks only the count, and
        // `3 << 62` dropped the bit that passed the top.
        BinOp::Shl => u32::try_from(b)
            .ok()
            .and_then(|by| a.checked_shl(by).filter(|n| n >> by == a)),
        BinOp::Shr => u32::try_from(b).ok().and_then(|b| a.checked_shr(b)),
        _ => None,
    };
    n.map(Value::Int)
}

#[inline]
fn floats(op: BinOp, a: f64, b: f64) -> Option<Value> {
    let f = match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div if b != 0.0 => a / b,
        BinOp::Mod if b != 0.0 => a % b,
        BinOp::Pow => math::pow(a, b),
        _ => return None,
    };
    finite(f)
}

/// A duration from nanoseconds computed as a float, rounded: none below
/// zero, past what the engine holds ([`MAX_DURATION_NS`], the largest
/// 64-bit integer), or not a number. Read through [`whole`]: 2^63, which
/// `MAX_DURATION_NS as f64` rounds up to, is past it.
fn rounded(ns: f64) -> Option<Value> {
    whole(ns.round())
        .and_then(|ns| u64::try_from(ns).ok())
        .map(Value::Duration)
}

/// `a / b` rounded to the nearest integer, a half away from zero, as
/// [`f64::round`] rounds: none for a divisor of zero. Exact: neither side
/// goes through a float.
pub(crate) fn rounded_quotient(a: i128, b: i128) -> Option<i128> {
    let quotient = a.checked_div(b)?;
    let remainder = a.checked_rem(b)?;
    // Half the divisor or more left over: one further from zero.
    if remainder.unsigned_abs().checked_mul(2)? < b.unsigned_abs() {
        Some(quotient)
    } else if (a < 0) == (b < 0) {
        quotient.checked_add(1)
    } else {
        quotient.checked_sub(1)
    }
}

/// A duration from nanoseconds: none below zero or past what the engine
/// holds.
pub(crate) fn exact(ns: Option<i128>) -> Option<Value> {
    ns.filter(|ns| (0..=i128::from(MAX_DURATION_NS)).contains(ns))
        .and_then(|ns| u64::try_from(ns).ok())
        .map(Value::Duration)
}

fn durations(op: BinOp, left: &Value, right: &Value) -> Option<Value> {
    match (op, left, right) {
        (BinOp::Add, Value::Duration(a), Value::Duration(b)) => {
            exact(i128::from(*a).checked_add(i128::from(*b)))
        }
        (BinOp::Sub, Value::Duration(a), Value::Duration(b)) => {
            exact(i128::from(*a).checked_sub(i128::from(*b)))
        }
        (BinOp::Mul, Value::Duration(d), Value::Int(n))
        | (BinOp::Mul, Value::Int(n), Value::Duration(d)) => {
            exact(i128::from(*d).checked_mul(i128::from(*n)))
        }
        (BinOp::Mul, Value::Duration(d), Value::Float(f))
        | (BinOp::Mul, Value::Float(f), Value::Duration(d)) => rounded(*d as f64 * f),
        (BinOp::Div, Value::Duration(a), Value::Duration(b)) if *b != 0 => {
            finite(*a as f64 / *b as f64)
        }
        // By an integer, exact: rounded to the nanosecond as a float
        // divisor's result is.
        (BinOp::Div, Value::Duration(d), Value::Int(n)) => {
            exact(rounded_quotient(i128::from(*d), i128::from(*n)))
        }
        (BinOp::Div, Value::Duration(d), Value::Float(by)) if *by != 0.0 => rounded(*d as f64 / by),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(op: BinOp, a: i64, b: i64) -> Option<Value> {
        binary(op, &Value::Int(a), &Value::Int(b))
    }

    #[test]
    fn integers_are_exact_or_have_no_value() {
        assert_eq!(int(BinOp::Add, 2, 3), Some(Value::Int(5)));
        assert_eq!(int(BinOp::Add, i64::MAX, 1), None);
        assert_eq!(int(BinOp::Sub, i64::MIN, 1), None);
        assert_eq!(int(BinOp::Mul, i64::MAX, 2), None);
        assert_eq!(int(BinOp::Div, 7, 2), Some(Value::Int(3)));
        assert_eq!(int(BinOp::Div, -7, 2), Some(Value::Int(-3)));
        assert_eq!(int(BinOp::Mod, -7, 3), Some(Value::Int(-1)));
        assert_eq!(int(BinOp::Div, 1, 0), None);
        assert_eq!(int(BinOp::Mod, 1, 0), None);
        // The quotient is past the integers, the remainder is not.
        assert_eq!(int(BinOp::Div, i64::MIN, -1), None);
        assert_eq!(int(BinOp::Mod, i64::MIN, -1), Some(Value::Int(0)));
        assert_eq!(ints(BinOp::Mod, i64::MIN, -1), Some(Value::Int(0)));
        assert_eq!(ints(BinOp::Mod, 1, 0), None);
        assert_eq!(int(BinOp::Div, i64::MIN, -1), None);
        assert_eq!(negate(&Value::Int(i64::MIN)), None);
        assert_eq!(negate(&Value::Int(3)), Some(Value::Int(-3)));
        assert_eq!(abs(&Value::Int(i64::MIN)), None);
        assert_eq!(abs(&Value::Int(-3)), Some(Value::Int(3)));
    }

    #[test]
    fn a_power_of_integers_is_exact() {
        assert_eq!(int(BinOp::Pow, 3, 2), Some(Value::Int(9)));
        assert_eq!(int(BinOp::Pow, 2, 62), Some(Value::Int(1 << 62)));
        assert_eq!(int(BinOp::Pow, 2, 63), None);
        assert_eq!(int(BinOp::Pow, 2, 70), None);
        // 3^39 is past 2^53: a float would not hold it.
        assert_eq!(
            int(BinOp::Pow, 3, 39),
            Some(Value::Int(4_052_555_153_018_976_267))
        );
        // An exponent past u32 is not cut to its low bits.
        assert_eq!(int(BinOp::Pow, 2, 4_294_967_297), None);
        assert_eq!(int(BinOp::Pow, -1, 4_294_967_297), Some(Value::Int(-1)));
        assert_eq!(int(BinOp::Pow, 1, i64::MAX), Some(Value::Int(1)));
        assert_eq!(int(BinOp::Pow, 2, -1), Some(Value::Float(0.5)));
        assert_eq!(int(BinOp::Pow, 0, -1), None);
        // Past the floats.
        assert_eq!(
            binary(BinOp::Pow, &Value::Float(2.0), &Value::Int(4_294_967_297)),
            None
        );
        assert_eq!(
            binary(BinOp::Pow, &Value::Float(0.5), &Value::Int(4_294_967_297)),
            Some(Value::Float(0.0))
        );
    }

    #[test]
    fn a_float_that_is_not_finite_has_no_value() {
        let f = |op: BinOp, a: f64, b: f64| binary(op, &Value::Float(a), &Value::Float(b));
        assert_eq!(f(BinOp::Mul, 1e200, 1e200), None);
        assert_eq!(f(BinOp::Mul, -1e200, 1e200), None);
        assert_eq!(f(BinOp::Add, f64::MAX, f64::MAX), None);
        assert_eq!(f(BinOp::Sub, f64::MIN, f64::MAX), None);
        assert_eq!(f(BinOp::Div, 1e300, 1e-300), None);
        assert_eq!(f(BinOp::Pow, 10.0, 400.0), None);
        // Not a number.
        assert_eq!(f(BinOp::Pow, -8.0, 0.5), None);
        assert_eq!(
            binary(BinOp::Pow, &Value::Float(10.0), &Value::Int(400)),
            None
        );
        assert_eq!(
            binary(BinOp::Mul, &Value::Int(i64::MAX), &Value::Float(1e300)),
            None
        );
        assert_eq!(f(BinOp::Add, f64::INFINITY, 1.0), None);
        assert_eq!(f(BinOp::Mul, f64::NAN, 2.0), None);
        assert_eq!(f(BinOp::Mod, f64::INFINITY, 2.0), None);
        assert_eq!(negate(&Value::Float(f64::INFINITY)), None);
        assert_eq!(abs(&Value::Float(f64::NEG_INFINITY)), None);
        assert_eq!(abs(&Value::Float(f64::NAN)), None);
        // Finite results keep their value.
        assert_eq!(f(BinOp::Mul, 1e300, 2.0), Some(Value::Float(2e300)));
        assert_eq!(f(BinOp::Div, 1.0, 4.0), Some(Value::Float(0.25)));
        assert_eq!(f(BinOp::Pow, 4.0, 0.5), Some(Value::Float(2.0)));
        assert_eq!(negate(&Value::Float(2.5)), Some(Value::Float(-2.5)));
        assert_eq!(finite(f64::MAX), Some(Value::Float(f64::MAX)));
        assert_eq!(finite(f64::NAN), None);
    }

    #[test]
    fn bits_are_on_integers() {
        assert_eq!(int(BinOp::BitAnd, 3, 1), Some(Value::Int(1)));
        assert_eq!(int(BinOp::BitOr, 3, 4), Some(Value::Int(7)));
        assert_eq!(int(BinOp::BitXor, 3, 1), Some(Value::Int(2)));
        assert_eq!(int(BinOp::Shl, 3, 2), Some(Value::Int(12)));
        assert_eq!(int(BinOp::Shr, 12, 2), Some(Value::Int(3)));
        assert_eq!(int(BinOp::Shr, -8, 1), Some(Value::Int(-4)));
        assert_eq!(int(BinOp::Shl, 1, 62), Some(Value::Int(1 << 62)));
        assert_eq!(int(BinOp::Shl, -1, 63), Some(Value::Int(i64::MIN)));
        assert_eq!(int(BinOp::Shl, -3, 2), Some(Value::Int(-12)));
        // A bit past the top: `1 << 63` is 2^63, past the integers.
        assert_eq!(int(BinOp::Shl, 1, 63), None);
        assert_eq!(int(BinOp::Shl, 3, 62), None);
        assert_eq!(int(BinOp::Shl, i64::MIN, 1), None);
        assert_eq!(int(BinOp::Shl, 1, 64), None);
        assert_eq!(int(BinOp::Shr, 1, -1), None);
        assert_eq!(bit_not(&Value::Int(0)), Some(Value::Int(-1)));
        // A float that equals an integer is one, and no other float is.
        let and = |a: f64, b: i64| binary(BinOp::BitAnd, &Value::Float(a), &Value::Int(b));
        assert_eq!(and(3.0, 1), Some(Value::Int(1)));
        assert_eq!(and(1.0, i64::MAX), Some(Value::Int(1)));
        assert_eq!(and(i64::MIN as f64, i64::MIN), Some(Value::Int(i64::MIN)));
        assert_eq!(bit_not(&Value::Float(-0.0)), Some(Value::Int(-1)));
        for none in [2.5, -0.5, 1e300, i64::MAX as f64, f64::NAN, f64::INFINITY] {
            assert_eq!(and(none, 1), None, "{none}");
            assert_eq!(bit_not(&Value::Float(none)), None, "{none}");
        }
    }

    #[test]
    fn durations_compute_as_at_load() {
        const S: u64 = 1_000_000_000;
        let d = |ns: u64| Value::Duration(ns);
        assert_eq!(binary(BinOp::Add, &d(S), &d(S / 2)), Some(d(3 * S / 2)));
        assert_eq!(binary(BinOp::Sub, &d(S), &d(2 * S)), None);
        assert_eq!(
            binary(BinOp::Mul, &Value::Int(2), &d(5 * S)),
            Some(d(10 * S))
        );
        assert_eq!(binary(BinOp::Mul, &d(S), &Value::Int(-1)), None);
        assert_eq!(
            binary(BinOp::Mul, &d(S), &Value::Float(0.5)),
            Some(d(S / 2))
        );
        assert_eq!(
            binary(BinOp::Div, &d(3600 * S), &Value::Int(4)),
            Some(d(900 * S))
        );
        assert_eq!(binary(BinOp::Div, &d(S), &Value::Int(0)), None);
        assert_eq!(binary(BinOp::Div, &d(10 * S), &d(0)), None);
        assert_eq!(
            binary(BinOp::Div, &d(3 * S), &d(2 * S)),
            Some(Value::Float(1.5))
        );
        // Beside a number, it is a number of milliseconds (`beside::added`).
        assert_eq!(
            binary(BinOp::Add, &d(S), &Value::Int(1)),
            Some(Value::Int(1001))
        );
        assert_eq!(binary(BinOp::Mul, &d(S), &d(S)), None);
        assert_eq!(
            binary(BinOp::Mul, &d(MAX_DURATION_NS), &Value::Int(2)),
            None
        );
        // Times a float, rounded to the nanosecond through `whole`: 2^63 ns
        // is past the largest duration, and the float below it is one.
        assert_eq!(
            binary(
                BinOp::Mul,
                &d(1),
                &Value::Float(9_223_372_036_854_775_808.0)
            ),
            None
        );
        assert_eq!(
            binary(
                BinOp::Mul,
                &d(1),
                &Value::Float(9_223_372_036_854_774_784.0)
            ),
            Some(d(9_223_372_036_854_774_784))
        );
        assert_eq!(binary(BinOp::Div, &d(S), &Value::Float(-2.0)), None);
        assert_eq!(binary(BinOp::Div, &d(S), &Value::Float(f64::NAN)), None);
    }

    /// A duration divided by an integer is exact, rounded to the
    /// nanosecond, a half away from zero: 2^53 + 1 ns, which no float
    /// holds, and the largest duration, which a float rounds past, divide
    /// by 1 into themselves. A divisor of zero, and a result below zero,
    /// have no value.
    #[test]
    fn a_duration_divided_by_an_integer_is_exact() {
        let d = |ns: u64| Value::Duration(ns);
        let div = |ns: u64, by: i64| binary(BinOp::Div, &d(ns), &Value::Int(by));
        let past_floats = (1 << 53) + 1;
        assert_eq!(div(past_floats, 1), Some(d(past_floats)));
        assert_eq!(div(MAX_DURATION_NS, 1), Some(d(MAX_DURATION_NS)));
        assert_eq!(div(MAX_DURATION_NS, 2), Some(d(1 << 62)));
        // 3 / 2 is 1.5, and 5 / 2 is 2.5: up, away from zero. 5 / 4 is
        // 1.25, down.
        assert_eq!(div(3, 2), Some(d(2)));
        assert_eq!(div(5, 2), Some(d(3)));
        assert_eq!(div(5, 4), Some(d(1)));
        assert_eq!(div(10, -2), None);
        assert_eq!(div(1, -2), None);
        assert_eq!(div(10, 0), None);
        assert_eq!(div(0, 0), None);
        assert_eq!(div(0, -5), Some(d(0)));
        // A result past the largest has no value: 2^64 - 1 ns, which no
        // arithmetic makes, divided by 2 rounds up to 2^63.
        assert_eq!(div(u64::MAX, 1), None);
        assert_eq!(div(u64::MAX, 2), None);
        assert_eq!(div(u64::MAX, 4), Some(d(1 << 62)));
    }

    /// `whole`, and `Value::as_int` and `ConfigValue::as_int`, which read a
    /// float through it, at the edges of the integers: -2^63 is the least
    /// integer, 2^63 is past the largest (a cast would make it that), the
    /// float below 2^63 and its negative are integers, the float below
    /// -2^63 is past the least, and a fraction truncates toward zero.
    #[test]
    fn a_float_is_whole_within_the_integers() {
        let two_63 = 9_223_372_036_854_775_808.0_f64;
        let below = f64::from_bits(two_63.to_bits() - 1);
        let past_least = f64::from_bits((-two_63).to_bits() + 1);
        assert_eq!(below, 9_223_372_036_854_774_784.0);
        assert!(past_least < -two_63);
        let cases: [(f64, Option<i64>); 16] = [
            (2.0, Some(2)),
            (2.9, Some(2)),
            (-2.9, Some(-2)),
            (0.0, Some(0)),
            (-0.0, Some(0)),
            (0.9999, Some(0)),
            (-0.9999, Some(0)),
            (f64::NAN, None),
            (f64::INFINITY, None),
            (f64::NEG_INFINITY, None),
            (9.3e18, None),
            (-9.3e18, None),
            (-two_63, Some(i64::MIN)),
            (two_63, None),
            (below, Some(9_223_372_036_854_774_784)),
            (-below, Some(-9_223_372_036_854_774_784)),
        ];
        for (f, integer) in cases {
            assert_eq!(whole(f), integer, "whole({f:e})");
            assert_eq!(Value::Float(f).as_int(), integer, "Value::as_int({f:e})");
            assert_eq!(
                crate::ast::ConfigValue::Float(f).as_int(),
                integer,
                "ConfigValue::as_int({f:e})"
            );
        }
        assert_eq!(whole(past_least), None);
    }

    #[test]
    fn two_strings_only_join() {
        let s = |t: &str| Value::Str(t.into());
        assert_eq!(binary(BinOp::Add, &s("a"), &s("b")), Some(s("ab")));
        for op in [BinOp::Sub, BinOp::Mul, BinOp::Div, BinOp::Mod, BinOp::Pow] {
            assert_eq!(binary(op, &s("a"), &s("b")), None, "{op:?}");
        }
    }

    /// The cases [`binary`] writes out give what the general case gives,
    /// at the ends of the integers and on the floats that are not numbers.
    #[test]
    fn the_written_out_cases_are_the_general_ones() {
        let ints = [
            i64::MIN,
            i64::MIN + 1,
            -2,
            -1,
            0,
            1,
            2,
            i64::MAX - 1,
            i64::MAX,
        ];
        let floats = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1.5,
            -0.0,
            0.0,
            1.0,
            2.5,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ];
        let same = |a: &Option<Value>, b: &Option<Value>| match (a, b) {
            (Some(Value::Float(x)), Some(Value::Float(y))) => {
                x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
            }
            _ => a == b,
        };
        let ops = [BinOp::Add, BinOp::Sub, BinOp::Mul, BinOp::Div, BinOp::Mod];
        for op in ops {
            for a in ints {
                for b in ints {
                    let (l, r) = (Value::Int(a), Value::Int(b));
                    assert!(
                        same(&binary(op, &l, &r), &binary_rest(op, &l, &r)),
                        "{op:?} {a} {b}"
                    );
                }
            }
            for a in floats {
                for b in floats {
                    let (l, r) = (Value::Float(a), Value::Float(b));
                    assert!(
                        same(&binary(op, &l, &r), &binary_rest(op, &l, &r)),
                        "{op:?} {a} {b}"
                    );
                }
            }
        }
    }
}
