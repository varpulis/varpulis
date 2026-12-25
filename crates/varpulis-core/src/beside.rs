//! What an operator reads beside a duration or a date.
//!
//! A number is milliseconds there, those of a date since 1970, and a text is the
//! duration or the date that it writes. The operators are `==`, `!=`,
//! `<`, `<=`, `>`, `>=`, `in` and `contains` ([`compared`]), `+` and `-`
//! ([`added`]). Two dates subtracted are a number of milliseconds.
//!
//! It is the operator that reads, and nothing else. As values, keys and
//! elements, a duration, a date, a number and a text are four, whatever they
//! write ([`Value::vpl_eq`]): two texts can write one date, and a number, a
//! duration and a date can be the same milliseconds.
//!
//! A comparison is exact: a number of milliseconds and one of nanoseconds are
//! compared as the numbers they are, with no rounding.
//!
//! The evaluator, the constants, the steps of a pattern and the checks at load
//! all come here, for two values that are not of one kind.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::arith::{exact, finite, whole};
use crate::ast::BinOp;
use crate::validate::args::{MAX_DURATION_NS, UNITS};
use crate::value::LONG_TEXT;
use crate::{event_time, Value};

/// The nanoseconds of a millisecond.
const MS: i128 = 1_000_000;

/// A kind of time that a field is declared to hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Time {
    /// `duration`.
    Duration,
    /// `timestamp`.
    Date,
}

impl Time {
    /// `value` read as a field declared so holds it: a number is milliseconds,
    /// and a text what it writes. `None` for what is none.
    pub fn of(self, value: &Value) -> Option<Value> {
        let ns = |value| match value {
            Read::Int(ms) => Some(i128::from(ms) * MS),
            Read::Float(ms) => in_nanoseconds(ms),
            Read::Duration(ns) if self == Self::Duration => Some(ns),
            Read::Date(ns) if self == Self::Date => Some(ns),
            Read::Duration(_) | Read::Date(_) => None,
        };
        let ns = ns(read(value)?)?;
        match self {
            Self::Duration => exact(Some(ns)),
            Self::Date => i64::try_from(ns).ok().map(Value::Timestamp),
        }
    }

    /// What a join keyed on a time declared so files `value` under: the time of
    /// [`Self::of`]. `None` for what is none, which is its own key, and so is a
    /// float that this time rounds, as `==` rounds nothing.
    pub fn key_of(self, value: &Value) -> Option<Value> {
        let time = self.of(value)?;
        let exact = !matches!(value, Value::Float(_))
            || matches!(compared(value, &time), Compared::Ordered(Ordering::Equal));
        exact.then_some(time)
    }

    /// The number of milliseconds of `value`, read so: one for two values that
    /// `==` holds equal beside such a field. `None` for what is none.
    pub fn milliseconds_of(self, value: &Value) -> Option<Value> {
        if matches!(value, Value::Int(_) | Value::Float(_)) {
            return Some(value.clone());
        }
        out(&self.of(value)?)
    }
}

/// The two sides of a comparison of which one is `declared` to hold a time.
///
/// A text declared so is the time that it writes, and the other text is what it writes: the
/// comparison of the two is final. Beside a number, a text that is not declared is the time
/// that the number is declared to be. `None` where the comparison reads the two as they
/// came: neither is a text, one writes neither a duration nor a date, or two are in the
/// order of their dates.
pub fn as_declared(
    [left, right]: [&Value; 2],
    declared: [Option<Time>; 2],
) -> Option<[Cow<'_, Value>; 2]> {
    match (left, right) {
        (Value::Str(a), Value::Str(b)) if as_texts(a, b) => return None,
        (Value::Str(_), _) | (_, Value::Str(_)) => {}
        _ => return None,
    }
    let is_text = |value: &Value| matches!(value, Value::Str(_));
    let own = |value: &Value, time: Option<Time>| time.filter(|_| is_text(value))?.of(value);
    match [own(left, declared[0]), own(right, declared[1])] {
        [None, None] => {
            let beside = |text: &Value, time: Option<Time>| time?.of(text).map(Cow::Owned);
            match (is_text(left), is_text(right), declared) {
                (true, false, [None, time]) => Some([beside(left, time)?, Cow::Borrowed(right)]),
                (false, true, [time, None]) => Some([Cow::Borrowed(left), beside(right, time)?]),
                _ => None,
            }
        }
        [of_left, of_right] => {
            let side = |time: Option<Value>, value| time.map(Cow::Owned).or_else(|| read_as(value));
            Some([side(of_left, left)?, side(of_right, right)?])
        }
    }
}

/// `left op right`, a `+` or a `-` of which a side is `declared` to hold a time.
///
/// Where one is a text, what is declared is the time that it holds, and what the operation
/// gives is final, no value included. `None` where the operation is that of the two as they
/// came: neither is a text, none is such a time, or one writes neither a duration nor a date.
pub fn added_as_declared(
    op: BinOp,
    [left, right]: [&Value; 2],
    declared: [Option<Time>; 2],
) -> Option<Option<Value>> {
    let is_text = |value: &Value| matches!(value, Value::Str(_));
    if !is_text(left) && !is_text(right) {
        return None;
    }
    let own = |value: &Value, time: Option<Time>| time?.of(value).map(Cow::Owned);
    let (of_left, of_right) = (own(left, declared[0]), own(right, declared[1]));
    if of_left.is_none() && of_right.is_none() {
        return None;
    }
    let left = of_left.or_else(|| read_as(left))?;
    let right = of_right.or_else(|| read_as(right))?;
    Some(added(op, &left, &right))
}

/// `value`, a text as the duration or the date that it writes. `None` for one that writes
/// neither.
fn read_as(value: &Value) -> Option<Cow<'_, Value>> {
    match value {
        Value::Str(text) => written(text).map(Cow::Owned),
        _ => Some(Cow::Borrowed(value)),
    }
}

/// Whether the order of two texts is that of the dates they write, when they
/// write two: two days, or two times in UTC, with a `Z`, as precise or of two
/// seconds.
fn as_texts(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let is_day = |text: &[u8]| text.len() == 10 && text[4] == b'-' && text[7] == b'-';
    if is_day(a) && is_day(b) {
        return true;
    }
    // `23:59:60`, a leap second, is the midnight that follows it.
    let is_utc = |text: &[u8]| {
        text.len() >= 20 && text[10] == b'T' && text[17] != b'6' && text.last() == Some(&b'Z')
    };
    is_utc(a) && is_utc(b) && (a.len() == b.len() || a[..19] != b[..19])
}

/// What an operator reads of a value beside a duration or a date.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Read {
    /// A number of milliseconds.
    Int(i64),
    Float(f64),
    /// In nanoseconds.
    Duration(i128),
    /// In nanoseconds since 1970.
    Date(i128),
}

/// What an operator reads of `value` beside a duration or a date. `None` for
/// what is none of the four kinds, and for a text that writes neither.
fn read(value: &Value) -> Option<Read> {
    Some(match value {
        Value::Int(ms) => Read::Int(*ms),
        Value::Float(ms) => Read::Float(*ms),
        Value::Duration(ns) => Read::Duration(i128::from(*ns)),
        Value::Timestamp(ns) => Read::Date(i128::from(*ns)),
        Value::Str(text) => return read(&written(text)?),
        _ => return None,
    })
}

/// The duration or the date that `text` writes. Each starts with a digit.
pub fn written(text: &str) -> Option<Value> {
    if !text.starts_with(|first: char| first.is_ascii_digit()) || text.len() > LONG_TEXT {
        return None;
    }
    let duration = duration_of(text).map(Value::Duration);
    duration.or_else(|| date_of(text).map(Value::Timestamp))
}

/// The duration that `text` writes, as a program writes one: `5s`, `1500ms`. In
/// nanoseconds.
fn duration_of(text: &str) -> Option<u64> {
    let unit = text.trim_start_matches(|c: char| c.is_ascii_digit());
    let (size, _) = UNITS.iter().find(|(_, name)| *name == unit)?;
    let number: u64 = text.strip_suffix(unit)?.parse().ok()?;
    number
        .checked_mul(*size)
        .filter(|ns| *ns <= MAX_DURATION_NS)
}

/// The date that `text` writes, as a program writes one after its `@`, with a
/// fraction of a second or without: a day is the midnight that begins it, and a
/// time without an offset is UTC. In nanoseconds since 1970.
fn date_of(text: &str) -> Option<i64> {
    let read = |text: &str| event_time::rfc3339(text)?.timestamp_nanos_opt();
    read(text)
        .or_else(|| read(&format!("{text}Z")))
        .or_else(|| read(&format!("{text}T00:00:00Z")))
}

const fn is_time(value: &Value) -> bool {
    matches!(value, Value::Duration(_) | Value::Timestamp(_))
}

/// How two values stand of which one is a duration or a date, and of any two
/// that have no order as values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compared {
    /// In this order: they are equal, or one is less.
    Ordered(Ordering),
    /// One is a NaN, a number that is in no order with another.
    Unordered,
    /// They are of two kinds that no operator reads as one: not equal, and in
    /// no order.
    Apart,
    /// The text beside the duration or the date writes none: no operator has a
    /// value for the two.
    Unread,
}

impl Compared {
    /// Whether they are equal. `None` where `==` has no value.
    pub fn equal(self) -> Option<bool> {
        match self {
            Self::Ordered(order) => Some(order.is_eq()),
            Self::Unordered | Self::Apart => Some(false),
            Self::Unread => None,
        }
    }

    /// Whether their order is one that `takes`, `Ordering::is_lt` for `<`. `None`
    /// where the operator has no value.
    pub fn ordered(self, takes: impl Fn(Ordering) -> bool) -> Option<bool> {
        match self {
            Self::Ordered(order) => Some(takes(order)),
            Self::Unordered => Some(false),
            Self::Apart | Self::Unread => None,
        }
    }
}

/// How a comparison reads `left` and `right`, two values that have no order as
/// values.
#[cold]
#[inline(never)]
pub fn compared(left: &Value, right: &Value) -> Compared {
    use Read::{Date, Duration, Float, Int};
    if !is_time(left) && !is_time(right) {
        return match left.as_float().and(right.as_float()) {
            Some(_) => Compared::Unordered,
            None => Compared::Apart,
        };
    }
    let is_text = |value: &Value| matches!(value, Value::Str(_));
    let of = |order: Option<Ordering>| order.map_or(Compared::Unordered, Compared::Ordered);
    match (read(left), read(right)) {
        (Some(Duration(a)), Some(Duration(b))) | (Some(Date(a)), Some(Date(b))) => {
            Compared::Ordered(a.cmp(&b))
        }
        (Some(Int(ms)), Some(Duration(ns) | Date(ns))) => {
            Compared::Ordered((i128::from(ms) * MS).cmp(&ns))
        }
        (Some(Duration(ns) | Date(ns)), Some(Int(ms))) => {
            Compared::Ordered(ns.cmp(&(i128::from(ms) * MS)))
        }
        (Some(Float(ms)), Some(Duration(ns) | Date(ns))) => of(order(ms, ns)),
        (Some(Duration(ns) | Date(ns)), Some(Float(ms))) => {
            of(order(ms, ns).map(Ordering::reverse))
        }
        (None, _) if is_text(left) => Compared::Unread,
        (_, None) if is_text(right) => Compared::Unread,
        _ => Compared::Apart,
    }
}

/// Whether a duration or a date can be equal, as `==` compares it, to both of two
/// values: both are the milliseconds of it, or write it.
pub fn is_one_time(a: &Value, b: &Value) -> bool {
    use Read::{Date, Duration, Float, Int};
    let equal = |ms: f64, ns| order(ms, ns) == Some(Ordering::Equal);
    match (read(a), read(b)) {
        (Some(Duration(a) | Date(a)), Some(Duration(b) | Date(b))) => a == b,
        (Some(Int(ms)), Some(Duration(ns) | Date(ns)))
        | (Some(Duration(ns) | Date(ns)), Some(Int(ms))) => i128::from(ms) * MS == ns,
        (Some(Float(ms)), Some(Duration(ns) | Date(ns)))
        | (Some(Duration(ns) | Date(ns)), Some(Float(ms))) => equal(ms, ns),
        _ => false,
    }
}

/// How `ms` milliseconds and `ns` nanoseconds are ordered, exactly. `None` for
/// a NaN.
fn order(ms: f64, ns: i128) -> Option<Ordering> {
    let sign = ms.partial_cmp(&0.0)?;
    // Past the 64-bit integers, it is past every time.
    let Some(int) = whole(ms) else {
        return Some(sign);
    };
    let left = ns - i128::from(int) * MS;
    if left.abs() >= MS {
        return Some(0.cmp(&left));
    }
    // What is left of it, less than one, is `digits / 2^places`.
    let part = ms - int as f64;
    let bits = part.abs().to_bits();
    let (exponent, digits) = (bits >> 52, bits & ((1 << 52) - 1));
    let (digits, places) = match exponent {
        0 => (digits, 1074),
        exponent => (digits | 1 << 52, 1075 - exponent),
    };
    let digits = i128::from(digits) * if part < 0.0 { -MS } else { MS };
    // With as many places it is less than a nanosecond, and more than none.
    let left = if places > 100 {
        left.signum() << 100
    } else {
        left << places
    };
    Some(digits.cmp(&left))
}

/// The number of milliseconds that a duration, or a date since 1970, is where it
/// leaves the engine. `None` for any other value.
pub fn out(time: &Value) -> Option<Value> {
    match time {
        Value::Duration(ns) => milliseconds(i128::from(*ns)),
        Value::Timestamp(ns) => milliseconds(i128::from(*ns)),
        _ => None,
    }
}

/// `ns` nanoseconds as a number of milliseconds: an integer when they are whole,
/// else a float. `None` past the integers.
fn milliseconds(ns: i128) -> Option<Value> {
    match ns % MS {
        0 => i64::try_from(ns / MS).ok().map(Value::Int),
        _ => finite(as_float(ns)),
    }
}

/// `ns` nanoseconds in milliseconds, as a float: `1239us` is 1.239. It is the nearest one, up
/// to 2^53 milliseconds. Past them it may be the one beside: what is whole is rounded first.
fn as_float(ns: i128) -> f64 {
    // Rounded once, by the division, when a float holds the nanoseconds.
    if ns.unsigned_abs() <= 1 << f64::MANTISSA_DIGITS {
        return ns as f64 / MS as f64;
    }
    (ns / MS) as f64 + (ns % MS) as f64 / MS as f64
}

/// `left op right`, a `+` or a `-` of two values of which one is a duration or a
/// date.
///
/// - A number and a duration give a number of milliseconds: an integer where
///   both are whole, else a float.
/// - A date and a number, or a duration, give a date; a number less a date, and
///   two dates subtracted, a number of milliseconds.
/// - Two durations give a duration, which is never below zero.
///
/// `None` for any other two, and for a result past what the engine holds.
#[cold]
#[inline(never)]
pub fn added(op: BinOp, left: &Value, right: &Value) -> Option<Value> {
    use Read::{Date, Duration, Float, Int};
    if !is_time(left) && !is_time(right) {
        return None;
    }
    let sign = match op {
        BinOp::Add => 1,
        BinOp::Sub => -1,
        _ => return None,
    };
    let date = |ns: i128| i64::try_from(ns).ok().map(Value::Timestamp);
    let number = |ms: f64, ns: i128| finite(ms + as_float(ns));
    match (read(left)?, read(right)?) {
        (Duration(a), Duration(b)) => exact(Some(a + sign * b)),
        (Int(ms), Duration(ns)) => milliseconds(i128::from(ms) * MS + sign * ns),
        (Duration(ns), Int(ms)) => milliseconds(ns + sign * i128::from(ms) * MS),
        (Float(ms), Duration(ns)) => number(ms, sign * ns),
        (Duration(ns), Float(ms)) => number(sign as f64 * ms, ns),
        (Date(at), Duration(ns)) => date(at + sign * ns),
        (Date(at), Int(ms)) => date(at + sign * i128::from(ms) * MS),
        (Date(at), Float(ms)) => date(at + sign * in_nanoseconds(ms)?),
        (Date(a), Date(b)) if sign < 0 => milliseconds(a - b),
        (Int(ms), Date(at)) if sign < 0 => milliseconds(i128::from(ms) * MS - at),
        (Float(ms), Date(at)) if sign < 0 => number(ms, -at),
        (Duration(_) | Int(_) | Float(_), Date(_)) if sign > 0 => added(op, right, left),
        _ => None,
    }
}

/// Whether `left op right`, two values that the program writes out, is a `+` or a
/// `-` of two kinds: in `5 + 2s`, the number says no unit. A duration added to a
/// date, or taken from one, is none.
pub const fn is_of_two_kinds(op: BinOp, left: &Value, right: &Value) -> bool {
    matches!(op, BinOp::Add | BinOp::Sub) && is_time(left) != is_time(right)
}

/// `ms` milliseconds, rounded to the nanosecond.
fn in_nanoseconds(ms: f64) -> Option<i128> {
    let int = whole(ms)?;
    let part = (ms - int as f64) * MS as f64;
    Some(i128::from(int) * MS + i128::from(whole(part.round())?))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const DAY: &str = "2026-01-01T00:00:00Z";
    /// `DAY` in milliseconds since 1970.
    const DAY_MS: i64 = 1_767_225_600_000;

    fn date(text: &str) -> Value {
        Time::Date.of(&Value::str(text)).unwrap()
    }

    const fn ns(ns: u64) -> Value {
        Value::Duration(ns)
    }

    const fn s(seconds: u64) -> Value {
        ns(seconds * 1_000_000_000)
    }

    /// Whether `left` is less than `right`, equal to it or greater, either way.
    fn order_of(left: &Value, right: &Value) -> Option<Ordering> {
        let order = |l: &Value, r: &Value| match compared(l, r) {
            Compared::Ordered(order) => Some(order),
            _ => None,
        };
        let order_is = order(left, right);
        assert_eq!(order_is.map(Ordering::reverse), order(right, left));
        assert_eq!(
            left.vpl_ordered(right, Ordering::is_lt),
            order_is.map(Ordering::is_lt)
        );
        order_is
    }

    /// Milliseconds and nanoseconds are compared as the numbers they are.
    #[test]
    fn a_comparison_is_exact() {
        use Ordering::{Equal, Greater, Less};
        let two_53 = 9_007_199_254_740_993_i64;
        let least = f64::from_bits(1);
        let cases = [
            (Value::Int(2000), s(2), Equal),
            (Value::Int(1999), s(2), Less),
            (Value::Int(2000), ns(2_000_000_001), Less),
            (Value::Float(1.5), ns(1_500_000), Equal),
            (Value::Float(1.5), ns(1_500_001), Less),
            (Value::Float(1.5), ns(1_499_999), Greater),
            // 0.1 is a little more than a tenth, and 0.3 a little less than three.
            (Value::Float(0.1), ns(100_000), Greater),
            (Value::Float(0.3), ns(300_000), Less),
            (Value::Float(-0.0), ns(0), Equal),
            (Value::Float(least), ns(0), Greater),
            (Value::Float(-least), ns(0), Less),
            (Value::Float(least), ns(1), Less),
            (Value::Float(1e300), ns(MAX_DURATION_NS), Greater),
            (Value::Float(f64::NEG_INFINITY), ns(0), Less),
            (Value::Int(i64::MAX), ns(MAX_DURATION_NS), Greater),
            (Value::Int(-1), ns(0), Less),
            // A float past 2^53 stands for a whole number.
            (Value::Int(DAY_MS), date(DAY), Equal),
            (Value::Float(DAY_MS as f64), date(DAY), Equal),
            (
                Value::Int(DAY_MS),
                date("2026-01-01T00:00:00.000000001Z"),
                Less,
            ),
            (Value::Float(-0.5), date("1969-12-31T23:59:59.9995Z"), Equal),
            (Value::Int(two_53), Value::Timestamp(i64::MAX), Greater),
            (Value::Int(i64::MIN), Value::Timestamp(i64::MIN), Less),
        ];
        for (left, right, order) in cases {
            assert_eq!(
                order_of(&left, &right),
                Some(order),
                "{left:?} and {right:?}"
            );
        }
        let nan = Value::Float(f64::NAN);
        assert_eq!(compared(&nan, &s(1)), Compared::Unordered);
        assert_eq!(compared(&date(DAY), &nan), Compared::Unordered);
    }

    /// A text is the duration or the date that it writes, and any other has no
    /// value beside one.
    #[test]
    fn a_text_is_what_it_writes() {
        for (text, ns) in [
            ("0s", 0),
            ("5s", 5_000_000_000),
            ("1500ms", 1_500_000_000),
            ("007us", 7_000),
            ("9223372036854775807ns", MAX_DURATION_NS),
            ("106751d", 9_223_286_400_000_000_000),
        ] {
            assert_eq!(written(text), Some(Value::Duration(ns)), "{text}");
        }
        for text in [
            "",
            "s",
            "5",
            "5 s",
            " 5s",
            "5s ",
            "5S",
            "-5s",
            "+5s",
            "1.5s",
            "5sec",
            "1m30s",
            "9223372036854775808ns",
            "106752d",
            "99999999999999999999s",
            "none",
            "2026",
            "2026-01",
            "2026-1-1",
            "2026-02-30",
            "2026-01-01Z",
            "2026-01-01T00:00",
            "2026-13-01T00:00:00Z",
            "1600-01-01T00:00:00Z",
        ] {
            assert_eq!(written(text), None, "{text:?}");
            let text = Value::str(text);
            for time in [s(5), date(DAY)] {
                assert_eq!(compared(&time, &text), Compared::Unread, "{text:?}");
                assert_eq!(compared(&text, &time), Compared::Unread, "{text:?}");
            }
        }
        let same = [
            "2026-01-01T02:00:00+02:00",
            "2025-12-31T23:00:00.000-01:00",
            "2026-01-01",
            "2026-01-01T00:00:00",
            "2026-01-01T00:00:00.000",
            DAY,
        ];
        for text in same {
            assert_eq!(
                order_of(&Value::str(text), &date(DAY)),
                Some(Ordering::Equal)
            );
        }
        // A duration is no date.
        assert_eq!(compared(&date(DAY), &Value::str("5s")), Compared::Apart);
        assert_eq!(compared(&s(5), &Value::str(DAY)), Compared::Apart);
        assert_eq!(compared(&s(5), &Value::Null), Compared::Apart);
        assert_eq!(
            compared(&Value::Bool(true), &Value::Int(1)),
            Compared::Apart
        );
        let long = format!("{}5s", "0".repeat(LONG_TEXT));
        assert_eq!(written(&long), None);
    }

    /// What `+` and `-` give beside a duration or a date.
    #[test]
    fn a_sum_with_a_time() {
        use Value::{Float, Int};
        let day = || date(DAY);
        let text = |text: &str| Value::str(text);
        let later = || date("2026-01-01T00:00:02Z");
        let earlier = || date("2025-12-31T23:59:58Z");
        let cases = [
            // A number and a duration: a number of milliseconds.
            (Int(1), '+', s(2), Some(Int(2001))),
            (s(2), '+', Int(1), Some(Int(2001))),
            (s(2), '-', Int(5000), Some(Int(-3000))),
            (Int(5000), '-', s(2), Some(Int(3000))),
            (Int(1), '+', ns(500_000), Some(Float(1.5))),
            (Int(1), '-', ns(1_500_000), Some(Float(-0.5))),
            (Float(1.0), '+', s(2), Some(Float(2001.0))),
            (s(2), '-', Float(0.5), Some(Float(1999.5))),
            (Int(i64::MAX), '+', s(2), None),
            (Float(f64::MAX), '+', s(2), Some(Float(f64::MAX))),
            // A date and what is added to it.
            (day(), '+', s(2), Some(later())),
            (s(2), '+', day(), Some(later())),
            (day(), '-', s(2), Some(earlier())),
            (day(), '+', Int(2000), Some(later())),
            (Float(2000.0), '+', day(), Some(later())),
            (day(), '-', Int(2000), Some(earlier())),
            (
                day(),
                '+',
                Float(0.000_001),
                Some(date("2026-01-01T00:00:00.000000001Z")),
            ),
            (s(2), '-', day(), None),
            // Two dates, and a number that is one.
            (later(), '-', day(), Some(Int(2000))),
            (day(), '-', later(), Some(Int(-2000))),
            (Int(DAY_MS), '-', later(), Some(Int(-2000))),
            (day(), '+', later(), None),
            // Texts.
            (text("5s"), '+', s(2), Some(s(7))),
            (s(2), '-', text("1500ms"), Some(ns(500_000_000))),
            (s(2), '-', text("5s"), None),
            (day(), '+', text("2s"), Some(later())),
            (text(DAY), '+', s(2), Some(later())),
            (text(DAY), '-', later(), Some(Int(-2000))),
            (day(), '-', text(DAY), Some(Int(0))),
            (text("ann"), '+', s(2), None),
            // The clocks' range.
            (Value::Timestamp(i64::MAX), '+', ns(1), None),
            (Value::Timestamp(i64::MIN), '-', Int(1), None),
            (day(), '+', Float(1e300), None),
            // What is no time.
            (s(2), '+', Value::Null, None),
            (day(), '-', Value::Bool(true), None),
            (text("5s"), '-', text("2s"), None),
        ];
        for (left, op, right, sum) in cases {
            let op = if op == '+' { BinOp::Add } else { BinOp::Sub };
            let given = crate::arith::binary(op, &left, &right);
            assert_eq!(given, sum, "{left:?} {} {right:?}", op.as_str());
        }
        for op in [BinOp::Mul, BinOp::Mod, BinOp::BitAnd] {
            assert_eq!(added(op, &day(), &Int(2)), None);
        }
    }

    /// The order of two texts is that of their dates wherever [`as_texts`] says
    /// so, and so is it of one that writes none, which is compared as a text.
    #[test]
    fn two_texts_in_the_order_of_their_dates() {
        let texts = [
            DAY,
            "2026-01-01T00:00:01Z",
            "2026-01-01T00:00:00.5Z",
            "2026-01-01T00:00:00.50Z",
            "2026-01-01T00:00:00.500000001Z",
            "2026-01-01T00:00:01.000Z",
            "2026-01-01t00:00:00Z",
            "2026-01-01T02:00:00+02:00",
            "2025-12-31T23:59:59.999Z",
            "2016-12-31T23:59:60Z",
            "2017-01-01T00:00:00Z",
            "2016-12-31T23:59:59Z",
        ];
        let mut told = 0;
        for a in texts {
            for b in texts {
                if as_texts(a, b) {
                    let of = |text: &str| nanoseconds(&date(text));
                    assert_eq!(a.cmp(b), of(a).cmp(&of(b)), "{a} and {b}");
                    told += 1;
                }
            }
        }
        assert!(told > 60, "{told}");
        assert!(!as_texts("", DAY) && !as_texts("none", "none"));
    }

    fn nanoseconds(time: &Value) -> i64 {
        match time {
            Value::Timestamp(ns) => *ns,
            _ => panic!("{time:?}"),
        }
    }

    /// Two values are one time when a time is equal to both, and then only.
    #[test]
    fn two_values_of_one_time() {
        let values = [
            Value::Int(2000),
            Value::Float(2000.0),
            Value::Float(0.5),
            s(2),
            ns(500_000),
            Value::Timestamp(2_000_000_000),
            Value::str("2s"),
            Value::str("2000ms"),
            Value::str("1970-01-01T00:00:02Z"),
            Value::str("500us"),
            Value::str("two"),
            Value::Null,
        ];
        let equal = |a: &Value, b: &Value| a.vpl_equals(b, None, &|_, _| Some(())) == Some(true);
        let is_time = |value: &&Value| is_time(value);
        for a in &values {
            for b in &values {
                let meet = values
                    .iter()
                    .filter(is_time)
                    .any(|t| equal(a, t) && equal(t, b));
                assert!(!meet || equal(a, b) || is_one_time(a, b), "{a:?} and {b:?}");
                if is_one_time(a, b) {
                    assert!(is_one_time(b, a), "{a:?} and {b:?}");
                }
            }
        }
        assert!(is_one_time(&Value::str("2s"), &Value::Int(2000)));
        assert!(!is_one_time(&Value::str("2s"), &Value::Int(2001)));
    }

    /// The number that a time is where it goes out, and the one that a field
    /// declared so holds, are the same for all that `==` holds equal to it.
    #[test]
    fn the_number_of_milliseconds() {
        assert_eq!(out(&s(90)), Some(Value::Int(90_000)));
        assert_eq!(out(&ns(1_500_000)), Some(Value::Float(1.5)));
        assert_eq!(out(&date(DAY)), Some(Value::Int(DAY_MS)));
        assert_eq!(out(&Value::Timestamp(-500_000)), Some(Value::Float(-0.5)));
        assert_eq!(out(&Value::Int(1)), None);
        for value in [Value::Float(1.5), ns(1_500_000), Value::str("1500us")] {
            let number = Time::Duration.milliseconds_of(&value);
            assert_eq!(number, Some(Value::Float(1.5)), "{value:?}");
        }
        assert_eq!(Time::Duration.milliseconds_of(&date(DAY)), None);
        assert_eq!(Time::Duration.milliseconds_of(&Value::str(DAY)), None);
        assert_eq!(
            Time::Date.milliseconds_of(&Value::str(DAY)),
            Some(Value::Int(DAY_MS))
        );
        assert_eq!(
            Time::Date.of(&Value::Float(0.5)),
            Some(Value::Timestamp(500_000))
        );
        // Past what a date holds, a number stays the one it is.
        let past = Value::Int(i64::MAX);
        assert_eq!(Time::Date.of(&past), None);
        assert_eq!(Time::Date.milliseconds_of(&past), Some(past));
        assert_eq!(Time::Duration.of(&Value::Int(-1)), None);
    }

    #[test]
    fn a_fraction_of_a_millisecond_goes_out_as_its_decimals_write_it() {
        let nearest = |ms: u64, us: u64| format!("{ms}.{us:03}").parse::<f64>().ok();
        for us in 0..100_000 {
            let duration = out(&ns(us * 1000)).unwrap();
            assert_eq!(duration.as_float(), nearest(us / 1000, us % 1000), "{us}us");
        }
        for us in (0..100_000).step_by(37) {
            let at = Value::Timestamp(DAY_MS * 1_000_000 + us as i64 * 1000);
            let ms = DAY_MS as u64 + us / 1000;
            assert_eq!(out(&at).unwrap().as_float(), nearest(ms, us % 1000), "{ms}");
        }
    }
}
