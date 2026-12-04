//! The key of a partition, `.partition_by(<field>)`, for patterns, windows,
//! aggregates and joins alike.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use crate::value::{FxIndexMap, Value};

/// Put before the text of a key that is not a string, in a snapshot, which
/// says its kind; and before a string key that starts with it.
const TYPED: char = '\u{1}';

/// The value of an event's key field, as the key of its partition.
///
/// Two events share a partition when `==` calls their keys equal. An
/// integral float is the integer it equals, as `==` compares an `int` with
/// a `float` by value: `7` and `7.0` are one key. Any other value is kept as
/// it is: `7` and `"7"` are two keys, as are `true` and `"true"`, or `null`
/// and `"null"`; the elements of an array or a map compare as `==` compares
/// them there, without widening, so `[7]` and `[7.0]` are two keys. Every
/// NaN is one key, as `==` holds between two of them.
///
/// One difference with `==`, past 2^53, where a float no longer holds every
/// integer: `==` rounds an `int` to the nearest `float` before it compares
/// them, and a key does not. An `int` key and a `float` key are one key only
/// when they are the same number.
///
/// Keys are ordered, so that windows closing together give their results in
/// one order: by kind (null, bool, number, string, timestamp, duration,
/// array, map), then by value, numbers by their value.
#[derive(Debug, Clone)]
pub struct PartitionKey(Value);

impl PartitionKey {
    /// The key `value` gives.
    pub fn of(value: &Value) -> Self {
        match value {
            Value::Float(f) => Self::from_value(Value::Float(*f)),
            other => Self(other.clone()),
        }
    }

    /// [`Self::of`], taking the value.
    pub fn from_value(value: Value) -> Self {
        match value {
            Value::Float(f) => Self(integral(f).map_or(Value::Float(f), Value::Int)),
            other => Self(other),
        }
    }

    /// Whether `value` gives this key: [`Self::of`], without building it.
    #[inline]
    pub fn is_key_of(&self, value: &Value) -> bool {
        match (value, &self.0) {
            (Value::Str(v), Value::Str(k)) => v == k,
            (Value::Int(v), Value::Int(k)) => v == k,
            (Value::Float(f), _) => *self == Self::from_value(Value::Float(*f)),
            (v, k) => v == k,
        }
    }

    /// The key's value: the event's, an integral float as the integer.
    pub const fn value(&self) -> &Value {
        &self.0
    }

    /// [`Self::value`], taken.
    pub fn into_value(self) -> Value {
        self.0
    }

    /// The text a snapshot files the partition under: one per key, and
    /// never the same for two keys. A string is its own text, any other key
    /// a mark, a letter for its kind and the value. A timestamp, a duration,
    /// an array or a map is written whole, each part with its kind, so that
    /// `[7]` and `[7.0]`, which print alike, are two texts. A string that
    /// starts with the mark is written as such a key.
    pub fn snapshot_text(&self) -> String {
        match &self.0 {
            Value::Str(s) if !s.starts_with(TYPED) => s.to_string(),
            Value::Str(s) => format!("{TYPED}s{s}"),
            Value::Int(n) => format!("{TYPED}n{n}"),
            Value::Float(f) => format!("{TYPED}n{f}"),
            Value::Bool(b) => format!("{TYPED}b{b}"),
            Value::Null => format!("{TYPED}z"),
            other => {
                let mut text = format!("{TYPED}v");
                write_whole(other, &mut text);
                text
            }
        }
    }

    /// The key [`Self::snapshot_text`] wrote. A text without the mark is a
    /// string key: a snapshot written before keys had a kind filed every
    /// key by its text.
    pub fn from_snapshot_text(text: &str) -> Self {
        let Some(rest) = text.strip_prefix(TYPED) else {
            return Self(Value::str(text));
        };
        let mut chars = rest.chars();
        let kind = chars.next();
        let body = chars.as_str();
        match kind {
            Some('s') => Self(Value::str(body)),
            Some('n') => body
                .parse::<i64>()
                .map(|n| Self(Value::Int(n)))
                .or_else(|_| {
                    body.parse::<f64>()
                        .map(|f| Self::from_value(Value::Float(f)))
                })
                .unwrap_or_else(|_| Self(Value::str(text))),
            Some('b') if body == "true" => Self(Value::Bool(true)),
            Some('b') if body == "false" => Self(Value::Bool(false)),
            Some('z') if body.is_empty() => Self(Value::Null),
            Some('v') => match read_whole(body) {
                Some((value, "")) => Self::from_value(value),
                _ => Self(Value::str(text)),
            },
            _ => Self(Value::str(text)),
        }
    }
}

/// Write `value` whole at the end of `text`, each part with a letter for
/// its kind, so that two values `==` calls different never write the same
/// text: `i7;` and `f7.0;` are two. A string, and a map's names, go with
/// their length. Every NaN writes one text, and so do the two zeros, and a
/// map whatever the order of its entries, as `==` holds between them.
/// [`read_whole`] reads it back.
fn write_whole(value: &Value, text: &mut String) {
    use std::fmt::Write as _;
    // Writing to a `String` does not fail.
    let _ = match value {
        Value::Null => text.write_str("z"),
        Value::Bool(b) => write!(text, "b{};", u8::from(*b)),
        Value::Int(n) => write!(text, "i{n};"),
        Value::Float(f) if f.is_nan() => text.write_str("fNaN;"),
        Value::Float(f) if *f == 0.0 => text.write_str("f0;"),
        // The shortest text that reads back as the same float.
        Value::Float(f) => write!(text, "f{f:?};"),
        Value::Str(s) => write!(text, "s{}:{s}", s.len()),
        Value::Timestamp(ns) => write!(text, "t{ns};"),
        Value::Duration(ns) => write!(text, "d{ns};"),
        Value::Array(items) => {
            let written = write!(text, "a{}:", items.len());
            for item in items.iter() {
                write_whole(item, text);
            }
            written
        }
        Value::Map(map) => {
            let written = write!(text, "m{}:", map.len());
            for (name, value) in sorted_entries(map) {
                let _ = write!(text, "{}:{name}", name.len());
                write_whole(value, text);
            }
            written
        }
    };
}

/// The value [`write_whole`] wrote at the start of `text`, and the text
/// after it; `None` when `text` does not start with one.
fn read_whole(text: &str) -> Option<(Value, &str)> {
    let (kind, rest) = text.split_at_checked(1)?;
    fn ended(rest: &str) -> Option<(&str, &str)> {
        rest.split_once(';')
    }
    match kind {
        "z" => Some((Value::Null, rest)),
        "b" => {
            let (bit, rest) = ended(rest)?;
            let b = match bit {
                "1" => true,
                "0" => false,
                _ => return None,
            };
            Some((Value::Bool(b), rest))
        }
        "i" => {
            let (n, rest) = ended(rest)?;
            Some((Value::Int(n.parse().ok()?), rest))
        }
        "f" => {
            let (f, rest) = ended(rest)?;
            Some((Value::Float(f.parse().ok()?), rest))
        }
        "t" => {
            let (ns, rest) = ended(rest)?;
            Some((Value::Timestamp(ns.parse().ok()?), rest))
        }
        "d" => {
            let (ns, rest) = ended(rest)?;
            Some((Value::Duration(ns.parse().ok()?), rest))
        }
        "s" => {
            let (s, rest) = read_sized(rest)?;
            Some((Value::str(s), rest))
        }
        "a" => {
            let (count, mut rest) = rest.split_once(':')?;
            let count: usize = count.parse().ok()?;
            let mut items = Vec::new();
            for _ in 0..count {
                let (item, after) = read_whole(rest)?;
                items.push(item);
                rest = after;
            }
            Some((Value::array(items), rest))
        }
        "m" => {
            let (count, mut rest) = rest.split_once(':')?;
            let count: usize = count.parse().ok()?;
            let mut map = FxIndexMap::default();
            for _ in 0..count {
                let (name, after) = read_sized(rest)?;
                let (value, after) = read_whole(after)?;
                map.insert(Arc::from(name), value);
                rest = after;
            }
            Some((Value::map(map), rest))
        }
        _ => None,
    }
}

/// A text written with its length, `<length>:<text>`, and the text after
/// it.
fn read_sized(text: &str) -> Option<(&str, &str)> {
    let (length, rest) = text.split_once(':')?;
    let length: usize = length.parse().ok()?;
    Some((rest.get(..length)?, rest.get(length..)?))
}

/// The integer a float equals, when it is integral and an `i64` holds it.
fn integral(f: f64) -> Option<i64> {
    // Every i64 lies in [-2^63, 2^63), and every float in that range with
    // no fraction converts to one exactly.
    (f.fract() == 0.0 && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f))
        .then_some(f as i64)
}

impl fmt::Display for PartitionKey {
    /// A string key is its text; any other key is its value as written.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Value::Str(s) => f.write_str(s),
            other => write!(f, "{other}"),
        }
    }
}

// Equal keys are of one kind, so a string or an int key hashes, compares
// and orders as such, without a call that goes through every kind: most
// keys are one or the other.

impl PartialEq for PartitionKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Value::Str(a), Value::Str(b)) => a == b,
            (Value::Int(a), Value::Int(b)) => a == b,
            (a, b) => a == b,
        }
    }
}

impl Eq for PartitionKey {}

impl std::hash::Hash for PartitionKey {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match &self.0 {
            Value::Str(s) => s.hash(state),
            Value::Int(n) => n.hash(state),
            other => other.hash(state),
        }
    }
}

impl Ord for PartitionKey {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (&self.0, &other.0) {
            (Value::Str(a), Value::Str(b)) => a.cmp(b),
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (a, b) => compare(a, b),
        }
    }
}

impl PartialOrd for PartitionKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// An order on values that agrees with their equality: the values
/// `PartialEq` calls equal compare equal, and no others do.
fn compare(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => compare_floats(*x, *y),
        // An int and a float of one value are two values: the int first.
        (Value::Int(i), Value::Float(f)) => compare_int_float(*i, *f).then(Ordering::Less),
        (Value::Float(f), Value::Int(i)) => {
            compare_int_float(*i, *f).reverse().then(Ordering::Greater)
        }
        (Value::Str(x), Value::Str(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (Value::Duration(x), Value::Duration(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) => x
            .iter()
            .zip(y.iter())
            .map(|(x, y)| compare(x, y))
            .find(|o| o.is_ne())
            .unwrap_or_else(|| x.len().cmp(&y.len())),
        // Equal maps hold equal values under the same names, in any order.
        (Value::Map(x), Value::Map(y)) => x.len().cmp(&y.len()).then_with(|| {
            sorted_entries(x)
                .into_iter()
                .zip(sorted_entries(y))
                .map(|((xk, xv), (yk, yv))| xk.cmp(yk).then_with(|| compare(xv, yv)))
                .find(|o| o.is_ne())
                .unwrap_or(Ordering::Equal)
        }),
        _ => rank(a).cmp(&rank(b)),
    }
}

/// A map's entries by name.
fn sorted_entries(map: &FxIndexMap<Arc<str>, Value>) -> Vec<(&Arc<str>, &Value)> {
    let mut entries: Vec<_> = map.iter().collect();
    entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
    entries
}

/// The place of a value's kind in the order.
const fn rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) => 2,
        Value::Str(_) => 3,
        Value::Timestamp(_) => 4,
        Value::Duration(_) => 5,
        Value::Array(_) => 6,
        Value::Map(_) => 7,
    }
}

/// Floats by value, as `PartialEq` compares them: every NaN is one value,
/// after all the others, and the two zeros are one.
fn compare_floats(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
    }
}

/// An int against a float by their exact values, with no rounding: a NaN
/// comes after every number.
fn compare_int_float(i: i64, f: f64) -> Ordering {
    if f.is_nan() || f >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    if f < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    let whole = f.trunc();
    // In range, so the conversion is exact.
    i.cmp(&(whole as i64)).then(if f > whole {
        Ordering::Less
    } else if f < whole {
        Ordering::Greater
    } else {
        Ordering::Equal
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(entries: &[(&str, Value)]) -> Value {
        let mut m = FxIndexMap::default();
        for (k, v) in entries {
            m.insert(Arc::from(*k), v.clone());
        }
        Value::map(m)
    }

    /// Values on the edges of `==`: the kinds it tells apart, the numbers
    /// it widens, the zeros, NaN, and arrays and maps.
    fn edges() -> Vec<Value> {
        vec![
            Value::Null,
            Value::str("null"),
            Value::Bool(true),
            Value::str("true"),
            Value::Bool(false),
            Value::Int(7),
            Value::Float(7.0),
            Value::str("7"),
            Value::Float(7.5),
            Value::Int(-7),
            Value::Float(-7.5),
            Value::Int(0),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(f64::NAN),
            Value::Float(-f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Int(9_007_199_254_740_992),
            Value::Float(9_007_199_254_740_992.0),
            Value::Int(i64::MIN),
            Value::Float(-9_223_372_036_854_775_808.0),
            Value::Float(9_223_372_036_854_775_808.0),
            Value::str(""),
            Value::str("\u{1}n7"),
            Value::Timestamp(7),
            Value::Duration(7),
            Value::array(vec![Value::Int(7)]),
            Value::array(vec![Value::Float(7.0)]),
            Value::array(vec![Value::str("7")]),
            Value::array(vec![Value::Int(7), Value::Int(8)]),
            map(&[("a", Value::Int(7)), ("b", Value::Int(8))]),
            map(&[("b", Value::Int(8)), ("a", Value::Int(7))]),
            map(&[("a", Value::Float(7.0)), ("b", Value::Int(8))]),
        ]
    }

    /// An int past 2^53 and a float: `==` rounds the int, a key does not.
    fn past_two_to_the_53(a: &Value, b: &Value) -> bool {
        let far = |v: &Value| matches!(v, Value::Int(i) if i.unsigned_abs() > 1 << 53);
        let float = |v: &Value| matches!(v, Value::Float(_));
        (far(a) && float(b)) || (far(b) && float(a))
    }

    #[test]
    fn two_keys_are_one_when_double_equals_holds_between_their_values() {
        let values = edges();
        for a in &values {
            for b in &values {
                if past_two_to_the_53(a, b) {
                    continue;
                }
                assert_eq!(
                    PartitionKey::of(a) == PartitionKey::of(b),
                    a.vpl_eq(b),
                    "{a:?} and {b:?}"
                );
            }
        }
    }

    #[test]
    fn past_two_to_the_53_an_int_and_a_float_are_one_key_only_as_one_number() {
        let int = Value::Int(9_007_199_254_740_993);
        let float = Value::Float(9_007_199_254_740_992.0);
        assert!(int.vpl_eq(&float), "`==` rounds the int");
        assert_ne!(PartitionKey::of(&int), PartitionKey::of(&float));
        assert_eq!(
            PartitionKey::of(&Value::Int(1 << 60)),
            PartitionKey::of(&Value::Float((1_i64 << 60) as f64))
        );
    }

    #[test]
    fn the_order_is_total_and_agrees_with_equality() {
        let keys: Vec<PartitionKey> = edges().iter().map(PartitionKey::of).collect();
        for a in &keys {
            for b in &keys {
                assert_eq!(a.cmp(b) == Ordering::Equal, a == b, "{a:?} and {b:?}");
                assert_eq!(a.cmp(b), b.cmp(a).reverse(), "{a:?} and {b:?}");
                for c in &keys {
                    if a <= b && b <= c {
                        assert!(a <= c, "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
        // Numbers by value, whatever their kind.
        let numbers: Vec<PartitionKey> = [
            Value::Float(-7.5),
            Value::Int(-7),
            Value::Int(9),
            Value::Float(9.5),
            Value::Int(10),
        ]
        .iter()
        .map(PartitionKey::of)
        .collect();
        assert!(numbers.windows(2).all(|w| w[0] < w[1]), "{numbers:?}");
    }

    #[test]
    fn a_key_comes_back_from_its_snapshot_text() {
        for value in [
            Value::str("device-42"),
            Value::str("\u{1}n7"),
            Value::str(""),
            Value::Int(-7),
            Value::Float(7.0),
            Value::Float(7.5),
            Value::Bool(true),
            Value::Bool(false),
            Value::Null,
        ] {
            let key = PartitionKey::of(&value);
            assert_eq!(
                PartitionKey::from_snapshot_text(&key.snapshot_text()),
                key,
                "{value:?}"
            );
        }
        // Text written before keys had a kind is a string.
        assert_eq!(
            PartitionKey::from_snapshot_text("7"),
            PartitionKey::of(&Value::str("7"))
        );
        assert_eq!(PartitionKey::of(&Value::str("u")).snapshot_text(), "u");
    }

    /// R3: `[7]` and `[7.0]` are two keys that print alike, and so are two
    /// timestamps in one second. Each key keeps a text of its own, and
    /// comes back from it as it was.
    #[test]
    fn two_keys_that_print_alike_keep_two_snapshot_texts() {
        let mut values = edges();
        values.extend([
            map(&[("a", Value::array(vec![Value::Int(1)]))]),
            map(&[("a", Value::array(vec![Value::Float(1.0)]))]),
            map(&[("a:1", Value::Int(1))]),
            map(&[("a", Value::str("1"))]),
            map(&[]),
            Value::Timestamp(1_700_000_000_000_000_000),
            Value::Timestamp(1_700_000_000_000_000_001),
            Value::Duration(1_000),
            Value::Duration(1_001),
            Value::array(vec![]),
            Value::array(vec![Value::array(vec![])]),
            Value::array(vec![Value::str("a,b")]),
            Value::array(vec![Value::str("a"), Value::str("b")]),
            Value::array(vec![Value::str("s1:a")]),
            Value::array(vec![Value::Null]),
            Value::array(vec![Value::Bool(true)]),
            Value::array(vec![Value::Float(f64::NAN)]),
            Value::array(vec![Value::Float(-f64::NAN)]),
            Value::array(vec![Value::Float(0.0)]),
            Value::array(vec![Value::Float(-0.0)]),
            Value::array(vec![Value::Float(0.1)]),
            Value::array(vec![Value::Float(1e300)]),
            Value::array(vec![Value::Float(f64::NEG_INFINITY)]),
            Value::array(vec![Value::Timestamp(7), Value::Duration(7)]),
            Value::array(vec![Value::str("\u{e9}:\u{1}")]),
        ]);
        let keys: Vec<PartitionKey> = values.iter().map(PartitionKey::of).collect();
        for a in &keys {
            let text = a.snapshot_text();
            assert_eq!(
                &PartitionKey::from_snapshot_text(&text),
                a,
                "{a:?} written {text:?}"
            );
            for b in &keys {
                assert_eq!(text == b.snapshot_text(), a == b, "{a:?} and {b:?}");
            }
        }
    }

    #[test]
    fn a_key_shows_as_its_value() {
        assert_eq!(PartitionKey::of(&Value::str("A1")).to_string(), "A1");
        assert_eq!(PartitionKey::of(&Value::Float(7.0)).to_string(), "7");
        assert_eq!(PartitionKey::of(&Value::Bool(true)).to_string(), "true");
        assert_eq!(PartitionKey::of(&Value::Float(7.0)).value(), &Value::Int(7));
    }
}
