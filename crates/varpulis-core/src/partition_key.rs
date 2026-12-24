//! The key of a partition, `.partition_by(<field>)`, for patterns, windows,
//! aggregates and joins alike.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use crate::arith::integral;
use crate::event::{every_event_has, Event};
use crate::value::{FxIndexMap, Value, LONG_TEXT};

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
/// array, map), then by value, numbers by their value. An array or a map of
/// more than 256 elements comes after the shorter ones of its kind, and among
/// its like in an order that is the same from one run to the next.
#[derive(Debug)]
pub struct PartitionKey(Held);

/// The value of a key. Most are strings or integers, cloned and compared at
/// each event: a [`PartitionKey`] looks for these two first, one test for
/// each, and leaves the others to functions out of line.
#[derive(Debug, Clone, PartialEq)]
enum Held {
    /// Hashed and compared as it is, each time.
    Plain(Value),
    /// A list or a map of more than [`PLAIN`] elements, with its hash. A key
    /// is filed, found, put in order and taken out many times: this one is
    /// walked through to be made, and to be found equal to another.
    Hashed(Box<Hashed>),
}

#[derive(Debug, Clone, PartialEq)]
struct Hashed {
    hash: u64,
    value: Value,
}

impl Held {
    const fn value(&self) -> &Value {
        match self {
            Self::Plain(value) => value,
            Self::Hashed(hashed) => &hashed.value,
        }
    }

    /// The order of two keys ([`PartitionKey`]).
    #[inline(never)]
    fn compare(&self, other: &Self) -> Ordering {
        if let (Self::Plain(a), Self::Plain(b)) = (self, other) {
            return compare(a, b);
        }
        let kinds = rank(self.value()).cmp(&rank(other.value()));
        kinds.then_with(|| match (self, other) {
            (Self::Hashed(a), Self::Hashed(b)) => {
                let hashes = a.hash.cmp(&b.hash);
                hashes.then_with(|| compare(&a.value, &b.value))
            }
            (Self::Plain(_), _) => Ordering::Less,
            (Self::Hashed(_), _) => Ordering::Greater,
        })
    }
}

impl Clone for PartitionKey {
    #[inline]
    fn clone(&self) -> Self {
        match &self.0 {
            Held::Plain(Value::Str(s)) => Self(Held::Plain(Value::Str(s.clone()))),
            Held::Plain(Value::Int(n)) => Self(Held::Plain(Value::Int(*n))),
            _ => self.clone_other(),
        }
    }
}

/// The most elements that a list or a map holds, those of its own lists and
/// maps among them and a text counting one more for each 256 bytes, to be
/// hashed and compared each time.
const PLAIN: usize = 256;

impl PartitionKey {
    /// The key `value` gives.
    pub fn of(value: &Value) -> Self {
        match value {
            Value::Float(f) => Self::from_value(Value::Float(*f)),
            Value::Array(_) | Value::Map(_) => Self::of_many(value.clone()),
            other => Self(Held::Plain(other.clone())),
        }
    }

    #[inline(never)]
    fn clone_other(&self) -> Self {
        Self(self.0.clone())
    }

    /// The key a list or a map gives.
    #[inline(never)]
    fn of_many(value: Value) -> Self {
        if takes_at_most(1 + PLAIN, &value).is_some() {
            return Self(Held::Plain(value));
        }
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        let hash = hasher.finish();
        Self(Held::Hashed(Box::new(Hashed { hash, value })))
    }

    /// The key `event` has for `.partition_by(<field>)`: what an expression
    /// reads under that name ([`Event::read`]), its time for `timestamp` and
    /// its type for `event_type` included. `None` when it has none.
    #[doc(hidden)]
    #[inline]
    pub fn read(event: &Event, field: &str) -> Option<Self> {
        if every_event_has(field) {
            let value = event.read(field)?;
            return Some(Self::from_value(value.into_owned()));
        }
        event.get(field).map(Self::of)
    }

    /// [`Self::read`], the walk through the key paid for: `pays` takes what
    /// it costs, or says that it cannot, and the event then has no key. It is
    /// asked of a list, a map and a long text alone ([`Value::is_walked`]).
    #[doc(hidden)]
    #[inline]
    pub fn read_paid(event: &Event, field: &str, pays: impl Fn(&Value) -> bool) -> Option<Self> {
        if every_event_has(field) {
            return Self::read(event, field);
        }
        let value = event.get(field)?;
        match value {
            Value::Str(text) => (text.len() <= LONG_TEXT || pays(value))
                .then(|| Self(Held::Plain(Value::Str(text.clone())))),
            Value::Int(n) => Some(Self(Held::Plain(Value::Int(*n)))),
            Value::Array(_) | Value::Map(_) => pays(value).then(|| Self::of_many(value.clone())),
            _ => Some(Self::of(value)),
        }
    }

    /// [`Self::of`], taking the value.
    pub fn from_value(value: Value) -> Self {
        match value {
            Value::Float(f) => Self(Held::Plain(integral(f).map_or(Value::Float(f), Value::Int))),
            Value::Array(_) | Value::Map(_) => Self::of_many(value),
            other => Self(Held::Plain(other)),
        }
    }

    /// Whether `event` has this key for `.partition_by(<field>)`:
    /// [`Self::read`], without building it.
    #[doc(hidden)]
    #[inline]
    pub fn is_read_on(&self, event: &Event, field: &str) -> bool {
        if every_event_has(field) {
            let value = event.read(field);
            return value.is_some_and(|value| self.is_key_of(&value));
        }
        event.get(field).is_some_and(|value| self.is_key_of(value))
    }

    /// Whether `value` gives this key: [`Self::of`], without building it.
    #[inline]
    pub fn is_key_of(&self, value: &Value) -> bool {
        match (value, &self.0) {
            (Value::Str(v), Held::Plain(Value::Str(k))) => v == k,
            (Value::Int(v), Held::Plain(Value::Int(k))) => v == k,
            (Value::Float(f), _) => *self == Self::from_value(Value::Float(*f)),
            (v, _) => v == self.value(),
        }
    }

    /// The key's value: the event's, an integral float as the integer.
    pub const fn value(&self) -> &Value {
        self.0.value()
    }

    /// [`Self::value`], taken.
    pub fn into_value(self) -> Value {
        match self.0 {
            Held::Plain(value) => value,
            Held::Hashed(hashed) => hashed.value,
        }
    }

    /// The text a snapshot files the partition under: one per key, and
    /// never the same for two keys. A string is its own text, any other key
    /// a mark, a letter for its kind and the value. A timestamp, a duration,
    /// an array or a map is written whole, each part with its kind, so that
    /// `[7]` and `[7.0]`, which print alike, are two texts. A string that
    /// starts with the mark is written as such a key.
    pub fn snapshot_text(&self) -> String {
        match self.value() {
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
    ///
    /// A key whose lists and maps nest deeper than `max_depth` levels (a
    /// list of numbers is one level) is refused. The text is read one level
    /// at a time, and no further than `max_depth + 1` levels.
    pub fn from_snapshot_text(text: &str, max_depth: usize) -> Result<Self, KeyTooDeep> {
        let Some(rest) = text.strip_prefix(TYPED) else {
            return Ok(Self::from_value(Value::str(text)));
        };
        let mut chars = rest.chars();
        let kind = chars.next();
        let body = chars.as_str();
        Ok(match kind {
            Some('s') => Self::from_value(Value::str(body)),
            Some('n') => body
                .parse::<i64>()
                .map(|n| Self::from_value(Value::Int(n)))
                .or_else(|_| {
                    body.parse::<f64>()
                        .map(|f| Self::from_value(Value::Float(f)))
                })
                .unwrap_or_else(|_| Self::from_value(Value::str(text))),
            Some('b') if body == "true" => Self::from_value(Value::Bool(true)),
            Some('b') if body == "false" => Self::from_value(Value::Bool(false)),
            Some('z') if body.is_empty() => Self::from_value(Value::Null),
            Some('v') => match read_whole(body, max_depth) {
                Ok((value, "")) => Self::from_value(value),
                Err(Unread::TooDeep) => return Err(KeyTooDeep { max_depth }),
                Ok(_) | Err(Unread::NotAValue) => Self::from_value(Value::str(text)),
            },
            _ => Self::from_value(Value::str(text)),
        })
    }
}

/// A snapshot's text names a key whose lists and maps nest deeper than the
/// reader takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyTooDeep {
    /// The most levels the reader takes.
    pub max_depth: usize,
}

impl fmt::Display for KeyTooDeep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "a partition key nested deeper than {} levels",
            self.max_depth
        )
    }
}

impl std::error::Error for KeyTooDeep {}

/// Why [`read_whole`] read no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unread {
    /// The text does not start with a value written whole.
    NotAValue,
    /// It does, nested deeper than the levels left.
    TooDeep,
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
/// after it. `room` is the levels of lists and maps the value may nest: a
/// list or a map with no room left is not read.
fn read_whole(text: &str, room: usize) -> Result<(Value, &str), Unread> {
    fn ended(rest: &str) -> Result<(&str, &str), Unread> {
        rest.split_once(';').ok_or(Unread::NotAValue)
    }
    fn parsed<T: std::str::FromStr>(text: &str) -> Result<T, Unread> {
        text.parse().map_err(|_| Unread::NotAValue)
    }
    let (kind, rest) = text.split_at_checked(1).ok_or(Unread::NotAValue)?;
    match kind {
        "z" => Ok((Value::Null, rest)),
        "b" => {
            let (bit, rest) = ended(rest)?;
            let b = match bit {
                "1" => true,
                "0" => false,
                _ => return Err(Unread::NotAValue),
            };
            Ok((Value::Bool(b), rest))
        }
        "i" => {
            let (n, rest) = ended(rest)?;
            Ok((Value::Int(parsed(n)?), rest))
        }
        "f" => {
            let (f, rest) = ended(rest)?;
            Ok((Value::Float(parsed(f)?), rest))
        }
        "t" => {
            let (ns, rest) = ended(rest)?;
            Ok((Value::Timestamp(parsed(ns)?), rest))
        }
        "d" => {
            let (ns, rest) = ended(rest)?;
            Ok((Value::Duration(parsed(ns)?), rest))
        }
        "s" => {
            let (s, rest) = read_sized(rest).ok_or(Unread::NotAValue)?;
            Ok((Value::str(s), rest))
        }
        "a" => {
            let room = room.checked_sub(1).ok_or(Unread::TooDeep)?;
            let (count, mut rest) = rest.split_once(':').ok_or(Unread::NotAValue)?;
            let count: usize = parsed(count)?;
            let mut items = Vec::new();
            for _ in 0..count {
                let (item, after) = read_whole(rest, room)?;
                items.push(item);
                rest = after;
            }
            Ok((Value::array(items), rest))
        }
        "m" => {
            let room = room.checked_sub(1).ok_or(Unread::TooDeep)?;
            let (count, mut rest) = rest.split_once(':').ok_or(Unread::NotAValue)?;
            let count: usize = parsed(count)?;
            let mut map = FxIndexMap::default();
            for _ in 0..count {
                let (name, after) = read_sized(rest).ok_or(Unread::NotAValue)?;
                let (value, after) = read_whole(after, room)?;
                map.insert(Arc::from(name), value);
                rest = after;
            }
            Ok((Value::map(map), rest))
        }
        _ => Err(Unread::NotAValue),
    }
}

/// A text written with its length, `<length>:<text>`, and the text after
/// it.
fn read_sized(text: &str) -> Option<(&str, &str)> {
    let (length, rest) = text.split_once(':')?;
    let length: usize = length.parse().ok()?;
    Some((rest.get(..length)?, rest.get(length..)?))
}

impl fmt::Display for PartitionKey {
    /// A string key is its text; any other key is its value as written.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.value() {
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
        match &self.0 {
            Held::Plain(Value::Str(a)) => {
                if let Held::Plain(Value::Str(b)) = &other.0 {
                    return a == b;
                }
            }
            Held::Plain(Value::Int(a)) => {
                if let Held::Plain(Value::Int(b)) = &other.0 {
                    return a == b;
                }
            }
            _ => {}
        }
        self.0 == other.0
    }
}

impl Eq for PartitionKey {}

impl Hash for PartitionKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        match &self.0 {
            Held::Plain(Value::Str(s)) => s.hash(state),
            Held::Plain(Value::Int(n)) => n.hash(state),
            Held::Plain(other) => other.hash(state),
            Held::Hashed(hashed) => hashed.hash.hash(state),
        }
    }
}

impl Ord for PartitionKey {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match &self.0 {
            Held::Plain(Value::Str(a)) => {
                if let Held::Plain(Value::Str(b)) = &other.0 {
                    return a.cmp(b);
                }
            }
            Held::Plain(Value::Int(a)) => {
                if let Held::Plain(Value::Int(b)) = &other.0 {
                    return a.cmp(b);
                }
            }
            _ => {}
        }
        self.0.compare(&other.0)
    }
}

impl PartialOrd for PartitionKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// What `most` leaves once `value` is walked through, an element at a time, a
/// text and a name one more for each 256 bytes: `None` when that is not enough,
/// the walk not finished.
fn takes_at_most(most: usize, value: &Value) -> Option<usize> {
    let left = most.checked_sub(1)?;
    match value {
        Value::Str(text) => left.checked_sub(text.len() / LONG_TEXT),
        Value::Array(items) => items.iter().try_fold(left, takes_at_most),
        Value::Map(map) => map.iter().try_fold(left, |left, (name, item)| {
            takes_at_most(left.checked_sub(name.len() / LONG_TEXT)?, item)
        }),
        _ => Some(left),
    }
}

/// An order on values that agrees with their equality: the values
/// `PartialEq` calls equal compare equal, and no others do. A list or a map
/// that both hold is equal at once.
fn compare(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Array(x), Value::Array(y)) if Arc::ptr_eq(x, y) => Ordering::Equal,
        (Value::Map(x), Value::Map(y)) if Arc::ptr_eq(x, y) => Ordering::Equal,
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

    /// The levels a snapshot's reader takes in a key.
    const DEPTH: usize = 64;

    fn map(entries: &[(&str, Value)]) -> Value {
        let mut m = FxIndexMap::default();
        for (k, v) in entries {
            m.insert(Arc::from(*k), v.clone());
        }
        Value::map(m)
    }

    /// Values on the edges of `==`: the kinds it tells apart, the numbers
    /// it widens, the zeros, NaN, the texts it walks through and those it
    /// does not, and arrays and maps.
    fn edges() -> Vec<Value> {
        let short = "x".repeat(LONG_TEXT);
        vec![
            Value::from(format!("{short}y")),
            Value::from(format!("{short}x")),
            Value::from(short),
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
            // The longest that keep no hash, and some past them, alike but for
            // their end, for a name, or for the order of their names.
            long_list(PLAIN, 0),
            long_list(PLAIN, 1),
            long_list(PLAIN + 1, 0),
            long_list(PLAIN + 1, 1),
            Value::array(vec![Value::from("x".repeat(PLAIN * LONG_TEXT))]),
            long_map(0..=PLAIN as i64),
            long_map((0..=PLAIN as i64).rev()),
            long_map(1..=1 + PLAIN as i64),
        ]
    }

    /// A list of `len` numbers, which ends with `last`.
    fn long_list(len: usize, last: i64) -> Value {
        let mut items = vec![Value::Int(7); len];
        items[len - 1] = Value::Int(last);
        Value::array(items)
    }

    /// A map with a number under each of these names.
    fn long_map(names: impl Iterator<Item = i64>) -> Value {
        Value::map(
            names
                .map(|n| (n.to_string().into(), Value::Int(n)))
                .collect(),
        )
    }

    /// A key takes the room of its value, and one of more than [`PLAIN`]
    /// elements keeps its hash. It comes after the shorter ones of its kind.
    #[test]
    fn a_long_list_is_hashed_once() {
        assert_eq!(size_of::<PartitionKey>(), size_of::<Value>());
        let ordered = [
            (Value::from(vec![7]), false),
            (long_list(PLAIN, 0), false),
            (Value::from(vec![7, 8]), false),
            (Value::from(vec![9]), false),
            (long_list(PLAIN + 1, 0), true),
            (map(&[("a", Value::Int(7))]), false),
            (long_map(0..PLAIN as i64), false),
            (long_map(0..=PLAIN as i64), true),
        ];
        for (value, long) in &ordered {
            let key = PartitionKey::of(value);
            assert_eq!(matches!(key.0, Held::Hashed(_)), *long, "{value:?}");
            assert_eq!(key, PartitionKey::from_value(value.clone()));
            assert_eq!(key.value(), value);
        }
        // Counted through the lists and the maps in it, and by its texts.
        let nested = |len| Value::array(vec![Value::from("x"), long_list(len, 0)]);
        let text = |len| Value::array(vec![Value::from("x".repeat(len * LONG_TEXT))]);
        for (value, long) in [
            (nested(PLAIN - 2), false),
            (nested(PLAIN - 1), true),
            (text(PLAIN - 1), false),
            (text(PLAIN), true),
            (Value::from("x".repeat(2 * PLAIN * LONG_TEXT)), false),
        ] {
            assert_eq!(matches!(PartitionKey::of(&value).0, Held::Hashed(_)), long);
        }
        let keys: Vec<_> = ordered.iter().map(|(v, _)| PartitionKey::of(v)).collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]));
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

    /// A comparison that takes no walk says what `==` says, and leaves any
    /// other to who pays for it. A key whose walk is paid for is the key, and
    /// one whose walk is not is none.
    #[test]
    fn a_walk_is_asked_for_where_there_is_one() {
        let values = edges();
        for a in &values {
            for b in &values {
                match a.vpl_eq_at_once(b) {
                    Some(equal) => assert_eq!(equal, a.vpl_eq(b), "{a:?} and {b:?}"),
                    None => assert!(a.is_walked() && b.is_walked(), "{a:?} and {b:?}"),
                }
            }
            let event = Event::new("E").with_field("k", a.clone());
            let read = |pays| PartitionKey::read_paid(&event, "k", |_| pays);
            assert_eq!(read(true), PartitionKey::read(&event, "k"), "{a:?}");
            assert_eq!(read(false).is_none(), a.is_walked(), "{a:?}");
            assert_eq!(PartitionKey::read_paid(&event, "other", |_| true), None);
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
                PartitionKey::from_snapshot_text(&key.snapshot_text(), DEPTH),
                Ok(key),
                "{value:?}"
            );
        }
        // Text written before keys had a kind is a string.
        assert_eq!(
            PartitionKey::from_snapshot_text("7", DEPTH),
            Ok(PartitionKey::of(&Value::str("7")))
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
                PartitionKey::from_snapshot_text(&text, DEPTH).as_ref(),
                Ok(a),
                "{a:?} written {text:?}"
            );
            for b in &keys {
                assert_eq!(text == b.snapshot_text(), a == b, "{a:?} and {b:?}");
            }
        }
    }

    /// A key `levels` lists deep, or maps of one entry, around a number.
    fn nested(levels: usize, maps: bool) -> PartitionKey {
        let mut value = Value::Int(7);
        for _ in 0..levels {
            value = if maps {
                map(&[("k", value)])
            } else {
                Value::array(vec![value])
            };
        }
        PartitionKey::of(&value)
    }

    #[test]
    fn a_key_nested_as_deep_as_the_reader_takes_comes_back_from_its_text() {
        for maps in [false, true] {
            let key = nested(DEPTH, maps);
            assert_eq!(
                PartitionKey::from_snapshot_text(&key.snapshot_text(), DEPTH),
                Ok(key)
            );
        }
        let key = nested(3, true);
        assert_eq!(
            PartitionKey::from_snapshot_text(&key.snapshot_text(), 3),
            Ok(key)
        );
    }

    #[test]
    fn a_key_nested_deeper_than_the_reader_takes_is_refused() {
        let refused = Err(KeyTooDeep { max_depth: DEPTH });
        for maps in [false, true] {
            for levels in [DEPTH + 1, DEPTH + 2] {
                let text = nested(levels, maps).snapshot_text();
                assert_eq!(PartitionKey::from_snapshot_text(&text, DEPTH), refused);
            }
        }
        let text = nested(3, false).snapshot_text();
        assert_eq!(
            PartitionKey::from_snapshot_text(&text, 2),
            Err(KeyTooDeep { max_depth: 2 })
        );
        assert_eq!(
            KeyTooDeep { max_depth: DEPTH }.to_string(),
            "a partition key nested deeper than 64 levels"
        );
    }

    /// The reader stops at the first list past its room: what follows it,
    /// here a text that is no value, is not read.
    #[test]
    fn the_reader_reads_no_list_past_its_room() {
        let text = format!("{TYPED}v{}not a value", "a1:".repeat(DEPTH + 1));
        assert_eq!(
            PartitionKey::from_snapshot_text(&text, DEPTH),
            Err(KeyTooDeep { max_depth: DEPTH })
        );
        // With room for every list, the text is read to its end, and is
        // no key: a string, as a text that is no value is.
        assert_eq!(
            PartitionKey::from_snapshot_text(&text, DEPTH + 1),
            Ok(PartitionKey::of(&Value::str(&text)))
        );
    }

    #[test]
    fn a_key_shows_as_its_value() {
        assert_eq!(PartitionKey::of(&Value::str("A1")).to_string(), "A1");
        assert_eq!(PartitionKey::of(&Value::Float(7.0)).to_string(), "7");
        assert_eq!(PartitionKey::of(&Value::Bool(true)).to_string(), "true");
        assert_eq!(PartitionKey::of(&Value::Float(7.0)).value(), &Value::Int(7));
    }
}
