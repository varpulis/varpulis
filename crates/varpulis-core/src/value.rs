//! Runtime values for VPL

use std::cell::Cell;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use rustc_hash::FxBuildHasher;
use serde::{Deserialize, Serialize};

use crate::validate::args::DurationText;

/// Type alias for IndexMap with FxBuildHasher for faster key lookups.
pub type FxIndexMap<K, V> = IndexMap<K, V, FxBuildHasher>;

/// Runtime value
///
/// A text, a list and a map are shared: a clone of one is a count, whatever
/// its size, and what one holder changes ([`Arc::make_mut`]) no other sees.
/// [`Value::str`], [`Value::array`] and [`Value::map`] make one; an
/// `Arc<str>` at hand, a name or the type of an event, is a text by
/// [`Value::from`], without a copy.
///
/// A value takes 24 bytes, beside what it shares.
///
/// Note: PartialEq is implemented manually to ensure consistency with Hash
/// for Float values (NaN equals NaN, -0.0 equals 0.0).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
#[derive(Default)]
pub enum Value {
    /// Null value (default).
    #[default]
    Null,
    /// Boolean value.
    Bool(bool),
    /// 64-bit signed integer.
    Int(i64),
    /// 64-bit floating-point number.
    Float(f64),
    /// A text.
    Str(Arc<str>),
    /// Timestamp as nanoseconds since epoch.
    Timestamp(i64),
    /// Duration in nanoseconds.
    Duration(u64),
    /// A list of values.
    Array(Arc<Vec<Self>>),
    /// A map, its entries in the order they came in. FxBuildHasher: its keys
    /// are mostly short.
    Map(Arc<FxIndexMap<Arc<str>, Self>>),
}

/// `pieces`, one after another, as one text.
#[doc(hidden)]
pub fn joined(pieces: &[&str]) -> Arc<str> {
    buffered(|buffer| {
        for piece in pieces {
            buffer.push_str(piece);
        }
        buffer.as_str().into()
    })
}

/// What `make` makes of the text it writes in a buffer of the thread, empty
/// at first: a text made of pieces then takes the one allocation that holds
/// it. The thread keeps the buffer for the next text, but for one of more
/// than 64 KiB.
fn buffered<R>(make: impl FnOnce(&mut String) -> R) -> R {
    const KEPT: usize = 64 << 10;
    thread_local! {
        static BUFFER: Cell<String> = const { Cell::new(String::new()) };
    }
    let mut buffer = BUFFER.take();
    let made = make(&mut buffer);
    if buffer.capacity() <= KEPT {
        buffer.clear();
        BUFFER.set(buffer);
    }
    made
}

/// The bytes of the longest text that is compared, or hashed, at once: a
/// longer one is walked through ([`Value::is_walked`]).
#[doc(hidden)]
pub const LONG_TEXT: usize = 256;

/// Helper function to compare f64 values consistently with Hash impl.
/// Treats NaN == NaN and -0.0 == 0.0.
#[inline]
fn float_eq(a: f64, b: f64) -> bool {
    if a.is_nan() && b.is_nan() {
        true
    } else if a == 0.0 && b == 0.0 {
        // Both are zero (handles -0.0 == 0.0)
        true
    } else {
        a == b
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => float_eq(*a, *b),
            (Self::Str(a), Self::Str(b)) => a == b,
            (Self::Timestamp(a), Self::Timestamp(b)) => a == b,
            (Self::Duration(a), Self::Duration(b)) => a == b,
            (Self::Array(a), Self::Array(b)) => a == b,
            (Self::Map(a), Self::Map(b)) => a == b,
            _ => false,
        }
    }
}

impl Value {
    /// Equality as VPL's `==` and `!=` operators define it: identical to
    /// [`PartialEq`] except that an `int` and a `float` compare by numeric
    /// value.
    ///
    /// [`PartialEq`] deliberately keeps `Int(445) != Float(445.0)`, because
    /// `Value` is also `Hash` and is used as a map key (`distinct`,
    /// `count_distinct`, partition and group keys) where `Eq`/`Hash` must agree
    /// on type. VPL's `==` has no such obligation, and every *other* VPL
    /// comparison — `<`, `<=`, `>`, `>=` — already widens `int` to `float`.
    /// Leaving `==` alone made `DestinationPort == 445` miss a float-typed
    /// port, and made `.having(total == 100)` unsatisfiable because every
    /// numeric aggregate returns a `Float`.
    ///
    /// The SASE+ predicate evaluator and the expression evaluator both route
    /// `==` through here, so a predicate means the same thing inside a `->`
    /// sequence step as it does in `.where()`.
    #[inline]
    #[must_use]
    pub fn vpl_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int(a), Self::Float(b)) | (Self::Float(b), Self::Int(a)) => {
                float_eq(*a as f64, *b)
            }
            _ => self == other,
        }
    }

    /// Whether comparing or hashing the value walks through it: it is a list,
    /// a map, or a text of more than [`LONG_TEXT`] bytes. The engine pays for
    /// such a walk, off what an evaluation or an input event may spend.
    #[doc(hidden)]
    #[inline]
    #[must_use]
    pub fn is_walked(&self) -> bool {
        match self {
            Self::Str(text) => text.len() > LONG_TEXT,
            Self::Array(_) | Self::Map(_) => true,
            _ => false,
        }
    }

    /// [`Self::vpl_eq`] where no walk decides it ([`Self::is_walked`]).
    /// `None` for two lists, two maps, and two long texts of one length:
    /// what compares them pays first.
    #[doc(hidden)]
    #[inline]
    #[must_use]
    pub fn vpl_eq_at_once(&self, other: &Self) -> Option<bool> {
        Some(match (self, other) {
            (Self::Str(a), Self::Str(b)) => {
                if a.len() > LONG_TEXT && a.len() == b.len() {
                    return None;
                }
                a == b
            }
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Int(a), Self::Float(b)) | (Self::Float(b), Self::Int(a)) => {
                float_eq(*a as f64, *b)
            }
            (Self::Float(a), Self::Float(b)) => float_eq(*a, *b),
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Null, Self::Null) => true,
            (Self::Timestamp(a), Self::Timestamp(b)) => a == b,
            (Self::Duration(a), Self::Duration(b)) => a == b,
            (Self::Array(_), Self::Array(_)) | (Self::Map(_), Self::Map(_)) => return None,
            _ => false,
        })
    }

    /// Creates a new Array value from a Vec.
    #[inline]
    pub fn array(v: Vec<Self>) -> Self {
        Self::Array(Arc::new(v))
    }

    /// Creates a new Map value from an IndexMap with `Arc<str>` keys.
    #[inline]
    pub fn map(m: FxIndexMap<Arc<str>, Self>) -> Self {
        Self::Map(Arc::new(m))
    }

    /// Creates a new Map value from an IndexMap with String keys (converts to `Arc<str>`).
    #[inline]
    pub fn map_from_strings(m: FxIndexMap<String, Self>) -> Self {
        Self::map(m.into_iter().map(|(k, v)| (Arc::from(k), v)).collect())
    }

    /// Returns the type name as a static string (e.g., `"int"`, `"str"`).
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "bool",
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::Str(_) => "str",
            Self::Timestamp(_) => "timestamp",
            Self::Duration(_) => "duration",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
        }
    }

    /// Returns whether this value is truthy (non-null, non-zero, non-empty).
    pub fn is_truthy(&self) -> bool {
        match self {
            Self::Null => false,
            Self::Bool(b) => *b,
            Self::Int(n) => *n != 0,
            Self::Float(n) => *n != 0.0,
            Self::Str(s) => !s.is_empty(),
            Self::Array(a) => !a.is_empty(),
            Self::Map(m) => !m.is_empty(),
            Self::Timestamp(_) | Self::Duration(_) => true,
        }
    }

    /// Creates a Str value from any type that can be converted to a string
    /// slice, which is copied.
    #[inline]
    pub fn str(s: impl AsRef<str>) -> Self {
        Self::Str(s.as_ref().into())
    }

    /// The text that `write` writes, piece by piece, in a buffer of the
    /// thread; `None` when it gives `None`.
    #[doc(hidden)]
    pub fn written(write: impl FnOnce(&mut String) -> Option<()>) -> Option<Self> {
        buffered(|buffer| write(buffer).map(|()| Self::str(buffer)))
    }

    /// Extracts an integer value. A float gives the integer it truncates
    /// to, toward zero, when it is finite and within the integers (2.9
    /// gives 2), and `None` otherwise: a NaN, an infinity, 9.3e18
    /// ([`crate::arith::whole`]).
    pub const fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            Self::Float(f) => crate::arith::whole(*f),
            _ => None,
        }
    }

    /// The integer this number equals: 2 for 2 and for 2.0, as `2 == 2.0`.
    /// None for a float with a fraction or past the integers, which
    /// [`Self::as_int`] truncates or refuses, and for any other value.
    ///
    /// Whatever the engine takes as an integer is read with it: an index, the
    /// bounds of `range()`, the operands of `&`.
    pub fn as_exact_int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            Self::Float(f) => crate::arith::integral(*f),
            _ => None,
        }
    }

    /// Extracts a float value, coercing integers by widening.
    pub const fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(n) => Some(*n),
            Self::Int(n) => Some(*n as f64),
            _ => None,
        }
    }

    /// Extracts a string slice if this value is a `Str`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            _ => None,
        }
    }

    /// Extracts a boolean if this value is a `Bool`.
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Looks up a key in a Map value, returns `None` for non-Map values.
    pub fn get(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Map(m) => m.get(key),
            _ => None,
        }
    }

    /// Accesses an element by index in an Array value, returns `None` for non-Array values.
    pub fn get_index(&self, idx: usize) -> Option<&Self> {
        match self {
            Self::Array(a) => a.get(idx),
            _ => None,
        }
    }

    /// The value as the name of a topic or the key of a lookup: a string as
    /// it is, and an integer, a float and a boolean as VPL's `to_string`
    /// writes them. Null, a list, a map, a timestamp and a duration give
    /// none.
    pub fn key_text(&self) -> Option<std::borrow::Cow<'_, str>> {
        use std::borrow::Cow;
        match self {
            Self::Str(s) => Some(Cow::Borrowed(s)),
            Self::Int(n) => Some(Cow::Owned(n.to_string())),
            Self::Float(f) => Some(Cow::Owned(f.to_string())),
            Self::Bool(b) => Some(Cow::Borrowed(if *b { "true" } else { "false" })),
            Self::Null | Self::Timestamp(_) | Self::Duration(_) | Self::Array(_) | Self::Map(_) => {
                None
            }
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(n) => write!(f, "{n}"),
            Self::Float(n) => write!(f, "{n}"),
            Self::Str(s) => write!(f, "\"{s}\""),
            Self::Timestamp(ts) => {
                let dt = DateTime::<Utc>::from_timestamp_nanos(*ts);
                write!(f, "@{}", dt.format("%Y-%m-%dT%H:%M:%SZ"))
            }
            Self::Duration(ns) => DurationText(*ns).fmt(f),
            Self::Array(a) => {
                write!(f, "[")?;
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{v}")?;
                }
                write!(f, "]")
            }
            Self::Map(m) => {
                write!(f, "{{")?;
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{k}: {v}")?;
                }
                write!(f, "}}")
            }
        }
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        Self::Float(n)
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::Str(s.into())
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Str(s.into())
    }
}

impl From<Box<str>> for Value {
    fn from(s: Box<str>) -> Self {
        Self::Str(s.into())
    }
}

/// The text itself, shared.
impl From<Arc<str>> for Value {
    fn from(s: Arc<str>) -> Self {
        Self::Str(s)
    }
}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Hash discriminant first to distinguish variants
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Null => {}
            Self::Bool(b) => b.hash(state),
            Self::Int(n) => n.hash(state),
            Self::Float(f) => {
                // Use bit representation for f64 hashing
                // Normalize -0.0 to 0.0 and handle NaN consistently
                let bits = if f.is_nan() {
                    f64::NAN.to_bits()
                } else if *f == 0.0 {
                    0u64
                } else {
                    f.to_bits()
                };
                bits.hash(state);
            }
            Self::Str(s) => s.hash(state),
            Self::Timestamp(ts) => ts.hash(state),
            Self::Duration(d) => d.hash(state),
            Self::Array(arr) => {
                arr.len().hash(state);
                for v in arr.iter() {
                    v.hash(state);
                }
            }
            Self::Map(map) => {
                map.len().hash(state);
                // Order-independent: `PartialEq` for maps is order-independent
                // (indexmap compares by content), so the hash must be too, or
                // equal maps built in different insertion orders would hash
                // differently — violating the Hash/Eq contract. Combine each
                // entry's hash with XOR (commutative) rather than feeding them
                // to the hasher in iteration order.
                let mut combined: u64 = 0;
                for (k, v) in map.iter() {
                    let mut entry_hasher = std::collections::hash_map::DefaultHasher::new();
                    k.hash(&mut entry_hasher);
                    v.hash(&mut entry_hasher);
                    combined ^= entry_hasher.finish();
                }
                combined.hash(state);
            }
        }
    }
}

impl Eq for Value {}

impl<T: Into<Self>> From<Vec<T>> for Value {
    fn from(v: Vec<T>) -> Self {
        Self::array(v.into_iter().map(Into::into).collect())
    }
}

impl<T: Into<Self>> From<Option<T>> for Value {
    fn from(o: Option<T>) -> Self {
        match o {
            Some(v) => v.into(),
            None => Self::Null,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A thread keeps the buffer it writes its texts in, but for one that a
    /// long text has grown.
    #[test]
    fn a_thread_keeps_no_large_buffer() {
        let kept = |buffer: &mut String| buffer.capacity();
        for (room, wanted) in [(1 << 10, 1 << 10), (1 << 20, 0)] {
            buffered(|buffer| buffer.reserve_exact(room));
            assert_eq!(buffered(kept), wanted);
        }
    }

    // ==========================================================================
    // Type Name Tests
    // ==========================================================================

    #[test]
    fn test_type_name_null() {
        assert_eq!(Value::Null.type_name(), "null");
    }

    #[test]
    fn test_type_name_bool() {
        assert_eq!(Value::Bool(true).type_name(), "bool");
    }

    #[test]
    fn test_type_name_int() {
        assert_eq!(Value::Int(42).type_name(), "int");
    }

    #[test]
    fn test_type_name_float() {
        assert_eq!(Value::Float(2.5).type_name(), "float");
    }

    #[test]
    fn test_type_name_str() {
        assert_eq!(Value::str("hello").type_name(), "str");
    }

    #[test]
    fn test_type_name_timestamp() {
        assert_eq!(Value::Timestamp(0).type_name(), "timestamp");
    }

    #[test]
    fn test_type_name_duration() {
        assert_eq!(Value::Duration(1000).type_name(), "duration");
    }

    #[test]
    fn test_type_name_array() {
        assert_eq!(Value::array(vec![]).type_name(), "array");
    }

    #[test]
    fn test_type_name_map() {
        assert_eq!(
            Value::map(IndexMap::with_hasher(FxBuildHasher)).type_name(),
            "map"
        );
    }

    // ==========================================================================
    // Truthiness Tests
    // ==========================================================================

    #[test]
    fn test_is_truthy_null() {
        assert!(!Value::Null.is_truthy());
    }

    #[test]
    fn test_is_truthy_bool() {
        assert!(Value::Bool(true).is_truthy());
        assert!(!Value::Bool(false).is_truthy());
    }

    #[test]
    fn test_is_truthy_int() {
        assert!(Value::Int(1).is_truthy());
        assert!(Value::Int(-1).is_truthy());
        assert!(!Value::Int(0).is_truthy());
    }

    #[test]
    fn test_is_truthy_float() {
        assert!(Value::Float(0.1).is_truthy());
        assert!(!Value::Float(0.0).is_truthy());
    }

    #[test]
    fn test_is_truthy_str() {
        assert!(Value::str("hello").is_truthy());
        assert!(!Value::str("").is_truthy());
    }

    #[test]
    fn test_is_truthy_array() {
        assert!(Value::array(vec![Value::Int(1)]).is_truthy());
        assert!(!Value::array(vec![]).is_truthy());
    }

    #[test]
    fn test_is_truthy_map() {
        let mut m: FxIndexMap<Arc<str>, Value> = IndexMap::with_hasher(FxBuildHasher);
        m.insert("key".into(), Value::Int(1));
        assert!(Value::map(m).is_truthy());
        assert!(!Value::map(IndexMap::with_hasher(FxBuildHasher)).is_truthy());
    }

    #[test]
    fn test_is_truthy_timestamp_always_true() {
        assert!(Value::Timestamp(0).is_truthy());
        assert!(Value::Timestamp(1234567890).is_truthy());
    }

    #[test]
    fn test_is_truthy_duration_always_true() {
        assert!(Value::Duration(0).is_truthy());
        assert!(Value::Duration(1000).is_truthy());
    }

    // ==========================================================================
    // Conversion Tests
    // ==========================================================================

    #[test]
    fn test_as_int_from_int() {
        assert_eq!(Value::Int(42).as_int(), Some(42));
    }

    #[test]
    fn test_as_int_from_float() {
        assert_eq!(Value::Float(3.7).as_int(), Some(3));
        assert_eq!(Value::Float(2.9).as_int(), Some(2));
        assert_eq!(Value::Float(-2.9).as_int(), Some(-2));
    }

    #[test]
    fn as_int_has_no_value_for_a_float_that_is_not_an_integer() {
        for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 9.3e18, -9.3e18] {
            assert_eq!(Value::Float(f).as_int(), None, "{f}");
        }
    }

    #[test]
    fn test_as_int_from_other() {
        assert_eq!(Value::str("42").as_int(), None);
        assert_eq!(Value::Null.as_int(), None);
    }

    #[test]
    fn test_as_float_from_float() {
        assert_eq!(Value::Float(2.5).as_float(), Some(2.5));
    }

    #[test]
    fn test_as_float_from_int() {
        assert_eq!(Value::Int(42).as_float(), Some(42.0));
    }

    #[test]
    fn test_as_float_from_other() {
        assert_eq!(Value::str("3.14").as_float(), None);
    }

    #[test]
    fn test_as_str() {
        assert_eq!(Value::str("hello").as_str(), Some("hello"));
        assert_eq!(Value::Int(42).as_str(), None);
    }

    #[test]
    fn test_as_bool() {
        assert_eq!(Value::Bool(true).as_bool(), Some(true));
        assert_eq!(Value::Bool(false).as_bool(), Some(false));
        assert_eq!(Value::Int(1).as_bool(), None);
    }

    // ==========================================================================
    // Collection Access Tests
    // ==========================================================================

    #[test]
    fn test_get_from_map() {
        let mut m: FxIndexMap<Arc<str>, Value> = IndexMap::with_hasher(FxBuildHasher);
        m.insert("key".into(), Value::Int(42));
        let v = Value::map(m);
        assert_eq!(v.get("key"), Some(&Value::Int(42)));
        assert_eq!(v.get("missing"), None);
    }

    #[test]
    fn test_get_from_non_map() {
        assert_eq!(Value::Int(42).get("key"), None);
    }

    #[test]
    fn test_get_index_from_array() {
        let v = Value::array(vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
        assert_eq!(v.get_index(0), Some(&Value::Int(1)));
        assert_eq!(v.get_index(2), Some(&Value::Int(3)));
        assert_eq!(v.get_index(5), None);
    }

    #[test]
    fn test_get_index_from_non_array() {
        assert_eq!(Value::Int(42).get_index(0), None);
    }

    // ==========================================================================
    // Display Tests
    // ==========================================================================

    #[test]
    fn test_display_null() {
        assert_eq!(format!("{}", Value::Null), "null");
    }

    #[test]
    fn test_display_bool() {
        assert_eq!(format!("{}", Value::Bool(true)), "true");
        assert_eq!(format!("{}", Value::Bool(false)), "false");
    }

    #[test]
    fn test_display_int() {
        assert_eq!(format!("{}", Value::Int(42)), "42");
        assert_eq!(format!("{}", Value::Int(-100)), "-100");
    }

    #[test]
    fn test_display_float() {
        assert_eq!(format!("{}", Value::Float(2.75)), "2.75");
    }

    #[test]
    fn test_display_str() {
        assert_eq!(format!("{}", Value::str("hello")), "\"hello\"");
    }

    #[test]
    fn test_display_array() {
        let v = Value::array(vec![Value::Int(1), Value::Int(2)]);
        assert_eq!(format!("{v}"), "[1, 2]");
    }

    #[test]
    fn test_display_empty_array() {
        assert_eq!(format!("{}", Value::array(vec![])), "[]");
    }

    #[test]
    fn test_display_duration_seconds() {
        assert_eq!(format!("{}", Value::Duration(5_000_000_000)), "5s");
    }

    #[test]
    fn test_display_duration_minutes() {
        assert_eq!(format!("{}", Value::Duration(120_000_000_000)), "2m");
    }

    #[test]
    fn test_display_duration_hours() {
        assert_eq!(format!("{}", Value::Duration(7_200_000_000_000)), "2h");
    }

    #[test]
    fn test_display_duration_days() {
        assert_eq!(format!("{}", Value::Duration(172_800_000_000_000)), "2d");
    }

    #[test]
    fn test_display_duration_milliseconds() {
        assert_eq!(format!("{}", Value::Duration(500_000_000)), "500ms");
    }

    /// The largest unit that divides it, as a program writes it.
    #[test]
    fn a_duration_is_written_whole() {
        for (ns, text) in [
            (90_000_000_000, "90s"),
            (5_400_000_000_000, "90m"),
            (1_500_000_000, "1500ms"),
            (1_500, "1500ns"),
            (0, "0s"),
        ] {
            assert_eq!(Value::Duration(ns).to_string(), text);
            let list = Value::array(vec![Value::Duration(ns)]);
            assert_eq!(list.to_string(), format!("[{text}]"));
        }
    }

    #[test]
    fn test_display_duration_microseconds() {
        assert_eq!(format!("{}", Value::Duration(500_000)), "500us");
    }

    // ==========================================================================
    // From Trait Tests
    // ==========================================================================

    #[test]
    fn test_from_bool() {
        let v: Value = true.into();
        assert_eq!(v, Value::Bool(true));
    }

    #[test]
    fn test_from_i64() {
        let v: Value = 42i64.into();
        assert_eq!(v, Value::Int(42));
    }

    #[test]
    fn test_from_f64() {
        let v: Value = 2.5f64.into();
        assert_eq!(v, Value::Float(2.5));
    }

    #[test]
    fn test_from_string() {
        let v: Value = "hello".to_string().into();
        assert_eq!(v, Value::str("hello"));
    }

    #[test]
    fn test_from_str_ref() {
        let v: Value = "hello".into();
        assert_eq!(v, Value::str("hello"));
    }

    #[test]
    fn test_from_vec() {
        let v: Value = vec![1i64, 2i64, 3i64].into();
        assert_eq!(
            v,
            Value::array(vec![Value::Int(1), Value::Int(2), Value::Int(3)])
        );
    }

    #[test]
    fn test_from_option_some() {
        let v: Value = Some(42i64).into();
        assert_eq!(v, Value::Int(42));
    }

    #[test]
    fn test_from_option_none() {
        let v: Value = Option::<i64>::None.into();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn test_default() {
        let v: Value = Default::default();
        assert_eq!(v, Value::Null);
    }

    // ==========================================================================
    // Hash Tests
    // ==========================================================================

    #[test]
    fn test_hash_equal_values_same_hash() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn hash_value(v: &Value) -> u64 {
            let mut hasher = DefaultHasher::new();
            v.hash(&mut hasher);
            hasher.finish()
        }

        // Same values should have same hash
        assert_eq!(hash_value(&Value::Int(42)), hash_value(&Value::Int(42)));
        assert_eq!(
            hash_value(&Value::str("hello")),
            hash_value(&Value::str("hello"))
        );
        assert_eq!(
            hash_value(&Value::Float(42.5)),
            hash_value(&Value::Float(42.5))
        );
    }

    #[test]
    fn test_hash_different_values_different_hash() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn hash_value(v: &Value) -> u64 {
            let mut hasher = DefaultHasher::new();
            v.hash(&mut hasher);
            hasher.finish()
        }

        // Different values should (likely) have different hash
        assert_ne!(hash_value(&Value::Int(1)), hash_value(&Value::Int(2)));
        assert_ne!(hash_value(&Value::Int(0)), hash_value(&Value::str("0")));
    }

    #[test]
    fn test_hash_float_zero_normalized() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn hash_value(v: &Value) -> u64 {
            let mut hasher = DefaultHasher::new();
            v.hash(&mut hasher);
            hasher.finish()
        }

        // -0.0 and 0.0 should hash the same
        assert_eq!(
            hash_value(&Value::Float(0.0)),
            hash_value(&Value::Float(-0.0))
        );
    }

    #[test]
    fn test_hash_nan_consistent() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn hash_value(v: &Value) -> u64 {
            let mut hasher = DefaultHasher::new();
            v.hash(&mut hasher);
            hasher.finish()
        }

        // All NaN values should hash the same
        assert_eq!(
            hash_value(&Value::Float(f64::NAN)),
            hash_value(&Value::Float(f64::NAN))
        );
    }

    #[test]
    fn test_hash_map_order_independent() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        use indexmap::IndexMap;
        use rustc_hash::FxBuildHasher;

        fn hash_value(v: &Value) -> u64 {
            let mut hasher = DefaultHasher::new();
            v.hash(&mut hasher);
            hasher.finish()
        }

        let mut a: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
            IndexMap::with_hasher(FxBuildHasher);
        a.insert("x".into(), Value::Int(1));
        a.insert("y".into(), Value::Int(2));

        let mut b: IndexMap<std::sync::Arc<str>, Value, FxBuildHasher> =
            IndexMap::with_hasher(FxBuildHasher);
        b.insert("y".into(), Value::Int(2));
        b.insert("x".into(), Value::Int(1));

        let va = Value::map(a);
        let vb = Value::map(b);
        // Equal under PartialEq (order-independent)...
        assert_eq!(va, vb);
        // ...therefore must hash equal (Hash/Eq contract).
        assert_eq!(hash_value(&va), hash_value(&vb));
    }

    #[test]
    fn test_hash_in_hashset() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(Value::Int(1));
        set.insert(Value::Int(2));
        set.insert(Value::Int(1)); // Duplicate

        assert_eq!(set.len(), 2);

        set.insert(Value::str("hello"));
        set.insert(Value::str("hello")); // Duplicate

        assert_eq!(set.len(), 3);
    }

    // ==========================================================================
    // PartialEq Consistency Tests (VAL-02)
    // ==========================================================================

    #[test]
    fn test_eq_nan_equals_nan() {
        // NaN == NaN should be true (consistent with Hash)
        assert_eq!(Value::Float(f64::NAN), Value::Float(f64::NAN));
    }

    #[test]
    fn test_eq_zero_equals_negative_zero() {
        // 0.0 == -0.0 should be true (consistent with Hash)
        assert_eq!(Value::Float(0.0), Value::Float(-0.0));
    }

    #[test]
    fn test_eq_regular_floats() {
        assert_eq!(Value::Float(1.5), Value::Float(1.5));
        assert_ne!(Value::Float(1.5), Value::Float(2.5));
    }

    #[test]
    fn test_nan_in_hashset() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(Value::Float(f64::NAN));
        set.insert(Value::Float(f64::NAN)); // Should be deduplicated

        // Should only have one NaN value since they're now equal
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn test_zero_in_hashset() {
        use std::collections::HashSet;

        let mut set = HashSet::new();
        set.insert(Value::Float(0.0));
        set.insert(Value::Float(-0.0)); // Should be deduplicated

        // Should only have one zero value
        assert_eq!(set.len(), 1);
    }

    // ==========================================================================
    // Map Construction Helper Tests
    // ==========================================================================

    #[test]
    fn test_map_from_strings_converts_keys() {
        let mut m: FxIndexMap<String, Value> = IndexMap::with_hasher(FxBuildHasher);
        m.insert("alpha".to_string(), Value::Int(1));
        m.insert("beta".to_string(), Value::Int(2));
        let v = Value::map_from_strings(m);
        assert_eq!(v.get("alpha"), Some(&Value::Int(1)));
        assert_eq!(v.get("beta"), Some(&Value::Int(2)));
        assert_eq!(v.type_name(), "map");
    }

    #[test]
    fn test_cross_variant_inequality() {
        // Different variant types should never be equal, even if inner values
        // could be coerced (Int vs Float is handled, but Int vs Str is not)
        assert_ne!(Value::Int(0), Value::Bool(false));
        assert_ne!(Value::Int(0), Value::Null);
        assert_ne!(Value::Str("1".into()), Value::Int(1));
    }

    /// A topic or a key is a string as it is, and a number or a boolean as
    /// `Display` writes it, as `to_string` does. Any other value gives none.
    #[test]
    fn a_key_is_a_string_a_number_or_a_boolean() {
        assert_eq!(Value::str("eu").key_text().as_deref(), Some("eu"));
        assert_eq!(Value::Int(-7).key_text().as_deref(), Some("-7"));
        assert_eq!(Value::Float(2.5).key_text().as_deref(), Some("2.5"));
        assert_eq!(Value::Bool(true).key_text().as_deref(), Some("true"));
        for value in [
            Value::Int(i64::MIN),
            Value::Float(2.0),
            Value::Float(-0.0),
            Value::Float(1e-7),
            Value::Bool(false),
        ] {
            let written = value.to_string();
            assert_eq!(value.key_text().as_deref(), Some(written.as_str()));
        }
        for value in [
            Value::Null,
            Value::array(vec![Value::Int(1)]),
            Value::map(FxIndexMap::default()),
            Value::Timestamp(0),
            Value::Duration(1),
        ] {
            assert_eq!(value.key_text(), None, "{value:?}");
        }
    }
}
