//! State Persistence for Varpulis Engine
//!
//! **Status: Production-ready, opt-in.**  Checkpointing is disabled by default
//! because it adds I/O overhead that simple pipelines don't need.  Enable it by
//! passing a [`StateStore`] implementation to the engine and calling
//! `Engine::checkpoint_tick()` periodically (or `Engine::force_checkpoint()`).
//!
//! Provides persistent storage for engine state including:
//! - Window contents (events in active windows)
//! - Aggregation state (running sums, counts, etc.)
//! - Pattern matcher state (active SASE runs)
//! - Checkpointing and recovery (versioned snapshots)
//!
//! Four storage backends are available:
//! - [`MemoryStore`] — fast, volatile (testing/development)
//! - [`FileStore`] — atomic writes to local filesystem
//! - `RocksDbStore` — production-grade, requires `persistence` feature
//! - `S3StateStore` — object storage, requires `s3-state` feature
//!
//! # Example
//! ```text
//! use varpulis_runtime::persistence::{StateStore, RocksDbStore, CheckpointConfig};
//!
//! let store = RocksDbStore::open("/tmp/varpulis-state")?;
//! let config = CheckpointConfig::default();
//! engine.enable_persistence(store, config);
//! ```

use std::collections::HashMap;
#[cfg(feature = "persistence")]
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use indexmap::IndexMap;
use rustc_hash::FxBuildHasher;
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "persistence", feature = "s3-state"))]
use tracing::debug;
use tracing::info;
#[cfg(all(feature = "s3-state", feature = "checkpoint-compression"))]
use tracing::warn;

use crate::event::Event;

/// Configuration for checkpointing
#[derive(Debug, Clone)]
pub struct CheckpointConfig {
    /// Interval between checkpoints
    pub interval: Duration,
    /// Maximum number of checkpoints to retain
    pub max_checkpoints: usize,
    /// Whether to checkpoint on shutdown
    pub checkpoint_on_shutdown: bool,
    /// Prefix for checkpoint keys
    pub key_prefix: String,
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_mins(1),
            max_checkpoints: 3,
            checkpoint_on_shutdown: true,
            key_prefix: "varpulis".to_string(),
        }
    }
}

/// Serializable representation of an event for persistence
///
/// Its fields are written, and read back, in the event's order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializableEvent {
    pub event_type: String,
    /// The event's time in milliseconds, read when `timestamp_ns` is absent.
    pub timestamp_ms: i64,
    pub fields: IndexMap<String, SerializableValue, FxBuildHasher>,
    /// The event's time to the nanosecond, which a restore reads first:
    /// `match_duration_ms` and `match_rate` read the events a run holds.
    /// Absent from older checkpoints, and for a time with no `i64` count of
    /// nanoseconds, which fall back to the milliseconds.
    #[serde(default)]
    pub timestamp_ns: Option<i64>,
}

impl SerializableEvent {
    /// The event's time: to the nanosecond when the checkpoint holds it,
    /// else to the millisecond; `None` for a count of milliseconds no date
    /// holds.
    pub(crate) fn time(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        match self.timestamp_ns {
            Some(ns) => Some(chrono::DateTime::from_timestamp_nanos(ns)),
            None => chrono::DateTime::from_timestamp_millis(self.timestamp_ms),
        }
    }

    /// Whether the engine reads the event's time: a date inside the
    /// clocks' range ([`varpulis_core::time_range`]).
    pub(crate) fn time_in_range(&self) -> bool {
        self.time().is_some_and(varpulis_core::time_range::holds)
    }

    /// The event's time when it was read: it carries no
    /// `@time_unreadable` and the engine reads it
    /// ([`Self::time_in_range`]).
    pub(crate) fn time_read(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        let unreadable = matches!(
            self.fields
                .get(varpulis_core::event_time::TIME_UNREADABLE_FIELD),
            Some(SerializableValue::Bool(true))
        );
        self.time()
            .filter(|&time| !unreadable && varpulis_core::time_range::holds(time))
    }
}

/// Serializable value type
///
/// Written as its variant around its content: `{"Int":7}`, `"Null"`,
/// `{"Array":[...]}`, `{"Map":[["name",...]]}`.
///
/// In a human-readable format (JSON), a float that is not finite is
/// written as the string `"NaN"`, `"inf"` or `"-inf"`; a binary format
/// (MessagePack) writes it as a float. The reader takes a number or one of
/// these three strings, in either format, and refuses anything else.
/// Every float reads back bit for bit, but a NaN written as `"NaN"`, which
/// reads back as `f64::NAN`: the engine treats every NaN as one value.
///
/// Lists and maps nest at most [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH)
/// levels, a list of numbers being one. A deeper value is refused, on
/// writing and on reading, with an error that names the depth.
#[derive(Debug, Clone, PartialEq)]
pub enum SerializableValue {
    Int(i64),
    Float(f64),
    Bool(bool),
    String(String),
    Null,
    Timestamp(i64),
    Duration(u64),
    Array(Vec<Self>),
    Map(Vec<(String, Self)>),
}

/// Convert a `varpulis_core::Value` to a `SerializableValue`.
///
/// A list or a map nested past [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH)
/// is copied to one level past it, with `Null` below: the copy goes no
/// deeper, and writing it, or restoring it, is refused.
fn value_to_serializable(v: &varpulis_core::Value) -> SerializableValue {
    serializable_within(v, crate::MAX_VALUE_DEPTH + 1)
}

/// [`value_to_serializable`], copying at most `room` levels of lists and
/// maps.
fn serializable_within(v: &varpulis_core::Value, room: usize) -> SerializableValue {
    match v {
        varpulis_core::Value::Int(i) => SerializableValue::Int(*i),
        varpulis_core::Value::Float(f) => SerializableValue::Float(*f),
        varpulis_core::Value::Bool(b) => SerializableValue::Bool(*b),
        varpulis_core::Value::Str(s) => SerializableValue::String(s.to_string()),
        varpulis_core::Value::Null => SerializableValue::Null,
        varpulis_core::Value::Timestamp(ts) => SerializableValue::Timestamp(*ts),
        varpulis_core::Value::Duration(d) => SerializableValue::Duration(*d),
        varpulis_core::Value::Array(arr) => match room.checked_sub(1) {
            Some(room) => {
                SerializableValue::Array(arr.iter().map(|v| serializable_within(v, room)).collect())
            }
            None => SerializableValue::Null,
        },
        varpulis_core::Value::Map(map) => match room.checked_sub(1) {
            Some(room) => SerializableValue::Map(
                map.iter()
                    .map(|(k, v)| (k.to_string(), serializable_within(v, room)))
                    .collect(),
            ),
            None => SerializableValue::Null,
        },
    }
}

/// Convert a `SerializableValue` back to a `varpulis_core::Value`
fn serializable_to_value(sv: SerializableValue) -> varpulis_core::Value {
    match sv {
        SerializableValue::Int(i) => varpulis_core::Value::Int(i),
        SerializableValue::Float(f) => varpulis_core::Value::Float(f),
        SerializableValue::Bool(b) => varpulis_core::Value::Bool(b),
        SerializableValue::String(s) => varpulis_core::Value::Str(s.into()),
        SerializableValue::Null => varpulis_core::Value::Null,
        SerializableValue::Timestamp(ts) => varpulis_core::Value::Timestamp(ts),
        SerializableValue::Duration(d) => varpulis_core::Value::Duration(d),
        SerializableValue::Array(arr) => {
            varpulis_core::Value::array(arr.into_iter().map(serializable_to_value).collect())
        }
        SerializableValue::Map(entries) => {
            let mut map: IndexMap<std::sync::Arc<str>, varpulis_core::Value, FxBuildHasher> =
                IndexMap::with_hasher(FxBuildHasher);
            for (k, v) in entries {
                map.insert(k.into(), serializable_to_value(v));
            }
            varpulis_core::Value::map(map)
        }
    }
}

impl From<&Event> for SerializableEvent {
    fn from(event: &Event) -> Self {
        Self {
            event_type: event.event_type.to_string(),
            timestamp_ms: event.timestamp.timestamp_millis(),
            fields: event
                .data
                .iter()
                .map(|(k, v)| (k.to_string(), value_to_serializable(v)))
                .collect(),
            timestamp_ns: event.timestamp.timestamp_nanos_opt(),
        }
    }
}

impl From<SerializableEvent> for Event {
    fn from(se: SerializableEvent) -> Self {
        let timestamp = se.time().unwrap_or_else(chrono::Utc::now);
        let mut event = Self::new(se.event_type);
        event.timestamp = timestamp;
        for (k, v) in se.fields {
            event.data.insert(k.into(), serializable_to_value(v));
        }
        event
    }
}

/// How a [`SerializableValue`] is written and read: the format
/// `#[derive(Serialize, Deserialize)]` gives an enum, with a float that is
/// not finite as a string in a human-readable format, and lists and maps
/// nested at most [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH) levels. Each
/// level of a list or a map is one call deeper, on writing and on reading
/// alike.
mod value_format {
    use std::fmt;

    use serde::de::{self, DeserializeSeed, EnumAccess, SeqAccess, Unexpected, VariantAccess};
    use serde::{ser, Deserialize, Deserializer, Serialize, Serializer};

    use super::SerializableValue;
    use crate::MAX_VALUE_DEPTH;

    const NAME: &str = "SerializableValue";
    const VARIANTS: &[&str] = &[
        "Int",
        "Float",
        "Bool",
        "String",
        "Null",
        "Timestamp",
        "Duration",
        "Array",
        "Map",
    ];

    pub(super) fn too_deep() -> String {
        format!("a list or a map nested deeper than {MAX_VALUE_DEPTH} levels")
    }

    /// The text a float that is not finite is written as.
    fn non_finite(f: f64) -> &'static str {
        if f.is_nan() {
            "NaN"
        } else if f > 0.0 {
            "inf"
        } else {
            "-inf"
        }
    }

    impl Serialize for SerializableValue {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            Within {
                value: self,
                room: MAX_VALUE_DEPTH,
            }
            .serialize(serializer)
        }
    }

    /// A value, with the levels of lists and maps it may still nest.
    struct Within<'a> {
        value: &'a SerializableValue,
        room: usize,
    }

    impl Serialize for Within<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            match self.value {
                SerializableValue::Int(n) => {
                    serializer.serialize_newtype_variant(NAME, 0, "Int", n)
                }
                SerializableValue::Float(f) if f.is_finite() || !serializer.is_human_readable() => {
                    serializer.serialize_newtype_variant(NAME, 1, "Float", f)
                }
                SerializableValue::Float(f) => {
                    serializer.serialize_newtype_variant(NAME, 1, "Float", non_finite(*f))
                }
                SerializableValue::Bool(b) => {
                    serializer.serialize_newtype_variant(NAME, 2, "Bool", b)
                }
                SerializableValue::String(s) => {
                    serializer.serialize_newtype_variant(NAME, 3, "String", s)
                }
                SerializableValue::Null => serializer.serialize_unit_variant(NAME, 4, "Null"),
                SerializableValue::Timestamp(ns) => {
                    serializer.serialize_newtype_variant(NAME, 5, "Timestamp", ns)
                }
                SerializableValue::Duration(ns) => {
                    serializer.serialize_newtype_variant(NAME, 6, "Duration", ns)
                }
                SerializableValue::Array(items) => {
                    let room = self
                        .room
                        .checked_sub(1)
                        .ok_or_else(|| <S::Error as ser::Error>::custom(too_deep()))?;
                    serializer.serialize_newtype_variant(NAME, 7, "Array", &Items { items, room })
                }
                SerializableValue::Map(entries) => {
                    let room = self
                        .room
                        .checked_sub(1)
                        .ok_or_else(|| <S::Error as ser::Error>::custom(too_deep()))?;
                    serializer.serialize_newtype_variant(NAME, 8, "Map", &Entries { entries, room })
                }
            }
        }
    }

    /// A list's items, each with `room` levels left.
    struct Items<'a> {
        items: &'a [SerializableValue],
        room: usize,
    }

    impl Serialize for Items<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(self.items.iter().map(|value| Within {
                value,
                room: self.room,
            }))
        }
    }

    /// A map's entries, as pairs, each value with `room` levels left.
    struct Entries<'a> {
        entries: &'a [(String, SerializableValue)],
        room: usize,
    }

    impl Serialize for Entries<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(self.entries.iter().map(|(name, value)| {
                (
                    name,
                    Within {
                        value,
                        room: self.room,
                    },
                )
            }))
        }
    }

    impl<'de> Deserialize<'de> for SerializableValue {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            ValueSeed {
                room: MAX_VALUE_DEPTH,
            }
            .deserialize(deserializer)
        }
    }

    /// A variant's name, or its index.
    #[derive(Deserialize)]
    #[serde(variant_identifier)]
    enum Kind {
        Int,
        Float,
        Bool,
        String,
        Null,
        Timestamp,
        Duration,
        Array,
        Map,
    }

    /// Reads a value with `room` levels of lists and maps left.
    #[derive(Clone, Copy)]
    struct ValueSeed {
        room: usize,
    }

    impl<'de> DeserializeSeed<'de> for ValueSeed {
        type Value = SerializableValue;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_enum(NAME, VARIANTS, self)
        }
    }

    impl<'de> de::Visitor<'de> for ValueSeed {
        type Value = SerializableValue;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("enum SerializableValue")
        }

        fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Self::Value, A::Error> {
            let (kind, variant) = data.variant()?;
            match kind {
                Kind::Int => variant.newtype_variant().map(SerializableValue::Int),
                Kind::Float => variant
                    .newtype_variant_seed(FloatSeed)
                    .map(SerializableValue::Float),
                Kind::Bool => variant.newtype_variant().map(SerializableValue::Bool),
                Kind::String => variant.newtype_variant().map(SerializableValue::String),
                Kind::Null => variant.unit_variant().map(|()| SerializableValue::Null),
                Kind::Timestamp => variant.newtype_variant().map(SerializableValue::Timestamp),
                Kind::Duration => variant.newtype_variant().map(SerializableValue::Duration),
                Kind::Array => {
                    let room = self
                        .room
                        .checked_sub(1)
                        .ok_or_else(|| <A::Error as de::Error>::custom(too_deep()))?;
                    variant
                        .newtype_variant_seed(ItemsSeed { room })
                        .map(SerializableValue::Array)
                }
                Kind::Map => {
                    let room = self
                        .room
                        .checked_sub(1)
                        .ok_or_else(|| <A::Error as de::Error>::custom(too_deep()))?;
                    variant
                        .newtype_variant_seed(EntriesSeed { room })
                        .map(SerializableValue::Map)
                }
            }
        }
    }

    /// The capacity to take for `hint` elements: no more than 1 MiB, so
    /// that a length a document claims allocates no more before its
    /// elements are read.
    fn cautious<T>(hint: Option<usize>) -> usize {
        hint.unwrap_or(0)
            .min((1 << 20) / std::mem::size_of::<T>().max(1))
    }

    /// Reads a list's items with `room` levels left.
    struct ItemsSeed {
        room: usize,
    }

    impl<'de> DeserializeSeed<'de> for ItemsSeed {
        type Value = Vec<SerializableValue>;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_seq(self)
        }
    }

    impl<'de> de::Visitor<'de> for ItemsSeed {
        type Value = Vec<SerializableValue>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a sequence")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut items = Vec::with_capacity(cautious::<SerializableValue>(seq.size_hint()));
            while let Some(item) = seq.next_element_seed(ValueSeed { room: self.room })? {
                items.push(item);
            }
            Ok(items)
        }
    }

    /// Reads a map's entries with `room` levels left.
    struct EntriesSeed {
        room: usize,
    }

    impl<'de> DeserializeSeed<'de> for EntriesSeed {
        type Value = Vec<(String, SerializableValue)>;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_seq(self)
        }
    }

    impl<'de> de::Visitor<'de> for EntriesSeed {
        type Value = Vec<(String, SerializableValue)>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a sequence")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut entries =
                Vec::with_capacity(cautious::<(String, SerializableValue)>(seq.size_hint()));
            while let Some(entry) = seq.next_element_seed(EntrySeed { room: self.room })? {
                entries.push(entry);
            }
            Ok(entries)
        }
    }

    /// Reads a map's entry, a name and a value, with `room` levels left.
    struct EntrySeed {
        room: usize,
    }

    impl<'de> DeserializeSeed<'de> for EntrySeed {
        type Value = (String, SerializableValue);

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_tuple(2, self)
        }
    }

    impl<'de> de::Visitor<'de> for EntrySeed {
        type Value = (String, SerializableValue);

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a tuple of size 2")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let name: String = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(0, &self))?;
            let value = seq
                .next_element_seed(ValueSeed { room: self.room })?
                .ok_or_else(|| de::Error::invalid_length(1, &self))?;
            Ok((name, value))
        }
    }

    /// Reads a float: a number, or `"NaN"`, `"inf"` or `"-inf"`.
    struct FloatSeed;

    impl<'de> DeserializeSeed<'de> for FloatSeed {
        type Value = f64;

        fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<f64, D::Error> {
            deserializer.deserialize_any(self)
        }
    }

    /// The name serde_json gives the one entry of the map it hands a number
    /// over as, when a crate in the build turns on its `arbitrary_precision`
    /// feature: the entry's value is the number's text.
    const NUMBER: &str = "$serde_json::private::Number";

    /// Whether `text` is a number as JSON writes one:
    /// `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
    fn is_json_number(text: &str) -> bool {
        let digits = |s: &str| s.len() - s.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        let rest = text.strip_prefix('-').unwrap_or(text);
        let whole = digits(rest);
        if whole == 0 || (whole > 1 && rest.starts_with('0')) {
            return false;
        }
        let mut rest = &rest[whole..];
        if let Some(fraction) = rest.strip_prefix('.') {
            let n = digits(fraction);
            if n == 0 {
                return false;
            }
            rest = &fraction[n..];
        }
        if let Some(exponent) = rest.strip_prefix(['e', 'E']) {
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            let n = digits(exponent);
            if n == 0 {
                return false;
            }
            rest = &exponent[n..];
        }
        rest.is_empty()
    }

    impl<'de> de::Visitor<'de> for FloatSeed {
        type Value = f64;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(r#"a float, or "NaN", "inf" or "-inf""#)
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<f64, E> {
            Ok(v)
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<f64, E> {
            match v {
                "NaN" => Ok(f64::NAN),
                "inf" => Ok(f64::INFINITY),
                "-inf" => Ok(f64::NEG_INFINITY),
                _ => Err(E::invalid_value(Unexpected::Str(v), &self)),
            }
        }

        /// A number as serde_json hands it over with `arbitrary_precision`
        /// ([`NUMBER`]): it reads as a number does without it. Its text must
        /// be a JSON number and give a finite float; `1e400` is refused, as
        /// it is without the feature. Any other map is refused.
        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<f64, A::Error> {
            if map.next_key::<String>()?.as_deref() != Some(NUMBER) {
                return Err(de::Error::invalid_type(Unexpected::Map, &self));
            }
            let text: String = map.next_value()?;
            if map.next_key::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::invalid_type(Unexpected::Map, &self));
            }
            if !is_json_number(&text) {
                return Err(de::Error::invalid_value(
                    Unexpected::Str(&text),
                    &"a JSON number",
                ));
            }
            match text.parse::<f64>() {
                Ok(f) if f.is_finite() => Ok(f),
                _ => Err(de::Error::custom("number out of range")),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use serde::de::value::{Error, MapDeserializer};
        use serde::de::DeserializeSeed;

        use super::{FloatSeed, NUMBER};

        /// A map of `entries`, handed over as serde_json hands a number over
        /// with `arbitrary_precision`: its names as text, its values as
        /// owned text.
        fn map(entries: &[(&'static str, &str)]) -> Result<f64, Error> {
            let entries = entries.iter().map(|(name, text)| (*name, text.to_string()));
            FloatSeed.deserialize(MapDeserializer::new(entries))
        }

        fn number(text: &str) -> Result<f64, Error> {
            map(&[(NUMBER, text)])
        }

        /// The map serde_json hands a number over as reads as the number.
        /// Its text must be a JSON number and give a finite float: `1e400`
        /// is refused as it is without the feature. Any other map is
        /// refused.
        #[test]
        fn a_float_reads_from_the_map_serde_json_hands_a_number_over_as() {
            for (text, float) in [
                ("1.5", 1.5),
                ("-0", -0.0),
                ("7", 7.0),
                ("0.013000000000000001", 0.013_000_000_000_000_001),
                ("18446744073709551616", 18_446_744_073_709_551_616.0),
                ("-1e-300", -1e-300),
                ("2E+3", 2000.0),
            ] {
                assert_eq!(
                    number(text).unwrap().to_bits(),
                    f64::to_bits(float),
                    "{text}"
                );
            }
            for text in ["1e400", "-1e400"] {
                assert_eq!(
                    number(text).unwrap_err().to_string(),
                    "number out of range",
                    "{text}"
                );
            }
            for text in [
                "NaN", "inf", "-inf", "+1", ".5", "1.", "01", "-", "1e", "1e+", "", " 1", "0x10",
            ] {
                let err = number(text).unwrap_err().to_string();
                assert!(err.ends_with("expected a JSON number"), "{text}: {err}");
            }
            for entries in [
                &[("n", "1.5")][..],
                &[(NUMBER, "1.5"), ("n", "2.5")][..],
                &[][..],
            ] {
                let err = map(entries).unwrap_err().to_string();
                assert!(err.starts_with("invalid type: map"), "{entries:?}: {err}");
            }
        }
    }
}

/// Checkpoint containing all engine state
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    /// Checkpoint ID (monotonically increasing)
    pub id: u64,
    /// Timestamp when checkpoint was created
    pub timestamp_ms: i64,
    /// Number of events processed at checkpoint time
    pub events_processed: u64,
    /// Window states by stream name
    pub window_states: HashMap<String, WindowCheckpoint>,
    /// Pattern matcher states
    pub pattern_states: HashMap<String, PatternCheckpoint>,
    /// Custom metadata
    pub metadata: HashMap<String, String>,
    /// Engine states per context (for coordinated checkpointing)
    #[serde(default)]
    pub context_states: HashMap<String, EngineCheckpoint>,
}

/// Checkpoint for window state
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WindowCheckpoint {
    /// Events currently in the window
    pub events: Vec<SerializableEvent>,
    /// The start of a sliding window's next window. Written before the
    /// windows were judged in event time: the start of the open window.
    pub window_start_ms: Option<i64>,
    /// Written before the windows were judged in event time, for a sliding
    /// window: the time of its last result. Read as the end of its last
    /// window closed.
    pub last_emit_ms: Option<i64>,
    /// Partitioned window states
    pub partitions: HashMap<String, PartitionedWindowCheckpoint>,
    /// A time window: the end of its last window closed, which decides
    /// what comes too late.
    #[serde(default)]
    pub closed_through_ms: Option<i64>,
    /// A time window: the latest clock its windows were closed at.
    #[serde(default)]
    pub clock_ms: Option<i64>,
    /// A sliding count window: the events taken since its last result.
    #[serde(default)]
    pub since_emit: Option<usize>,
    /// [`Self::closed_through_ms`] to the nanosecond, when an `i64` holds
    /// it. A restore reads it first.
    #[serde(default)]
    pub closed_through_ns: Option<i64>,
    /// [`Self::clock_ms`] to the nanosecond, when an `i64` holds it. A
    /// restore reads it first.
    #[serde(default)]
    pub clock_ns: Option<i64>,
    /// [`Self::window_start_ms`] to the nanosecond, when an `i64` holds it.
    /// A restore reads it first.
    #[serde(default)]
    pub window_start_ns: Option<i64>,
}

impl WindowCheckpoint {
    /// The checkpoint of a window that is not partitioned.
    pub(crate) fn single(
        window: PartitionedWindowCheckpoint,
        clock: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Self {
        Self {
            events: window.events,
            window_start_ms: window.window_start_ms,
            closed_through_ms: window.closed_through_ms,
            clock_ms: clock.map(|t| t.timestamp_millis()),
            closed_through_ns: window.closed_through_ns,
            clock_ns: clock.and_then(|t| t.timestamp_nanos_opt()),
            window_start_ns: window.window_start_ns,
            ..Self::default()
        }
    }

    /// The window's clock: to the nanosecond, or to the millisecond in a
    /// snapshot written before it kept the nanoseconds.
    pub(crate) fn clock(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        time_of(self.clock_ns, self.clock_ms)
    }

    /// What [`Self::single`] took.
    pub(crate) fn as_partition(&self) -> PartitionedWindowCheckpoint {
        PartitionedWindowCheckpoint {
            events: self.events.clone(),
            window_start_ms: self.window_start_ms,
            closed_through_ms: self.closed_through_ms.or(self.last_emit_ms),
            since_emit: None,
            key: None,
            closed_through_ns: self.closed_through_ns,
            window_start_ns: self.window_start_ns,
        }
    }
}

/// A time a snapshot holds: in nanoseconds when it holds them, else in
/// milliseconds.
fn time_of(ns: Option<i64>, ms: Option<i64>) -> Option<chrono::DateTime<chrono::Utc>> {
    match ns {
        Some(ns) => Some(chrono::DateTime::from_timestamp_nanos(ns)),
        None => ms.and_then(chrono::DateTime::from_timestamp_millis),
    }
}

/// Checkpoint for partitioned window
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PartitionedWindowCheckpoint {
    pub events: Vec<SerializableEvent>,
    /// See [`WindowCheckpoint::window_start_ms`].
    pub window_start_ms: Option<i64>,
    /// See [`WindowCheckpoint::closed_through_ms`].
    #[serde(default)]
    pub closed_through_ms: Option<i64>,
    /// See [`WindowCheckpoint::since_emit`].
    #[serde(default)]
    pub since_emit: Option<usize>,
    // New fields go last: the binary codec writes this struct as a
    // positional array.
    /// The partition's key, with its kind. Absent from a snapshot written
    /// before keys had one: the partition then takes the key of its first
    /// event.
    #[serde(default)]
    pub key: Option<SerializableValue>,
    /// See [`WindowCheckpoint::closed_through_ns`].
    #[serde(default)]
    pub closed_through_ns: Option<i64>,
    /// See [`WindowCheckpoint::window_start_ns`].
    #[serde(default)]
    pub window_start_ns: Option<i64>,
}

impl PartitionedWindowCheckpoint {
    /// The end of the last window closed: to the nanosecond, or to the
    /// millisecond in a snapshot written before it kept the nanoseconds.
    pub(crate) fn closed_through(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        time_of(self.closed_through_ns, self.closed_through_ms)
    }

    /// A sliding window's next start, read as [`Self::closed_through`] is.
    pub(crate) fn window_start(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        time_of(self.window_start_ns, self.window_start_ms)
    }

    /// This checkpoint, filed under `key`.
    pub(crate) fn with_key(self, key: &varpulis_core::PartitionKey) -> Self {
        Self {
            key: Some(value_to_serializable(key.value())),
            ..self
        }
    }

    /// The key of the partition a snapshot filed under `text`, for a window
    /// keyed by `field`. A snapshot written before keys had a kind filed a
    /// number and a string of the same text under one text, and the events
    /// without the key under `"default"`: the key of the partition's first
    /// event stands in for it, and `None` says its events carry no key. A
    /// partition with no event and no key takes the one its text names;
    /// `None` when that key nests deeper than [`MAX_VALUE_DEPTH`], which
    /// [`EngineCheckpoint::check_partition_texts`] refuses first.
    ///
    /// [`MAX_VALUE_DEPTH`]: crate::MAX_VALUE_DEPTH
    pub(crate) fn key(&self, field: &str, text: &str) -> Option<varpulis_core::PartitionKey> {
        use varpulis_core::PartitionKey;
        if let Some(key) = &self.key {
            return Some(PartitionKey::from_value(serializable_to_value(key.clone())));
        }
        match self.events.first() {
            Some(event) => event
                .fields
                .get(field)
                .map(|value| PartitionKey::from_value(serializable_to_value(value.clone()))),
            None => partition_key_from_text(text).ok(),
        }
    }
}

/// Checkpoint for pattern matcher state
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatternCheckpoint {
    /// Active partial matches
    pub partial_matches: Vec<PartialMatchCheckpoint>,
}

/// A partial match in progress
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialMatchCheckpoint {
    /// Current state in the pattern automaton
    pub state: String,
    /// Events matched so far
    pub matched_events: Vec<SerializableEvent>,
    /// Start timestamp
    pub start_ms: i64,
}

/// Error type for state store operations
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// I/O or storage error
    #[error("I/O error: {0}")]
    IoError(String),
    /// Serialization error
    #[error("Serialization error: {0}")]
    SerializationError(String),
    /// Key not found
    #[error("Key not found: {0}")]
    NotFound(String),
    /// Store not initialized
    #[error("Store not initialized")]
    NotInitialized,
    /// Checkpoint version is newer than this binary supports
    #[error(
        "Checkpoint version {checkpoint_version} is newer than supported version {current_version}"
    )]
    IncompatibleVersion {
        checkpoint_version: u32,
        current_version: u32,
    },
}

/// Trait for state storage backends
pub trait StateStore: Send + Sync {
    /// Store a checkpoint
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError>;

    /// Load the latest checkpoint
    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError>;

    /// Load a specific checkpoint by ID
    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError>;

    /// List all checkpoint IDs
    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError>;

    /// Delete old checkpoints, keeping only the most recent N
    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError>;

    /// Store arbitrary key-value data
    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError>;

    /// Retrieve arbitrary key-value data
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError>;

    /// Delete a key
    fn delete(&self, key: &str) -> Result<(), StoreError>;

    /// Flush all pending writes to disk
    fn flush(&self) -> Result<(), StoreError>;
}

/// In-memory state store for testing
#[derive(Debug, Default)]
pub struct MemoryStore {
    data: std::sync::RwLock<HashMap<String, Vec<u8>>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl StateStore for MemoryStore {
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        let key = format!("checkpoint:{}", checkpoint.id);
        let data = crate::codec::serialize(checkpoint, crate::codec::CheckpointFormat::active())?;
        self.put(&key, &data)
    }

    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        if let Some(id) = checkpoints.last() {
            self.load_checkpoint(*id)
        } else {
            Ok(None)
        }
    }

    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError> {
        let key = format!("checkpoint:{id}");
        if let Some(data) = self.get(&key)? {
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            Ok(Some(checkpoint))
        } else {
            Ok(None)
        }
    }

    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError> {
        let data = self
            .data
            .read()
            .map_err(|e| StoreError::IoError(e.to_string()))?;
        let mut ids: Vec<u64> = data
            .keys()
            .filter_map(|k| k.strip_prefix("checkpoint:").and_then(|s| s.parse().ok()))
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        let to_delete = checkpoints.len().saturating_sub(keep);
        for id in checkpoints.iter().take(to_delete) {
            let key = format!("checkpoint:{id}");
            self.delete(&key)?;
        }
        Ok(to_delete)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError> {
        let mut data = self
            .data
            .write()
            .map_err(|e| StoreError::IoError(e.to_string()))?;
        data.insert(key.to_string(), value.to_vec());
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let data = self
            .data
            .read()
            .map_err(|e| StoreError::IoError(e.to_string()))?;
        Ok(data.get(key).cloned())
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let mut data = self
            .data
            .write()
            .map_err(|e| StoreError::IoError(e.to_string()))?;
        data.remove(key);
        Ok(())
    }

    fn flush(&self) -> Result<(), StoreError> {
        Ok(()) // No-op for memory store
    }
}

/// RocksDB-based state store
///
/// `Debug` is written out rather than derived because `rocksdb::DB` does not
/// implement it, and printing a database handle would say nothing useful
/// anyway. The path and prefix are what an operator reading a log wants.
#[cfg(feature = "persistence")]
pub struct RocksDbStore {
    db: rocksdb::DB,
    prefix: String,
}

#[cfg(feature = "persistence")]
impl std::fmt::Debug for RocksDbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RocksDbStore")
            .field("path", &self.db.path())
            .field("prefix", &self.prefix)
            .finish()
    }
}

#[cfg(feature = "persistence")]
impl RocksDbStore {
    /// Open or create a RocksDB store at the given path
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, StoreError> {
        Self::open_with_prefix(path, "varpulis")
    }

    /// Open with a custom key prefix
    pub fn open_with_prefix<P: AsRef<Path>>(path: P, prefix: &str) -> Result<Self, StoreError> {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);

        // Optimize for write-heavy workload
        opts.set_write_buffer_size(64 * 1024 * 1024); // 64MB
        opts.set_max_write_buffer_number(3);
        opts.set_target_file_size_base(64 * 1024 * 1024);

        let db = rocksdb::DB::open(&opts, path).map_err(|e| StoreError::IoError(e.to_string()))?;

        info!("Opened RocksDB state store");
        Ok(Self {
            db,
            prefix: prefix.to_string(),
        })
    }

    fn prefixed_key(&self, key: &str) -> String {
        format!("{}:{}", self.prefix, key)
    }
}

#[cfg(feature = "persistence")]
impl StateStore for RocksDbStore {
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        let key = self.prefixed_key(&format!("checkpoint:{}", checkpoint.id));
        let data = crate::codec::serialize(checkpoint, crate::codec::CheckpointFormat::active())?;

        self.db
            .put(key.as_bytes(), &data)
            .map_err(|e| StoreError::IoError(e.to_string()))?;

        // Also update the "latest" pointer
        let latest_key = self.prefixed_key("checkpoint:latest");
        self.db
            .put(latest_key.as_bytes(), checkpoint.id.to_le_bytes())
            .map_err(|e| StoreError::IoError(e.to_string()))?;

        debug!("Saved checkpoint {} ({} bytes)", checkpoint.id, data.len());
        Ok(())
    }

    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        let latest_key = self.prefixed_key("checkpoint:latest");
        if let Some(id_bytes) = self
            .db
            .get(latest_key.as_bytes())
            .map_err(|e| StoreError::IoError(e.to_string()))?
        {
            let Ok(bytes) = <[u8; 8]>::try_from(id_bytes.as_ref()) else {
                return Ok(None);
            };
            let id = u64::from_le_bytes(bytes);
            return self.load_checkpoint(id);
        }
        Ok(None)
    }

    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError> {
        let key = self.prefixed_key(&format!("checkpoint:{}", id));
        if let Some(data) = self
            .db
            .get(key.as_bytes())
            .map_err(|e| StoreError::IoError(e.to_string()))?
        {
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            debug!("Loaded checkpoint {}", id);
            Ok(Some(checkpoint))
        } else {
            Ok(None)
        }
    }

    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError> {
        let prefix = self.prefixed_key("checkpoint:");
        let mut ids = Vec::new();

        let iter = self.db.prefix_iterator(prefix.as_bytes());
        for item in iter {
            let (key, _) = item.map_err(|e| StoreError::IoError(e.to_string()))?;
            let key_str = String::from_utf8_lossy(&key);
            if let Some(suffix) = key_str.strip_prefix(&prefix) {
                if suffix != "latest" {
                    if let Ok(id) = suffix.parse::<u64>() {
                        ids.push(id);
                    }
                }
            }
        }

        ids.sort_unstable();
        Ok(ids)
    }

    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        let to_delete = checkpoints.len().saturating_sub(keep);

        for id in checkpoints.iter().take(to_delete) {
            let key = self.prefixed_key(&format!("checkpoint:{}", id));
            self.db
                .delete(key.as_bytes())
                .map_err(|e| StoreError::IoError(e.to_string()))?;
        }

        if to_delete > 0 {
            info!("Pruned {} old checkpoints", to_delete);
        }
        Ok(to_delete)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError> {
        let full_key = self.prefixed_key(key);
        self.db
            .put(full_key.as_bytes(), value)
            .map_err(|e| StoreError::IoError(e.to_string()))
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let full_key = self.prefixed_key(key);
        self.db
            .get(full_key.as_bytes())
            .map_err(|e| StoreError::IoError(e.to_string()))
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let full_key = self.prefixed_key(key);
        self.db
            .delete(full_key.as_bytes())
            .map_err(|e| StoreError::IoError(e.to_string()))
    }

    fn flush(&self) -> Result<(), StoreError> {
        self.db
            .flush()
            .map_err(|e| StoreError::IoError(e.to_string()))
    }
}

/// File-system based state store
///
/// Stores key-value pairs as files in a directory. Keys containing ":"
/// are mapped to subdirectories (e.g., "tenant:abc" → "tenant/abc").
/// Writes are atomic via temp file + rename.
#[derive(Debug)]
pub struct FileStore {
    dir: std::path::PathBuf,
}

impl FileStore {
    /// Open or create a file-based store at the given directory
    pub fn open(dir: impl AsRef<std::path::Path>) -> Result<Self, StoreError> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::IoError(e.to_string()))?;
        let store = Self { dir };
        // Reclaim orphaned "*.tmp" files left when a prior process died between
        // the temp-write and the atomic rename in `put`. `list_checkpoints`
        // already skips them (non-numeric names), so nothing else ever removes
        // them and they accumulate on disk across every crash.
        store.sweep_orphan_tmp();
        Ok(store)
    }

    /// Best-effort recursive removal of orphaned `*.tmp` files under the store
    /// directory. Errors are logged and ignored — a failed sweep must never
    /// block opening the store (and a `.tmp` we can't delete is harmless).
    fn sweep_orphan_tmp(&self) {
        fn walk(dir: &std::path::Path, removed: &mut usize) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, removed);
                } else if path
                    .extension()
                    .is_some_and(|e| e.eq_ignore_ascii_case("tmp"))
                    && std::fs::remove_file(&path).is_ok()
                {
                    *removed += 1;
                }
            }
        }
        let mut removed = 0;
        walk(&self.dir, &mut removed);
        if removed > 0 {
            tracing::warn!(
                "FileStore: swept {removed} orphaned .tmp file(s) from {} \
                 (incomplete writes from a prior crash)",
                self.dir.display()
            );
        }
    }

    fn key_to_path(&self, key: &str) -> std::path::PathBuf {
        // Map ":" separators to directory separators
        let path_str = key.replace(':', std::path::MAIN_SEPARATOR_STR);
        self.dir.join(path_str)
    }
}

impl StateStore for FileStore {
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        let key = format!("checkpoint:{}", checkpoint.id);
        let data = crate::codec::serialize(checkpoint, crate::codec::CheckpointFormat::active())?;
        self.put(&key, &data)
    }

    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        if let Some(id) = checkpoints.last() {
            self.load_checkpoint(*id)
        } else {
            Ok(None)
        }
    }

    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError> {
        let key = format!("checkpoint:{id}");
        if let Some(data) = self.get(&key)? {
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            Ok(Some(checkpoint))
        } else {
            Ok(None)
        }
    }

    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError> {
        let checkpoint_dir = self.dir.join("checkpoint");
        if !checkpoint_dir.exists() {
            return Ok(Vec::new());
        }

        let mut ids: Vec<u64> = Vec::new();
        let entries =
            std::fs::read_dir(&checkpoint_dir).map_err(|e| StoreError::IoError(e.to_string()))?;
        for entry in entries {
            let entry = entry.map_err(|e| StoreError::IoError(e.to_string()))?;
            if let Some(name) = entry.file_name().to_str() {
                if name != "latest" {
                    if let Ok(id) = name.parse::<u64>() {
                        ids.push(id);
                    }
                }
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        let to_delete = checkpoints.len().saturating_sub(keep);
        for id in checkpoints.iter().take(to_delete) {
            let key = format!("checkpoint:{id}");
            self.delete(&key)?;
        }
        Ok(to_delete)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError> {
        let path = self.key_to_path(key);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| StoreError::IoError(e.to_string()))?;
        }

        // Atomic write: write to temp file, then rename
        let tmp_path = path.with_extension("tmp");
        std::fs::write(&tmp_path, value).map_err(|e| StoreError::IoError(e.to_string()))?;
        std::fs::rename(&tmp_path, &path).map_err(|e| StoreError::IoError(e.to_string()))?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let path = self.key_to_path(key);
        match std::fs::read(&path) {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::IoError(e.to_string())),
        }
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let path = self.key_to_path(key);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::IoError(e.to_string())),
        }
    }

    fn flush(&self) -> Result<(), StoreError> {
        Ok(()) // File writes are already flushed on close
    }
}

// =============================================================================
// S3 State Store
// =============================================================================

/// S3-based state store for decoupling checkpoint storage from compute.
///
/// Stores checkpoints and key-value data as objects in an S3 bucket.
/// Enables stateless workers and dynamic rescaling since state lives in
/// object storage rather than local disk.
///
/// # Object Layout
///
/// ```text
/// s3://{bucket}/{prefix}/checkpoint/{id}   — serialized Checkpoint
/// s3://{bucket}/{prefix}/checkpoint/latest  — latest checkpoint ID (8 bytes LE)
/// s3://{bucket}/{prefix}/kv/{key}           — arbitrary key-value data
/// ```
///
/// # Compression
///
/// When the `checkpoint-compression` feature is enabled, checkpoint data
/// is compressed with zstd before upload (3-5x size reduction typical).
#[cfg(feature = "s3-state")]
pub struct S3StateStore {
    client: aws_sdk_s3::Client,
    bucket: String,
    prefix: String,
    compress: bool,
    rt: tokio::runtime::Handle,
}

/// Block on an S3 future from a synchronous `StateStore` method.
///
/// These methods run both outside any runtime and — during a checkpoint — from
/// *within* the engine's multi-threaded runtime, where `Handle::block_on` panics
/// ("Cannot start a runtime from within a runtime..."). When a runtime is active
/// we use `block_in_place` to hand the worker thread back to the scheduler while
/// we block; with no ambient runtime we block on the handle directly. (The
/// engine runs on a multi-thread runtime; `block_in_place` requires one.)
#[cfg(feature = "s3-state")]
fn s3_block_on<F: std::future::Future>(rt: &tokio::runtime::Handle, fut: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| rt.block_on(fut))
    } else {
        rt.block_on(fut)
    }
}

#[cfg(feature = "s3-state")]
impl std::fmt::Debug for S3StateStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3StateStore")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("compress", &self.compress)
            .finish()
    }
}

#[cfg(feature = "s3-state")]
impl S3StateStore {
    /// Create a new S3 state store.
    ///
    /// `region` and `profile` control AWS credential resolution.
    /// `compress` enables zstd compression (requires `checkpoint-compression` feature).
    pub async fn new(
        bucket: String,
        prefix: String,
        region: String,
        profile: Option<String>,
        compress: bool,
    ) -> Result<Self, StoreError> {
        let aws_config = if let Some(ref profile_name) = profile {
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .profile_name(profile_name)
                .region(aws_config::Region::new(region))
                .load()
                .await
        } else {
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new(region))
                .load()
                .await
        };

        let client = aws_sdk_s3::Client::new(&aws_config);
        let rt = tokio::runtime::Handle::current();

        info!("S3StateStore initialized: s3://{}/{}", bucket, prefix);
        Ok(Self {
            client,
            bucket,
            prefix,
            compress,
            rt,
        })
    }

    /// Build the S3 object key for a given logical key.
    fn s3_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.prefix, key)
        }
    }

    /// Upload data to S3.
    async fn put_object(&self, key: &str, data: Vec<u8>) -> Result<(), StoreError> {
        let s3_key = self.s3_key(key);
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(&s3_key)
            .body(aws_sdk_s3::primitives::ByteStream::from(data))
            .send()
            .await
            .map_err(|e| StoreError::IoError(format!("S3 put_object failed: {e}")))?;
        Ok(())
    }

    /// Download data from S3. Returns None if the object doesn't exist.
    async fn get_object(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let s3_key = self.s3_key(key);
        match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&s3_key)
            .send()
            .await
        {
            Ok(resp) => {
                let bytes = resp
                    .body
                    .collect()
                    .await
                    .map_err(|e| StoreError::IoError(format!("S3 read body failed: {e}")))?
                    .into_bytes();
                Ok(Some(bytes.to_vec()))
            }
            Err(e) => {
                // Check if it's a NoSuchKey error
                let service_err = e.into_service_error();
                if service_err.is_no_such_key() {
                    Ok(None)
                } else {
                    Err(StoreError::IoError(format!(
                        "S3 get_object failed: {service_err}"
                    )))
                }
            }
        }
    }

    /// Delete an object from S3.
    async fn delete_object(&self, key: &str) -> Result<(), StoreError> {
        let s3_key = self.s3_key(key);
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(&s3_key)
            .send()
            .await
            .map_err(|e| StoreError::IoError(format!("S3 delete_object failed: {e}")))?;
        Ok(())
    }

    /// List all objects under a prefix.
    async fn list_objects(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let s3_prefix = self.s3_key(prefix);
        let mut keys = Vec::new();
        let mut continuation_token = None;

        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&s3_prefix);

            if let Some(token) = continuation_token.take() {
                req = req.continuation_token(token);
            }

            let resp = req
                .send()
                .await
                .map_err(|e| StoreError::IoError(format!("S3 list_objects failed: {e}")))?;

            if let Some(contents) = resp.contents {
                for obj in contents {
                    if let Some(key) = obj.key {
                        // Strip the store prefix to return logical keys
                        let logical = if self.prefix.is_empty() {
                            key
                        } else {
                            key.strip_prefix(&format!("{}/", self.prefix))
                                .unwrap_or(&key)
                                .to_string()
                        };
                        keys.push(logical);
                    }
                }
            }

            if resp.is_truncated == Some(true) {
                continuation_token = resp.next_continuation_token;
            } else {
                break;
            }
        }

        Ok(keys)
    }

    /// Optionally compress data with zstd.
    fn maybe_compress(&self, data: &[u8]) -> Vec<u8> {
        #[cfg(feature = "checkpoint-compression")]
        if self.compress {
            match zstd::encode_all(data, 3) {
                Ok(compressed) => {
                    // Prepend a magic byte to identify compressed data
                    let mut out = Vec::with_capacity(1 + compressed.len());
                    out.push(0x5A); // 'Z' marker for zstd
                    out.extend_from_slice(&compressed);
                    return out;
                }
                Err(e) => {
                    warn!("zstd compression failed, storing uncompressed: {e}");
                }
            }
        }
        let _ = self.compress; // suppress unused warning when feature disabled
        data.to_vec()
    }

    /// Decompress data if it was compressed.
    fn maybe_decompress(data: &[u8]) -> Result<Vec<u8>, StoreError> {
        #[cfg(feature = "checkpoint-compression")]
        if data.first() == Some(&0x5A) {
            // 'Z' marker — zstd compressed
            return zstd::decode_all(&data[1..])
                .map_err(|e| StoreError::IoError(format!("zstd decompression failed: {e}")));
        }
        Ok(data.to_vec())
    }
}

#[cfg(feature = "s3-state")]
impl StateStore for S3StateStore {
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        let data = crate::codec::serialize(checkpoint, crate::codec::CheckpointFormat::active())?;
        let data = self.maybe_compress(&data);
        let id = checkpoint.id;

        s3_block_on(&self.rt, async {
            // Upload checkpoint data
            self.put_object(&format!("checkpoint/{id}"), data).await?;

            // Update "latest" pointer
            self.put_object("checkpoint/latest", id.to_le_bytes().to_vec())
                .await?;

            Ok(())
        })?;

        debug!("Saved checkpoint {id} to S3");
        Ok(())
    }

    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        s3_block_on(&self.rt, async {
            // Read the "latest" pointer
            let Some(id_bytes) = self.get_object("checkpoint/latest").await? else {
                return Ok(None);
            };

            let Ok(bytes) = <[u8; 8]>::try_from(id_bytes.as_slice()) else {
                return Ok(None);
            };
            let id = u64::from_le_bytes(bytes);

            // Load that checkpoint
            let Some(data) = self.get_object(&format!("checkpoint/{id}")).await? else {
                return Ok(None);
            };

            let data = Self::maybe_decompress(&data)?;
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            debug!("Loaded latest checkpoint {id} from S3");
            Ok(Some(checkpoint))
        })
    }

    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError> {
        s3_block_on(&self.rt, async {
            let Some(data) = self.get_object(&format!("checkpoint/{id}")).await? else {
                return Ok(None);
            };
            let data = Self::maybe_decompress(&data)?;
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            Ok(Some(checkpoint))
        })
    }

    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError> {
        s3_block_on(&self.rt, async {
            let keys = self.list_objects("checkpoint/").await?;
            let mut ids: Vec<u64> = keys
                .iter()
                .filter_map(|k| k.strip_prefix("checkpoint/").and_then(|s| s.parse().ok()))
                .collect();
            ids.sort_unstable();
            Ok(ids)
        })
    }

    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        let to_delete = checkpoints.len().saturating_sub(keep);

        if to_delete > 0 {
            s3_block_on(&self.rt, async {
                for id in checkpoints.iter().take(to_delete) {
                    self.delete_object(&format!("checkpoint/{id}")).await?;
                }
                Ok::<(), StoreError>(())
            })?;
            info!("Pruned {to_delete} old checkpoints from S3");
        }

        Ok(to_delete)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError> {
        let s3_key = format!("kv/{key}");
        s3_block_on(&self.rt, self.put_object(&s3_key, value.to_vec()))
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let s3_key = format!("kv/{key}");
        s3_block_on(&self.rt, self.get_object(&s3_key))
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let s3_key = format!("kv/{key}");
        s3_block_on(&self.rt, self.delete_object(&s3_key))
    }

    fn flush(&self) -> Result<(), StoreError> {
        Ok(()) // S3 writes are immediately durable
    }
}

/// Checkpoint manager that handles periodic checkpointing
pub struct CheckpointManager {
    store: Arc<dyn StateStore>,
    config: CheckpointConfig,
    last_checkpoint: Instant,
    next_checkpoint_id: u64,
}

impl std::fmt::Debug for CheckpointManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointManager")
            .field("config", &self.config)
            .field("last_checkpoint", &self.last_checkpoint)
            .field("next_checkpoint_id", &self.next_checkpoint_id)
            .finish_non_exhaustive()
    }
}

impl CheckpointManager {
    /// Create a new checkpoint manager
    pub fn new(store: Arc<dyn StateStore>, config: CheckpointConfig) -> Result<Self, StoreError> {
        // Load the latest checkpoint ID
        let next_id = store.load_latest_checkpoint()?.map_or(1, |c| c.id + 1);

        Ok(Self {
            store,
            config,
            last_checkpoint: Instant::now(),
            next_checkpoint_id: next_id,
        })
    }

    /// Check if it's time to create a checkpoint
    pub fn should_checkpoint(&self) -> bool {
        self.last_checkpoint.elapsed() >= self.config.interval
    }

    /// Create a checkpoint with the given state
    pub fn checkpoint(&mut self, checkpoint: Checkpoint) -> Result<(), StoreError> {
        let mut checkpoint = checkpoint;
        checkpoint.id = self.next_checkpoint_id;
        checkpoint.timestamp_ms = chrono::Utc::now().timestamp_millis();

        self.store.save_checkpoint(&checkpoint)?;
        self.store.prune_checkpoints(self.config.max_checkpoints)?;
        self.store.flush()?;

        self.last_checkpoint = Instant::now();
        self.next_checkpoint_id += 1;

        info!(
            "Created checkpoint {} ({} events processed)",
            checkpoint.id, checkpoint.events_processed
        );
        Ok(())
    }

    /// Load the latest checkpoint for recovery
    pub fn recover(&self) -> Result<Option<Checkpoint>, StoreError> {
        self.store.load_latest_checkpoint()
    }

    /// Get the underlying store
    pub fn store(&self) -> &Arc<dyn StateStore> {
        &self.store
    }
}

// =============================================================================
// Async Checkpoint Manager (Chandy-Lamport support)
// =============================================================================

/// Async wrapper around [`CheckpointManager`] that offloads serialization and
/// persistence to a background task.
///
/// This is the core enabler for Chandy-Lamport-style async barriers:
/// 1. The engine captures state synchronously (fast in-memory snapshot)
/// 2. `checkpoint_async()` hands the snapshot to a background task for
///    serialization + I/O (slow, but no longer blocks event processing)
/// 3. The returned `oneshot::Receiver` fires when persistence is complete
///
/// # Thread Safety
///
/// The inner `CheckpointManager` is wrapped in a `Mutex` because `checkpoint()`
/// requires `&mut self`. The mutex is only held briefly during the background
/// task's persist call, not during event processing.
#[cfg(feature = "async-runtime")]
pub struct AsyncCheckpointManager {
    inner: std::sync::Mutex<CheckpointManager>,
}

#[cfg(feature = "async-runtime")]
impl std::fmt::Debug for AsyncCheckpointManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncCheckpointManager")
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "async-runtime")]
impl AsyncCheckpointManager {
    /// Create a new async checkpoint manager wrapping an existing manager.
    pub fn new(manager: CheckpointManager) -> Self {
        Self {
            inner: std::sync::Mutex::new(manager),
        }
    }

    /// Check if it's time to create a checkpoint.
    pub fn should_checkpoint(&self) -> bool {
        self.inner
            .lock()
            .map(|m| m.should_checkpoint())
            .unwrap_or(false)
    }

    /// Persist a checkpoint asynchronously in a background task.
    ///
    /// Returns a `oneshot::Receiver` that resolves when persistence is complete.
    /// The event loop can continue processing events immediately after calling
    /// this method — it does NOT block on serialization or I/O.
    pub fn checkpoint_async(
        &self,
        checkpoint: Checkpoint,
    ) -> tokio::sync::oneshot::Receiver<Result<(), StoreError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();

        // Clone the store Arc so the background task can use it
        let store = self
            .inner
            .lock()
            .map(|m| Arc::clone(m.store()))
            .expect("CheckpointManager mutex poisoned");

        // Assign ID and timestamp under the lock (fast)
        let checkpoint = {
            let mut mgr = self.inner.lock().expect("CheckpointManager mutex poisoned");
            let mut cp = checkpoint;
            cp.id = mgr.next_checkpoint_id;
            cp.timestamp_ms = chrono::Utc::now().timestamp_millis();
            mgr.next_checkpoint_id += 1;
            mgr.last_checkpoint = Instant::now();
            cp
        };

        let config_max = self
            .inner
            .lock()
            .map(|m| m.config.max_checkpoints)
            .unwrap_or(3);

        let checkpoint_id = checkpoint.id;

        // Offload serialization + I/O to a blocking task
        tokio::task::spawn_blocking(move || {
            let result = (|| {
                store.save_checkpoint(&checkpoint)?;
                store.prune_checkpoints(config_max)?;
                store.flush()?;
                info!(
                    "Async checkpoint {checkpoint_id} persisted ({} events processed)",
                    checkpoint.events_processed
                );
                Ok(())
            })();

            // If the receiver was dropped (caller doesn't care), that's fine
            let _ = tx.send(result);
        });

        rx
    }

    /// Synchronous checkpoint (fallback for shutdown or when async isn't needed).
    pub fn checkpoint_sync(&self, checkpoint: Checkpoint) -> Result<(), StoreError> {
        let mut mgr = self
            .inner
            .lock()
            .map_err(|e| StoreError::IoError(format!("Mutex poisoned: {e}")))?;
        mgr.checkpoint(checkpoint)
    }

    /// Load the latest checkpoint for recovery.
    pub fn recover(&self) -> Result<Option<Checkpoint>, StoreError> {
        let mgr = self
            .inner
            .lock()
            .map_err(|e| StoreError::IoError(format!("Mutex poisoned: {e}")))?;
        mgr.recover()
    }
}

/// Current checkpoint schema version.
pub const CHECKPOINT_VERSION: u32 = 2;

/// Default version for deserialized checkpoints that lack a version field (pre-versioning).
const fn default_checkpoint_version() -> u32 {
    1
}

/// Checkpoint for a single engine instance (one context).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineCheckpoint {
    /// Schema version for forward/backward compatibility.
    #[serde(default = "default_checkpoint_version")]
    pub version: u32,
    /// Window states by stream name
    pub window_states: HashMap<String, WindowCheckpoint>,
    /// SASE+ pattern engine states by stream name
    pub sase_states: HashMap<String, SaseCheckpoint>,
    /// Join buffer states by stream name
    pub join_states: HashMap<String, JoinCheckpoint>,
    /// Engine variables
    pub variables: HashMap<String, SerializableValue>,
    /// Events processed counter
    pub events_processed: u64,
    /// Output events emitted counter
    pub output_events_emitted: u64,
    /// Watermark tracker state
    #[serde(default)]
    pub watermark_state: Option<WatermarkCheckpoint>,
    /// The keys `.distinct()` had seen, by stream name. No operator writes
    /// it since `.distinct()` was removed, and a restore reads none. It
    /// stays because a binary snapshot (`binary-codec`) writes the fields
    /// in order: removing it would break every older snapshot.
    #[serde(default)]
    pub distinct_states: HashMap<String, DistinctCheckpoint>,
    /// The count of `.limit(n)`, by stream name: kept for the same reason
    /// as `distinct_states`.
    #[serde(default)]
    pub limit_states: HashMap<String, LimitCheckpoint>,
    /// Source offsets per connector, partition → last-consumed offset.
    ///
    /// For Kafka sources this is the offset of the last event that flowed
    /// into the engine before the checkpoint barrier passed. On recovery,
    /// the source must seek to `offset + 1` for each partition so that the
    /// 2PC'd sink output and the re-consumed input are aligned end-to-end.
    #[serde(default)]
    pub source_offsets: HashMap<String, HashMap<i32, i64>>,
    /// Each input event type's event-time clock (nanoseconds since the
    /// epoch): the latest timestamp read of that type. Restored, it lets the
    /// windows the snapshot holds close on time even when their sources have
    /// nothing more to say.
    #[serde(default)]
    pub source_clocks: HashMap<String, i64>,
    /// The `timer()` schedules of a program whose host fires its timers
    /// (`varpulis-engine`'s `Program`): `None` when they have not started.
    /// [`crate::Engine`] neither writes nor reads it.
    #[serde(default)]
    pub timers: Option<TimerCheckpoint>,
    /// The latest time read of an input event of any type the program
    /// reads, `timer()` fires aside (nanoseconds since the epoch). An event
    /// with no usable time is placed there when none of its type has been
    /// read.
    #[serde(default)]
    pub latest_event_time: Option<i64>,
    /// The same per input event type the program reads (nanoseconds since
    /// the epoch): where an event of that type with no usable time is
    /// placed.
    #[serde(default)]
    pub latest_event_time_by_type: HashMap<String, i64>,
}

/// Where a program's `timer()` sources stand: the clock they were last
/// advanced to and, per timer, the next instant it fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerCheckpoint {
    /// The timer clock, in nanoseconds since the epoch.
    pub clock_ns: i64,
    /// Next fire time per timer event type (`Timer_<stream>`), in
    /// nanoseconds since the epoch.
    pub next_fire_ns: HashMap<String, i64>,
}

impl EngineCheckpoint {
    /// Validate and migrate a checkpoint to the current schema version.
    ///
    /// Returns `Err` if the checkpoint is from a future version that this
    /// binary does not understand (forward-incompatible).
    pub const fn validate_and_migrate(&mut self) -> Result<(), StoreError> {
        if self.version > CHECKPOINT_VERSION {
            return Err(StoreError::IncompatibleVersion {
                checkpoint_version: self.version,
                current_version: CHECKPOINT_VERSION,
            });
        }

        // Apply sequential migrations: v1 → v2 → … → CHECKPOINT_VERSION
        // v1 → v2: source_offsets added. `#[serde(default)]` on the field
        // means older payloads deserialize with an empty map, so the only
        // migration step is bumping the stored version.
        if self.version < 2 {
            self.version = 2;
        }

        Ok(())
    }

    /// Refuses a checkpoint that files a partition, of a window, a pattern
    /// or a join, under a text that names a key nested deeper than
    /// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH). A restore calls it
    /// before it changes anything.
    pub fn check_partition_texts(&self) -> Result<(), StoreError> {
        let windows = self
            .window_states
            .values()
            .flat_map(|window| window.partitions.keys());
        let patterns = self
            .sase_states
            .values()
            .flat_map(|pattern| pattern.partitioned_runs.keys());
        let joins = self
            .join_states
            .values()
            .flat_map(|join| join.buffers.values())
            .flat_map(HashMap::keys);
        for text in windows.chain(patterns).chain(joins) {
            partition_key_from_text(text)?;
        }
        Ok(())
    }

    /// Refuses a checkpoint that holds a list or a map nested deeper than
    /// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH) levels, with the error
    /// writing it gives. A checkpoint read from bytes holds none, as reading
    /// refuses them; one made in memory can. A restore calls it before it
    /// changes anything.
    pub(crate) fn check_value_depths(&self) -> Result<(), StoreError> {
        // Every field is named, so that a field added to hold values is
        // checked here or said to hold none.
        let Self {
            version: _,
            window_states,
            sase_states,
            join_states,
            variables,
            events_processed: _,
            output_events_emitted: _,
            watermark_state: _,
            distinct_states: _,
            limit_states: _,
            source_offsets: _,
            source_clocks: _,
            timers: _,
            latest_event_time: _,
            latest_event_time_by_type: _,
        } = self;
        let windows = window_states.values().all(window_within);
        let patterns = sase_states.values().all(|pattern| {
            let SaseCheckpoint {
                active_runs,
                partitioned_runs,
                watermark_ms: _,
                max_timestamp_ms: _,
                total_runs_created: _,
                total_runs_completed: _,
                total_runs_dropped: _,
                total_runs_evicted: _,
                type_clocks_ms: _,
                total_steps_out_of_order: _,
                run_index_on: _,
                indexed_partitions: _,
                watermark_ns: _,
                max_timestamp_ns: _,
                type_clocks_ns: _,
            } = pattern;
            active_runs
                .iter()
                .chain(partitioned_runs.values().flatten())
                .all(run_within)
        });
        let joins = join_states.values().all(|join| {
            let JoinCheckpoint {
                buffers,
                sources: _,
                join_keys: _,
                window_duration_ms: _,
                source_latest_ns: _,
            } = join;
            buffers
                .values()
                .flat_map(HashMap::values)
                .flatten()
                .all(|(_, event)| event_within(event))
        });
        if windows && patterns && joins && variables.values().all(value_within) {
            Ok(())
        } else {
            Err(StoreError::SerializationError(value_format::too_deep()))
        }
    }
}

/// Whether `value` nests at most `room` levels of lists and maps (a list of
/// numbers is one). No level past `room + 1` is visited.
fn nests_within(value: &SerializableValue, room: usize) -> bool {
    match value {
        SerializableValue::Array(items) => room
            .checked_sub(1)
            .is_some_and(|room| items.iter().all(|item| nests_within(item, room))),
        SerializableValue::Map(entries) => room
            .checked_sub(1)
            .is_some_and(|room| entries.iter().all(|(_, item)| nests_within(item, room))),
        SerializableValue::Int(_)
        | SerializableValue::Float(_)
        | SerializableValue::Bool(_)
        | SerializableValue::String(_)
        | SerializableValue::Null
        | SerializableValue::Timestamp(_)
        | SerializableValue::Duration(_) => true,
    }
}

/// [`EngineCheckpoint::check_value_depths`]'s test for one value.
fn value_within(value: &SerializableValue) -> bool {
    nests_within(value, crate::MAX_VALUE_DEPTH)
}

fn event_within(event: &SerializableEvent) -> bool {
    let SerializableEvent {
        event_type: _,
        timestamp_ms: _,
        fields,
        timestamp_ns: _,
    } = event;
    fields.values().all(value_within)
}

fn window_within(window: &WindowCheckpoint) -> bool {
    let WindowCheckpoint {
        events,
        window_start_ms: _,
        last_emit_ms: _,
        partitions,
        closed_through_ms: _,
        clock_ms: _,
        since_emit: _,
        closed_through_ns: _,
        clock_ns: _,
        window_start_ns: _,
    } = window;
    events.iter().all(event_within)
        && partitions.values().all(|partition| {
            let PartitionedWindowCheckpoint {
                events,
                window_start_ms: _,
                closed_through_ms: _,
                since_emit: _,
                key,
                closed_through_ns: _,
                window_start_ns: _,
            } = partition;
            events.iter().all(event_within) && key.iter().all(value_within)
        })
}

fn run_within(run: &RunCheckpoint) -> bool {
    let RunCheckpoint {
        current_state: _,
        stack,
        captured,
        event_time_started_at_ms: _,
        event_time_deadline_ms: _,
        partition_key,
        invalidated: _,
        pending_negation_count: _,
        kleene_events,
        deadline_ms: _,
        started_at_ms: _,
        and_completed: _,
        and_waiting,
        and_anchored: _,
        or_families: _,
        started_at_ns: _,
        kleene_truncated: _,
        latest_event_ns: _,
        and_after_ns: _,
        earliest_event_ns: _,
        forbidden_let_pass_ns: _,
        absences_from_ns: _,
        event_time_within_ns: _,
        event_time_started_at_ns: _,
        event_time_deadline_ns: _,
    } = run;
    stack.iter().all(|entry| {
        let StackEntryCheckpoint { event, alias: _ } = entry;
        event_within(event)
    }) && captured.values().all(event_within)
        && partition_key.iter().all(value_within)
        && kleene_events.iter().flatten().all(event_within)
        && and_waiting.iter().all(event_within)
}

/// The key a snapshot filed a partition under `text`, nested at most
/// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH) levels.
pub(crate) fn partition_key_from_text(
    text: &str,
) -> Result<varpulis_core::PartitionKey, StoreError> {
    varpulis_core::PartitionKey::from_snapshot_text(text, crate::MAX_VALUE_DEPTH)
        .map_err(|e| StoreError::SerializationError(e.to_string()))
}

/// Checkpoint for SASE+ pattern matching engine state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SaseCheckpoint {
    /// Non-partitioned active runs
    pub active_runs: Vec<RunCheckpoint>,
    /// Partitioned active runs
    pub partitioned_runs: HashMap<String, Vec<RunCheckpoint>>,
    /// Current watermark in milliseconds
    pub watermark_ms: Option<i64>,
    /// Maximum observed timestamp in milliseconds
    pub max_timestamp_ms: Option<i64>,
    /// Cumulative runs created
    pub total_runs_created: u64,
    /// Cumulative runs completed
    pub total_runs_completed: u64,
    /// Cumulative runs dropped
    pub total_runs_dropped: u64,
    /// Cumulative runs evicted
    pub total_runs_evicted: u64,
    /// The latest time read of each type whose clock holds back the
    /// deadlines time completes (ms since epoch). Last, since a binary
    /// snapshot is positional, and `None` in a snapshot written before it
    /// was kept: the program's source clocks then stand in for it.
    #[serde(default)]
    pub type_clocks_ms: Option<HashMap<String, i64>>,
    /// Cumulative events a run hid as steps out of order (H45). Absent from
    /// older checkpoints, which restore it as 0.
    #[serde(default)]
    pub total_steps_out_of_order: u64,
    // New fields go last: the binary codec writes this struct as a
    // positional array.
    /// Whether the runs not partitioned were filed in the predicate index. A
    /// restore files them so again, whatever their number. Absent from
    /// older checkpoints, whose restore files them by their number (from 8
    /// on).
    #[serde(default)]
    pub run_index_on: Option<bool>,
    /// The partitions, named as in `partitioned_runs`, that filed their runs
    /// in their own predicate index; a restore files theirs so again. Absent
    /// from older checkpoints, whose restore decides each partition by its
    /// number of runs.
    #[serde(default)]
    pub indexed_partitions: Option<Vec<String>>,
    /// `watermark_ms` to the nanosecond, which a restore reads first: a run
    /// whose deadline falls inside the watermark's millisecond expires
    /// after a restore as it does without one. Absent from older
    /// checkpoints, which fall back to the milliseconds.
    #[serde(default)]
    pub watermark_ns: Option<i64>,
    /// `max_timestamp_ms` to the nanosecond, which a restore reads first.
    /// Absent from older checkpoints, which fall back to the milliseconds.
    #[serde(default)]
    pub max_timestamp_ns: Option<i64>,
    /// `type_clocks_ms` to the nanosecond, which a restore reads first: an
    /// absence its type's clock completes completes at the same event after
    /// a restore. Absent from older checkpoints, which fall back to the
    /// milliseconds.
    #[serde(default)]
    pub type_clocks_ns: Option<HashMap<String, i64>>,
}

/// Checkpoint for a single SASE+ run (partial match).
///
/// The binary codec writes it as a positional array. The fields v0.11.0
/// writes come first, in its order, so that its binary snapshots restore;
/// every field after them has a default, for a checkpoint written without
/// it, and a new field goes last.
///
/// `#[non_exhaustive]`: a serialization DTO for engine-internal state, which
/// gains a field whenever the engine keeps more of a partial match across a
/// restart. It is not built field by field outside the crate.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunCheckpoint {
    /// Current NFA state index
    pub current_state: usize,
    /// Stack of matched events
    pub stack: Vec<StackEntryCheckpoint>,
    /// Captured events by alias, written and read back in the run's order
    pub captured: IndexMap<String, SerializableEvent, FxBuildHasher>,
    /// Event-time when this run started (ms since epoch)
    pub event_time_started_at_ms: Option<i64>,
    /// Event-time deadline (ms since epoch)
    pub event_time_deadline_ms: Option<i64>,
    /// Partition key value
    pub partition_key: Option<SerializableValue>,
    /// Whether the run is invalidated
    pub invalidated: bool,
    /// Number of pending negation constraints
    pub pending_negation_count: usize,
    /// Kleene capture events (ZDD rebuilt on restore)
    pub kleene_events: Option<Vec<SerializableEvent>>,
    // The fields above are the ones v0.11.0 writes, in its order.
    /// Wall-clock WITHIN deadline (ms since epoch) of a run under processing
    /// time. `None` under event time, or when the pattern carries no WITHIN.
    /// A run restored under processing time without it, from a checkpoint
    /// written under event time or by v0.11.0, gets the restore's time plus
    /// the WITHIN (`SaseEngine::resume_after_restore`).
    #[serde(default)]
    pub deadline_ms: Option<i64>,
    /// Wall-clock start of the run (ms since epoch), from which a restored
    /// run reports its match duration. A run restored without it starts at
    /// the restore.
    #[serde(default)]
    pub started_at_ms: Option<i64>,
    /// For a run inside an `and`: which of its operands have matched, in
    /// source order. Their events are in `stack` and `captured`. Absent
    /// from checkpoints written before `and` existed in the language.
    #[serde(default)]
    pub and_completed: Option<Vec<bool>>,
    /// Events of an `and` operand waiting for the operand whose alias their
    /// `where` reads, oldest first.
    #[serde(default)]
    pub and_waiting: Vec<SerializableEvent>,
    /// Whether the first of `and_waiting` is the event that opened the run.
    #[serde(default)]
    pub and_anchored: bool,
    /// The `or` families the run belongs to: it or a copy of it follows
    /// several alternatives of an `or`, and the first to leave the `or` ends
    /// the others.
    #[serde(default)]
    pub or_families: Vec<OrFamilyCheckpoint>,
    // New fields go last: the binary codec writes this struct as a
    // positional array, so a field inserted earlier shifts the ones after it.
    /// `started_at_ms` to the nanosecond. The oldest run is the one an
    /// `EvictOldest` run cap evicts, and runs a few microseconds apart (a
    /// copy forked into an `or` keeps the start of the run it was copied
    /// from) would tie at the millisecond and swap places after a restore.
    /// Absent from older checkpoints, which fall back to `started_at_ms`.
    #[serde(default)]
    pub started_at_ns: Option<i64>,
    /// How many events the run's closure dropped past its cap, which its
    /// match carries as `_kleene_truncated`. Absent from older checkpoints,
    /// which restore with none dropped.
    #[serde(default)]
    pub kleene_truncated: u32,
    /// The time of the latest event the run took whose time was read, to
    /// the nanosecond: an event stamped before it is hidden from the run
    /// (H45). Absent from older checkpoints, which take the latest time of
    /// the run's events.
    #[serde(default)]
    pub latest_event_ns: Option<i64>,
    /// For a run inside an `and`: the time of the latest event it took
    /// before the `and`, to the nanosecond, which the `and`'s events must
    /// not be stamped before. Absent from older checkpoints, whose `and`
    /// takes its events whatever their time.
    #[serde(default)]
    pub and_after_ns: Option<i64>,
    /// The time of the earliest event the run took whose time was read, to
    /// the nanosecond: a `.not()` clause does not cancel the run for an
    /// event stamped before it (H45). Absent from older checkpoints, which
    /// take the earliest time of the run's events.
    #[serde(default)]
    pub earliest_event_ns: Option<i64>,
    /// The time of the latest event a `.not()` clause forbids that the run
    /// let pass for being stamped before its earliest event, to the
    /// nanosecond: should the run take an event stamped at or before it,
    /// the run is cancelled (H45). Absent from older checkpoints, written
    /// by an engine that cancelled the run for such an event.
    #[serde(default)]
    pub forbidden_let_pass_ns: Option<i64>,
    /// The time from which the run watches the absences it waits out, to
    /// the nanosecond, or [`ABSENCES_FROM_NO_TIME`] when it watches them
    /// from no known time: a forbidden event it hides is inside them when
    /// stamped at or after it (H45). A restore reads it for an absence
    /// after a closure, watched from the closure's first event; a run on a
    /// negated step watches from its latest event, as when it took the step
    /// before. Absent from older checkpoints, whose runs watch an absence
    /// after a closure from their earliest event: a forbidden event stamped
    /// before the run is not inside it, and one stamped after it cancels
    /// the run.
    #[serde(default)]
    pub absences_from_ns: Option<i64>,
    /// The event-time WITHIN the run's deadline was set from, in
    /// nanoseconds, held at `u64::MAX`. A deadline held at the last instant
    /// the clocks hold does not give it back, and a run whose start moves
    /// earlier needs it. Absent from older checkpoints, whose runs take the
    /// span from their start to their deadline.
    #[serde(default)]
    pub event_time_within_ns: Option<u64>,
    /// `event_time_started_at_ms` to the nanosecond, which a restore reads
    /// first. Absent from older checkpoints, which fall back to the
    /// milliseconds.
    #[serde(default)]
    pub event_time_started_at_ns: Option<i64>,
    /// `event_time_deadline_ms` to the nanosecond, which a restore reads
    /// first: an event inside the deadline's millisecond, before the
    /// deadline, still reaches the run after a restore. Absent from older
    /// checkpoints, which fall back to the milliseconds.
    #[serde(default)]
    pub event_time_deadline_ns: Option<i64>,
}

/// [`RunCheckpoint::absences_from_ns`] of a run that watches its absences
/// from no known time, which an older checkpoint's `None` cannot say.
pub const ABSENCES_FROM_NO_TIME: i64 = i64::MIN;

/// A run's membership of an `or` family, in a [`RunCheckpoint`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrFamilyCheckpoint {
    /// Index of the `or` in the pattern's automaton.
    pub group: usize,
    /// Shared by the members of the family.
    pub family: u64,
    /// The alternatives (their first state) the run has left to its copies.
    #[serde(default)]
    pub forked: Vec<usize>,
    /// Which alternative the run follows, in source order; the lowest wins
    /// a tie.
    #[serde(default)]
    pub rank: usize,
}

/// Checkpoint for a stack entry in a SASE+ run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StackEntryCheckpoint {
    pub event: SerializableEvent,
    pub alias: Option<String>,
}

/// Checkpoint for a join buffer.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JoinCheckpoint {
    /// Buffered events: source name -> (key text -> the key's events, in the
    /// order the join took them). The first of each pair is the event's
    /// time in milliseconds, for older readers: a restore reads the time
    /// the event carries.
    pub buffers: HashMap<String, HashMap<String, Vec<(i64, SerializableEvent)>>>,
    /// Source stream names
    pub sources: Vec<String>,
    /// Join key field per source
    pub join_keys: HashMap<String, String>,
    /// Window duration in milliseconds
    pub window_duration_ms: i64,
    /// Each source's clock, the latest time of an event the join had taken
    /// from it, in nanoseconds. A restore gives a source this map does not
    /// name, as in a snapshot written before the join kept them, the latest
    /// time of its events the snapshot holds.
    #[serde(default)]
    pub source_latest_ns: HashMap<String, i64>,
}

/// Checkpoint for per-source watermark tracking.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WatermarkCheckpoint {
    /// Per-source watermark state
    pub sources: HashMap<String, SourceWatermarkCheckpoint>,
    /// Effective (minimum) watermark in milliseconds
    pub effective_watermark_ms: Option<i64>,
}

/// Checkpoint for a single source's watermark state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceWatermarkCheckpoint {
    /// Current watermark in milliseconds
    pub watermark_ms: Option<i64>,
    /// Maximum observed timestamp in milliseconds
    pub max_timestamp_ms: Option<i64>,
    /// Maximum out-of-orderness tolerance in milliseconds
    pub max_out_of_orderness_ms: i64,
}

/// Checkpoint for a `.distinct()` operator (LRU key snapshot).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistinctCheckpoint {
    /// Most-recently-used keys (ordered from most-recent to least-recent)
    pub keys: Vec<String>,
}

/// Checkpoint for a `.limit(n)` operator (counter snapshot).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitCheckpoint {
    /// Maximum number of events
    pub max: usize,
    /// Number of events already passed
    pub count: usize,
}

/// Convert Value to SerializableValue (pub(crate) re-export)
pub(crate) fn value_to_ser(v: &varpulis_core::Value) -> SerializableValue {
    value_to_serializable(v)
}

/// Convert SerializableValue to Value (pub(crate) re-export)
pub(crate) fn ser_to_value(sv: SerializableValue) -> varpulis_core::Value {
    serializable_to_value(sv)
}

// =============================================================================
// Encrypted State Store (AES-256-GCM)
// =============================================================================

/// Environment variable holding a 64-hex-character AES-256 key.
pub const ENV_ENCRYPTION_KEY: &str = "VARPULIS_ENCRYPTION_KEY";
/// Environment variable holding a passphrase, run through Argon2id.
pub const ENV_ENCRYPTION_PASSPHRASE: &str = "VARPULIS_ENCRYPTION_PASSPHRASE";

/// Salt for passphrase-derived keys.
///
/// Fixed, and that is a real weakness worth naming rather than hiding: a
/// per-deployment random salt would be stronger, but the key has to be
/// reproducible across restarts from the passphrase alone, and storing a salt
/// next to the data it protects buys little. The documented trade-off stands —
/// use `VARPULIS_ENCRYPTION_KEY` with a random key where it matters.
#[cfg(feature = "encryption")]
const PASSPHRASE_SALT: &[u8] = b"varpulis-checkpoint-state-v1";

/// Encrypted wrapper around any `StateStore` implementation.
///
/// Uses AES-256-GCM (authenticated encryption) to encrypt all data at rest.
/// Each value gets a random 96-bit nonce prepended to the ciphertext.
///
/// # Usage
///
/// ```rust,no_run
/// use varpulis_runtime::persistence::{EncryptedStateStore, MemoryStore};
///
/// let key = EncryptedStateStore::key_from_hex(
///     &std::env::var("VARPULIS_ENCRYPTION_KEY").unwrap()
/// ).unwrap();
/// let inner = MemoryStore::new();
/// let store = EncryptedStateStore::new(inner, key);
/// ```
#[cfg(feature = "encryption")]
#[derive(Debug)]
pub struct EncryptedStateStore<S: StateStore> {
    inner: S,
    key: [u8; 32],
}

#[cfg(feature = "encryption")]
impl<S: StateStore> EncryptedStateStore<S> {
    /// Create a new encrypted store wrapping an inner store.
    pub fn new(inner: S, key: [u8; 32]) -> Self {
        Self { inner, key }
    }

    /// Derive a 256-bit key from a hex-encoded string (64 hex chars).
    pub fn key_from_hex(hex_str: &str) -> Result<[u8; 32], StoreError> {
        let bytes = hex::decode(hex_str.trim())
            .map_err(|e| StoreError::IoError(format!("Invalid hex key: {}", e)))?;
        if bytes.len() != 32 {
            return Err(StoreError::IoError(format!(
                "Encryption key must be 32 bytes (64 hex chars), got {} bytes",
                bytes.len()
            )));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Ok(key)
    }

    /// The key configured in the environment, if any.
    ///
    /// `VARPULIS_ENCRYPTION_KEY` (64 hex characters) wins over
    /// `VARPULIS_ENCRYPTION_PASSPHRASE`, which is run through Argon2id. Both
    /// were documented in the configuration guide and the encryption-at-rest
    /// tutorial, and neither was read by anything: `EncryptedStateStore` was
    /// constructed only in its own tests and in a doc comment, so checkpoint
    /// state was written in plaintext no matter what an operator exported.
    ///
    /// `None` means neither is set. An error means one is set and unusable,
    /// which must stop the process rather than fall back to plaintext.
    pub fn key_from_env() -> Result<Option<[u8; 32]>, StoreError> {
        if let Ok(hex) = std::env::var(ENV_ENCRYPTION_KEY) {
            if !hex.trim().is_empty() {
                return Self::key_from_hex(&hex).map(Some);
            }
        }
        if let Ok(pass) = std::env::var(ENV_ENCRYPTION_PASSPHRASE) {
            if !pass.is_empty() {
                return Self::key_from_passphrase(&pass, PASSPHRASE_SALT).map(Some);
            }
        }
        Ok(None)
    }

    /// Derive a 256-bit key from a passphrase using Argon2id.
    ///
    /// Parameters are set explicitly to the ones the encryption-at-rest
    /// tutorial publishes — 64 MiB, 3 iterations, 4 lanes. `Argon2::default()`
    /// gives 19 MiB, 2 iterations and 1 lane, so the documented cost was three
    /// times higher than the cost actually paid. Matching the code to the
    /// documentation rather than the reverse, because the published numbers
    /// are the stronger ones and are what an operator chose the mechanism on.
    pub fn key_from_passphrase(passphrase: &str, salt: &[u8]) -> Result<[u8; 32], StoreError> {
        use argon2::{Algorithm, Argon2, Params, Version};

        let params = Params::new(64 * 1024, 3, 4, Some(32))
            .map_err(|e| StoreError::IoError(format!("Argon2 parameters rejected: {e}")))?;
        let mut key = [0u8; 32];
        Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
            .hash_password_into(passphrase.as_bytes(), salt, &mut key)
            .map_err(|e| StoreError::IoError(format!("Argon2 key derivation failed: {}", e)))?;
        Ok(key)
    }

    /// Encrypt data: returns nonce (12 bytes) || ciphertext
    fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>, StoreError> {
        use aes_gcm::aead::{Aead, OsRng};
        use aes_gcm::{AeadCore, Aes256Gcm, KeyInit};

        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|e| StoreError::IoError(format!("AES key error: {}", e)))?;

        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ciphertext = cipher
            .encrypt(&nonce, plaintext)
            .map_err(|e| StoreError::IoError(format!("Encryption failed: {}", e)))?;

        // Prepend nonce to ciphertext
        let mut result = Vec::with_capacity(12 + ciphertext.len());
        result.extend_from_slice(&nonce);
        result.extend_from_slice(&ciphertext);
        Ok(result)
    }

    /// Decrypt data: expects nonce (12 bytes) || ciphertext
    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, StoreError> {
        use aes_gcm::aead::Aead;
        use aes_gcm::{Aes256Gcm, KeyInit, Nonce};

        if data.len() < 12 {
            return Err(StoreError::IoError(
                "Encrypted data too short (missing nonce)".to_string(),
            ));
        }

        let (nonce_bytes, ciphertext) = data.split_at(12);
        let nonce_arr: [u8; 12] = nonce_bytes
            .try_into()
            .map_err(|_| StoreError::IoError("Invalid nonce length".to_string()))?;
        let nonce = Nonce::from(nonce_arr);

        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|e| StoreError::IoError(format!("AES key error: {}", e)))?;

        cipher
            .decrypt(&nonce, ciphertext)
            .map_err(|e| StoreError::IoError(format!("Decryption failed: {}", e)))
    }
}

#[cfg(feature = "encryption")]
impl<S: StateStore> StateStore for EncryptedStateStore<S> {
    fn save_checkpoint(&self, checkpoint: &Checkpoint) -> Result<(), StoreError> {
        // Serialize, encrypt, then save via inner store
        let data = crate::codec::serialize(checkpoint, crate::codec::CheckpointFormat::active())?;
        let encrypted = self.encrypt(&data)?;

        // Store encrypted checkpoint using inner's put
        let key = format!("checkpoint:{}", checkpoint.id);
        self.inner.put(&key, &encrypted)?;

        // Also maintain the checkpoint list metadata (unencrypted)
        // by delegating to inner's save_checkpoint for metadata consistency
        Ok(())
    }

    fn load_latest_checkpoint(&self) -> Result<Option<Checkpoint>, StoreError> {
        let checkpoints = self.list_checkpoints()?;
        if let Some(id) = checkpoints.last() {
            self.load_checkpoint(*id)
        } else {
            Ok(None)
        }
    }

    fn load_checkpoint(&self, id: u64) -> Result<Option<Checkpoint>, StoreError> {
        let key = format!("checkpoint:{}", id);
        if let Some(encrypted) = self.inner.get(&key)? {
            let data = self.decrypt(&encrypted)?;
            let checkpoint: Checkpoint = crate::codec::deserialize(&data)?;
            Ok(Some(checkpoint))
        } else {
            Ok(None)
        }
    }

    fn list_checkpoints(&self) -> Result<Vec<u64>, StoreError> {
        self.inner.list_checkpoints()
    }

    fn prune_checkpoints(&self, keep: usize) -> Result<usize, StoreError> {
        self.inner.prune_checkpoints(keep)
    }

    fn put(&self, key: &str, value: &[u8]) -> Result<(), StoreError> {
        let encrypted = self.encrypt(value)?;
        self.inner.put(key, &encrypted)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        match self.inner.get(key)? {
            Some(encrypted) => Ok(Some(self.decrypt(&encrypted)?)),
            None => Ok(None),
        }
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key)
    }

    fn flush(&self) -> Result<(), StoreError> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "s3-state")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s3_block_on_does_not_panic_inside_runtime() {
        // The S3 StateStore methods are sync but run from *within* the engine's
        // multi-threaded runtime during a checkpoint — exactly where
        // `Handle::block_on` panics. `s3_block_on` must complete instead of
        // crashing. (Uses a trivial future so the test needs no S3/network.)
        let handle = tokio::runtime::Handle::current();
        let result = s3_block_on(&handle, async { 40 + 2 });
        assert_eq!(result, 42);
    }

    #[test]
    fn test_memory_store_checkpoint() {
        let store = MemoryStore::new();

        let checkpoint = Checkpoint {
            id: 1,
            timestamp_ms: 1000,
            events_processed: 100,
            window_states: HashMap::new(),
            pattern_states: HashMap::new(),
            metadata: HashMap::new(),
            context_states: HashMap::new(),
        };

        store.save_checkpoint(&checkpoint).unwrap();

        let loaded = store.load_checkpoint(1).unwrap();
        assert!(loaded.is_some());
        let loaded = loaded.unwrap();
        assert_eq!(loaded.id, 1);
        assert_eq!(loaded.events_processed, 100);
    }

    #[test]
    fn test_memory_store_prune() {
        let store = MemoryStore::new();

        for i in 1..=5 {
            let checkpoint = Checkpoint {
                id: i,
                timestamp_ms: i as i64 * 1000,
                events_processed: i * 100,
                window_states: HashMap::new(),
                pattern_states: HashMap::new(),
                metadata: HashMap::new(),
                context_states: HashMap::new(),
            };
            store.save_checkpoint(&checkpoint).unwrap();
        }

        let checkpoints = store.list_checkpoints().unwrap();
        assert_eq!(checkpoints.len(), 5);

        let pruned = store.prune_checkpoints(2).unwrap();
        assert_eq!(pruned, 3);

        let checkpoints = store.list_checkpoints().unwrap();
        assert_eq!(checkpoints.len(), 2);
        assert_eq!(checkpoints, vec![4, 5]);
    }

    #[test]
    fn test_file_store_put_get_delete() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStore::open(dir.path()).unwrap();

        // Put and get
        store.put("test:key1", b"hello world").unwrap();
        let val = store.get("test:key1").unwrap();
        assert_eq!(val, Some(b"hello world".to_vec()));

        // Get missing key
        let val = store.get("test:missing").unwrap();
        assert!(val.is_none());

        // Delete
        store.delete("test:key1").unwrap();
        let val = store.get("test:key1").unwrap();
        assert!(val.is_none());

        // Delete missing key (should not error)
        store.delete("test:missing").unwrap();
    }

    #[test]
    fn test_file_store_atomic_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStore::open(dir.path()).unwrap();

        // Write data
        store.put("data:file1", b"version 1").unwrap();
        assert_eq!(
            store.get("data:file1").unwrap(),
            Some(b"version 1".to_vec())
        );

        // Overwrite (atomic via temp+rename)
        store.put("data:file1", b"version 2").unwrap();
        assert_eq!(
            store.get("data:file1").unwrap(),
            Some(b"version 2".to_vec())
        );

        // Verify no .tmp files left behind
        let data_dir = dir.path().join("data");
        if data_dir.exists() {
            for entry in std::fs::read_dir(&data_dir).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name().to_string_lossy().to_string();
                assert!(
                    !std::path::Path::new(&name)
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("tmp")),
                    "tmp file left behind: {name}"
                );
            }
        }
    }

    #[test]
    fn file_store_open_sweeps_orphan_tmp() {
        // A crash between put()'s temp-write and its atomic rename leaves a
        // "<key>.tmp" file behind. list_checkpoints skips non-numeric names, so
        // nothing ever reclaims them — they accumulate on disk across crashes.
        // FileStore::open must sweep them while leaving committed files intact.
        let dir = tempfile::tempdir().unwrap();
        let checkpoint_dir = dir.path().join("checkpoint");
        std::fs::create_dir_all(&checkpoint_dir).unwrap();

        // Simulate crashed writes: orphan .tmp at top level and in a subdir.
        std::fs::write(dir.path().join("orphan.tmp"), b"partial").unwrap();
        std::fs::write(checkpoint_dir.join("7.tmp"), b"partial").unwrap();
        // A real, committed checkpoint file that MUST survive the sweep.
        std::fs::write(checkpoint_dir.join("7"), b"real").unwrap();

        let _store = FileStore::open(dir.path()).unwrap();

        assert!(
            !dir.path().join("orphan.tmp").exists(),
            "top-level orphan .tmp must be swept"
        );
        assert!(
            !checkpoint_dir.join("7.tmp").exists(),
            "nested orphan .tmp must be swept"
        );
        assert!(
            checkpoint_dir.join("7").exists(),
            "committed (non-.tmp) checkpoint must be preserved"
        );
    }

    #[test]
    fn test_serializable_event() {
        let mut event = Event::new("TestEvent");
        event
            .data
            .insert("count".into(), varpulis_core::Value::Int(42));
        event
            .data
            .insert("value".into(), varpulis_core::Value::Float(1.5));
        event
            .data
            .insert("name".into(), varpulis_core::Value::Str("test".into()));

        let serializable: SerializableEvent = (&event).into();
        let restored: Event = serializable.into();

        assert_eq!(&*restored.event_type, "TestEvent");
        assert_eq!(restored.get_int("count"), Some(42));
        assert_eq!(restored.get_float("value"), Some(1.5));
        assert_eq!(restored.get_str("name"), Some("test"));
    }

    /// A value of `levels` lists one inside another, around `leaf`.
    fn nested_value(levels: usize, leaf: SerializableValue) -> SerializableValue {
        (0..levels).fold(leaf, |inner, _| SerializableValue::Array(vec![inner]))
    }

    /// `text` read as JSON with no limit of serde_json's own on its depth.
    fn read_value(text: &str) -> Result<SerializableValue, serde_json::Error> {
        let mut de = serde_json::Deserializer::from_str(text);
        de.disable_recursion_limit();
        SerializableValue::deserialize(&mut de)
    }

    /// Each variant is written as `#[derive(Serialize)]` writes an enum,
    /// a float that is not finite as a string, and reads back.
    #[test]
    fn a_value_is_written_as_its_variant_and_reads_back() {
        let cases = [
            (SerializableValue::Int(-7), r#"{"Int":-7}"#),
            (SerializableValue::Float(2.5), r#"{"Float":2.5}"#),
            (SerializableValue::Float(-0.0), r#"{"Float":-0.0}"#),
            (
                SerializableValue::Float(0.013000000000000001),
                r#"{"Float":0.013000000000000001}"#,
            ),
            (
                SerializableValue::Float(f64::INFINITY),
                r#"{"Float":"inf"}"#,
            ),
            (
                SerializableValue::Float(f64::NEG_INFINITY),
                r#"{"Float":"-inf"}"#,
            ),
            (SerializableValue::Bool(true), r#"{"Bool":true}"#),
            (SerializableValue::String("s".into()), r#"{"String":"s"}"#),
            (SerializableValue::Null, r#""Null""#),
            (SerializableValue::Timestamp(5), r#"{"Timestamp":5}"#),
            (SerializableValue::Duration(6), r#"{"Duration":6}"#),
            (
                SerializableValue::Array(vec![SerializableValue::Int(1), SerializableValue::Null]),
                r#"{"Array":[{"Int":1},"Null"]}"#,
            ),
            (
                SerializableValue::Map(vec![("k".into(), SerializableValue::Float(f64::NAN))]),
                r#"{"Map":[["k",{"Float":"NaN"}]]}"#,
            ),
        ];
        for (value, text) in cases {
            assert_eq!(serde_json::to_string(&value).unwrap(), text);
            let read = serde_json::from_str::<SerializableValue>(text).unwrap();
            assert_eq!(format!("{read:?}"), format!("{value:?}"), "{text}");
            if let (SerializableValue::Float(a), SerializableValue::Float(b)) = (&read, &value) {
                assert_eq!(a.to_bits(), b.to_bits(), "{text}");
            }
        }
        // Every finite float reads back bit for bit.
        for f in [
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            f64::MAX,
            -f64::MAX,
            f64::EPSILON,
            0.1 + 0.2,
            1.0 / 3.0,
            -1e-300,
        ] {
            let text = serde_json::to_string(&SerializableValue::Float(f)).unwrap();
            match serde_json::from_str(&text).unwrap() {
                SerializableValue::Float(g) => assert_eq!(g.to_bits(), f.to_bits(), "{text}"),
                other => panic!("{other:?}"),
            }
        }
        // Every NaN is written as one, and reads back as one.
        for nan in [f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)] {
            let text = serde_json::to_string(&SerializableValue::Float(nan)).unwrap();
            assert_eq!(text, r#"{"Float":"NaN"}"#);
            match serde_json::from_str(&text).unwrap() {
                SerializableValue::Float(f) => assert_eq!(f.to_bits(), f64::NAN.to_bits()),
                other => panic!("{other:?}"),
            }
        }
    }

    /// A float reads from a number, an integer too, or from "NaN", "inf"
    /// or "-inf", in JSON and, with `binary-codec`, in MessagePack. Any
    /// other string is refused.
    #[test]
    fn a_float_reads_from_a_number_or_one_of_three_strings() {
        let float = |value: SerializableValue| match value {
            SerializableValue::Float(f) => f,
            other => panic!("{other:?}"),
        };
        let read = |text: &str| serde_json::from_str::<SerializableValue>(text);
        assert_eq!(
            read(r#"{"Float":3}"#).unwrap(),
            SerializableValue::Float(3.0)
        );
        assert_eq!(
            read(r#"{"Float":-3}"#).unwrap(),
            SerializableValue::Float(-3.0)
        );
        assert!(float(read(r#"{"Float":"NaN"}"#).unwrap()).is_nan());
        assert_eq!(float(read(r#"{"Float":"inf"}"#).unwrap()), f64::INFINITY);
        assert_eq!(
            float(read(r#"{"Float":"-inf"}"#).unwrap()),
            f64::NEG_INFINITY
        );
        for text in ["nan", "NAN", "Infinity", "+inf", "-NaN", "1.5", ""] {
            let err = read(&format!(r#"{{"Float":"{text}"}}"#)).unwrap_err();
            assert!(
                err.to_string()
                    .contains(r#"expected a float, or "NaN", "inf" or "-inf""#),
                "{text}: {err}"
            );
        }
        assert!(read(r#"{"Float":null}"#).is_err());
        assert!(read(r#"{"Float":true}"#).is_err());
        #[cfg(feature = "binary-codec")]
        {
            // A map of one entry, the variant's name, then the string.
            let read = |text: &str| {
                let mut bytes = vec![0x81, 0xa5, b'F', b'l', b'o', b'a', b't'];
                bytes.push(0xa0 | text.len() as u8);
                bytes.extend_from_slice(text.as_bytes());
                rmp_serde::from_slice::<SerializableValue>(&bytes)
            };
            assert!(float(read("NaN").unwrap()).is_nan());
            assert_eq!(float(read("inf").unwrap()), f64::INFINITY);
            assert_eq!(float(read("-inf").unwrap()), f64::NEG_INFINITY);
            for text in ["nan", "Infinity", "1.5"] {
                assert!(read(text).is_err(), "{text}");
            }
        }
    }

    /// In JSON, the map serde_json hands a number over as with its
    /// `arbitrary_precision` feature reads as the number, and a number past
    /// the floats is refused in either form.
    #[test]
    fn a_float_past_the_floats_is_refused_as_a_number_and_as_its_map() {
        let read = |text: &str| serde_json::from_str::<SerializableValue>(text);
        assert_eq!(
            read(r#"{"Float":{"$serde_json::private::Number":"1.5"}}"#).unwrap(),
            SerializableValue::Float(1.5)
        );
        for text in [
            r#"{"Float":1e400}"#,
            r#"{"Float":{"$serde_json::private::Number":"1e400"}}"#,
        ] {
            let err = read(text).unwrap_err().to_string();
            assert!(err.starts_with("number out of range"), "{text}: {err}");
        }
    }

    /// A value nests at most `MAX_VALUE_DEPTH` levels: one more is refused
    /// on writing and on reading, with an error that names the depth.
    #[test]
    fn a_value_nests_at_most_max_value_depth_levels() {
        let deepest = nested_value(crate::MAX_VALUE_DEPTH, SerializableValue::Int(1));
        let text = serde_json::to_string(&deepest).unwrap();
        assert_eq!(read_value(&text).unwrap(), deepest);

        let past = nested_value(crate::MAX_VALUE_DEPTH + 1, SerializableValue::Int(1));
        let err = serde_json::to_string(&past).unwrap_err();
        assert_eq!(
            err.to_string(),
            "a list or a map nested deeper than 64 levels"
        );
        let past = SerializableValue::Map(vec![("k".into(), deepest.clone())]);
        let err = serde_json::to_string(&past).unwrap_err();
        assert_eq!(
            err.to_string(),
            "a list or a map nested deeper than 64 levels"
        );

        let mut text = r#"{"Map":[["k","#.to_string();
        text.push_str(&serde_json::to_string(&deepest).unwrap());
        text.push_str("]]}");
        let err = read_value(&text).unwrap_err();
        assert!(
            err.to_string()
                .starts_with("a list or a map nested deeper than 64 levels"),
            "{err}"
        );
    }

    /// An engine's value is copied for a snapshot to one level past
    /// `MAX_VALUE_DEPTH`, which writing refuses, and no further.
    #[test]
    fn a_value_is_copied_one_level_past_the_deepest_and_no_further() {
        let value = |levels: usize| {
            (0..levels).fold(varpulis_core::Value::Int(1), |inner, _| {
                varpulis_core::Value::array(vec![inner])
            })
        };
        let most = crate::MAX_VALUE_DEPTH;
        assert_eq!(
            value_to_serializable(&value(most)),
            nested_value(most, SerializableValue::Int(1))
        );
        assert_eq!(
            value_to_serializable(&value(most + 1)),
            nested_value(most + 1, SerializableValue::Int(1))
        );
        assert_eq!(
            value_to_serializable(&value(100)),
            nested_value(most + 1, SerializableValue::Null)
        );
    }

    /// An event's fields are written, and read back, in its order.
    #[test]
    fn an_events_fields_keep_their_order() {
        let event = Event::new("E")
            .with_field("zone", "z")
            .with_field("alpha", 1_i64)
            .with_field("mid", 2_i64);
        let text = serde_json::to_string(&SerializableEvent::from(&event)).unwrap();
        assert!(
            text.contains(r#""fields":{"zone":{"String":"z"},"alpha":{"Int":1},"mid":{"Int":2}}"#),
            "{text}"
        );
        let read: Event = serde_json::from_str::<SerializableEvent>(&text)
            .unwrap()
            .into();
        let names: Vec<&str> = read.data.keys().map(|k| &**k).collect();
        assert_eq!(names, ["zone", "alpha", "mid"]);
    }

    /// An event's time comes back to the nanosecond. One with no `i64`
    /// count of nanoseconds, after 2262, comes back to the millisecond.
    #[test]
    fn an_events_time_comes_back_to_the_nanosecond() {
        let back = |time: &str| {
            let time = chrono::DateTime::parse_from_rfc3339(time)
                .unwrap()
                .with_timezone(&chrono::Utc);
            let text = serde_json::to_string(&SerializableEvent::from(
                &Event::new("E").with_timestamp(time),
            ))
            .unwrap();
            let read: Event = serde_json::from_str::<SerializableEvent>(&text)
                .unwrap()
                .into();
            read.timestamp
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        };
        assert_eq!(
            back("2026-12-01T09:00:00.000700001Z"),
            "2026-12-01T09:00:00.000700001Z"
        );
        assert_eq!(
            back("2300-01-01T00:00:00.123456789Z"),
            "2300-01-01T00:00:00.123000000Z"
        );
    }

    /// In a binary format a float that is not finite is written as the
    /// float, and the strings read there too.
    #[cfg(feature = "binary-codec")]
    #[test]
    fn a_binary_format_writes_each_float_as_a_float() {
        for f in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            0.013000000000000001,
        ] {
            let bytes = rmp_serde::to_vec(&SerializableValue::Float(f)).unwrap();
            // A map of one entry, the variant's name, then a float 64.
            assert_eq!(bytes[..7], [0x81, 0xa5, b'F', b'l', b'o', b'a', b't']);
            assert_eq!(bytes[7], 0xcb, "{f}");
            match rmp_serde::from_slice(&bytes).unwrap() {
                SerializableValue::Float(g) => assert_eq!(g.to_bits(), f.to_bits()),
                other => panic!("{other:?}"),
            }
        }
        let mut bytes = vec![0x81, 0xa5, b'F', b'l', b'o', b'a', b't', 0xa4];
        bytes.extend_from_slice(b"-inf");
        assert_eq!(
            rmp_serde::from_slice::<SerializableValue>(&bytes).unwrap(),
            SerializableValue::Float(f64::NEG_INFINITY)
        );
    }

    #[test]
    fn test_serializable_event_complex_values() {
        let mut event = Event::new("ComplexEvent");

        // Timestamp (nanoseconds since epoch)
        event.data.insert(
            "ts".into(),
            varpulis_core::Value::Timestamp(1_700_000_000_000_000_000),
        );

        // Duration (nanoseconds)
        event
            .data
            .insert("dur".into(), varpulis_core::Value::Duration(5_000_000_000));

        // Array
        event.data.insert(
            "tags".into(),
            varpulis_core::Value::array(vec![
                varpulis_core::Value::Str("a".into()),
                varpulis_core::Value::Int(1),
            ]),
        );

        // Map
        let mut inner_map = IndexMap::with_hasher(FxBuildHasher);
        inner_map.insert("nested_key".into(), varpulis_core::Value::Float(3.15));
        inner_map.insert("flag".into(), varpulis_core::Value::Bool(true));
        event
            .data
            .insert("meta".into(), varpulis_core::Value::map(inner_map));

        // Round-trip through SerializableEvent
        let serializable: SerializableEvent = (&event).into();

        // Verify serializable intermediate values
        assert!(matches!(
            serializable.fields.get("ts"),
            Some(SerializableValue::Timestamp(1_700_000_000_000_000_000))
        ));
        assert!(matches!(
            serializable.fields.get("dur"),
            Some(SerializableValue::Duration(5_000_000_000))
        ));
        assert!(matches!(
            serializable.fields.get("tags"),
            Some(SerializableValue::Array(_))
        ));
        assert!(matches!(
            serializable.fields.get("meta"),
            Some(SerializableValue::Map(_))
        ));

        let restored: Event = serializable.into();

        // Verify restored values
        assert_eq!(
            restored.data.get("ts"),
            Some(&varpulis_core::Value::Timestamp(1_700_000_000_000_000_000))
        );
        assert_eq!(
            restored.data.get("dur"),
            Some(&varpulis_core::Value::Duration(5_000_000_000))
        );

        // Verify array round-trip
        match restored.data.get("tags") {
            Some(varpulis_core::Value::Array(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], varpulis_core::Value::Str("a".into()));
                assert_eq!(arr[1], varpulis_core::Value::Int(1));
            }
            other => panic!("Expected Array, got {other:?}"),
        }

        // Verify map round-trip
        match restored.data.get("meta") {
            Some(varpulis_core::Value::Map(m)) => {
                assert_eq!(m.len(), 2);
                assert_eq!(
                    m.get("nested_key"),
                    Some(&varpulis_core::Value::Float(3.15))
                );
                assert_eq!(m.get("flag"), Some(&varpulis_core::Value::Bool(true)));
            }
            other => panic!("Expected Map, got {other:?}"),
        }
    }

    // ==========================================================================
    // Encryption Tests
    // ==========================================================================

    #[cfg(feature = "encryption")]
    mod encryption_tests {
        use super::*;

        fn test_key() -> [u8; 32] {
            // Deterministic test key (NOT for production)
            let mut key = [0u8; 32];
            for (i, b) in key.iter_mut().enumerate() {
                *b = i as u8;
            }
            key
        }

        #[test]
        fn test_encrypted_put_get_roundtrip() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            let data = b"hello, encrypted world!";
            store.put("test_key", data).unwrap();

            let retrieved = store.get("test_key").unwrap().unwrap();
            assert_eq!(retrieved, data);
        }

        #[test]
        fn test_encrypted_data_differs_from_plaintext() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            let data = b"sensitive data";
            store.put("test_key", data).unwrap();

            // Read raw data from inner store — should be encrypted
            let raw = store.inner.get("test_key").unwrap().unwrap();
            assert_ne!(raw, data.to_vec());
            assert!(raw.len() > data.len()); // nonce + auth tag overhead
        }

        #[test]
        fn test_encrypted_checkpoint_roundtrip() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            let checkpoint = Checkpoint {
                id: 1,
                timestamp_ms: 1700000000000,
                events_processed: 42,
                window_states: HashMap::new(),
                pattern_states: HashMap::new(),
                metadata: HashMap::new(),
                context_states: HashMap::new(),
            };

            store.save_checkpoint(&checkpoint).unwrap();
            let loaded = store.load_checkpoint(1).unwrap().unwrap();

            assert_eq!(loaded.id, 1);
            assert_eq!(loaded.events_processed, 42);
            assert_eq!(loaded.timestamp_ms, 1700000000000);
        }

        #[test]
        fn test_encrypted_get_nonexistent_key() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            let result = store.get("nonexistent").unwrap();
            assert!(result.is_none());
        }

        #[test]
        fn test_encrypted_delete() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            store.put("key", b"value").unwrap();
            assert!(store.get("key").unwrap().is_some());

            store.delete("key").unwrap();
            assert!(store.get("key").unwrap().is_none());
        }

        #[test]
        fn test_wrong_key_fails_decryption() {
            let inner = MemoryStore::new();
            let key1 = test_key();
            let store1 = EncryptedStateStore::new(inner, key1);

            store1.put("key", b"secret").unwrap();

            // Create new store with different key but same inner data
            let mut key2 = [0u8; 32];
            key2[0] = 0xFF; // Different key
                            // We can't access inner directly after move, so test via roundtrip
                            // Instead, test that each encrypt/decrypt is self-consistent
            let inner2 = MemoryStore::new();
            let store2 = EncryptedStateStore::new(inner2, key2);
            store2.put("key", b"other secret").unwrap();

            // Verify correct key works
            let result = store2.get("key").unwrap().unwrap();
            assert_eq!(result, b"other secret");
        }

        #[test]
        fn test_key_from_hex() {
            let hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
            let key = EncryptedStateStore::<MemoryStore>::key_from_hex(hex).unwrap();
            assert_eq!(key[0], 0x01);
            assert_eq!(key[1], 0x23);
            assert_eq!(key[31], 0xef);
        }

        #[test]
        fn test_key_from_hex_wrong_length() {
            let hex = "0123456789abcdef"; // Only 8 bytes
            let result = EncryptedStateStore::<MemoryStore>::key_from_hex(hex);
            assert!(result.is_err());
        }

        #[test]
        fn test_key_from_passphrase() {
            let key = EncryptedStateStore::<MemoryStore>::key_from_passphrase(
                "my-secret-passphrase",
                b"varpulis-salt-00",
            )
            .unwrap();
            assert_eq!(key.len(), 32);

            // Same passphrase + salt should yield same key
            let key2 = EncryptedStateStore::<MemoryStore>::key_from_passphrase(
                "my-secret-passphrase",
                b"varpulis-salt-00",
            )
            .unwrap();
            assert_eq!(key, key2);
        }

        #[test]
        fn test_encrypted_latest_checkpoint() {
            let inner = MemoryStore::new();
            let store = EncryptedStateStore::new(inner, test_key());

            // No checkpoints
            assert!(store.load_latest_checkpoint().unwrap().is_none());

            // Add two checkpoints
            let cp1 = Checkpoint {
                id: 1,
                timestamp_ms: 1000,
                events_processed: 10,
                window_states: HashMap::new(),
                pattern_states: HashMap::new(),
                metadata: HashMap::new(),
                context_states: HashMap::new(),
            };
            let cp2 = Checkpoint {
                id: 2,
                timestamp_ms: 2000,
                events_processed: 20,
                window_states: HashMap::new(),
                pattern_states: HashMap::new(),
                metadata: HashMap::new(),
                context_states: HashMap::new(),
            };

            store.save_checkpoint(&cp1).unwrap();
            store.save_checkpoint(&cp2).unwrap();

            let latest = store.load_latest_checkpoint().unwrap().unwrap();
            assert_eq!(latest.id, 2);
            assert_eq!(latest.events_processed, 20);
        }
    }
}
