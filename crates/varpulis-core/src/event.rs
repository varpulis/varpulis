//! Runtime event types
//!
//! This module defines the core `Event` type used throughout the Varpulis
//! streaming analytics engine. Events are the fundamental unit of data
//! processed by streams and pattern matchers.

use std::borrow::Cow;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use rustc_hash::FxBuildHasher;
use serde::{Deserialize, Serialize};

pub use crate::value::FxIndexMap;
use crate::Value;

/// The key of an output's type in the sink payload, the data field that
/// names it, and the name a program reads an event's type by.
#[doc(hidden)]
pub const TYPE_KEY: &str = "event_type";

/// The name a program reads an event's time by, and its key in the sink
/// payload.
pub(crate) const TIME_KEY: &str = "timestamp";

/// Whether every event answers for `name`, whatever its fields: its time
/// for `timestamp`, its type for `event_type` ([`Event::read`]). A lookup
/// among the fields alone, [`Event::get`], does not find them.
#[doc(hidden)]
#[inline]
pub fn every_event_has(name: &str) -> bool {
    matches!(name, TIME_KEY | TYPE_KEY)
}

/// Type alias for field name keys using `Arc<str>` for O(1) cloning.
pub type FieldKey = Arc<str>;

/// A shared reference to an Event for efficient passing through pipelines.
/// Using Arc avoids expensive deep clones when events are processed by
/// multiple streams, windows, or pattern matchers.
pub type SharedEvent = Arc<Event>;

/// A runtime event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    /// Event type name (`Arc<str>` for O(1) clone instead of O(n) String clone).
    pub event_type: Arc<str>,
    /// Timestamp of the event (defaults to current server time if not provided).
    #[serde(default = "Utc::now")]
    pub timestamp: DateTime<Utc>,
    /// Event payload (uses `Arc<str>` keys for O(1) cloning, FxBuildHasher for faster access).
    pub data: FxIndexMap<Arc<str>, Value>,
}

impl Event {
    /// Whether the event has no usable time: its time fields gave none in
    /// an accepted form, or it came in with `@time_unreadable: true`
    /// ([`crate::event_time::TIME_UNREADABLE_FIELD`]).
    pub fn time_unreadable(&self) -> bool {
        matches!(
            self.data.get(crate::event_time::TIME_UNREADABLE_FIELD),
            Some(crate::Value::Bool(true))
        )
    }

    /// The event's time in epoch milliseconds: what `timestamp` reads.
    /// `None` where its time fields gave no time in an accepted form.
    pub fn time_millis(&self) -> Option<i64> {
        (!self.time_unreadable()).then(|| self.timestamp.timestamp_millis())
    }

    /// What a program reads under `name`: for `timestamp`, the event's time
    /// in epoch milliseconds, whatever field has that name, and nothing when
    /// it has no usable time; else the field; else, for `event_type`, the
    /// event's type.
    ///
    /// The one reader of a name of an event, for an expression, a condition
    /// and a key alike.
    #[doc(hidden)]
    #[inline]
    pub fn read(&self, name: &str) -> Option<Cow<'_, Value>> {
        self.read_with(name, |ty| Some(Value::str(ty)))
    }

    /// [`Self::read`], the text of the event's type built by `text`: called
    /// for `event_type` alone, on an event that has no such field.
    #[doc(hidden)]
    #[inline]
    pub fn read_with(
        &self,
        name: &str,
        text: impl FnOnce(&str) -> Option<Value>,
    ) -> Option<Cow<'_, Value>> {
        if name == TIME_KEY {
            return self.time_millis().map(|ms| Cow::Owned(Value::Int(ms)));
        }
        match self.data.get(name) {
            Some(value) => Some(Cow::Borrowed(value)),
            None if name == TYPE_KEY => text(&self.event_type).map(Cow::Owned),
            None => None,
        }
    }

    /// Creates a new event with the given type and current timestamp.
    pub fn new(event_type: impl Into<Arc<str>>) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp: Utc::now(),
            data: IndexMap::with_hasher(FxBuildHasher),
        }
    }

    /// Creates a new event with a specific timestamp (avoids Utc::now() syscall).
    pub fn new_at(event_type: impl Into<Arc<str>>, timestamp: DateTime<Utc>) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp,
            data: IndexMap::with_hasher(FxBuildHasher),
        }
    }

    /// Creates a new event with pre-allocated capacity for fields.
    /// Use this when you know the approximate number of fields in advance.
    pub fn with_capacity(event_type: impl Into<Arc<str>>, capacity: usize) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp: Utc::now(),
            data: IndexMap::with_capacity_and_hasher(capacity, FxBuildHasher),
        }
    }

    /// Creates a new event with pre-allocated capacity and a specific timestamp.
    pub fn with_capacity_at(
        event_type: impl Into<Arc<str>>,
        capacity: usize,
        timestamp: DateTime<Utc>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp,
            data: IndexMap::with_capacity_and_hasher(capacity, FxBuildHasher),
        }
    }

    /// Creates a new event from pre-built fields map.
    /// Use this when you already have the fields constructed (e.g., from JSON parsing).
    pub fn from_fields(event_type: impl Into<Arc<str>>, data: FxIndexMap<Arc<str>, Value>) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp: Utc::now(),
            data,
        }
    }

    /// Creates a new event from pre-built fields map with String keys (converts to `Arc<str>`).
    pub fn from_string_fields(
        event_type: impl Into<Arc<str>>,
        data: FxIndexMap<String, Value>,
    ) -> Self {
        let converted: FxIndexMap<Arc<str>, Value> =
            data.into_iter().map(|(k, v)| (Arc::from(k), v)).collect();
        Self {
            event_type: event_type.into(),
            timestamp: Utc::now(),
            data: converted,
        }
    }

    /// Creates a new event from pre-built fields map with a specific timestamp.
    pub fn from_fields_with_timestamp(
        event_type: impl Into<Arc<str>>,
        timestamp: DateTime<Utc>,
        data: FxIndexMap<Arc<str>, Value>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            timestamp,
            data,
        }
    }

    /// Sets the event's timestamp (builder pattern).
    pub const fn with_timestamp(mut self, ts: DateTime<Utc>) -> Self {
        self.timestamp = ts;
        self
    }

    /// Adds a field to the event (builder pattern).
    pub fn with_field(mut self, key: impl Into<Arc<str>>, value: impl Into<Value>) -> Self {
        self.data.insert(key.into(), value.into());
        self
    }

    /// Looks up a field value by name.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.data.get(key)
    }

    /// Looks up a field and extracts it as `f64`.
    pub fn get_float(&self, key: &str) -> Option<f64> {
        self.data.get(key).and_then(|v| v.as_float())
    }

    /// Looks up a field and extracts it as `i64`.
    pub fn get_int(&self, key: &str) -> Option<i64> {
        self.data.get(key).and_then(|v| v.as_int())
    }

    /// Looks up a field and extracts it as a string slice.
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.data.get(key).and_then(|v| v.as_str())
    }

    /// The field `member` of `name`, when this event is a match that has one:
    /// a join's gives it as `name.member`, and a sequence's, which has
    /// `_count_name` for each step it holds, as `name_member`. On any other
    /// event a field `name_member` is no field of `name`.
    #[doc(hidden)]
    pub fn field_of(&self, name: &str, member: &str) -> Option<&Value> {
        const COUNT: &str = "_count_";
        // The three names, all in one text.
        let end = COUNT.len() + name.len();
        let mut names = String::with_capacity(end + 1 + member.len());
        names.push_str(COUNT);
        names.push_str(name);
        names.push('.');
        names.push_str(member);
        if let Some(value) = self.get(&names[COUNT.len()..]) {
            return Some(value);
        }
        self.get(&names[..end])?;
        names.truncate(end);
        names.push('_');
        names.push_str(member);
        self.get(&names[COUNT.len()..])
    }

    /// Serialize for sink output: one flat JSON object, `event_type`, then
    /// `timestamp`, then the data fields in their order.
    ///
    /// Each key is written once. `timestamp` is the event's time, and a
    /// data field of that name is left out. `event_type` is the value of the
    /// data field `event_type` when there is one (`.emit(event_type: "Z")`),
    /// written as it is, and the event's type otherwise; the event keeps its
    /// type, which streams read it by.
    pub fn to_sink_payload(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(256);
        self.write_sink_payload(&mut buf);
        buf
    }

    /// Serialize the sink payload into a caller-provided buffer.
    ///
    /// Appends to `buf` without clearing it. Batch senders reuse one buffer
    /// across a whole batch (clearing between events) to avoid a `Vec`
    /// allocation per event.
    pub fn write_sink_payload(&self, buf: &mut Vec<u8>) {
        use serde::ser::SerializeMap;
        use serde::Serializer;
        let mut ser = serde_json::Serializer::new(buf);
        let mut map = ser
            .serialize_map(Some(2 + self.data.len()))
            .expect("serialize_map to Vec<u8> should not fail");
        // The type the output names is the one it is published with, in
        // the envelope's place: a second `event_type` key after the first
        // was read as the first, the last or an error, by reader.
        match self.data.get(TYPE_KEY) {
            Some(named) => map.serialize_entry(TYPE_KEY, named),
            None => map.serialize_entry(TYPE_KEY, self.event_type.as_ref()),
        }
        .expect("serializing event_type entry should not fail");
        map.serialize_entry(TIME_KEY, &self.timestamp)
            .expect("serializing timestamp entry should not fail");
        for (k, v) in &self.data {
            if !every_event_has(k) {
                map.serialize_entry(k.as_ref(), v)
                    .expect("serializing data field entry should not fail");
            }
        }
        map.end()
            .expect("finalizing JSON map serialization should not fail");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn test_event_new() {
        let event = Event::new("TestEvent");
        assert_eq!(&*event.event_type, "TestEvent");
        assert!(event.data.is_empty());
    }

    #[test]
    fn test_event_new_from_string() {
        let event = Event::new("TestEvent".to_string());
        assert_eq!(&*event.event_type, "TestEvent");
    }

    #[test]
    fn test_event_with_timestamp() {
        let ts = Utc.with_ymd_and_hms(2025, 1, 15, 10, 30, 0).unwrap();
        let event = Event::new("Test").with_timestamp(ts);
        assert_eq!(event.timestamp, ts);
    }

    #[test]
    fn test_event_with_field() {
        let event = Event::new("Test")
            .with_field("name", "value")
            .with_field("count", 42i64);

        assert_eq!(event.data.len(), 2);
        assert_eq!(event.get("name"), Some(&Value::Str("value".into())));
        assert_eq!(event.get("count"), Some(&Value::Int(42)));
    }

    #[test]
    fn test_event_get_float() {
        let event = Event::new("Test")
            .with_field("price", 19.99f64)
            .with_field("quantity", 5i64);

        assert_eq!(event.get_float("price"), Some(19.99));
        assert_eq!(event.get_float("quantity"), Some(5.0));
        assert_eq!(event.get_float("missing"), None);
    }

    #[test]
    fn test_event_get_int() {
        let event = Event::new("Test")
            .with_field("count", 42i64)
            .with_field("ratio", 3.7f64);

        assert_eq!(event.get_int("count"), Some(42));
        assert_eq!(event.get_int("ratio"), Some(3));
        assert_eq!(event.get_int("missing"), None);
    }

    #[test]
    fn test_event_get_str() {
        let event = Event::new("Test").with_field("name", "Alice");
        assert_eq!(event.get_str("name"), Some("Alice"));
        assert_eq!(event.get_str("missing"), None);
    }

    /// The time comes before a field of its name, and a field named
    /// `event_type` before the type.
    #[test]
    fn a_name_every_event_has_is_read_without_a_field() {
        let at = |ms| DateTime::from_timestamp_millis(ms).unwrap();
        let read = |event: &Event, name: &str| event.read(name).map(Cow::into_owned);

        let bare = Event::new_at("Order", at(1_000)).with_field("n", 1i64);
        assert_eq!(read(&bare, "timestamp"), Some(Value::Int(1_000)));
        assert_eq!(read(&bare, "event_type"), Some(Value::str("Order")));
        assert_eq!(read(&bare, "n"), Some(Value::Int(1)));
        assert_eq!(read(&bare, "m"), None);

        let named = bare
            .with_field("timestamp", 7i64)
            .with_field("event_type", Value::Null);
        assert_eq!(read(&named, "timestamp"), Some(Value::Int(1_000)));
        assert_eq!(read(&named, "event_type"), Some(Value::Null));

        let mut timeless = named;
        crate::event_time::stamp(&mut timeless, crate::event_time::EventTime::Unreadable);
        assert_eq!(read(&timeless, "timestamp"), None);

        assert!(every_event_has("timestamp") && every_event_has("event_type"));
        assert!(!every_event_has("Timestamp") && !every_event_has("event_typ"));
    }

    /// `Order.x` is the field a join's match has under that name, `a_x` that
    /// of the step `a` where the event says it is a match with that step.
    #[test]
    fn a_field_of_a_name_is_the_matchs_own() {
        let matched = Event::new("M")
            .with_field("Order.x", 1i64)
            .with_field("Order_x", 2i64)
            .with_field("_count_a", 1i64)
            .with_field("a_x", 3i64)
            .with_field("b_x", 4i64);
        assert_eq!(matched.field_of("Order", "x"), Some(&Value::Int(1)));
        assert_eq!(matched.field_of("a", "x"), Some(&Value::Int(3)));
        for (name, member) in [("Order", "y"), ("a", "y"), ("b", "x"), ("", "x")] {
            assert_eq!(matched.field_of(name, member), None, "{name}.{member}");
        }
    }

    #[test]
    fn test_event_overwrite_field() {
        let event = Event::new("Test")
            .with_field("key", "first")
            .with_field("key", "second");

        assert_eq!(event.get_str("key"), Some("second"));
        assert_eq!(event.data.len(), 1);
    }

    #[test]
    fn test_event_new_at_avoids_now() {
        let ts = Utc.with_ymd_and_hms(2020, 6, 15, 12, 0, 0).unwrap();
        let event = Event::new_at("Sensor", ts);
        assert_eq!(&*event.event_type, "Sensor");
        assert_eq!(event.timestamp, ts);
        assert!(event.data.is_empty());
    }

    #[test]
    fn test_event_with_capacity_preallocates() {
        let event = Event::with_capacity("BigEvent", 10)
            .with_field("a", 1i64)
            .with_field("b", 2i64);
        assert_eq!(event.data.len(), 2);
        // Capacity should be at least 10 (may be rounded up by allocator)
        assert!(event.data.capacity() >= 10);
    }

    #[test]
    fn test_event_with_capacity_at() {
        let ts = Utc.with_ymd_and_hms(2025, 3, 1, 0, 0, 0).unwrap();
        let event = Event::with_capacity_at("Batch", 5, ts);
        assert_eq!(&*event.event_type, "Batch");
        assert_eq!(event.timestamp, ts);
        assert!(event.data.capacity() >= 5);
    }

    #[test]
    fn test_event_from_fields() {
        let mut data: FxIndexMap<Arc<str>, Value> = IndexMap::with_hasher(FxBuildHasher);
        data.insert(Arc::from("x"), Value::Float(1.5));
        data.insert(Arc::from("y"), Value::Float(2.5));
        let event = Event::from_fields("Point", data);
        assert_eq!(&*event.event_type, "Point");
        assert_eq!(event.get_float("x"), Some(1.5));
        assert_eq!(event.get_float("y"), Some(2.5));
    }

    #[test]
    fn test_event_from_string_fields_converts_keys() {
        let mut data: FxIndexMap<String, Value> = IndexMap::with_hasher(FxBuildHasher);
        data.insert("name".to_string(), Value::str("Alice"));
        let event = Event::from_string_fields("User", data);
        assert_eq!(event.get_str("name"), Some("Alice"));
    }

    #[test]
    fn test_event_to_sink_payload_json() {
        let ts = Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap();
        let event = Event::new("Order")
            .with_timestamp(ts)
            .with_field("amount", 99i64);
        let payload = event.to_sink_payload();
        let json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(json["event_type"], "Order");
        assert_eq!(json["amount"], 99);
        // timestamp should be present in the output
        assert!(json.get("timestamp").is_some());
    }

    /// H44: a data field `event_type` is the payload's type, written once
    /// in the envelope's place and as it is; without one, the event's type.
    /// The event keeps its type. `timestamp` is the event's time, once.
    #[test]
    fn the_payload_writes_each_key_once() {
        let ts = Utc.with_ymd_and_hms(2026, 2, 4, 10, 30, 0).unwrap();
        let named = |ty: Value| {
            Event::new("S")
                .with_timestamp(ts)
                .with_field("y", 1i64)
                .with_field("event_type", ty)
                .with_field("z", 2i64)
        };
        let text = |e: &Event| String::from_utf8(e.to_sink_payload()).unwrap();
        assert_eq!(
            text(&named(Value::str("Z"))),
            r#"{"event_type":"Z","timestamp":"2026-02-04T10:30:00Z","y":1,"z":2}"#
        );
        assert_eq!(
            text(&named(Value::Int(7))),
            r#"{"event_type":7,"timestamp":"2026-02-04T10:30:00Z","y":1,"z":2}"#
        );
        assert_eq!(
            text(&named(Value::Null)),
            r#"{"event_type":null,"timestamp":"2026-02-04T10:30:00Z","y":1,"z":2}"#
        );
        assert_eq!(&*named(Value::str("Z")).event_type, "S");
        let plain = Event::new("S").with_timestamp(ts).with_field("y", 1i64);
        assert_eq!(
            text(&plain),
            r#"{"event_type":"S","timestamp":"2026-02-04T10:30:00Z","y":1}"#
        );
        assert_eq!(
            text(&plain.with_field("timestamp", 5i64)),
            r#"{"event_type":"S","timestamp":"2026-02-04T10:30:00Z","y":1}"#
        );
    }
}
