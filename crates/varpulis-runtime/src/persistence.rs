//! The state of an engine, as a checkpoint holds it.
//!
//! [`Engine::create_checkpoint`](crate::Engine::create_checkpoint) gives an
//! [`EngineCheckpoint`]: the events in its windows, the runs of its patterns,
//! what its joins hold, its variables, its clocks and its counts.
//! [`Engine::restore_checkpoint`](crate::Engine::restore_checkpoint) takes one
//! back. [`codec`](crate::codec) writes one to bytes and reads it; where the
//! bytes are kept is the host's.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use indexmap::map::Entry;
use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use serde::de::value::{MapAccessDeserializer, SeqAccessDeserializer};
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use varpulis_core::parts::Part;

use crate::event::{Event, SharedEvent};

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
    /// The steps, or the sources, of the match this event is. Absent of any
    /// other event, and from the checkpoints of v0.11.0.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<SerializableStep>,
}

/// A step of a sequence's match, or a source of a join's, as a checkpoint
/// holds it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializableStep {
    /// Its name.
    pub name: String,
    /// How many events the step took, of a closure how many it lists:
    /// `None` for a source of a join.
    pub count: Option<usize>,
    /// The other name of a source.
    pub second: Option<String>,
    /// The events of it that the match holds, in their order: their places
    /// in [`EngineCheckpoint::events`], each before that of the match. The
    /// last one is not in the count when a closure took more events than it
    /// lists.
    pub events: Vec<usize>,
}

impl SerializableStep {
    /// Whether a match at `place` in the list, or after it, holds what the
    /// step says: all the events it counts, or the first and the last alone,
    /// each before the match. A closure that lists as many as it can has its
    /// last event after them.
    fn is_held(&self, place: usize) -> bool {
        const LISTED: usize = varpulis_core::validate::MAX_KLEENE_EVENTS as usize;
        let held = self.events.len();
        let as_many = match self.count {
            Some(0) => held == 0,
            Some(LISTED) if held == LISTED + 1 => true,
            Some(count) => held == count || (held == 2 && count > 2),
            None => held <= 1,
        };
        as_many && self.events.iter().all(|&event| event < place)
    }
}

impl SerializableEvent {
    /// `event`, the events of its steps at `places`.
    fn of(event: &Event, places: &FxHashMap<*const Event, usize>) -> Self {
        let step = |part: &Part| SerializableStep {
            name: part.name().to_string(),
            count: part.count(),
            second: part.second().map(ToString::to_string),
            events: part
                .held()
                .iter()
                .map(|event| places[&Arc::as_ptr(event)])
                .collect(),
        };
        Self {
            steps: event.parts().iter().map(step).collect(),
            ..Self::from(event)
        }
    }

    /// The event, those of its steps among `events`, which come before it.
    fn event(self, events: &[SharedEvent], names: &mut Names) -> Event {
        let timestamp = self.time().unwrap_or_else(chrono::Utc::now);
        let event_type = names.shared(&self.event_type);
        let mut event = Event::with_capacity_at(event_type, self.fields.len(), timestamp);
        for (k, v) in self.fields {
            event
                .data
                .insert(names.shared(&k), serializable_to_value(v, names));
        }
        let mut part = |step: SerializableStep| {
            let held = step.events.into_iter();
            let mut held = held.filter_map(|place| events.get(place).cloned());
            let name = names.shared(&step.name);
            match step.count {
                Some(count) => Part::restored(name, count, held.collect()),
                None => {
                    let second = step.second.map(|second| names.shared(&second));
                    Part::source(name, second, held.next())
                }
            }
        };
        let parts = self.steps.into_iter().map(&mut part).collect();
        event.made_of(parts)
    }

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

    /// What tells it from another event: its type, its time and its fields, in
    /// no order. v0.11.0 can write the fields of one event in one order in a
    /// run's stack and in another in what the run captured. No value is nested
    /// deeper than [`EngineCheckpoint::check_contents`] allows.
    pub(crate) fn key(&self) -> String {
        let fields = self.fields.iter();
        let mut fields: Vec<_> = fields.map(|(n, v)| (n, in_key_order(v))).collect();
        fields.sort_by(|a, b| a.0.cmp(b.0));
        let time = (self.timestamp_ms, self.timestamp_ns);
        format!("{:?}", (&self.event_type, time, fields))
    }
}

/// `value` with the entries of its maps, at every level, in the order of
/// their keys.
fn in_key_order(value: &SerializableValue) -> SerializableValue {
    use SerializableValue as V;
    match value {
        V::Array(items) => V::Array(items.iter().map(in_key_order).collect()),
        V::Map(entries) => {
            let entries = entries.iter();
            let mut entries: Vec<_> = entries
                .map(|(key, value)| (key.clone(), in_key_order(value)))
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            V::Map(entries)
        }
        other => other.clone(),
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

/// Convert a `SerializableValue` back to a `varpulis_core::Value`, which shares
/// its texts and the keys of its maps with the others that `names` has seen.
fn serializable_to_value(sv: SerializableValue, names: &mut Names) -> varpulis_core::Value {
    match sv {
        SerializableValue::Int(i) => varpulis_core::Value::Int(i),
        SerializableValue::Float(f) => varpulis_core::Value::Float(f),
        SerializableValue::Bool(b) => varpulis_core::Value::Bool(b),
        SerializableValue::String(s) => varpulis_core::Value::Str(names.shared(&s)),
        SerializableValue::Null => varpulis_core::Value::Null,
        SerializableValue::Timestamp(ts) => varpulis_core::Value::Timestamp(ts),
        SerializableValue::Duration(d) => varpulis_core::Value::Duration(d),
        SerializableValue::Array(arr) => {
            let items = arr.into_iter().map(|v| serializable_to_value(v, names));
            varpulis_core::Value::array(items.collect())
        }
        SerializableValue::Map(entries) => {
            let mut map: IndexMap<std::sync::Arc<str>, varpulis_core::Value, FxBuildHasher> =
                IndexMap::with_hasher(FxBuildHasher);
            for (k, v) in entries {
                map.insert(names.shared(&k), serializable_to_value(v, names));
            }
            varpulis_core::Value::map(map)
        }
    }
}

/// The event alone: of a match, what it gives out, without the events it is
/// made of, which are others in the list of a checkpoint
/// ([`EngineCheckpoint::events`]).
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
            steps: Vec::new(),
        }
    }
}

/// The event alone, as the other way.
impl From<SerializableEvent> for Event {
    fn from(se: SerializableEvent) -> Self {
        let alone = SerializableEvent {
            steps: Vec::new(),
            ..se
        };
        alone.event(&[], &mut Names::default())
    }
}

/// The names and the short texts that the events of a checkpoint have in
/// common, a field, a status or a host, each once: a restore shares them between
/// the events, as a decoder does.
#[derive(Default)]
struct Names(FxHashSet<Arc<str>>);

impl Names {
    /// How many it keeps: the texts of a checkpoint can all differ.
    const MOST: usize = 4_096;

    /// The longest it looks for, in bytes: a longer text seldom comes again.
    const LONGEST: usize = 128;

    fn shared(&mut self, name: &str) -> Arc<str> {
        if name.len() > Self::LONGEST {
            return name.into();
        }
        if let Some(name) = self.0.get(name) {
            return Arc::clone(name);
        }
        let name: Arc<str> = name.into();
        if self.0.len() < Self::MOST {
            self.0.insert(Arc::clone(&name));
        }
        name
    }
}

/// The events that the parts of a checkpoint hold, as it is taken: each once,
/// whatever the number of windows, runs, joins and matches that hold it.
///
/// Each part gives it the events it holds, and names each by its place
/// ([`HeldEvent::At`]). An event comes before the matches made of it.
#[derive(Debug, Default)]
pub struct EventList<'a> {
    events: Vec<SerializableEvent>,
    /// The place of each event that another part, or a match, can hold too, by
    /// its address: it is held for as long as the list is written.
    places: FxHashMap<*const Event, usize>,
    held: std::marker::PhantomData<&'a Event>,
}

impl<'a> EventList<'a> {
    /// The place of `event` in the list, which takes it, after the events it
    /// is made of, when nothing had it so far.
    pub fn place(&mut self, event: &'a SharedEvent) -> usize {
        // What holds an event that nothing else does names it once.
        self.place_as(event, Arc::strong_count(event) > 1)
    }

    /// The same for an event that is named twice, whether two parts hold it or one: a
    /// run names what it has in its `and`, and so does what the pattern has read ahead.
    pub(crate) fn place_named_twice(&mut self, event: &'a SharedEvent) -> usize {
        self.place_as(event, true)
    }

    fn place_as(&mut self, event: &'a SharedEvent, shared: bool) -> usize {
        if shared {
            if let Some(place) = self.places.get(&Arc::as_ptr(event)) {
                return *place;
            }
        }
        self.place_parts(event);
        let place = self.write(event);
        if shared {
            self.places.insert(Arc::as_ptr(event), place);
        }
        place
    }

    /// Give a place to each event that `event` is made of, once those it is
    /// made of itself have theirs. No call is inside another: a chain of
    /// matches is as long as the program's chain of streams.
    fn place_parts(&mut self, event: &'a SharedEvent) {
        fn held(event: &Event) -> impl Iterator<Item = &SharedEvent> {
            let parts = event.parts().iter().rev();
            parts.flat_map(|part| part.held().iter().rev())
        }
        let mut waiting: Vec<(&SharedEvent, bool)> = held(event).map(|e| (e, false)).collect();
        while let Some((next, opened)) = waiting.pop() {
            if self.places.contains_key(&Arc::as_ptr(next)) {
                continue;
            }
            if opened || next.parts().is_empty() {
                let place = self.write(next);
                self.places.insert(Arc::as_ptr(next), place);
            } else {
                waiting.push((next, true));
                waiting.extend(held(next).map(|e| (e, false)));
            }
        }
    }

    fn write(&mut self, event: &Event) -> usize {
        self.events.push(SerializableEvent::of(event, &self.places));
        self.events.len() - 1
    }

    /// What [`EngineCheckpoint::events`] holds.
    pub fn into_events(self) -> Vec<SerializableEvent> {
        self.events
    }
}

/// The events of a checkpoint's list as a restore puts them back, one for each
/// place: all that name a place share the event there.
pub fn shared_events(list: Vec<SerializableEvent>) -> Vec<SharedEvent> {
    let mut names = Names::default();
    let mut events = Vec::with_capacity(list.len());
    for event in list {
        let event = event.event(&events, &mut names);
        events.push(Arc::new(event));
    }
    events
}

/// An event that a part of a checkpoint holds.
///
/// Written as its place, a number. A reader takes a whole event too, as a
/// checkpoint of v0.11.0 has one wherever it holds it.
#[derive(Debug, Clone)]
pub enum HeldEvent {
    /// The one at this place in [`EngineCheckpoint::events`].
    At(usize),
    /// The event itself: [`EngineCheckpoint::validate_and_migrate`] gives it a
    /// place in the list.
    Whole(Box<SerializableEvent>),
}

impl HeldEvent {
    /// Its place in the list: past any for a whole event, which has none yet.
    pub(crate) const fn place(&self) -> usize {
        match self {
            Self::At(place) => *place,
            Self::Whole(_) => usize::MAX,
        }
    }

    /// Name an event that is whole by the place that `list` gives it.
    fn take_place(&mut self, list: impl FnOnce(SerializableEvent) -> usize) {
        *self = match std::mem::replace(self, Self::At(usize::MAX)) {
            Self::Whole(event) => Self::At(list(*event)),
            named => named,
        };
    }

    /// The event, `events` being those of the list, which has its place.
    pub(crate) fn of(&self, events: &[SharedEvent]) -> SharedEvent {
        match self {
            Self::At(place) => Arc::clone(&events[*place]),
            Self::Whole(event) => Arc::new(Event::from((**event).clone())),
        }
    }
}

impl Serialize for HeldEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::At(place) => place.serialize(serializer),
            Self::Whole(event) => event.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for HeldEvent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PlaceOrEvent;

        impl<'de> Visitor<'de> for PlaceOrEvent {
            type Value = HeldEvent;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the place of an event, or an event")
            }

            fn visit_u64<E: de::Error>(self, place: u64) -> Result<HeldEvent, E> {
                usize::try_from(place).map(HeldEvent::At).map_err(E::custom)
            }

            fn visit_map<A: MapAccess<'de>>(self, fields: A) -> Result<HeldEvent, A::Error> {
                let event = Deserialize::deserialize(MapAccessDeserializer::new(fields))?;
                Ok(HeldEvent::Whole(event))
            }

            // A binary format writes a struct as the list of its fields.
            fn visit_seq<A: SeqAccess<'de>>(self, fields: A) -> Result<HeldEvent, A::Error> {
                let event = Deserialize::deserialize(SeqAccessDeserializer::new(fields))?;
                Ok(HeldEvent::Whole(event))
            }
        }

        deserializer.deserialize_any(PlaceOrEvent)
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

    /// Reads a float: a number, or `"NaN"`, `"inf"` or `"-inf"`. An earlier
    /// version writes a null for the three of them, in JSON, and does not say
    /// which: it reads as a NaN, which is above no number and below none.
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

        fn visit_unit<E: de::Error>(self) -> Result<f64, E> {
            Ok(f64::NAN)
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

/// The windows of a [`WindowCheckpoint`] by key, one for each.
type WindowsByKey<'a> =
    IndexMap<varpulis_core::PartitionKey, Cow<'a, PartitionedWindowCheckpoint>, FxBuildHasher>;

/// Checkpoint for window state
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WindowCheckpoint {
    /// Events currently in the window
    pub events: Vec<HeldEvent>,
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
    /// What the window reads, its key and its size, as the program writes
    /// them (`Reading.partition_by(room).window(5m)`), but for a stream that
    /// only filters, which is its type at the source: a restore in a program
    /// that writes another is refused while an event is in the window. Absent
    /// from older snapshots, which are judged by what they hold.
    #[serde(default)]
    pub shape: Option<String>,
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

    /// The window of each value of `field`, and how many events are in none,
    /// `events` being those of the checkpoint's list.
    ///
    /// Two partitions of a snapshot can be of one key: `[7]` and `[7.0]` were
    /// two. Their windows are brought together, in the order of their texts
    /// ([`PartitionedWindowCheckpoint::join`]).
    pub(crate) fn by_key(&self, field: &str, events: &[SharedEvent]) -> (WindowsByKey<'_>, u64) {
        let mut without_key = self.events.len() as u64;
        let mut partitions: Vec<_> = self.partitions.iter().collect();
        partitions.sort_unstable_by_key(|(text, _)| *text);
        let mut windows = WindowsByKey::default();
        for (text, window) in partitions {
            let key = window.key(field, text, events);
            match key.map(|key| windows.entry(key)) {
                Some(Entry::Vacant(entry)) => _ = entry.insert(Cow::Borrowed(window)),
                Some(Entry::Occupied(mut entry)) => entry.get_mut().to_mut().join(window, events),
                None => without_key += window.events.len() as u64,
            }
        }
        (windows, without_key)
    }

    /// Whether no event is in it: its clocks alone say that the window read
    /// any.
    pub(crate) fn holds_nothing(&self) -> bool {
        let mut partitions = self.partitions.values();
        self.events.is_empty() && partitions.all(|partition| partition.events.is_empty())
    }

    fn held_mut(&mut self) -> impl Iterator<Item = &mut HeldEvent> {
        let partitions = self.partitions.values_mut();
        let by_key = partitions.flat_map(|partition| &mut partition.events);
        self.events.iter_mut().chain(by_key)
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
    pub events: Vec<HeldEvent>,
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

    /// Bring in the window of a key that is this one: the events of both, in
    /// the order of their times, `events` being those of the checkpoint's list.
    /// What comes before the end of the last window that either closed is late.
    /// A sliding window opens with the first event held, so that each is in one.
    /// A sliding count window has taken since its last result what each of the
    /// two has.
    fn join(&mut self, other: &Self, events: &[SharedEvent]) {
        self.events.extend_from_slice(&other.events);
        let time = |held: &HeldEvent| held.of(events).timestamp;
        self.events.sort_by_cached_key(time);
        if other.closed_through() > self.closed_through() {
            self.closed_through_ms = other.closed_through_ms;
            self.closed_through_ns = other.closed_through_ns;
        }
        (self.window_start_ms, self.window_start_ns) = (None, None);
        let since = self.since_emit.zip(other.since_emit);
        self.since_emit = since.map(|(a, b)| a.saturating_add(b));
    }

    /// This checkpoint, filed under `key`.
    pub(crate) fn with_key(self, key: &varpulis_core::PartitionKey) -> Self {
        Self {
            key: Some(value_to_serializable(key.value())),
            ..self
        }
    }

    /// The key of the partition a snapshot filed under `text`, for a window
    /// keyed by `field`, `events` being those of the snapshot's list. A
    /// snapshot written before keys had a kind filed a number and a string of
    /// the same text under one text, and the events
    /// without the key under `"default"`: the key of the partition's first
    /// event stands in for it, and `None` says its events carry no key. A
    /// partition with no event and no key takes the one its text names;
    /// `None` when that key nests deeper than [`MAX_VALUE_DEPTH`], which
    /// [`EngineCheckpoint::check_partition_texts`] refuses first.
    ///
    /// [`MAX_VALUE_DEPTH`]: crate::MAX_VALUE_DEPTH
    pub(crate) fn key(
        &self,
        field: &str,
        text: &str,
        events: &[SharedEvent],
    ) -> Option<varpulis_core::PartitionKey> {
        use varpulis_core::PartitionKey;
        if let Some(key) = &self.key {
            return Some(PartitionKey::from_value(ser_to_value(key.clone())));
        }
        match self.events.first() {
            Some(first) => {
                let first = first.of(events);
                let value = first.data.get(field)?;
                Some(PartitionKey::from_value(value.clone()))
            }
            None => partition_key_from_text(text).ok(),
        }
    }
}

/// Why a checkpoint is not written, read or restored
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// Serialization error
    #[error("Serialization error: {0}")]
    SerializationError(String),
    /// Checkpoint version is newer than this binary supports
    #[error(
        "Checkpoint version {checkpoint_version} is newer than supported version {current_version}"
    )]
    IncompatibleVersion {
        checkpoint_version: u32,
        current_version: u32,
    },
    /// The checkpoint holds what the program has no place for, or what no
    /// program writes: what differs, and what to do next, for a person to
    /// read.
    #[error(
        "{0}. Start without it, or feed the events again, as far back as `reach()` says, if it \
         gives a length"
    )]
    Unfit(String),
}

/// Current checkpoint schema version.
///
/// A checkpoint is written in the first version, from 2 on, that has a place for
/// all it holds: 3 for an event, in [`EngineCheckpoint::events`], or an
/// [`EngineCheckpoint::waiting`], and 4 for a run that says what its closure had
/// taken as an event was read ([`RunCheckpoint::and_had_taken`]), or that it is over
/// ([`RunCheckpoint::and_closure_is_over`]).
pub const CHECKPOINT_VERSION: u32 = 4;

/// Default version for deserialized checkpoints that lack a version field (pre-versioning).
const fn default_checkpoint_version() -> u32 {
    1
}

/// The state of an engine.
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
    /// Where the sources of an engine that read them itself stood, by
    /// connector and partition: the engine reads none, writes it empty and
    /// restores nothing from it. Kept for the same reason as
    /// `distinct_states`.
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
    /// The clock of each type that a step of a sequence takes and that a
    /// count window or a session window makes: the latest time of an event
    /// of it (nanoseconds since the epoch). A type without one, as in a
    /// snapshot written before it was kept, has no clock until its next
    /// event, and ends no run until then.
    #[serde(default)]
    pub made_type_clocks: HashMap<String, i64>,
    /// The events that the windows, the runs, the joins, the matches and what
    /// waits hold, each once, before the matches made of it: they name it by
    /// its place here. Absent from the checkpoints of v0.11.0, which hold each
    /// event whole wherever they hold it ([`HeldEvent::Whole`]).
    #[serde(default)]
    pub events: Vec<SerializableEvent>,
    /// What the streams have yet to read, what they keep of the order they read
    /// in, how late what a silence left comes, and how long each type had been
    /// silent: `None` while there is none of it. It stays the last field: left
    /// out when there is none, it would shift those after it in a binary
    /// checkpoint, which is positional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<WaitingCheckpoint>,
}

/// What came in that a stream has yet to read, as what is due before it is
/// still to come.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WaitingCheckpoint {
    /// What each input event that something waiting is or comes from has left
    /// of its budget: steps, then bytes.
    pub(crate) budgets: Vec<(u64, u64)>,
    /// The streams that have something to read, or that are below one, by
    /// name.
    pub(crate) streams: HashMap<String, StreamWaitingCheckpoint>,
    /// How many input events and closes have a number so far.
    pub(crate) numbers: u64,
    /// The types whose first event came behind the clock that an idle grace
    /// gave those not read yet, each with that clock, in nanoseconds since the
    /// epoch, while its own has not passed it: what comes of them is late by
    /// it.
    #[serde(default)]
    pub(crate) first_behind_ns: HashMap<String, i64>,
    /// How many streams are in `streams`, and how many items wait for them
    /// all: one left out on the way is missed.
    #[serde(default)]
    pub(crate) held: Option<(usize, usize)>,
    /// How long each type had been silent. It stays the last field, or MessagePack
    /// reads the field after it in its place: a snapshot of a host that gives no
    /// arrival has none, and leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) silence: Option<SilenceCheckpoint>,
}

/// How long each type had been silent, on the arrivals that the host gives with
/// the events: when the last of it came. An engine that has no place for it
/// counts silence from its restore. A time is in nanoseconds since the epoch.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct SilenceCheckpoint {
    /// For each type read, the latest time read and the latest arrival.
    pub(crate) types: HashMap<String, (i64, i64)>,
    /// The time and the arrival of the first event read, whatever its type.
    pub(crate) first: Option<(i64, i64)>,
    /// The clock of a type not read yet, once it has been silent past the idle
    /// grace.
    pub(crate) unread: Option<i64>,
}

/// What one stream has yet to read ([`WaitingCheckpoint`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct StreamWaitingCheckpoint {
    /// In the order it reads them.
    pub(crate) items: Vec<WaitingItem>,
    /// How far it has read, in nanoseconds since the epoch, once something
    /// waits for it.
    pub(crate) read_through_ns: Option<i64>,
    /// The clock of each type its pattern waits for as something began to
    /// wait, in nanoseconds since the epoch.
    pub(crate) step_clocks_ns: HashMap<String, i64>,
    /// The type it waited for when it stopped waiting, with the clock of the
    /// type then.
    pub(crate) stopped: Option<(String, Option<i64>)>,
    /// The turn of what it read or closed last, while something it gives can
    /// still come before what a window above, whose events go on, gave last.
    pub(crate) read_last: Option<WaitingTurn>,
}

/// An event or a result that a stream has yet to read, and its place among
/// the others.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WaitingItem {
    /// Its place in [`EngineCheckpoint::events`].
    pub(crate) event: usize,
    /// The place of its input event in [`WaitingCheckpoint::budgets`].
    pub(crate) budget: usize,
    pub(crate) turn: WaitingTurn,
    /// The streams that only filter which it came too late for, by name: no
    /// step takes it through one of them.
    #[serde(default)]
    pub(crate) refused_by: Vec<String>,
}

/// The place of an item among those of its instant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WaitingTurn {
    /// The input event that it is or comes from, or the close.
    pub(crate) start: WaitingStart,
    /// Its place in what the close or the input event gave.
    pub(crate) index: usize,
    /// Its passage through each stream from there, the last first: the
    /// place of the stream among the readers of what it read, and that of
    /// the result in what it gave.
    pub(crate) way: Vec<(usize, usize)>,
    /// What it comes out with, where that is not `start`.
    pub(crate) after: Option<WaitingStart>,
    /// How far behind the clock of its type the input event came, in
    /// nanoseconds, held at `u64::MAX` ([`RunCheckpoint::late_ns`]). Absent
    /// when it came in time, and for what a close gave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) late_ns: Option<u64>,
}

/// An input event or a close.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WaitingStart {
    /// When it was due, in nanoseconds since the epoch.
    pub(crate) due_ns: i64,
    /// The stream whose close it is; `None` for an input event.
    pub(crate) closed_by: Option<String>,
    /// Its number in all that was read and closed ([`WaitingCheckpoint`]).
    pub(crate) number: u64,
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
    /// The period of each, in nanoseconds: a timer that has another starts its
    /// schedule at the clock. Absent from older checkpoints, whose timers go on
    /// from the time they were to fire next.
    #[serde(default)]
    pub every_ns: HashMap<String, i64>,
}

impl EngineCheckpoint {
    /// The version it is written in: the first, from 2 on, that has a place for
    /// all it holds. One that says a later version has lost what that version
    /// is for.
    pub(crate) fn version_needed(&self) -> u32 {
        let waiting = self.waiting.as_ref();
        let of_version_3 = waiting.is_some_and(WaitingCheckpoint::is_of_version_3);
        if self.runs().any(|run| run.and_had_taken.is_some()) {
            4
        } else if self.events.is_empty() && !of_version_3 {
            2
        } else {
            3
        }
    }

    /// The runs of its patterns.
    fn runs(&self) -> impl Iterator<Item = &RunCheckpoint> {
        self.sase_states.values().flat_map(|sase| {
            let of_the_keys = sase.partitioned_runs.values().flatten();
            sase.active_runs.iter().chain(of_the_keys)
        })
    }

    /// Validate and migrate a checkpoint to the current schema version.
    ///
    /// Returns `Err` if the checkpoint is from a future version that this
    /// binary does not understand (forward-incompatible), or if it does not
    /// hold together: a part names an event that the checkpoint does not have, a
    /// match lacks one that a step of it took, nothing holds an event, or a list
    /// or a map, in a value or in the text of a key, is nested deeper than
    /// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH). A restore calls it before it
    /// changes anything, on a copy of its own: a checkpoint keeps the version it
    /// was written with, which says whether it can hold what waits.
    pub fn validate_and_migrate(&mut self) -> Result<(), StoreError> {
        if self.version > CHECKPOINT_VERSION {
            return Err(StoreError::IncompatibleVersion {
                checkpoint_version: self.version,
                current_version: CHECKPOINT_VERSION,
            });
        }
        self.check_partition_texts()?;
        self.check_contents()?;

        // Apply sequential migrations: v1 → v2 → … → CHECKPOINT_VERSION
        // v1 → v2: source_offsets added. `#[serde(default)]` on the field
        // means older payloads deserialize with an empty map, so the only
        // migration step is bumping the stored version.
        // v2 → v3: each event has a place in one list, and what holds it names
        // the place.
        // v3 → v4: a run at an `and` says what the closure before it had taken as
        // each event that waits was read. One that does not had taken nothing since.
        self.list_whole_events();
        self.version = CHECKPOINT_VERSION;
        Ok(())
    }

    /// Give a place in the list to each event that a window, a run or a join
    /// has whole. A run of v0.11.0 has one event whole wherever it holds it: in
    /// its stack, as the last of a step and in the list of its closures. Those
    /// of the runs that say the same take one place.
    fn list_whole_events(&mut self) {
        let Self {
            window_states,
            sase_states,
            join_states,
            events,
            ..
        } = self;
        let mut list = |event| {
            events.push(event);
            events.len() - 1
        };
        let windows = window_states.values_mut();
        let windows = windows.flat_map(WindowCheckpoint::held_mut);
        let joins = join_states.values_mut();
        let joins = joins.flat_map(|join| join.buffers.values_mut());
        let joins = joins.flat_map(HashMap::values_mut).flatten();
        for held in windows.chain(joins.map(|(_, held)| held)) {
            held.take_place(&mut list);
        }
        let mut of_runs = FxHashMap::default();
        for held in sase_states.values_mut().flat_map(SaseCheckpoint::held_mut) {
            held.take_place(|event| *of_runs.entry(event.key()).or_insert_with(|| list(event)));
        }
    }

    /// Refuses a checkpoint that files a partition, of a window, a pattern
    /// or a join, under a text that names a key nested deeper than
    /// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH).
    fn check_partition_texts(&self) -> Result<(), StoreError> {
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

    /// Refuses a checkpoint that holds a match without an event that a step
    /// of it took; a part that names an event by a place the list does not
    /// have; an event that nothing holds; or a list or a map nested deeper than
    /// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH) levels, with the error
    /// writing it gives: one read from bytes holds none, as reading refuses
    /// them, and one made in memory can.
    fn check_contents(&self) -> Result<(), StoreError> {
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
            made_type_clocks: _,
            events,
            waiting,
        } = self;
        let mut listed = Listed(vec![false; events.len()]);
        for (place, event) in events.iter().enumerate() {
            event_within(place, event)?;
            for held in event.steps.iter().flat_map(|step| &step.events) {
                listed.0[*held] = true;
            }
        }
        for (name, window) in in_order(window_states) {
            window_within(name, window, &mut listed)?;
        }
        for (name, pattern) in in_order(sase_states) {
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
                total_and_events_evicted: _,
                layout: _,
                read_ahead,
            } = pattern;
            let partitioned = partitioned_runs.values().flatten();
            active_runs
                .iter()
                .chain(partitioned)
                .try_for_each(|run| run_within(name, run, &mut listed))?;
            let ahead = read_ahead.iter().flat_map(|ahead| &ahead.events);
            listed.hold_each(name, ahead)?;
        }
        for (name, join) in in_order(join_states) {
            let JoinCheckpoint {
                buffers,
                sources: _,
                join_keys: _,
                window_duration_ms: _,
                source_latest_ns: _,
                shape: _,
                unmatched,
            } = join;
            let held = buffers.values().flat_map(HashMap::values).flatten();
            listed.hold_each(name, held.map(|(_, event)| event))?;
            let mut alone = unmatched.iter();
            alone.try_for_each(|waiting| listed.hold(name, waiting.event))?;
        }
        if let Some(waiting) = waiting {
            waiting.within(&mut listed)?;
        }
        variables.values().try_for_each(value_within)?;
        if listed.0.contains(&false) {
            return Err(StoreError::Unfit(
                "it is not whole: it has events that nothing in it holds".to_string(),
            ));
        }
        Ok(())
    }
}

impl WaitingCheckpoint {
    /// Whether an engine that has no place for it would go on wrongly without
    /// it: it holds more than the silence, which such an engine counts from its
    /// restore.
    pub(crate) fn is_of_version_3(&self) -> bool {
        let Self {
            budgets: _,
            streams,
            numbers: _,
            first_behind_ns,
            held: _,
            silence: _,
        } = self;
        !streams.is_empty() || !first_behind_ns.is_empty()
    }

    /// [`EngineCheckpoint::check_contents`]'s test for what waits.
    fn within(&self, listed: &mut Listed) -> Result<(), StoreError> {
        let Self {
            budgets,
            streams,
            numbers: _,
            first_behind_ns: _,
            held: _,
            silence: _,
        } = self;
        let mut budgets = Listed(vec![false; budgets.len()]);
        for (name, stream) in in_order(streams) {
            for item in &stream.items {
                listed.hold(name, item.event)?;
                budgets.hold(name, item.budget)?;
            }
        }
        Ok(())
    }
}

/// [`EngineCheckpoint::check_contents`]'s test for what names the events of a
/// checkpoint's list: for each place, whether something does.
struct Listed(Vec<bool>);

impl Listed {
    /// The stream `name` holds the event at `place`.
    fn hold(&mut self, name: &str, place: usize) -> Result<(), StoreError> {
        let held = self.0.get_mut(place).ok_or_else(|| {
            let why = format!("stream '{name}' holds an event that the checkpoint does not have");
            StoreError::SerializationError(why)
        })?;
        *held = true;
        Ok(())
    }

    /// The same for each of those that a part of the stream `name` holds.
    fn hold_each<'a>(
        &mut self,
        name: &str,
        held: impl IntoIterator<Item = &'a HeldEvent>,
    ) -> Result<(), StoreError> {
        held.into_iter().try_for_each(|held| match held {
            HeldEvent::At(place) => self.hold(name, *place),
            // None comes before it, for a match to be made of.
            HeldEvent::Whole(event) => event_within(0, event),
        })
    }
}

/// By name, so that a snapshot is refused with the same words each time.
pub(crate) fn in_order<V>(parts: &HashMap<String, V>) -> BTreeMap<&str, &V> {
    let parts = parts.iter();
    parts.map(|(name, part)| (name.as_str(), part)).collect()
}

/// By the text of its key, so that the events of a snapshot have the same
/// places each time.
pub(crate) fn by_key_text<V>(
    parts: &FxHashMap<varpulis_core::PartitionKey, V>,
) -> BTreeMap<String, (&varpulis_core::PartitionKey, &V)> {
    let parts = parts.iter();
    parts
        .map(|(key, part)| (key.snapshot_text(), (key, part)))
        .collect()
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

/// [`EngineCheckpoint::check_contents`]'s test for one value.
fn value_within(value: &SerializableValue) -> Result<(), StoreError> {
    if nests_within(value, crate::MAX_VALUE_DEPTH) {
        Ok(())
    } else {
        Err(StoreError::SerializationError(value_format::too_deep()))
    }
}

/// The same for the event at `place` in the list.
fn event_within(place: usize, event: &SerializableEvent) -> Result<(), StoreError> {
    let SerializableEvent {
        event_type,
        timestamp_ms: _,
        fields,
        timestamp_ns: _,
        steps,
    } = event;
    fields.values().try_for_each(value_within)?;
    match steps.iter().find(|step| !step.is_held(place)) {
        // A match has the name of its stream.
        Some(step) => Err(StoreError::SerializationError(format!(
            "a match of '{event_type}' without an event that its step '{}' took",
            step.name
        ))),
        None => Ok(()),
    }
}

fn window_within(
    name: &str,
    window: &WindowCheckpoint,
    listed: &mut Listed,
) -> Result<(), StoreError> {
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
        shape: _,
    } = window;
    listed.hold_each(name, events)?;
    partitions.values().try_for_each(|partition| {
        let PartitionedWindowCheckpoint {
            events,
            window_start_ms: _,
            closed_through_ms: _,
            since_emit: _,
            key,
            closed_through_ns: _,
            window_start_ns: _,
        } = partition;
        listed.hold_each(name, events)?;
        key.iter().try_for_each(value_within)
    })
}

/// The nanoseconds of `span`, held at `u64::MAX`.
pub(crate) fn span_ns(span: std::time::Duration) -> u64 {
    u64::try_from(span.as_nanos()).unwrap_or(u64::MAX)
}

fn run_within(name: &str, run: &RunCheckpoint, listed: &mut Listed) -> Result<(), StoreError> {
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
        latest_event_ns: _,
        and_after_ns: _,
        earliest_event_ns: _,
        forbidden_let_pass_ns: _,
        absences_from_ns: _,
        event_time_within_ns: _,
        event_time_started_at_ns: _,
        event_time_deadline_ns: _,
        closures,
        and_waits_for: _,
        and_before_forbidden: _,
        late_ns: _,
        in_a_trend: _,
        and_had_taken,
        and_closure_is_over: _,
    } = run;
    let stacked = stack
        .iter()
        .map(|StackEntryCheckpoint { event, alias: _ }| event);
    let listed_by_closures = closures.iter().flat_map(|closure| &closure.events);
    let held = stacked
        .chain(captured.values())
        .chain(kleene_events.iter().flatten())
        .chain(listed_by_closures)
        .chain(and_waiting)
        .chain((and_had_taken.iter().flatten()).filter_map(|had| had.past.as_ref()));
    listed.hold_each(name, held)?;
    partition_key.iter().try_for_each(value_within)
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
    /// Always `None`, and a restore does not read it: an absence completes
    /// on the program's own clocks ([`EngineCheckpoint::source_clocks`]). It
    /// holds the place of the times a snapshot written after v0.11.0 can
    /// have here, since a binary snapshot is positional.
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
    /// Always `None`, as [`Self::type_clocks_ms`].
    #[serde(default)]
    pub type_clocks_ns: Option<HashMap<String, i64>>,
    /// Cumulative events for which a run let go of one that waited in its
    /// `and`. Absent from older checkpoints, which restore it as 0.
    #[serde(default)]
    pub total_and_events_evicted: u64,
    /// The number of all that a run refers to by number in its pattern
    /// (`SaseEngine::layout`): a restore in a pattern that has another is
    /// refused while there is a run. Absent from older checkpoints, whose runs
    /// are judged one by one, as those of every checkpoint are.
    #[serde(default)]
    pub layout: Option<u64>,
    /// What it had read ahead of a source that lags. Left out when it held
    /// nothing.
    // A field that comes after this one has it written always: a positional
    // array leaves out no place but the last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_ahead: Option<ReadAheadCheckpoint>,
}

/// What a pattern holds for its later steps, while the source of an earlier one
/// has not come as far ([`varpulis_sase::ReadAhead`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ReadAheadCheckpoint {
    /// Each event once, in time order, those of one time in the order they came. Those
    /// that a run has in its `and` are among them where a step holds one of their time:
    /// the run goes on from there after the last of its own.
    pub events: Vec<HeldEvent>,
    /// What each step that can hold some does, and each absence that ends the
    /// pattern, in its order.
    pub steps: Vec<StepAheadCheckpoint>,
    /// Those of [`Self::events`] that have completed a match, by their places, in
    /// order. Left out when there is none, as in a pattern without `.latest()`.
    // The last field, as `SaseCheckpoint::read_ahead` is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub given: Vec<usize>,
}

/// What a pattern holds for one step.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StepAheadCheckpoint {
    /// Its events, by their places in [`ReadAheadCheckpoint::events`], in order.
    pub holds: Vec<usize>,
    /// The latest time, in nanoseconds since 1970, of an event that it let go for
    /// want of room, while one of an earlier step can still come before it.
    pub cut_ns: Option<i64>,
}

impl SaseCheckpoint {
    /// Whether no match had begun. What the pattern had read ahead is none: where
    /// it has no place in the program, it is left out.
    pub(crate) fn holds_nothing(&self) -> bool {
        let mut partitioned = self.partitioned_runs.values();
        self.active_runs.is_empty() && partitioned.all(Vec::is_empty)
    }

    /// The events that it holds: those of its runs, taken, the last of a step,
    /// listed by a closure or waiting in an `and`, and those it had read ahead.
    pub(crate) fn held_mut(&mut self) -> impl Iterator<Item = &mut HeldEvent> {
        let partitioned = self.partitioned_runs.values_mut().flatten();
        let runs = self.active_runs.iter_mut().chain(partitioned);
        let read_ahead = self.read_ahead.iter_mut();
        let read_ahead = read_ahead.flat_map(|ahead| &mut ahead.events);
        let of_runs = runs.flat_map(|run| {
            let closures = run.closures.iter_mut();
            let stacked = run.stack.iter_mut().map(|entry| &mut entry.event);
            stacked
                .chain(run.captured.values_mut())
                .chain(run.kleene_events.iter_mut().flatten())
                .chain(closures.flat_map(|closure| &mut closure.events))
                .chain(&mut run.and_waiting)
        });
        of_runs.chain(read_ahead)
    }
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
    /// Captured events, by alias
    pub captured: IndexMap<String, HeldEvent, FxBuildHasher>,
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
    /// The events that the run's closures list, one closure after the other,
    /// in a checkpoint that does not say whose they are, as those of v0.11.0.
    /// `None` in any other ([`Self::closures`]): the field keeps the place of
    /// those after it, a binary checkpoint being positional.
    pub kleene_events: Option<Vec<HeldEvent>>,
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
    pub and_waiting: Vec<HeldEvent>,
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
    /// The time of the latest event the run took whose time was read, to
    /// the nanosecond: an event stamped before it is hidden from the run
    /// (H45). Absent from older checkpoints, which take the latest time of
    /// the run's events.
    #[serde(default)]
    pub latest_event_ns: Option<i64>,
    /// For a run inside an `and`: the time of the latest event it took
    /// before the `and`, or of the one that opened it there, to the
    /// nanosecond, which the `and`'s events must not be stamped before.
    /// Absent from older checkpoints, and where the pattern holds the one
    /// that opened the run no more: the `and` takes its events whatever
    /// their time.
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
    /// What each closure of the run took, in the order they took their first
    /// event. Absent from older checkpoints ([`Self::kleene_events`]), whose
    /// restore reads whose the events are from their aliases in `stack`.
    #[serde(default)]
    pub closures: Vec<ClosureCheckpoint>,
    /// The operands that each event of `and_waiting` waits for, in its order:
    /// each by its branch and its place there, an `or` having one for each of
    /// its alternatives. Absent from older checkpoints, whose restore reads
    /// again what the operands say of the event alone.
    #[serde(default)]
    pub and_waits_for: Vec<Vec<(usize, usize)>>,
    /// How many of `and_waiting` had come once an event came that the absence
    /// before the `and` forbids. Absent when none has, and from older
    /// checkpoints.
    #[serde(default)]
    pub and_before_forbidden: Option<usize>,
    /// How far behind the clock of its type the latest of the run's events
    /// came, in nanoseconds, held at `u64::MAX`: the run is over that much
    /// later than its deadline. `None` for a run whose events all came in
    /// time, and absent from older checkpoints, whose runs are over at their
    /// deadline.
    #[serde(default)]
    pub late_ns: Option<u64>,
    /// What a run at a trend, or that waits for one, holds beside its events and
    /// its times. Left out when it holds nothing, and absent from older
    /// checkpoints, whose runs go on as though they held nothing.
    // Written too where the field after it is: a positional array leaves out no
    // place but the last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_a_trend: Option<TrendCheckpoint>,
    /// What the closure right before the `and`, which goes on while the `and` only holds
    /// events, had taken as each event of `and_waiting` was read, in its order, or by the time
    /// of one read late. Left out past the last that an event of the closure followed, and when
    /// there is none: it had taken all that it has. Absent from older checkpoints, whose runs
    /// take the closure's next events from there.
    // Written too where the field after it is, as `in_a_trend`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub and_had_taken: Option<Vec<HadTakenCheckpoint>>,
    /// Whether that closure is over while the `and` still only holds events: an event has
    /// ended it, or the run came to the `and` from past it. Left out when it goes on, and where
    /// no closure would. Absent from older checkpoints, whose runs take its next events.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub and_closure_is_over: bool,
}

/// What a closure had taken as an event was read, in a [`RunCheckpoint`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HadTakenCheckpoint {
    /// How many events, those past its list among them.
    pub count: u32,
    /// The last of them, where it is past the list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub past: Option<HeldEvent>,
}

/// What a run at a trend, or that waits for one, holds in a [`RunCheckpoint`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TrendCheckpoint {
    /// Whether an event that an absence before the trend's anchor step forbids has
    /// come, so that the run, which waits for the trend's first point, keeps the
    /// anchor that it has.
    pub base_stays: bool,
    /// Whether an event of its group came past its `within`, so that the run, which
    /// waits on for the step that it needs, is of its group no more.
    // New fields go last: a positional array, as `RunCheckpoint`.
    pub aside: bool,
}

impl TrendCheckpoint {
    /// `None` when there is nothing to say, unless it is `written` anyway.
    pub(crate) fn of(run: &varpulis_sase::Run, written: bool) -> Option<Self> {
        let of = Self {
            base_stays: run.base_stays,
            aside: run.aside,
        };
        (written || of != Self::default()).then_some(of)
    }
}

/// What a closure of a run took, in a [`RunCheckpoint`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ClosureCheckpoint {
    /// Its alias, or the name the engine gives a closure written without one.
    pub alias: Option<String>,
    /// The events it lists, in their order: some of those that
    /// [`RunCheckpoint::stack`] has under its alias, all of them unless another
    /// step has that alias too.
    pub events: Vec<HeldEvent>,
    /// How many events it took past them. The last of these is the one
    /// [`RunCheckpoint::captured`] holds under its alias.
    pub truncated: u32,
    /// The places in its list of the events that wait no more for what comes
    /// after it, and give no match, in order. Absent when each waits, and from
    /// older checkpoints.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone: Vec<u32>,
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
    /// The number of the way that the run goes through the alternative, where it has one of
    /// its own (`varpulis_sase::OrFamily::way`). Absent for the others, and from older
    /// checkpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub way: Option<u64>,
}

/// Checkpoint for a stack entry in a SASE+ run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StackEntryCheckpoint {
    pub event: HeldEvent,
    pub alias: Option<String>,
}

/// Checkpoint for a join buffer.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JoinCheckpoint {
    /// Buffered events: source name -> (key text -> the key's events, in the
    /// order the join took them). The first of each pair is the event's
    /// time in milliseconds, for older readers: a restore reads the time
    /// the event carries.
    pub buffers: HashMap<String, HashMap<String, Vec<(i64, HeldEvent)>>>,
    /// Source stream names
    pub sources: Vec<String>,
    /// The field that each source is keyed by. A restore in a program that
    /// keys one by another is refused while the join holds an event.
    pub join_keys: HashMap<String, String>,
    /// Window duration in milliseconds
    pub window_duration_ms: i64,
    /// Each source's clock, the latest time of an event the join had taken
    /// from it, in nanoseconds. A restore gives a source this map does not
    /// name, as in a snapshot written before the join kept them, the latest
    /// time of its events the snapshot holds.
    #[serde(default)]
    pub source_latest_ns: HashMap<String, i64>,
    /// The kind of join, its keys and its bounds, as the program writes them
    /// (`left_join(A, B).on(A.k == B.k).window(5m, lag: 1h)`), with what each
    /// source that only filters reads (`stream F = A` in the place of `F`): a
    /// restore in a program that writes another is refused while the join holds
    /// an event. Absent from older snapshots, which are judged by their sources,
    /// their keys and their window.
    #[serde(default)]
    pub shape: Option<String>,
    /// The events of an outer join that are in no pair and still to come out
    /// alone, in the order they came. None in a snapshot written before they
    /// waited: the version that wrote it gave each as it came. It stays the
    /// last field: left out when empty, it would shift those after it in a
    /// binary snapshot, which is positional.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmatched: Vec<UnmatchedCheckpoint>,
}

impl JoinCheckpoint {
    /// Whether no event is in it, for a match or to come out alone.
    pub(crate) fn holds_nothing(&self) -> bool {
        let mut keys = self.buffers.values().flat_map(HashMap::values);
        self.unmatched.is_empty() && keys.all(Vec::is_empty)
    }
}

/// An event of an outer join still to come out alone.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnmatchedCheckpoint {
    /// The source that gave it.
    pub source: String,
    /// Its place in [`EngineCheckpoint::events`], that of an event of the
    /// buffers as long as the join holds it for a match too.
    pub event: usize,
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
    serializable_to_value(sv, &mut Names::default())
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Restored events have the names of their fields in common, and their
    /// short texts, the keys of a map and what it holds too.
    #[test]
    fn restored_events_share_their_names_and_short_texts() {
        use varpulis_core::Value;
        let long = "x".repeat(Names::LONGEST + 1);
        let list = [1i64, 2].map(|id| {
            let within = [("port".into(), Value::Int(id)), ("host".into(), "a".into())];
            let event = Event::new("Login").with_field("status", "ok");
            let event = event.with_field("text", long.as_str());
            let event = event.with_field("from", Value::map(within.into_iter().collect()));
            SerializableEvent::from(&event)
        });
        let events = shared_events(list.into());
        let [first, second] = [0, 1].map(|at| &events[at].data);
        let names = |of: &IndexMap<Arc<str>, Value, FxBuildHasher>| -> Vec<*const u8> {
            of.keys().map(|name| name.as_ptr()).collect()
        };
        assert_eq!(names(first), names(second));
        let same = |a: &Value, b: &Value| match (a, b) {
            (Value::Str(a), Value::Str(b)) => Arc::ptr_eq(a, b),
            other => panic!("{other:?}"),
        };
        assert!(same(&first["status"], &second["status"]));
        assert!(!same(&first["text"], &second["text"]));
        let (Value::Map(first), Value::Map(second)) = (&first["from"], &second["from"]) else {
            panic!("{first:?} {second:?}")
        };
        assert_eq!(names(first), names(second));
        assert!(same(&first["host"], &second["host"]));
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
    /// other string is refused. A null, which an earlier version writes for the
    /// three, reads as a NaN, at any level of a value.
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
        for text in [
            r#"{"Float":null}"#,
            r#"{"Array":[{"Float":null}]}"#,
            r#"{"Map":[["k",{"Float":null}]]}"#,
        ] {
            let mut value = read(text).unwrap();
            while let SerializableValue::Array(_) | SerializableValue::Map(_) = value {
                value = match value {
                    SerializableValue::Array(mut items) => items.remove(0),
                    SerializableValue::Map(mut entries) => entries.remove(0).1,
                    other => other,
                };
            }
            assert!(float(value).is_nan(), "{text}");
        }
        assert!(read(r#"{"Float":true}"#).is_err());
        assert!(read(r#"{"Int":null}"#).is_err());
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
}
