//! Streaming JSON → [`Event`] decoder with field-name interning.
//!
//! Lives here, with [`Event`] and [`Value`], so that every host of the engine
//! decodes a payload the same way.
//!
//! [`EventDecoder`] deserializes the payload **directly** into an [`Event`]
//! via [`serde::de::DeserializeSeed`], with no `serde_json::Value` tree in
//! between, whose second copy of every key and string is the largest source
//! of allocations as events come in:
//!
//! - Field names and event types are interned in per-decoder caches, so a
//!   steady-state stream (same schema on every record) performs zero key
//!   allocations — each key is an `Arc<str>` clone of the cached entry.
//! - A string value is copied once, straight from the deserializer's borrowed
//!   slice into the `Arc<str>` the [`Value`] shares. The decoder keeps a few
//!   short ones that come again and again, a status or a host, and shares
//!   them.
//! - The resource limits are enforced as it reads
//!   ([`limits::MAX_FIELDS_PER_EVENT`], [`limits::MAX_STRING_VALUE_BYTES`],
//!   [`limits::MAX_JSON_DEPTH`], [`limits::MAX_ARRAY_ELEMENTS`]), and
//!   [`crate::event_time`] gives the event's time. An event that one of the
//!   limits cut is counted ([`EventDecoder::inputs_cut`]).
//!
//! # The form of an event
//!
//! One flat JSON object: `event_type`, when it is a string, names the type,
//! and every other field is a field of the event, one named `type` or `data`
//! included. An integer that no `i64` holds is read as its digits, a string,
//! so that two ids that differ stay two ids.
//!
//! The decoder is intentionally `&mut self` and cache-carrying: create one for
//! each source and reuse it for every record.

use std::fmt;
use std::hash::BuildHasher;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap};
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use tracing::warn;

use crate::event_time::{EventTime, TimeHint, TimeTaken};
use crate::{limits, Event, Value};

/// Interning caches stop growing past this many distinct entries to bound
/// memory under adversarial (random-key) input. Entries past the cap still
/// decode correctly — they just allocate instead of hitting the cache.
const MAX_INTERNED_ENTRIES: usize = 4_096;

/// Keys longer than this are never interned (unlikely to repeat).
const MAX_INTERNED_KEY_LEN: usize = 128;

/// How many string values a decoder keeps to share: few, for a look at one to
/// take no longer than the copy it spares.
const TEXTS_KEPT: usize = 128;

/// A string value longer than this is not kept.
const MAX_KEPT_TEXT_LEN: usize = 64;

/// How many other values come to the place of a kept one before it gives it up.
const STAYS: u32 = 16;

/// A field name whose values were not among the kept ones this many times more
/// than they were has one value in [`TURNS`] looked for.
const MISSES: u8 = 64;
const TURNS: u8 = 16;

/// The entries that an object inside an event, or a list, is given room for
/// before they are read, when it is the first or stands inside another. Any
/// other is given the room that the last one took, up to the most: a payload
/// has to fill that room to have it given again. One that fills less than
/// half of its room gives the rest back once it is read ([`is_too_wide`]): an
/// event may be held for long.
const ROOM_GIVEN: usize = 4;
const MOST_ROOM_GIVEN: usize = 64;

/// Whether `filled` entries leave more than half of a `room` empty.
const fn is_too_wide(room: usize, filled: usize) -> bool {
    2 * filled < room
}

/// The type of an event whose payload names none, up to where
/// [`EventDecoder::decode_typed_by`] gives it one.
const NO_EVENT_TYPE: &str = "(no event_type)";

/// How a top-level key participates in event-time extraction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyTag {
    Plain,
    EventType,
    AtTimestamp,
    Timestamp,
    Ts,
    UtcTime,
    TimeCreated,
    TimeUnreadable,
}

impl KeyTag {
    /// The key's place in [`crate::event_time::TIME_FIELDS`].
    const fn time_slot(self) -> Option<usize> {
        match self {
            Self::AtTimestamp => Some(0),
            Self::Timestamp => Some(1),
            Self::Ts => Some(2),
            Self::UtcTime => Some(3),
            Self::TimeCreated => Some(4),
            Self::Plain | Self::EventType | Self::TimeUnreadable => None,
        }
    }
}

fn classify_key(key: &str) -> KeyTag {
    match key {
        "event_type" => KeyTag::EventType,
        "@timestamp" => KeyTag::AtTimestamp,
        "timestamp" => KeyTag::Timestamp,
        "ts" => KeyTag::Ts,
        "UtcTime" => KeyTag::UtcTime,
        "TimeCreated" => KeyTag::TimeCreated,
        crate::event_time::TIME_UNREADABLE_FIELD => KeyTag::TimeUnreadable,
        _ => KeyTag::Plain,
    }
}

/// What a limit of [`limits`] cut from an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cut {
    Fields,
    Text,
    List,
    Depth,
}

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fields => write!(
                f,
                "an object of more than {} fields",
                limits::MAX_FIELDS_PER_EVENT
            ),
            Self::Text => write!(
                f,
                "a text of more than {} bytes",
                limits::MAX_STRING_VALUE_BYTES
            ),
            Self::List => write!(
                f,
                "a list of more than {} elements",
                limits::MAX_ARRAY_ELEMENTS
            ),
            Self::Depth => write!(
                f,
                "a value nested deeper than {} levels",
                limits::MAX_JSON_DEPTH
            ),
        }
    }
}

/// A field name that came.
#[derive(Debug)]
struct Name {
    text: Arc<str>,
    tag: KeyTag,
    /// The place of the name that came after it last.
    next: usize,
    /// How many times more its string values were not among the kept ones than
    /// they were, up to [`MISSES`]; past it, the turns since the last look.
    missed: u8,
}

/// A place for a string value that a decoder shares.
#[derive(Debug, Default)]
struct Kept {
    /// A part of the hash of the value kept, or of the last one that came
    /// here when none is: one is kept when it comes twice.
    hash: u32,
    stays: u32,
    text: Option<Arc<str>>,
}

/// Reusable JSON → [`Event`] decoder. One instance for each source; the
/// interning caches make steady-state decoding key-allocation-free.
#[derive(Debug)]
pub struct EventDecoder {
    /// The field names that came, at every nesting level, and the place of
    /// each among them.
    names: Vec<Name>,
    places: FxHashMap<Arc<str>, usize>,
    /// The place of the last one that came.
    last: usize,
    /// Event-type cache (`event_type` payload values and the default types
    /// the host gives).
    types: FxHashMap<Box<str>, Arc<str>>,
    /// The string values it shares, each at the place its hash gives. Empty
    /// for the first payload: a decoder that reads one keeps none.
    texts: Vec<Kept>,
    /// Field count of the last decoded event — used to pre-size the next
    /// event's map, since streams overwhelmingly carry a fixed schema.
    capacity_hint: usize,
    /// The same for the next object inside an event, and for the next list.
    nested_hint: usize,
    list_hint: usize,
    /// The first thing a limit cut from the payload being read.
    cut: Option<Cut>,
    /// Whether the payload being read holds a number that may be an integer
    /// no `u64` holds, which the JSON reader gives as a float.
    past_u64: bool,
    /// See [`EventDecoder::inputs_cut`].
    inputs_cut: u64,
}

impl Default for EventDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl EventDecoder {
    /// Create an empty decoder.
    pub const fn new() -> Self {
        Self {
            names: Vec::new(),
            places: FxHashMap::with_hasher(FxBuildHasher),
            last: 0,
            types: FxHashMap::with_hasher(FxBuildHasher),
            texts: Vec::new(),
            capacity_hint: 8,
            nested_hint: ROOM_GIVEN,
            list_hint: ROOM_GIVEN,
            cut: None,
            past_u64: false,
            inputs_cut: 0,
        }
    }

    /// The events this decoder gave with something of theirs left out for
    /// going past a limit of [`limits`]: the fields of an object past the
    /// first [`limits::MAX_FIELDS_PER_EVENT`], in the payload's order, the
    /// end of a text past [`limits::MAX_STRING_VALUE_BYTES`], the elements
    /// of a list past [`limits::MAX_ARRAY_ELEMENTS`], a value nested deeper
    /// than [`limits::MAX_JSON_DEPTH`] levels. Once per event, whatever was
    /// cut from it.
    ///
    /// The log says what was cut from the first of them, then from the
    /// second, the fourth, and so on by powers of two.
    pub const fn inputs_cut(&self) -> u64 {
        self.inputs_cut
    }

    /// Decode a JSON payload into an [`Event`].
    ///
    /// `default_event_type` is used when the payload has no string
    /// `event_type` field. Returns `Err` on malformed JSON (including
    /// trailing garbage, matching `serde_json::from_slice` strictness).
    pub fn decode(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
    ) -> Result<Event, serde_json::Error> {
        self.decode_with_time(default_event_type, payload, TimeHint::None)
            .map(|(event, _)| event)
    }

    /// [`EventDecoder::decode`], with a time the host knows for the event.
    ///
    /// The hint is weighed with the event's time fields in the same pass
    /// ([`crate::event_time::take_time`]): the payload is read once, or
    /// twice when it holds an integer no `u64` holds. With
    /// [`TimeHint::None`] the event is the one [`EventDecoder::decode`]
    /// gives. A payload that is not a JSON object has no time field.
    /// Returns the event and where its time came from.
    pub fn decode_with_time(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
        hint: TimeHint,
    ) -> Result<(Event, TimeTaken), serde_json::Error> {
        self.decode_told(default_event_type, payload, Told::hint(hint))
    }

    /// [`EventDecoder::decode_with_time`], for an event that came at
    /// `arrival`, as its host knows it: when its bus stored the payload, say.
    ///
    /// An event that has no time otherwise is placed at `arrival`, where
    /// [`EventDecoder::decode`] places it at the time the machine's clock
    /// shows; that clock is not read. The time that the hint or the fields
    /// give stands, even one later than `arrival`: the engine holds it to its
    /// arrival as the event is fed. An arrival outside years 1677 to 2262 is
    /// none ([`crate::time_range::holds`]).
    pub fn decode_at(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
        hint: TimeHint,
        arrival: DateTime<Utc>,
    ) -> Result<(Event, TimeTaken), serde_json::Error> {
        self.decode_told(default_event_type, payload, Told::at(hint, arrival))
    }

    fn decode_told(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
        told: Told,
    ) -> Result<(Event, TimeTaken), serde_json::Error> {
        let decoded = self.read_exact(default_event_type, payload, told)?;
        self.count_cut(&decoded.0);
        Ok(decoded)
    }

    /// [`EventDecoder::decode_with_time`], for an input that has no type to
    /// give, as a file: `type_of` names the type of an event whose payload
    /// has no string `event_type` field, from its other fields. `None` when
    /// it names none.
    pub fn decode_typed_by(
        &mut self,
        payload: &[u8],
        hint: TimeHint,
        type_of: impl FnOnce(&Event) -> Option<Arc<str>>,
    ) -> Result<Option<(Event, TimeTaken)>, serde_json::Error> {
        self.decode_typed_told(payload, Told::hint(hint), type_of)
    }

    /// [`EventDecoder::decode_typed_by`], for a payload whose host knows when
    /// it came, as [`EventDecoder::decode_at`] reads one.
    pub fn decode_typed_at(
        &mut self,
        payload: &[u8],
        hint: TimeHint,
        arrival: DateTime<Utc>,
        type_of: impl FnOnce(&Event) -> Option<Arc<str>>,
    ) -> Result<Option<(Event, TimeTaken)>, serde_json::Error> {
        self.decode_typed_told(payload, Told::at(hint, arrival), type_of)
    }

    fn decode_typed_told(
        &mut self,
        payload: &[u8],
        told: Told,
        type_of: impl FnOnce(&Event) -> Option<Arc<str>>,
    ) -> Result<Option<(Event, TimeTaken)>, serde_json::Error> {
        let (mut event, taken) = self.read_exact(NO_EVENT_TYPE, payload, told)?;
        if &*event.event_type == NO_EVENT_TYPE {
            let Some(event_type) = type_of(&event) else {
                return Ok(None);
            };
            event.event_type = event_type;
        }
        self.count_cut(&event);
        Ok(Some((event, taken)))
    }

    /// The event of `payload`, each of its integers with all its digits.
    fn read_exact(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
        told: Told,
    ) -> Result<(Event, TimeTaken), serde_json::Error> {
        // The first payload leaves the type of its event.
        if self.texts.is_empty() && !self.types.is_empty() {
            self.texts.resize_with(TEXTS_KEPT, Kept::default);
        }
        let mut decoded = self.read(default_event_type, payload, told);
        // The JSON reader gives an integer that no `u64` holds as a float,
        // which has lost its last digits, and refuses one past the floats.
        if self.past_u64 || decoded.is_err() {
            if let Some(payload) = long_integers_as_text(payload) {
                decoded = self.read(default_event_type, &payload, told).or(decoded);
            }
        }
        decoded
    }

    /// Count `event`, the one just read, if a limit cut something from it.
    /// Its type is a text of the payload: the log has it in quotes, escaped.
    fn count_cut(&mut self, event: &Event) {
        let Some(cut) = self.cut else { return };
        self.inputs_cut += 1;
        if self.inputs_cut.is_power_of_two() {
            warn!(
                event_type = ?event.event_type,
                inputs_cut = self.inputs_cut,
                "an event was cut to the limits of an input: {cut}"
            );
        }
    }

    /// One reading of `payload`.
    fn read(
        &mut self,
        default_event_type: &str,
        payload: &[u8],
        told: Told,
    ) -> Result<(Event, TimeTaken), serde_json::Error> {
        self.cut = None;
        self.past_u64 = false;
        let mut de = serde_json::Deserializer::from_slice(payload);
        let decoded = EventSeed {
            decoder: self,
            default_event_type,
            told,
        }
        .deserialize(&mut de)?;
        de.end()?;
        Ok(decoded)
    }

    /// Note that a limit cut something from the payload being read.
    fn note_cut(&mut self, cut: Cut) {
        self.cut.get_or_insert(cut);
    }

    /// The field name `raw`, shared with the payloads that had it. Names
    /// mostly come in the order of the payload before: the one that came after
    /// the last name is looked at first.
    fn intern_key(&mut self, raw: &str) -> (Arc<str>, KeyTag) {
        let next = self.names.get(self.last).map_or(0, |last| last.next);
        let place = match self.names.get(next) {
            Some(name) if *name.text == *raw => next,
            _ => {
                let Some(place) = self.place_of(raw) else {
                    return (Arc::from(raw), classify_key(raw));
                };
                self.names[self.last].next = place;
                place
            }
        };
        self.last = place;
        let name = &self.names[place];
        (Arc::clone(&name.text), name.tag)
    }

    /// The place of the field name `raw`, a new one when it had none. `None`
    /// for a name that is not interned.
    fn place_of(&mut self, raw: &str) -> Option<usize> {
        if let Some(&place) = self.places.get(raw) {
            return Some(place);
        }
        let place = self.names.len();
        if raw.len() > MAX_INTERNED_KEY_LEN || place >= MAX_INTERNED_ENTRIES {
            return None;
        }
        let text: Arc<str> = Arc::from(raw);
        self.names.push(Name {
            text: Arc::clone(&text),
            tag: classify_key(raw),
            next: 0,
            missed: 0,
        });
        self.places.insert(text, place);
        Some(place)
    }

    fn intern_type(&mut self, raw: &str) -> Arc<str> {
        if let Some(arc) = self.types.get(raw) {
            return arc.clone();
        }
        let arc: Arc<str> = Arc::from(raw);
        if raw.len() <= MAX_INTERNED_KEY_LEN && self.types.len() < MAX_INTERNED_ENTRIES {
            self.types.insert(Box::from(raw), arc.clone());
        }
        arc
    }

    /// The text of a string value of the last field name: the one kept, when
    /// it is the same. The values of a name that are seldom kept ones, an id
    /// or a message, are seldom looked for.
    fn share_text(&mut self, raw: &str) -> Arc<str> {
        let name = self.names.get_mut(self.last);
        let Some(name) = name.filter(|_| raw.len() <= MAX_KEPT_TEXT_LEN) else {
            return Arc::from(raw);
        };
        let missed = name.missed;
        name.missed = if missed == MISSES + TURNS - 1 {
            MISSES
        } else {
            missed + 1
        };
        if missed > MISSES || self.texts.is_empty() {
            return Arc::from(raw);
        }
        let hash = FxBuildHasher.hash_one(raw);
        let kept = &mut self.texts[hash as usize % TEXTS_KEPT];
        let hash = (hash >> 32) as u32;
        if kept.hash != hash {
            if kept.stays > 0 {
                kept.stays -= 1;
            } else {
                (kept.hash, kept.text) = (hash, None);
            }
            return Arc::from(raw);
        }
        match &kept.text {
            // Two texts may have one hash: without this comparison, an event
            // would hold the text of another.
            Some(text) if **text == *raw => {
                name.missed = missed.saturating_sub(1);
                kept.stays = STAYS;
                Arc::clone(text)
            }
            Some(_) => Arc::from(raw),
            None => {
                kept.stays = STAYS;
                Arc::clone(kept.text.insert(Arc::from(raw)))
            }
        }
    }
}

/// `payload` with each integer that no `i64` holds written as a string of its
/// digits, or `None` when it holds none. One under a top-level `event_type`
/// is written 0: a number names no type, whatever it is.
///
/// In JSON, a digit or a `-` outside a string starts a number. A payload that
/// is not JSON gives none, or another that is not JSON: a string stands where
/// a number does, but for a key, which ends the search.
fn long_integers_as_text(payload: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    // Up to where `payload` is in `out`.
    let mut copied = 0;
    let mut depth = 0usize;
    let mut key: &[u8] = &[];
    let mut i = 0;
    while let Some(&byte) = payload.get(i) {
        let start = i;
        i += 1;
        match byte {
            b'{' | b'[' => depth += 1,
            b'}' | b']' => depth = depth.saturating_sub(1),
            b'"' => {
                while let Some(&byte) = payload.get(i) {
                    match byte {
                        b'"' => break,
                        b'\\' => i += 2,
                        _ => i += 1,
                    }
                }
                if depth == 1 {
                    key = payload.get(start + 1..i)?;
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                while matches!(
                    payload.get(i),
                    Some(b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                ) {
                    i += 1;
                }
                let number = &payload[start..i];
                if is_long_integer(number) {
                    let next = payload[i..].iter().find(|b| !b.is_ascii_whitespace());
                    if next == Some(&b':') {
                        return None;
                    }
                    out.extend_from_slice(&payload[copied..start]);
                    if depth == 1 && key == b"event_type" {
                        out.push(b'0');
                    } else {
                        out.push(b'"');
                        out.extend_from_slice(number);
                        out.push(b'"');
                    }
                    copied = i;
                }
            }
            _ => {}
        }
    }
    (copied > 0).then(|| {
        out.extend_from_slice(&payload[copied..]);
        out
    })
}

/// Whether `number` is an integer as JSON writes one, with no zero in front,
/// that no `i64` holds.
pub(crate) fn is_long_integer(number: &[u8]) -> bool {
    let digits = number.strip_prefix(b"-").unwrap_or(number);
    matches!(digits, [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit))
        && std::str::from_utf8(number).is_ok_and(|n| n.parse::<i64>().is_err())
}

// ---------------------------------------------------------------------------
// Top-level seed: a JSON document → Event
// ---------------------------------------------------------------------------

/// What the host says of a payload's time.
#[derive(Clone, Copy)]
struct Told {
    hint: TimeHint,
    /// When the payload came, inside the range of the clocks.
    arrival: Option<DateTime<Utc>>,
}

impl Told {
    const fn hint(hint: TimeHint) -> Self {
        Self {
            hint,
            arrival: None,
        }
    }

    /// A payload that came at `arrival`.
    fn at(hint: TimeHint, arrival: DateTime<Utc>) -> Self {
        Self {
            hint,
            arrival: Some(arrival).filter(|&at| crate::time_range::holds(at)),
        }
    }

    /// Where an event with no usable time is placed: when it came, which is
    /// now where the host does not say.
    fn arrived(self) -> DateTime<Utc> {
        self.arrival.unwrap_or_else(Utc::now)
    }
}

struct EventSeed<'a, 'b> {
    decoder: &'a mut EventDecoder,
    default_event_type: &'b str,
    told: Told,
}

impl<'de> DeserializeSeed<'de> for EventSeed<'_, '_> {
    type Value = (Event, TimeTaken);

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for EventSeed<'_, '_> {
    type Value = (Event, TimeTaken);

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    // Non-object payloads decode to an empty event with the default type.
    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(self.empty_event())
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(self.empty_event())
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut data: IndexMap<Arc<str>, Value, FxBuildHasher> =
            IndexMap::with_capacity_and_hasher(self.decoder.capacity_hint, FxBuildHasher);
        let mut event_type: Option<Arc<str>> = None;
        // Where each time field is in `data`: a key given twice keeps its
        // place and takes the last value, as a JSON map reads it.
        let mut time_slots: [Option<usize>; 5] = [None; 5];
        let mut flag_slot: Option<usize> = None;

        while let Some((key, tag)) = map.next_key_seed(KeySeed {
            decoder: self.decoder,
        })? {
            if tag == KeyTag::EventType {
                // Consumed but never stored as a data field. Non-string
                // values fall back to the default event type.
                if let Some(ty) = map.next_value_seed(TypeSeed {
                    decoder: self.decoder,
                })? {
                    event_type = Some(ty);
                }
                continue;
            }

            if data.len() >= limits::MAX_FIELDS_PER_EVENT {
                // Cap reached: consume and drop the remaining fields.
                self.decoder.note_cut(Cut::Fields);
                map.next_value::<IgnoredAny>()?;
                continue;
            }

            let Some(value) = map.next_value_seed(ValueSeed {
                decoder: self.decoder,
                depth: limits::MAX_JSON_DEPTH,
            })?
            else {
                continue;
            };

            let (index, _) = data.insert_full(key, value);
            if let Some(slot) = tag.time_slot() {
                time_slots[slot] = Some(index);
            } else if matches!(tag, KeyTag::TimeUnreadable) {
                flag_slot = Some(index);
            }
        }

        self.decoder.capacity_hint = data.len().clamp(4, limits::MAX_FIELDS_PER_EVENT);

        // The time fields, read as every decoder reads them, the field an
        // engine writes on an event it read no time for, and the host's
        // hint. The fields are read once the payload is, and only when the
        // hint leaves the time to them.
        let flag = flag_slot
            .and_then(|i| data.get_index(i))
            .is_some_and(|(_, v)| matches!(v, crate::Value::Bool(true)));
        let taken = crate::event_time::take_time(self.told.hint, flag, || {
            crate::event_time::event_time(|i, _| {
                let (_, value) = data.get_index(time_slots[i]?)?;
                Some(crate::event_time::TimeValue::of(value))
            })
        });

        let event_type =
            event_type.unwrap_or_else(|| self.decoder.intern_type(self.default_event_type));

        let event = match taken {
            TimeTaken::Fields(EventTime::At(ts)) => {
                Event::from_fields_with_timestamp(event_type, ts, data)
            }
            TimeTaken::Fields(other) => {
                let at = self.told.arrived();
                let mut event = Event::from_fields_with_timestamp(event_type, at, data);
                crate::event_time::stamp(&mut event, other);
                event
            }
            TimeTaken::Hint(t) | TimeTaken::HintForUnreadable(t) => {
                // The event has the hint's time: a mark it came in with,
                // which only an override passes over, would take it away.
                if let Some(i) = flag_slot.filter(|_| flag) {
                    data.shift_remove_index(i);
                }
                Event::from_fields_with_timestamp(event_type, t, data)
            }
        };
        Ok((event, taken))
    }
}

impl EventSeed<'_, '_> {
    /// The event of a payload that is not a JSON object: no field, so no
    /// time field.
    fn empty_event(self) -> (Event, TimeTaken) {
        let event_type = self.decoder.intern_type(self.default_event_type);
        let taken = crate::event_time::take_time(self.told.hint, false, || EventTime::Absent);
        let at = match taken {
            TimeTaken::Hint(t) | TimeTaken::HintForUnreadable(t) => t,
            TimeTaken::Fields(_) => self.told.arrived(),
        };
        let event = Event::new_at(event_type, at);
        (event, taken)
    }
}

// ---------------------------------------------------------------------------
// Key seed: interns a map key
// ---------------------------------------------------------------------------

struct KeySeed<'a> {
    decoder: &'a mut EventDecoder,
}

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = (Arc<str>, KeyTag);

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeySeed<'_> {
    type Value = (Arc<str>, KeyTag);

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a field name")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(self.decoder.intern_key(v))
    }
}

// ---------------------------------------------------------------------------
// Type seed: interns a string `event_type` value; `None` for non-strings
// ---------------------------------------------------------------------------

struct TypeSeed<'a> {
    decoder: &'a mut EventDecoder,
}

impl<'de> DeserializeSeed<'de> for TypeSeed<'_> {
    type Value = Option<Arc<str>>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for TypeSeed<'_> {
    type Value = Option<Arc<str>>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an event type string")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Some(self.decoder.intern_type(v)))
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Value seed: JSON value → varpulis Value with depth/size limits
// ---------------------------------------------------------------------------

struct ValueSeed<'a> {
    decoder: &'a mut EventDecoder,
    depth: usize,
}

impl<'de> DeserializeSeed<'de> for ValueSeed<'_> {
    /// `None` means "dropped by a resource limit" — the caller skips the field.
    type Value = Option<Value>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        if self.depth == 0 {
            self.decoder.note_cut(Cut::Depth);
            IgnoredAny::deserialize(deserializer)?;
            return Ok(None);
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ValueSeed<'_> {
    type Value = Option<Value>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Some(Value::Bool(v)))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Some(Value::Int(v)))
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
        // Past an `i64`, its digits: a float would round them.
        Ok(Some(i64::try_from(v).map_or_else(
            |_| Value::Str(v.to_string().into()),
            Value::Int,
        )))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
        // 2^63: from there on, the number may be an integer that the JSON
        // reader gives as a float.
        if v.abs() >= 9_223_372_036_854_775_808.0 {
            self.decoder.past_u64 = true;
        }
        Ok(Some(Value::Float(v)))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        if v.len() > limits::MAX_STRING_VALUE_BYTES {
            self.decoder.note_cut(Cut::Text);
            let truncated = &v[..v.floor_char_boundary(limits::MAX_STRING_VALUE_BYTES)];
            Ok(Some(Value::Str(truncated.into())))
        } else {
            Ok(Some(Value::Str(self.decoder.share_text(v))))
        }
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Some(Value::Null))
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let room = std::mem::replace(&mut self.decoder.list_hint, ROOM_GIVEN);
        let mut values = Vec::with_capacity(room);
        let mut seen = 0usize;
        loop {
            if seen >= limits::MAX_ARRAY_ELEMENTS {
                while seq.next_element::<IgnoredAny>()?.is_some() {
                    self.decoder.note_cut(Cut::List);
                }
                break;
            }
            let Some(element) = seq.next_element_seed(ValueSeed {
                decoder: self.decoder,
                depth: self.depth - 1,
            })?
            else {
                break;
            };
            seen += 1;
            if let Some(v) = element {
                values.push(v);
            }
        }
        self.decoder.list_hint = values.len().min(MOST_ROOM_GIVEN);
        if is_too_wide(values.capacity(), values.len()) {
            values.shrink_to_fit();
        }
        Ok(Some(Value::array(values)))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let room = std::mem::replace(&mut self.decoder.nested_hint, ROOM_GIVEN);
        let mut nested: IndexMap<Arc<str>, Value, FxBuildHasher> =
            IndexMap::with_capacity_and_hasher(room, FxBuildHasher);
        while let Some((key, _)) = map.next_key_seed(KeySeed {
            decoder: self.decoder,
        })? {
            if nested.len() >= limits::MAX_FIELDS_PER_EVENT {
                self.decoder.note_cut(Cut::Fields);
                map.next_value::<IgnoredAny>()?;
                continue;
            }
            if let Some(v) = map.next_value_seed(ValueSeed {
                decoder: self.decoder,
                depth: self.depth - 1,
            })? {
                nested.insert(key, v);
            }
        }
        self.decoder.nested_hint = nested.len().min(MOST_ROOM_GIVEN);
        if is_too_wide(nested.capacity(), nested.len()) {
            nested.shrink_to_fit();
        }
        Ok(Some(Value::map(nested)))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn decode(payload: &str) -> Event {
        EventDecoder::new()
            .decode("KafkaEvent", payload.as_bytes())
            .unwrap()
    }

    /// A list or an object is given the room of the one before it, and keeps
    /// at most twice what it fills of it.
    #[test]
    fn a_short_list_after_a_long_one_gives_its_room_back() {
        fn widest(value: &Value) -> (usize, usize) {
            let (room, filled, inside) = match value {
                Value::Array(items) => {
                    let inside = items.iter().map(widest).max();
                    (items.capacity(), items.len(), inside)
                }
                Value::Map(entries) => {
                    let inside = entries.values().map(widest).max();
                    (entries.capacity(), entries.len(), inside)
                }
                _ => return (0, 0),
            };
            assert!(room <= 2 * filled, "{filled} in {room}: {value:?}");
            inside.unwrap_or_default().max((room, filled))
        }
        let list = format!("[{}1]", "1, ".repeat(63));
        let fields: Vec<_> = (0..64).map(|i| format!("\"f{i}\": {i}")).collect();
        let object = format!("{{{}}}", fields.join(", "));
        let payload = format!(
            r#"{{"a": {list}, "b": [1], "c": {list}, "d": [], "e": {object}, "f": {{"x": 1}}, "g": {object}, "h": {{}}, "i": [[1], {{"y": [2, 3]}}], "j": {{"z": {{"y": 1}}}}}}"#
        );
        let mut decoder = EventDecoder::new();
        for _ in 0..3 {
            let event = decoder.decode("E", payload.as_bytes()).unwrap();
            let widest = event.data.values().map(widest).max();
            assert_eq!(widest.unwrap().1, 64);
        }
    }

    /// A short text that comes again is shared, in one event and from one to
    /// the next. What an event nests has the room that the same took in the
    /// event before it, but for what stands inside it.
    #[test]
    fn a_text_that_comes_again_is_shared() {
        let mut decoder = EventDecoder::new();
        let long = "x".repeat(MAX_KEPT_TEXT_LEN + 1);
        let payload = format!(
            r#"{{"host": "srv-1.example.org", "long": "{long}", "in": {{"a": 1, "host": "srv-1.example.org"}}, "l": [1, 2, 3, 4, 5]}}"#
        );
        let mut read = || decoder.decode("E", payload.as_bytes()).unwrap();
        // It is kept in the second payload, where it comes twice.
        let events = [read(), read(), read(), read()];
        let [_, _, first, second] = &events;
        assert_eq!(first.data, second.data);
        let text = |value: Option<&Value>| match value {
            Some(Value::Str(text)) => Arc::clone(text),
            other => panic!("{other:?}"),
        };
        let host = text(first.get("host"));
        let Some(Value::Map(inside)) = second.get("in") else {
            panic!("{second:?}");
        };
        assert!(Arc::ptr_eq(&host, &text(second.get("host"))));
        assert!(Arc::ptr_eq(&host, &text(inside.get("host"))));
        assert!(!Arc::ptr_eq(
            &text(first.get("long")),
            &text(second.get("long"))
        ));
        assert!(inside.capacity() < 4, "{}", inside.capacity());
        let Some(Value::Array(items)) = second.get("l") else {
            panic!("{second:?}");
        };
        assert_eq!(items.capacity(), 5);
        // The first list inside another is given the room of any first one,
        // which it fills by more than half, and keeps it.
        let payload = format!(
            r#"{{"l": [{}1], "deep": [[[1, 2, 3], 2, 3], 2, 3]}}"#,
            "1, ".repeat(63)
        );
        let event = decoder.decode("E", payload.as_bytes()).unwrap();
        let mut rooms = Vec::new();
        let mut at = event.get("deep");
        while let Some(Value::Array(items)) = at {
            rooms.push(items.capacity());
            at = items.first();
        }
        assert_eq!(rooms, [3, ROOM_GIVEN, ROOM_GIVEN]);
    }

    /// An id that comes once does not take the place of a status that comes in
    /// every event.
    #[test]
    fn a_text_kept_outlasts_those_that_come_once() {
        let mut decoder = EventDecoder::new();
        let mut kept: Option<Arc<str>> = None;
        for id in 0..1_000 {
            let payload = format!(r#"{{"id": "event-{id:06}", "status": "not found"}}"#);
            let event = decoder.decode("E", payload.as_bytes()).unwrap();
            let want = Value::from(format!("event-{id:06}"));
            assert_eq!(event.get("id"), Some(&want));
            let Some(Value::Str(status)) = event.get("status") else {
                panic!("{event:?}");
            };
            assert_eq!(**status, *"not found");
            let shared = kept.as_ref().map(|kept| Arc::ptr_eq(kept, status));
            assert!(id < 3 || shared == Some(true), "{id}");
            kept = Some(Arc::clone(status));
        }
    }

    /// `@timestamp`, then `timestamp` in either form, then `ts`, whatever
    /// their order in the payload.
    #[test]
    fn timestamp_field_priority() {
        let at = |payload: &str| decode(payload).timestamp.timestamp_millis();
        assert_eq!(at(r#"{"timestamp": 1000}"#), 1000);
        assert_eq!(at(r#"{"ts": 2000}"#), 2000);
        assert_eq!(at(r#"{"timestamp": 1000, "ts": 2000}"#), 1000);
        assert_eq!(at(r#"{"ts": 2000, "timestamp": 1000}"#), 1000);
        assert_eq!(
            at(r#"{"ts": 2000, "timestamp": "2020-01-01T00:00:01Z"}"#),
            1_577_836_801_000
        );
        assert_eq!(
            at(r#"{"ts": 2000, "timestamp": 1000, "@timestamp": "2020-01-01T00:00:01Z"}"#),
            1_577_836_801_000
        );
        // A `timestamp` that holds no time leaves `ts` to give it.
        assert_eq!(at(r#"{"ts": 2000, "timestamp": "late"}"#), 2000);
    }

    /// An integer that no `i64` holds is a string of its digits, whatever its
    /// length and wherever it stands; a float stays a float, and an integer
    /// an `i64` holds stays an integer.
    #[test]
    fn an_integer_past_64_bits_is_its_digits() {
        let text = |t: &str| Value::Str(t.into());
        for digits in [
            "9223372036854775808",
            "18446744073709551615",
            "18446744073709551616",
            "-9223372036854775809",
            "340282366920938463463374607431768211455",
            &"9".repeat(400),
            &format!("-{}", "1".repeat(400)),
        ] {
            let e = decode(&format!(
                r#"{{"v": {digits}, "in": {{"l": [1, {digits}, 2.5]}}, "s": "{digits}"}}"#
            ));
            assert_eq!(e.data.get("v"), Some(&text(digits)), "{digits}");
            assert_eq!(e.data.get("s"), Some(&text(digits)), "{digits}");
            let Some(Value::Map(map)) = e.data.get("in") else {
                panic!("{e:?}");
            };
            let list = vec![Value::Int(1), text(digits), Value::Float(2.5)];
            assert_eq!(map.get("l"), Some(&Value::array(list)), "{digits}");
        }
        // Beside one, every other number is what it is alone, and a string
        // that holds a quote, a backslash and digits is that string.
        let e = decode(
            r#"{"a": 99999999999999999999, "b": 1e19, "c": -1.5E300, "d": 10000000000000000000.0,
                "e": 9223372036854775807, "f": -9223372036854775808, "g": -0.0,
                "h \" 99999999999999999999": "\\\" 99999999999999999999 \\"}"#,
        );
        assert_eq!(e.data.get("a"), Some(&text("99999999999999999999")));
        assert_eq!(e.data.get("b"), Some(&Value::Float(1e19)));
        assert_eq!(e.data.get("c"), Some(&Value::Float(-1.5e300)));
        assert_eq!(e.data.get("d"), Some(&Value::Float(1e19)));
        assert_eq!(e.data.get("e"), Some(&Value::Int(i64::MAX)));
        assert_eq!(e.data.get("f"), Some(&Value::Int(i64::MIN)));
        assert_eq!(e.data.get("g"), Some(&Value::Float(-0.0)));
        assert_eq!(
            e.data.get("h \" 99999999999999999999"),
            Some(&text("\\\" 99999999999999999999 \\"))
        );
        // It names no type, and gives no time.
        for digits in ["99999999999999999999", &"9".repeat(400)] {
            let e = decode(&format!(r#"{{"event_type": {digits}, "k": {digits}}}"#));
            assert_eq!(&*e.event_type, "KafkaEvent");
            assert_eq!(e.data.get("k"), Some(&text(digits)));
        }
        for field in ["timestamp", "ts", "@timestamp", "UtcTime", "TimeCreated"] {
            let e = decode(&format!(r#"{{"{field}": 99999999999999999999}}"#));
            assert!(e.time_unreadable(), "{field}");
        }
        // What is not JSON stays refused with one in it: a float past the
        // floats, a zero in front, a number for a key, a missing comma.
        let mut dec = EventDecoder::new();
        for payload in [
            r#"{"v": 1e400}"#,
            r#"{"v": 1e400, "w": 99999999999999999999}"#,
            r#"{"v": 099999999999999999999}"#,
            r#"{"v": -099999999999999999999}"#,
            r"{99999999999999999999: 1}",
            r#"{"v": 1, 99999999999999999999 : 1}"#,
            r#"{"v": 99999999999999999999 "w": 1}"#,
            r#"{"v": 99999999999999999999"#,
            r#"{"v": 99999999999999999999, "w"#,
            r#"{"v": 99999999999999999999, "w\"#,
            r#"99999999999999999999 "v""#,
        ] {
            assert!(dec.decode("T", payload.as_bytes()).is_err(), "{payload}");
        }
    }

    /// A value in a list or a map is the one the payload writes there, a null
    /// too, and a payload that is no object is an event without fields.
    #[test]
    fn a_payload_is_read_value_by_value() {
        let e = decode(r#"{"in": {"a": 1, "l": [1, 2.5, "x", null, true], "n": null}, "n": null}"#);
        let Some(Value::Map(map)) = e.data.get("in") else {
            panic!("{e:?}");
        };
        let list = vec![
            Value::Int(1),
            Value::Float(2.5),
            Value::str("x"),
            Value::Null,
            Value::Bool(true),
        ];
        assert_eq!(map.get("a"), Some(&Value::Int(1)));
        assert_eq!(map.get("l"), Some(&Value::array(list)));
        assert_eq!(map.get("n"), Some(&Value::Null));
        assert_eq!(e.data.get("n"), Some(&Value::Null));
        for payload in ["{}", "[1, 2, 3]", r#""text""#, "42", "-4.5", "true", "null"] {
            let e = decode(payload);
            assert_eq!(&*e.event_type, "KafkaEvent", "{payload}");
            assert!(e.data.is_empty(), "{payload}: {e:?}");
        }
    }

    /// `@time_unreadable: true`, the field an engine writes on an event it
    /// read no time for, makes the time unreadable whatever the time fields
    /// hold: the event is placed at its arrival. Any other value marks
    /// nothing.
    #[test]
    fn the_reserved_field_makes_the_time_unreadable() {
        for payload in [
            r#"{"@timestamp": "2020-01-01T00:00:01Z", "@time_unreadable": true}"#,
            r#"{"@time_unreadable": true, "ts": 2000}"#,
            r#"{"@time_unreadable": true}"#,
        ] {
            let e = decode(payload);
            assert!(e.time_unreadable(), "{payload}");
            assert!(
                e.timestamp.timestamp_millis() > 1_577_836_801_000,
                "{payload}"
            );
        }
        for payload in [
            r#"{"ts": 2000, "@time_unreadable": "true"}"#,
            r#"{"ts": 2000, "@time_unreadable": false}"#,
            r#"{"ts": 2000, "@time_unreadable": true, "@time_unreadable": 1}"#,
        ] {
            let e = decode(payload);
            assert!(!e.time_unreadable(), "{payload}");
            assert_eq!(e.timestamp.timestamp_millis(), 2000, "{payload}");
        }
        // A time no field gives, and a value of the field the payload set:
        // the event is marked all the same.
        let e = decode(r#"{"@time_unreadable": "no", "timestamp": "yesterday"}"#);
        assert!(e.time_unreadable());
    }

    fn decode_with(payload: &str, hint: TimeHint) -> (Event, TimeTaken) {
        EventDecoder::new()
            .decode_with_time("KafkaEvent", payload.as_bytes(), hint)
            .unwrap()
    }

    fn hinted() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
            .unwrap()
            .to_utc()
    }

    fn keys(e: &Event) -> Vec<&str> {
        e.data.keys().map(|k| k.as_ref()).collect()
    }

    /// An override is the event's time whatever its fields hold: they are
    /// not read for a time, and a mark the event came in with is dropped.
    /// The fields stay fields.
    #[test]
    fn an_override_is_the_time_whatever_the_fields_hold() {
        let hint = TimeHint::Override(hinted());
        for (payload, fields) in [
            (
                r#"{"@timestamp": "2020-01-01T00:00:01Z", "k": 1}"#,
                ["@timestamp", "k"],
            ),
            (r#"{"ts": 2000, "k": 1}"#, ["ts", "k"]),
            (r#"{"timestamp": "yesterday", "k": 1}"#, ["timestamp", "k"]),
        ] {
            let (e, taken) = decode_with(payload, hint);
            assert_eq!(taken, TimeTaken::Hint(hinted()), "{payload}");
            assert_eq!(e.timestamp, hinted(), "{payload}");
            assert!(!e.time_unreadable(), "{payload}");
            assert_eq!(keys(&e), fields, "{payload}");
        }
        let (e, _) = decode_with(r#"{"k": 1}"#, hint);
        assert_eq!(e.timestamp, hinted());

        let (e, _) = decode_with(r#"{"@timestamp": "2020-01-01T00:00:01Z", "k": 1}"#, hint);
        assert_eq!(
            e.data.get("@timestamp"),
            Some(&Value::Str("2020-01-01T00:00:01Z".into()))
        );

        // A mark the event came in with does not apply: it is dropped, and
        // the other fields keep their order.
        let (e, taken) = decode_with(
            r#"{"a": 1, "@time_unreadable": true, "ts": 2000, "b": 2}"#,
            hint,
        );
        assert_eq!(taken, TimeTaken::Hint(hinted()));
        assert_eq!(e.timestamp, hinted());
        assert!(!e.time_unreadable());
        assert_eq!(keys(&e), ["a", "ts", "b"]);
        // Another value marks nothing, with a hint as without one.
        let (e, _) = decode_with(r#"{"a": 1, "@time_unreadable": "yes"}"#, hint);
        assert!(!e.time_unreadable());
        assert_eq!(keys(&e), ["a", "@time_unreadable"]);

        // A payload that is not an object.
        let (e, taken) = decode_with("[1, 2]", hint);
        assert_eq!(taken, TimeTaken::Hint(hinted()));
        assert_eq!(e.timestamp, hinted());
        assert_eq!(&*e.event_type, "KafkaEvent");
    }

    /// A fallback is the event's time when its fields give none, and they
    /// come first when they do. An event whose fields hold no time in an
    /// accepted form takes it, unmarked; one that came in marked stays
    /// marked.
    #[test]
    fn a_fallback_stands_in_when_the_fields_give_no_time() {
        let hint = TimeHint::Fallback(hinted());

        let (e, taken) = decode_with(r#"{"ts": 2000, "k": 1}"#, hint);
        assert_eq!(e.timestamp.timestamp_millis(), 2000);
        assert!(matches!(taken, TimeTaken::Fields(EventTime::At(_))));
        let (e, _) = decode_with(r#"{"@timestamp": "2020-01-01T00:00:01Z"}"#, hint);
        assert_eq!(e.timestamp.timestamp_millis(), 1_577_836_801_000);
        // A field that gives no time leaves the next one to give it.
        let (e, _) = decode_with(r#"{"ts": "late", "timestamp": 3000}"#, hint);
        assert_eq!(e.timestamp.timestamp_millis(), 3000);

        // No time field.
        for payload in [r#"{"k": 1}"#, "[1, 2]", r#""text""#, "null"] {
            let (e, taken) = decode_with(payload, hint);
            assert_eq!(taken, TimeTaken::Hint(hinted()), "{payload}");
            assert_eq!(e.timestamp, hinted(), "{payload}");
            assert!(!e.time_unreadable(), "{payload}");
        }

        // Time fields, none in an accepted form.
        for payload in [
            r#"{"timestamp": "yesterday", "k": 1}"#,
            r#"{"ts": "late", "@timestamp": "2026-13-01T00:00:00Z"}"#,
            r#"{"UtcTime": "18/10/2020"}"#,
        ] {
            let (e, taken) = decode_with(payload, hint);
            assert_eq!(taken, TimeTaken::HintForUnreadable(hinted()), "{payload}");
            assert_eq!(e.timestamp, hinted(), "{payload}");
            assert!(!e.time_unreadable(), "{payload}");
            assert!(
                !e.data
                    .contains_key(crate::event_time::TIME_UNREADABLE_FIELD),
                "{payload}"
            );
        }

        // Marked on input: no usable time, as without a hint, and the
        // event is at its arrival time.
        for payload in [
            r#"{"ts": 2000, "@time_unreadable": true}"#,
            r#"{"@time_unreadable": true, "k": 1}"#,
            r#"{"timestamp": "yesterday", "@time_unreadable": true}"#,
        ] {
            let (e, taken) = decode_with(payload, hint);
            assert_eq!(taken, TimeTaken::Fields(EventTime::Unreadable), "{payload}");
            assert!(e.time_unreadable(), "{payload}");
            assert!(e.timestamp > hinted(), "{payload}");
        }
    }

    /// With no hint, `decode_with_time` gives the event `decode` gives.
    #[test]
    fn no_hint_decodes_as_decode_does() {
        for payload in [
            r#"{"ts": 2000, "k": 1}"#,
            r#"{"@timestamp": "2020-01-01T00:00:01Z", "event_type": "Tick"}"#,
            r#"{"k": 1}"#,
            r#"{"timestamp": "yesterday"}"#,
            r#"{"ts": 2000, "@time_unreadable": true}"#,
            r#"{"ts": 2000, "@time_unreadable": "yes"}"#,
            r#"{"@time_unreadable": "no", "timestamp": "yesterday"}"#,
            "[1, 2]",
        ] {
            let plain = decode(payload);
            let (hinted, taken) = decode_with(payload, TimeHint::None);
            assert_eq!(hinted.event_type, plain.event_type, "{payload}");
            assert_eq!(hinted.data, plain.data, "{payload}");
            assert_eq!(
                hinted.time_unreadable(),
                plain.time_unreadable(),
                "{payload}"
            );
            match taken {
                TimeTaken::Fields(EventTime::At(t)) => {
                    assert_eq!(hinted.timestamp, t, "{payload}");
                    assert_eq!(plain.timestamp, t, "{payload}");
                }
                TimeTaken::Fields(EventTime::Unreadable) => assert!(hinted.time_unreadable()),
                TimeTaken::Fields(EventTime::Absent) => assert!(!hinted.time_unreadable()),
                other => panic!("{payload}: no hint, and {other:?}"),
            }
        }
    }

    /// A hint the engine's clocks cannot hold (before 1677, after 2262) is
    /// no hint.
    #[test]
    fn a_hint_outside_the_clocks_range_is_ignored() {
        let far = chrono::DateTime::parse_from_rfc3339("2300-01-01T00:00:00Z")
            .unwrap()
            .to_utc();
        let (e, taken) = decode_with(r#"{"ts": 2000}"#, TimeHint::Override(far));
        assert_eq!(e.timestamp.timestamp_millis(), 2000);
        assert!(matches!(taken, TimeTaken::Fields(EventTime::At(_))));
        let (e, taken) = decode_with(r#"{"timestamp": "yesterday"}"#, TimeHint::Fallback(far));
        assert_eq!(taken, TimeTaken::Fields(EventTime::Unreadable));
        assert!(e.time_unreadable());
        assert!(e.timestamp < far);
    }

    /// A payload with no usable time is placed at its arrival, and one whose
    /// arrival the engine's clocks cannot hold at the time it is read.
    #[test]
    fn an_arrival_outside_the_clocks_range_is_none() {
        let came = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        let far = chrono::DateTime::<Utc>::MAX_UTC;
        for payload in [r#"{"k": 1}"#, r#"{"timestamp": "yesterday"}"#] {
            let read_at = |arrival| {
                let mut decoder = EventDecoder::new();
                let read = decoder.decode_at("T", payload.as_bytes(), TimeHint::None, arrival);
                read.unwrap().0.timestamp
            };
            assert_eq!(read_at(came), came, "{payload}");
            let before = Utc::now();
            let read = read_at(far);
            assert!(before <= read && read <= Utc::now(), "{payload}: {read}");
        }
    }

    #[test]
    fn interning_reuses_keys_and_types() {
        let mut dec = EventDecoder::new();
        let a = dec
            .decode("T", br#"{"event_type": "Tick", "price": 1}"#)
            .unwrap();
        let b = dec
            .decode("T", br#"{"event_type": "Tick", "price": 2}"#)
            .unwrap();
        assert!(Arc::ptr_eq(&a.event_type, &b.event_type));
        let (ka, _) = a.data.get_key_value("price").unwrap();
        let (kb, _) = b.data.get_key_value("price").unwrap();
        assert!(Arc::ptr_eq(ka, kb));
    }

    /// Whatever the order its field names and its strings come in, a payload
    /// is read by a decoder that read others as by one that read none, and
    /// each name is one text in all of the events.
    #[test]
    fn a_decoder_reads_a_payload_as_a_new_one_does() {
        let mut decoder = EventDecoder::new();
        let long = "n".repeat(MAX_INTERNED_KEY_LEN + 1);
        let mut names: FxHashMap<String, Arc<str>> = FxHashMap::default();
        let mut turn = 7_u32;
        let mut next = |below: u32| {
            turn = turn.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (turn >> 16) % below
        };
        for id in 0..2_000 {
            let mut field = || match next(9) {
                0 => format!(r#""id": "id-{id}""#),
                1 => format!(r#""{long}": "{long}""#),
                2 => format!(r#""in": {{"s{}": "value-{:03}"}}"#, next(6), next(3)),
                3 => format!(r#""l": ["value-{:03}", "v{}"]"#, next(3), next(300)),
                _ => format!(r#""s{}": "value-{:03}""#, next(6), next(300)),
            };
            let fields = [field(), field(), field(), field(), field()].join(", ");
            let payload = format!("{{{fields}}}");
            let event = decoder.decode("E", payload.as_bytes()).unwrap();
            let alone = decode(&payload);
            assert_eq!(event.data, alone.data, "{payload}");
            assert_eq!(keys(&event), keys(&alone), "{payload}");
            for name in event.data.keys().filter(|name| ***name != *long) {
                let first = names
                    .entry(name.to_string())
                    .or_insert_with(|| name.clone());
                assert!(Arc::ptr_eq(first, name), "{payload}");
            }
        }
    }

    #[test]
    fn malformed_json_is_an_error() {
        let mut dec = EventDecoder::new();
        assert!(dec.decode("T", b"{not json").is_err());
        assert!(dec.decode("T", b"{\"a\": 1} trailing").is_err());
        assert!(dec.decode("T", b"").is_err());
    }

    #[test]
    fn field_cap_drops_excess_fields() {
        let mut payload = String::from("{");
        for i in 0..(limits::MAX_FIELDS_PER_EVENT + 10) {
            if i > 0 {
                payload.push(',');
            }
            payload.push_str(&format!("\"k{i}\": {i}"));
        }
        payload.push('}');
        let e = decode(&payload);
        assert_eq!(e.data.len(), limits::MAX_FIELDS_PER_EVENT);
    }

    /// Each limit, at it and one past it: an event is counted once, whatever
    /// was cut from it, and one that holds all it came with is not.
    #[test]
    fn an_event_that_is_cut_is_counted_once() {
        let object = |n: usize| {
            let fields: Vec<String> = (0..n).map(|i| format!("\"k{i}\": {i}")).collect();
            format!("{{{}}}", fields.join(","))
        };
        let list = |n: usize| format!("[{}]", vec!["1"; n].join(","));
        let text = |n: usize| format!("\"{}\"", "x".repeat(n));
        // `n` levels of lists around a number.
        let deep = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
        let field = |value: String| format!("{{\"id\": 1, \"v\": {value}}}");
        let mut dec = EventDecoder::new();
        let mut cut = |payload: &str| {
            let before = dec.inputs_cut();
            dec.decode("T", payload.as_bytes()).unwrap();
            dec.inputs_cut() - before
        };
        for (whole, past) in [
            (
                object(limits::MAX_FIELDS_PER_EVENT),
                object(limits::MAX_FIELDS_PER_EVENT + 1),
            ),
            (
                field(object(limits::MAX_FIELDS_PER_EVENT)),
                field(object(limits::MAX_FIELDS_PER_EVENT + 1)),
            ),
            (
                field(list(limits::MAX_ARRAY_ELEMENTS)),
                field(list(limits::MAX_ARRAY_ELEMENTS + 1)),
            ),
            (
                field(text(limits::MAX_STRING_VALUE_BYTES)),
                field(text(limits::MAX_STRING_VALUE_BYTES + 1)),
            ),
            (
                field(deep(limits::MAX_JSON_DEPTH - 1)),
                field(deep(limits::MAX_JSON_DEPTH)),
            ),
        ] {
            assert_eq!(cut(&whole), 0, "{:.60}", whole);
            assert_eq!(cut(&past), 1, "{:.60}", past);
        }
        // Three things cut from one event, and an integer that has it read
        // twice.
        let all = format!(
            "{{\"a\": {}, \"b\": {}, \"c\": {}, \"d\": 99999999999999999999}}",
            list(limits::MAX_ARRAY_ELEMENTS + 1),
            text(limits::MAX_STRING_VALUE_BYTES + 1),
            deep(limits::MAX_JSON_DEPTH),
        );
        assert_eq!(cut(&all), 1);
        assert_eq!(cut(r#"{"id": 1}"#), 0);
        assert_eq!(dec.inputs_cut(), 6);
    }

    /// What an event holds of what a limit cut: a list one level too deep is
    /// there, empty, and a field given again once the event is full keeps
    /// its first value.
    #[test]
    fn what_a_cut_leaves() {
        let mut dec = EventDecoder::new();
        // The event is the first level, and the list around the 1 the 33rd.
        let lists = limits::MAX_JSON_DEPTH;
        let deep = format!(r#"{{"v": {}1{}}}"#, "[".repeat(lists), "]".repeat(lists));
        let event = dec.decode("T", deep.as_bytes()).unwrap();
        let mut value = event.get("v");
        let mut found = 0;
        while let Some(Value::Array(items)) = value {
            found += 1;
            value = items.first();
        }
        assert_eq!((found, value), (lists, None));

        let fields: Vec<String> = (0..limits::MAX_FIELDS_PER_EVENT)
            .map(|i| format!(r#""k{i}": {i}"#))
            .collect();
        let again = format!(r#"{{{}, "k7": "again"}}"#, fields.join(", "));
        let event = dec.decode("T", again.as_bytes()).unwrap();
        assert_eq!(event.get_int("k7"), Some(7));
        assert_eq!(dec.inputs_cut(), 2);
    }

    /// An input that has no type to give names an event from its fields when
    /// its payload does not, and gives none when they do not either.
    #[test]
    fn an_event_typed_by_its_fields() {
        let mut dec = EventDecoder::new();
        let long = "x".repeat(limits::MAX_STRING_VALUE_BYTES + 1);
        for (fields, event_type) in [
            (r#""event_type": "A", "kind": "B""#, Some("A")),
            (r#""kind": "B", "event_type": 5"#, Some("B")),
            (r#""kind": "B""#, Some("B")),
            (r#""kind": 5"#, None),
        ] {
            let payload = format!(r#"{{{fields}, "ts": 1000, "v": "{long}"}}"#);
            let kind = |event: &Event| event.get_str("kind").map(Arc::from);
            let read = dec
                .decode_typed_by(payload.as_bytes(), TimeHint::None, kind)
                .unwrap()
                .map(|(event, _)| (event.event_type.to_string(), event.time_millis()));
            let named = event_type.map(|t| (t.to_string(), Some(1000)));
            assert_eq!(read, named, "{fields}");
        }
        // The events it gave.
        assert_eq!(dec.inputs_cut(), 3);
    }

    #[test]
    fn depth_cap_drops_deep_subtrees() {
        // Build nesting deeper than MAX_JSON_DEPTH: {"a":{"a":{... 40 deep}}}
        let mut payload = String::new();
        for _ in 0..40 {
            payload.push_str("{\"a\":");
        }
        payload.push('1');
        payload.push_str(&"}".repeat(40));
        let e = decode(&payload);
        // The over-deep subtree is dropped.
        assert!(e.data.contains_key("a"));
    }

    #[test]
    fn long_string_truncated() {
        let long = "x".repeat(limits::MAX_STRING_VALUE_BYTES + 10);
        let e = decode(&format!(r#"{{"s": "{long}"}}"#));
        match e.data.get("s").unwrap() {
            Value::Str(s) => assert_eq!(s.len(), limits::MAX_STRING_VALUE_BYTES),
            other => panic!("expected Str, got {other:?}"),
        }
    }

    #[test]
    fn event_type_not_stored_in_data() {
        let e = decode(r#"{"event_type": "Tick", "price": 1}"#);
        assert_eq!(&*e.event_type, "Tick");
        assert!(!e.data.contains_key("event_type"));
    }
}
