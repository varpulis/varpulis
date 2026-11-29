//! An event's time, read from its fields the same way by every decoder: the
//! JSON decoder ([`crate::decode`]), the connector helper and event files.
//!
//! The accepted forms are the documented ones and no others: no guess of
//! seconds or milliseconds, of a timezone, or of a format.

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};

use crate::event::SharedEvent;
use crate::{Event, Value};

/// The fields an event's time is read from, in order: the first one that
/// holds a time in an accepted form gives it.
///
/// - `@timestamp`: RFC 3339, with `Z` or an offset.
/// - `ts`: an integer, epoch milliseconds.
/// - `timestamp`: an integer, epoch milliseconds, or RFC 3339.
/// - `UtcTime`: RFC 3339, or a date and time without an offset
///   (`2020-10-18 07:50:05.917`), which that field gives in UTC.
/// - `TimeCreated`: RFC 3339.
pub const TIME_FIELDS: [&str; 5] = ["@timestamp", "ts", "timestamp", "UtcTime", "TimeCreated"];

/// The data key that marks an event whose time fields gave no usable time.
///
/// The event is placed at its arrival time, `timestamp` has no value on
/// it, and the engine counts it in `times_unreadable`. The mark's value is
/// a [`Value::Duration`], a kind no decoder makes from JSON text, so a
/// payload field of this name does not mark its event. The mark never
/// leaves the engine: an output carries [`TIME_UNREADABLE_FIELD`] instead.
pub const TIME_UNREADABLE: &str = "#time unreadable";

/// A time field's value, as a decoder holds it.
#[derive(Debug, Clone, Copy)]
pub enum TimeValue<'a> {
    /// A string.
    Str(&'a str),
    /// An integer.
    Int(i64),
    /// Anything else: a float, a boolean, a null, a list, a map.
    Other,
}

impl<'a> TimeValue<'a> {
    /// A decoded [`Value`].
    pub fn of(value: &'a Value) -> Self {
        match value {
            Value::Str(s) => Self::Str(s),
            Value::Int(n) => Self::Int(*n),
            _ => Self::Other,
        }
    }

    /// A JSON value.
    pub fn of_json(value: &'a serde_json::Value) -> Self {
        match value {
            serde_json::Value::String(s) => Self::Str(s),
            serde_json::Value::Number(n) => n.as_i64().map_or(Self::Other, Self::Int),
            _ => Self::Other,
        }
    }
}

/// What an event's time fields give.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventTime {
    /// The time of the first field, in [`TIME_FIELDS`] order, that holds
    /// one in an accepted form.
    At(DateTime<Utc>),
    /// No time field: the event is placed at its arrival time.
    Absent,
    /// Time fields, none in an accepted form.
    Unreadable,
}

/// The event's time from its fields: `field(i, name)` gives the value of
/// `TIME_FIELDS[i]`, if the event has it.
pub fn event_time<'a>(mut field: impl FnMut(usize, &str) -> Option<TimeValue<'a>>) -> EventTime {
    let rfc3339 = |s: &str| {
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|t| t.with_timezone(&Utc))
    };
    let mut present = false;
    for (i, name) in TIME_FIELDS.iter().enumerate() {
        let Some(value) = field(i, name) else {
            continue;
        };
        present = true;
        let time = match (i, value) {
            (1 | 2, TimeValue::Int(ms)) => DateTime::from_timestamp_millis(ms),
            (0 | 2 | 4, TimeValue::Str(s)) => rfc3339(s),
            (3, TimeValue::Str(s)) => rfc3339(s).or_else(|| {
                ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"]
                    .iter()
                    .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
                    .map(|n| n.and_utc())
            }),
            _ => None,
        };
        if let Some(time) = time {
            return EventTime::At(time);
        }
    }
    if present {
        EventTime::Unreadable
    } else {
        EventTime::Absent
    }
}

/// Give `event` the time its fields gave: [`EventTime::At`] sets it,
/// [`EventTime::Unreadable`] marks the event with [`TIME_UNREADABLE`].
pub fn stamp(event: &mut Event, time: EventTime) {
    match time {
        EventTime::At(t) => event.timestamp = t,
        EventTime::Absent => {}
        EventTime::Unreadable => {
            event
                .data
                .insert(TIME_UNREADABLE.into(), Value::Duration(0));
        }
    }
}

/// Whether a data entry is the mark ([`TIME_UNREADABLE`]). The loops that
/// copy an event's fields into another event or into a map skip it, so the
/// mark stays the engine's own.
#[inline]
pub fn is_mark(key: &str, value: &Value) -> bool {
    key == TIME_UNREADABLE && matches!(value, Value::Duration(_))
}

/// Give `derived`, an event that takes its time from `source`, that time's
/// state: no usable time when `source` had none. A window's result has a
/// time of its own and does not take it.
pub fn inherit(derived: &mut Event, source: &Event) {
    if source.time_unreadable() {
        stamp(derived, EventTime::Unreadable);
    }
}

/// The field an event leaving the engine carries when its time fields gave
/// no usable time: `@time_unreadable: true`, present only then. Its
/// `timestamp` is then its arrival time.
pub const TIME_UNREADABLE_FIELD: &str = "@time_unreadable";

/// Put an event leaving the engine in its output form: the mark becomes
/// [`TIME_UNREADABLE_FIELD`], and a field of that name the event carried
/// in is dropped, so the field says what this engine read.
pub fn as_output(event: &mut Event) {
    if event.time_unreadable() {
        event.data.shift_remove(TIME_UNREADABLE);
        event
            .data
            .insert(TIME_UNREADABLE_FIELD.into(), Value::Bool(true));
    } else {
        event.data.shift_remove(TIME_UNREADABLE_FIELD);
    }
}

/// Whether [`as_output`] changes `event`.
fn needs_output_form(event: &Event) -> bool {
    event.time_unreadable() || event.data.contains_key(TIME_UNREADABLE_FIELD)
}

/// [`as_output`] on a copy of `event`; `None` when the event is its own
/// output form.
pub fn output_copy(event: &Event) -> Option<SharedEvent> {
    needs_output_form(event).then(|| {
        let mut out = event.clone();
        as_output(&mut out);
        Arc::new(out)
    })
}

/// [`output_copy`] for a batch: `None` when every event is its own output
/// form.
pub fn output_batch(events: &[SharedEvent]) -> Option<Vec<SharedEvent>> {
    events.iter().any(|e| needs_output_form(e)).then(|| {
        events
            .iter()
            .map(|e| output_copy(e).unwrap_or_else(|| Arc::clone(e)))
            .collect()
    })
}

/// The event's time of a JSON object's fields.
pub fn json_event_time(obj: &serde_json::Map<String, serde_json::Value>) -> EventTime {
    event_time(|_, name| obj.get(name).map(TimeValue::of_json))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn time_of(json: &str) -> EventTime {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        json_event_time(value.as_object().unwrap())
    }

    #[test]
    fn the_documented_forms_give_the_time() {
        let at = |ms: i64| EventTime::At(DateTime::from_timestamp_millis(ms).unwrap());
        assert_eq!(
            time_of(r#"{"@timestamp": "2020-01-01T00:00:01Z"}"#),
            at(1_577_836_801_000)
        );
        assert_eq!(
            time_of(r#"{"@timestamp": "2020-01-01T01:00:01+01:00"}"#),
            at(1_577_836_801_000)
        );
        assert_eq!(time_of(r#"{"ts": 1000, "timestamp": 2000}"#), at(1000));
        assert_eq!(
            time_of(r#"{"timestamp": "2020-01-01T00:00:01Z"}"#),
            at(1_577_836_801_000)
        );
        assert_eq!(
            time_of(r#"{"UtcTime": "2020-01-01 00:00:01.000"}"#),
            at(1_577_836_801_000)
        );
        assert_eq!(
            time_of(r#"{"TimeCreated": "2020-01-01T00:00:01Z"}"#),
            at(1_577_836_801_000)
        );
        // A field that gives no time leaves the next one to give it.
        assert_eq!(
            time_of(r#"{"ts": 1795946401000000000, "timestamp": 2000}"#),
            at(2000)
        );
        assert_eq!(time_of(r#"{"k": 1}"#), EventTime::Absent);
    }

    #[test]
    fn no_other_form_is_guessed() {
        for json in [
            r#"{"timestamp": "2026-11-29T10:00:01"}"#,
            r#"{"timestamp": "yesterday"}"#,
            r#"{"@timestamp": "2026-13-29T10:00:01Z"}"#,
            r#"{"timestamp": "1795946401000"}"#,
            r#"{"timestamp": 1795946401.5}"#,
            r#"{"ts": 1795946401000000000}"#,
            r#"{"TimeCreated": "2026-11-29 10:00:01"}"#,
        ] {
            assert_eq!(time_of(json), EventTime::Unreadable, "{json}");
        }
    }
}
