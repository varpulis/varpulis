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

/// The field that marks an event with no usable time:
/// `@time_unreadable: true`, present only then.
///
/// A decoder writes it when the event's time fields give no time in an
/// accepted form, and leaves the event at its arrival time. The engine
/// places it at the latest time it has read of the event's type, else of
/// any type, else leaves it at its arrival, so that it moves no type's
/// clock or watermark; `timestamp` has no value on it, and the engine
/// counts it in `times_unreadable`. The field goes out with the event, on
/// the emit it triggers and on every match that holds it (one it opens, an
/// absence it starts), not on a window result that counts it. On input it
/// is read the same way:
/// `true` makes the event's time unreadable whatever
/// its time fields hold ([`flagged`]), so engines that read each other's
/// output keep the state. An event built in code with the field set to
/// `true` has no usable time either, and the time it was given stands for
/// its arrival. Any other value of this reserved field marks nothing, and
/// an output drops it.
pub const TIME_UNREADABLE_FIELD: &str = "@time_unreadable";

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

/// Give `event` the time its fields gave.
///
/// [`EventTime::At`] sets it, [`EventTime::Unreadable`] marks the event
/// with [`TIME_UNREADABLE_FIELD`]. Decoders call it once the fields are
/// in, so the mark replaces any value of that field the payload carried.
pub fn stamp(event: &mut Event, time: EventTime) {
    match time {
        EventTime::At(t) => event.timestamp = t,
        EventTime::Absent => {}
        EventTime::Unreadable => {
            event
                .data
                .insert(TIME_UNREADABLE_FIELD.into(), Value::Bool(true));
        }
    }
}

/// Whether `key` is [`TIME_UNREADABLE_FIELD`]. The loops that copy an
/// event's fields into another event or into a map skip it; a derived
/// event takes the state from its source event through [`inherit`].
#[inline]
pub fn is_reserved(key: &str) -> bool {
    key == TIME_UNREADABLE_FIELD
}

/// The time of an event, given what its time fields gave and `flag`.
///
/// `flag` says the payload carries [`TIME_UNREADABLE_FIELD`] as `true`:
/// the time is then unreadable whatever the time fields gave, as when an
/// engine reads another one's output. Any other value is ignored.
pub fn flagged(flag: bool, time: EventTime) -> EventTime {
    if flag {
        EventTime::Unreadable
    } else {
        time
    }
}

/// Give `derived`, an event that takes its time from `source`, that time's
/// state: no usable time when `source` had none. A window's result has a
/// time of its own and does not take it.
pub fn inherit(derived: &mut Event, source: &Event) {
    if source.time_unreadable() {
        stamp(derived, EventTime::Unreadable);
    }
}

/// Put an event leaving the engine in its output form: the field stays
/// when it says `true`, and any other value of it is dropped.
pub fn as_output(event: &mut Event) {
    if needs_output_form(event) {
        event.data.shift_remove(TIME_UNREADABLE_FIELD);
    }
}

/// Whether the event carries the reserved field with a value other than
/// `true`, which [`as_output`] drops.
fn needs_output_form(event: &Event) -> bool {
    event
        .data
        .get(TIME_UNREADABLE_FIELD)
        .is_some_and(|v| !matches!(v, Value::Bool(true)))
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

/// The event's time of a JSON object's fields: unreadable when the object
/// carries `@time_unreadable: true` ([`flagged`]).
pub fn json_event_time(obj: &serde_json::Map<String, serde_json::Value>) -> EventTime {
    let flag = matches!(
        obj.get(TIME_UNREADABLE_FIELD),
        Some(serde_json::Value::Bool(true))
    );
    flagged(
        flag,
        event_time(|_, name| obj.get(name).map(TimeValue::of_json)),
    )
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
    fn the_reserved_field_marks_the_time_unreadable() {
        for json in [
            r#"{"@timestamp": "2020-01-01T00:00:01Z", "@time_unreadable": true}"#,
            r#"{"@time_unreadable": true}"#,
        ] {
            assert_eq!(time_of(json), EventTime::Unreadable, "{json}");
        }
        let at = EventTime::At(DateTime::from_timestamp_millis(1000).unwrap());
        assert_eq!(time_of(r#"{"ts": 1000, "@time_unreadable": "yes"}"#), at);
        assert_eq!(time_of(r#"{"ts": 1000, "@time_unreadable": false}"#), at);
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
