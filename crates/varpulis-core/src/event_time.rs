//! An event's time, read from its fields the same way by the JSON decoder
//! ([`crate::decode`]) and by the reader of event files.
//!
//! A host that knows a time for the event, such as when its log wrote it,
//! gives it to the JSON decoder as a [`TimeHint`], weighed with the fields
//! by [`take_time`].
//!
//! The accepted forms are the documented ones and no others: no guess of
//! seconds or milliseconds, of a timezone, or of a format. A time in an
//! accepted form is read only inside the range of the engine's clocks,
//! years 1677 to 2262 ([`crate::time_range`]): outside it, the field gives
//! no time.

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};

use crate::event::SharedEvent;
use crate::{Event, Value};

/// The fields an event's time is read from, in order: the first one that
/// holds a time in an accepted form, inside the range of the engine's
/// clocks ([`crate::time_range::holds`]), gives it.
///
/// - `@timestamp`: RFC 3339, with `Z` or an offset.
/// - `timestamp`: an integer, epoch milliseconds, or RFC 3339. An output
///   carries its time there, so one that has a `ts` of its own is read back
///   at its time.
/// - `ts`: an integer, epoch milliseconds.
/// - `UtcTime`: RFC 3339, or a date and time without an offset
///   (`2020-10-18 07:50:05.917`), which that field gives in UTC.
/// - `TimeCreated`: RFC 3339.
pub const TIME_FIELDS: [&str; 5] = ["@timestamp", "timestamp", "ts", "UtcTime", "TimeCreated"];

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

/// The field that holds, on a join's match, the time of each source's
/// event, a [`Value::Timestamp`] under each name the source has: what
/// `Source.timestamp` reads ([`source_time`]). A side the join found no
/// event for has none there, nor has an event with no usable time.
///
/// It is no field of the match: a copy leaves it out ([`is_reserved`]), and
/// so does an output ([`as_output`]). [`stamp_sources`] writes it, and
/// nothing an input holds is read for it: no decoder gives a
/// [`Value::Timestamp`].
#[doc(hidden)]
pub const SOURCE_TIMES_FIELD: &str = "@time_of_sources";

// [`is_reserved`] tells any other key from both by its length alone.
const _: () = assert!(TIME_UNREADABLE_FIELD.len() == SOURCE_TIMES_FIELD.len());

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
    /// one in an accepted form, inside the clocks' range.
    At(DateTime<Utc>),
    /// No time field: the event is placed at its arrival time.
    Absent,
    /// Time fields, none holding a time in an accepted form inside the
    /// clocks' range.
    Unreadable,
}

/// The event's time from its fields: `field(i, name)` gives the value of
/// `TIME_FIELDS[i]`, if the event has it.
///
/// A time outside the clocks' range ([`crate::time_range::holds`]) is no
/// time, as a form that is not accepted: the next field is read, and with
/// none left the time is [`EventTime::Unreadable`].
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
            (0 | 1 | 4, TimeValue::Str(s)) => rfc3339(s),
            (3, TimeValue::Str(s)) => rfc3339(s).or_else(|| {
                ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"]
                    .iter()
                    .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
                    .map(|n| n.and_utc())
            }),
            _ => None,
        };
        if let Some(time) = time.filter(|&t| crate::time_range::holds(t)) {
            return EventTime::At(time);
        }
    }
    if present {
        EventTime::Unreadable
    } else {
        EventTime::Absent
    }
}

/// A time the host knows for an event, given with its payload to
/// [`crate::decode::EventDecoder::decode_with_time`].
///
/// A host that reads events off a log knows when each one was written: with
/// that time, a backlog read after an outage keeps its order and spacing,
/// where the arrival time would put a day of events into a few seconds.
///
/// [`take_time`] says how it is weighed with the event's time fields. A
/// hint whose time is outside what nanoseconds since the epoch hold in an
/// `i64` (years 1677 to 2262), the range of the engine's clocks, is no
/// hint ([`TimeHint::in_range`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimeHint {
    /// No time from the host: the event's time is read from its fields,
    /// and an event with no time field is placed at its arrival time.
    #[default]
    None,
    /// The time an event takes when its fields give none: it has no time
    /// field, or none of its time fields holds a time in an accepted form.
    /// A time the fields give comes first.
    ///
    /// An event whose time fields hold no time in an accepted form then
    /// has a usable time, and no `@time_unreadable` mark. The fields still
    /// need fixing, so the host counts it ([`TimeTaken::HintForUnreadable`]).
    ///
    /// An event that comes in with `@time_unreadable: true` keeps the mark
    /// and has no usable time, as with no hint: the mark is how one engine
    /// tells the next that an event has no usable time, and the time a host
    /// knows for an engine's output is when it was written, which says
    /// nothing of when the event happened.
    Fallback(DateTime<Utc>),
    /// The event's time, whatever its fields hold. They are not read for a
    /// time, so they cannot make it unreadable, and an
    /// `@time_unreadable: true` the event comes in with is dropped. For a
    /// host whose operator named where the time is.
    Override(DateTime<Utc>),
}

impl TimeHint {
    /// The hint, or [`TimeHint::None`] when its time is outside what
    /// nanoseconds since the epoch hold in an `i64` (years 1677 to 2262):
    /// the timers cannot take such a time, and a host that gives one has
    /// read it wrong.
    #[must_use]
    pub fn in_range(self) -> Self {
        match self {
            Self::Fallback(t) | Self::Override(t) if !crate::time_range::holds(t) => Self::None,
            hint => hint,
        }
    }
}

/// Where an event's time came from, once a [`TimeHint`] is weighed with
/// its time fields ([`take_time`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TimeTaken {
    /// From its fields, as with no hint. [`EventTime::Unreadable`] is an
    /// event with no usable time: its time fields hold none in an accepted
    /// form, or it came in with `@time_unreadable: true`.
    Fields(EventTime),
    /// The hint's time: a [`TimeHint::Override`], or a
    /// [`TimeHint::Fallback`] for an event with no time field.
    Hint(DateTime<Utc>),
    /// A [`TimeHint::Fallback`]'s time, for an event whose time fields hold
    /// none in an accepted form. Without the hint it would have had no
    /// usable time. Its host counts it: the time is only as right as the
    /// hint, and the fields need fixing.
    HintForUnreadable(DateTime<Utc>),
}

/// The time an event takes, from the host's `hint` and the event's time
/// fields.
///
/// `flag` says whether the event came in with `@time_unreadable: true`.
/// `fields` reads its time fields, and is called only when the hint leaves
/// the time to them. The time is, in this order:
///
/// 1. a [`TimeHint::Override`]'s time;
/// 2. no usable time, for an event that came in marked;
/// 3. the time the fields give;
/// 4. a [`TimeHint::Fallback`]'s time;
/// 5. its arrival time when it has no time field, no usable time when its
///    time fields hold none in an accepted form.
///
/// A hint outside years 1677 to 2262 is no hint ([`TimeHint::in_range`]).
pub fn take_time(hint: TimeHint, flag: bool, fields: impl FnOnce() -> EventTime) -> TimeTaken {
    match hint.in_range() {
        TimeHint::Override(t) => TimeTaken::Hint(t),
        TimeHint::Fallback(t) if !flag => match fields() {
            EventTime::Absent => TimeTaken::Hint(t),
            EventTime::Unreadable => TimeTaken::HintForUnreadable(t),
            at @ EventTime::At(_) => TimeTaken::Fields(at),
        },
        TimeHint::Fallback(_) | TimeHint::None => TimeTaken::Fields(flagged(flag, fields())),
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

/// Whether `key` is [`TIME_UNREADABLE_FIELD`] or [`SOURCE_TIMES_FIELD`].
///
/// The loops that copy an event's fields into another event or into a map
/// skip them; a derived event takes the first's state from its source event
/// through [`inherit`].
#[inline]
pub fn is_reserved(key: &str) -> bool {
    key.len() == TIME_UNREADABLE_FIELD.len()
        && (key == TIME_UNREADABLE_FIELD || key == SOURCE_TIMES_FIELD)
}

/// Give a join's match the times of its sources' events, `times`
/// ([`SOURCE_TIMES_FIELD`]). The match then says of its own time whether it
/// is unreadable, `false` included, which is what tells [`as_output`] that
/// it has something to leave out.
#[doc(hidden)]
pub fn stamp_sources(
    event: &mut Event,
    times: crate::event::FxIndexMap<std::sync::Arc<str>, Value>,
) {
    let unreadable = event.time_unreadable();
    event
        .data
        .insert(TIME_UNREADABLE_FIELD.into(), Value::Bool(unreadable));
    event
        .data
        .insert(SOURCE_TIMES_FIELD.into(), Value::map(times));
}

/// The time of the event that source `name` gave the join's match `event`,
/// in epoch milliseconds, as `timestamp` reads that event's: `None` where
/// [`SOURCE_TIMES_FIELD`] has none.
#[doc(hidden)]
pub fn source_time(event: &Event, name: &str) -> Option<i64> {
    let Value::Map(times) = event.data.get(SOURCE_TIMES_FIELD)? else {
        return None;
    };
    match times.get(name)? {
        Value::Timestamp(ns) => Some(ns.div_euclid(1_000_000)),
        _ => None,
    }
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

/// Put an event leaving the engine in its output form.
///
/// [`TIME_UNREADABLE_FIELD`] stays when it says `true`, and any other value
/// of it is dropped, as are the times of a join's sources
/// ([`SOURCE_TIMES_FIELD`]).
pub fn as_output(event: &mut Event) {
    if needs_output_form(event) {
        leave_out(event);
    }
}

/// Drop from `event` what [`as_output`] drops: apart, as few events carry
/// any of it and each output asks.
#[cold]
fn leave_out(event: &mut Event) {
    event.data.shift_remove(SOURCE_TIMES_FIELD);
    if !event.time_unreadable() {
        event.data.shift_remove(TIME_UNREADABLE_FIELD);
    }
}

/// Whether `event` is its own output form: [`as_output`] leaves it as it
/// is.
pub fn is_output_form(event: &Event) -> bool {
    !needs_output_form(event)
}

/// Whether the event carries what [`as_output`] drops: the mark of its time
/// with a value other than `true`, or, beside the mark, the times of a
/// join's sources ([`stamp_sources`]).
fn needs_output_form(event: &Event) -> bool {
    event
        .data
        .get(TIME_UNREADABLE_FIELD)
        .is_some_and(|mark| !matches!(mark, Value::Bool(true)) || carries_source_times(event))
}

#[cold]
fn carries_source_times(event: &Event) -> bool {
    event.data.contains_key(SOURCE_TIMES_FIELD)
}

/// `event` in its output form ([`as_output`]), taken out of its `Arc` when
/// nothing else holds it, and copied only when something does.
pub fn into_output_event(event: SharedEvent) -> Event {
    let mut out = Arc::try_unwrap(event).unwrap_or_else(|shared| (*shared).clone());
    as_output(&mut out);
    out
}

/// [`into_output_event`], shared: `event` itself when it is its own output
/// form.
pub fn into_output(event: SharedEvent) -> SharedEvent {
    if needs_output_form(&event) {
        Arc::new(into_output_event(event))
    } else {
        event
    }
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
        assert_eq!(time_of(r#"{"ts": 1000}"#), at(1000));
        assert_eq!(time_of(r#"{"ts": 1000, "timestamp": 2000}"#), at(2000));
        assert_eq!(
            time_of(r#"{"ts": 1000, "timestamp": "2020-01-01T00:00:01Z"}"#),
            at(1_577_836_801_000)
        );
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
            time_of(r#"{"ts": 2000, "timestamp": 1795946401000000000}"#),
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
    fn a_hint_is_weighed_with_the_fields_in_order() {
        let hinted = DateTime::from_timestamp_millis(5_000).unwrap();
        let read = EventTime::At(DateTime::from_timestamp_millis(1_000).unwrap());
        let unread = || -> EventTime { panic!("an override does not read the fields") };

        // An override wins over the fields, which it does not read, and
        // over the mark.
        for flag in [false, true] {
            assert_eq!(
                take_time(TimeHint::Override(hinted), flag, unread),
                TimeTaken::Hint(hinted)
            );
        }

        // A fallback comes after a time the fields give, and stands in
        // when they give none.
        let fallback = TimeHint::Fallback(hinted);
        assert_eq!(take_time(fallback, false, || read), TimeTaken::Fields(read));
        assert_eq!(
            take_time(fallback, false, || EventTime::Absent),
            TimeTaken::Hint(hinted)
        );
        assert_eq!(
            take_time(fallback, false, || EventTime::Unreadable),
            TimeTaken::HintForUnreadable(hinted)
        );
        // A marked event keeps its mark.
        for fields in [read, EventTime::Absent, EventTime::Unreadable] {
            assert_eq!(
                take_time(fallback, true, || fields),
                TimeTaken::Fields(EventTime::Unreadable),
                "{fields:?}"
            );
        }

        // No hint: the fields and the mark, as `flagged` reads them.
        for flag in [false, true] {
            for fields in [read, EventTime::Absent, EventTime::Unreadable] {
                assert_eq!(
                    take_time(TimeHint::None, flag, || fields),
                    TimeTaken::Fields(flagged(flag, fields)),
                    "{flag} {fields:?}"
                );
            }
        }
    }

    #[test]
    fn a_hint_outside_the_clocks_range_is_no_hint() {
        let first = DateTime::from_timestamp_nanos(i64::MIN);
        let last = DateTime::from_timestamp_nanos(i64::MAX);
        let nano = chrono::TimeDelta::nanoseconds(1);
        for t in [first, last] {
            assert_eq!(TimeHint::Override(t).in_range(), TimeHint::Override(t));
            assert_eq!(TimeHint::Fallback(t).in_range(), TimeHint::Fallback(t));
        }
        let read = EventTime::At(DateTime::from_timestamp_millis(1_000).unwrap());
        for t in [first - nano, last + nano] {
            assert_eq!(TimeHint::Override(t).in_range(), TimeHint::None);
            assert_eq!(TimeHint::Fallback(t).in_range(), TimeHint::None);
            assert_eq!(
                take_time(TimeHint::Override(t), false, || read),
                TimeTaken::Fields(read)
            );
            assert_eq!(
                take_time(TimeHint::Fallback(t), false, || EventTime::Unreadable),
                TimeTaken::Fields(EventTime::Unreadable)
            );
        }
    }

    #[test]
    fn a_time_outside_the_clocks_range_is_no_time() {
        let at =
            |t: &str| EventTime::At(DateTime::parse_from_rfc3339(t).unwrap().with_timezone(&Utc));
        let first = "1677-09-21T00:12:43.145224192Z";
        let last = "2262-04-11T23:47:16.854775807Z";
        // The ends of the range, in each form.
        for (json, time) in [
            (format!(r#"{{"@timestamp": "{first}"}}"#), at(first)),
            (format!(r#"{{"@timestamp": "{last}"}}"#), at(last)),
            (format!(r#"{{"timestamp": "{last}"}}"#), at(last)),
            (format!(r#"{{"TimeCreated": "{first}"}}"#), at(first)),
            (
                r#"{"UtcTime": "2262-04-11 23:47:16.854775807"}"#.to_string(),
                at(last),
            ),
            (
                r#"{"UtcTime": "1677-09-21 00:12:43.145224192"}"#.to_string(),
                at(first),
            ),
            (
                r#"{"ts": 9223372036854}"#.to_string(),
                at("2262-04-11T23:47:16.854Z"),
            ),
            (
                r#"{"timestamp": -9223372036854}"#.to_string(),
                at("1677-09-21T00:12:43.146Z"),
            ),
            (r#"{"ts": -1000}"#.to_string(), at("1969-12-31T23:59:59Z")),
        ] {
            assert_eq!(time_of(&json), time, "{json}");
        }
        // One step past them, and further.
        for json in [
            r#"{"@timestamp": "2262-04-11T23:47:16.854775808Z"}"#,
            r#"{"@timestamp": "1677-09-21T00:12:43.145224191Z"}"#,
            r#"{"@timestamp": "9999-12-31T23:59:59Z"}"#,
            r#"{"@timestamp": "0000-01-01T00:00:00Z"}"#,
            r#"{"timestamp": "3000-01-01T00:00:00+02:00"}"#,
            r#"{"TimeCreated": "1600-01-01T00:00:00Z"}"#,
            r#"{"UtcTime": "2262-04-11 23:47:16.854775808"}"#,
            r#"{"UtcTime": "1677-09-21 00:12:43.145224191"}"#,
            r#"{"UtcTime": "9999-12-31 23:59:59"}"#,
            r#"{"ts": 9223372036855}"#,
            r#"{"ts": -9223372036855}"#,
            r#"{"timestamp": 8210298412799999}"#,
            r#"{"timestamp": -8334632851200000}"#,
            r#"{"ts": 9223372036854775807}"#,
            r#"{"ts": -9223372036854775808}"#,
        ] {
            assert_eq!(time_of(json), EventTime::Unreadable, "{json}");
        }
        // A field outside the range leaves the next one to give the time.
        assert_eq!(
            time_of(r#"{"ts": 2000, "timestamp": 9223372036855}"#),
            EventTime::At(DateTime::from_timestamp_millis(2000).unwrap())
        );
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

    /// The times of a join's sources are read by the name of the source, in
    /// milliseconds as `timestamp` is, and leave with no output: what goes
    /// out is what the match would be without them.
    #[test]
    fn the_times_of_a_joins_sources_are_read_and_not_sent() {
        let mut times = crate::event::FxIndexMap::default();
        times.insert("Order".into(), Value::Timestamp(1_700_000_000_123_456_789));
        times.insert("Early".into(), Value::Timestamp(-1));
        for unreadable in [false, true] {
            let mut plain = Event::new("Paid").with_field("Order.id", 1i64);
            if unreadable {
                stamp(&mut plain, EventTime::Unreadable);
            }
            let mut held = plain.clone();
            stamp_sources(&mut held, times.clone());
            assert_eq!(held.time_unreadable(), unreadable);
            assert_eq!(source_time(&held, "Order"), Some(1_700_000_000_123));
            assert_eq!(source_time(&held, "Early"), Some(-1));
            assert_eq!(source_time(&held, "Payment"), None);
            assert_eq!(source_time(&plain, "Order"), None);
            // In its output form once, and it stays as it is.
            for _ in 0..2 {
                as_output(&mut held);
                assert_eq!(held.data, plain.data);
            }
        }
    }

    /// Under the names the engine keeps, an event from outside gives no time
    /// of a source: its values are of no kind that says one.
    #[test]
    fn a_time_of_a_source_comes_from_a_join_alone() {
        let mut map = crate::event::FxIndexMap::default();
        map.insert("Order".into(), Value::Int(1_700_000_000_000));
        map.insert("Late".into(), Value::Str("2026-11-29T10:00:01Z".into()));
        for value in [Value::map(map), Value::Int(5)] {
            let event = Event::new("T").with_field(SOURCE_TIMES_FIELD, value);
            assert_eq!(source_time(&event, "Order"), None);
            assert_eq!(source_time(&event, "Late"), None);
        }
    }

    #[test]
    fn a_copy_skips_the_two_reserved_fields_and_no_other() {
        assert!(is_reserved(TIME_UNREADABLE_FIELD) && is_reserved(SOURCE_TIMES_FIELD));
        for other in [
            "",
            "timestamp",
            "@timestamp",
            "0123456789abcdef",
            "@time_of_source",
            "@time_of_sources2",
        ] {
            assert!(!is_reserved(other), "{other}");
        }
    }

    #[test]
    fn an_output_event_is_moved_when_nothing_else_holds_it() {
        let text = |e: &Event| match e.data.get("a") {
            Some(Value::Str(s)) => s.as_ptr(),
            _ => std::ptr::null(),
        };
        for unreadable in [None, Some(false), Some(true)] {
            let mut event = Event::new("T").with_field("a", "x".repeat(1000));
            if let Some(flag) = unreadable {
                event = event.with_field(TIME_UNREADABLE_FIELD, flag);
            }
            let mut expected = event.clone();
            as_output(&mut expected);
            // Held once: moved, its text where it was.
            let shared = Arc::new(event);
            let at = text(&shared);
            let out = into_output_event(shared);
            assert_eq!(text(&out), at);
            assert_eq!(out.data, expected.data);
            // Held twice: copied, the other holder's left as it is.
            let shared = Arc::new(out);
            let other = Arc::clone(&shared);
            let out = into_output_event(shared);
            assert_ne!(text(&out), text(&other));
            assert_eq!(out.data, expected.data);
            // Shared, it stays the same event when it is its own output
            // form.
            let shared = Arc::new(out);
            let kept = into_output(Arc::clone(&shared));
            assert!(Arc::ptr_eq(&kept, &shared));
        }
    }
}
