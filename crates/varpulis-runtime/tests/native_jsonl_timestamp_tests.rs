//! The time of a JSON line of an event file: the one its fields give, else
//! that of the last line that has one, never the wall clock.

use varpulis_runtime::event_file::EventFileParser;
use varpulis_runtime::Event;

/// The events of `lines`, one line each.
fn events(lines: &[&str]) -> Vec<Event> {
    let parsed = EventFileParser::parse(&lines.join("\n")).expect("parse");
    assert_eq!(parsed.len(), lines.len());
    parsed.into_iter().map(|timed| timed.event).collect()
}

#[test]
fn native_jsonl_with_at_timestamp_is_preserved() {
    let read =
        events(&[r#"{"@timestamp":"2023-06-15T12:00:00.000Z","event_type":"Tick","value":42}"#]);
    assert_eq!(read[0].event_type.as_ref(), "Tick");
    assert_eq!(read[0].get_int("value"), Some(42));

    let expected = chrono::DateTime::parse_from_rfc3339("2023-06-15T12:00:00.000Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert_eq!(read[0].timestamp, expected);
}

#[test]
fn native_jsonl_without_at_timestamp_uses_the_clock_of_the_file() {
    let read = events(&[
        r#"{"event_type":"Tick","value":1}"#,
        r#"{"@timestamp":"2023-06-15T12:00:00.000Z","event_type":"Tick","value":2}"#,
        r#"{"event_type":"Tick","value":3}"#,
    ]);
    // The epoch until a line has a time, then that time.
    assert_eq!(read[0].timestamp, chrono::DateTime::UNIX_EPOCH);
    assert_eq!(read[2].timestamp, read[1].timestamp);
}

#[test]
fn native_jsonl_with_event_time_window() {
    // Two events 2 seconds apart (event-time) should land in different
    // 1-second tumbling windows once parsed.
    let read = events(&[
        r#"{"@timestamp":"2023-06-15T12:00:00.000Z","event_type":"Tick","value":1}"#,
        r#"{"@timestamp":"2023-06-15T12:00:02.000Z","event_type":"Tick","value":2}"#,
    ]);
    let delta = read[1].timestamp.signed_duration_since(read[0].timestamp);
    assert_eq!(delta.num_seconds(), 2);
}
