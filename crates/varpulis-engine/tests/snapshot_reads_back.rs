//! A snapshot written at the base reads at this head, and the program it
//! restores resumes as the run that never stopped, each float bit for bit.
//!
//! The snapshot in `fixtures/snapshot_with_float_nested_key.json` was
//! written by `Program::snapshot` at e5e06031, from [`READINGS`] after the
//! first three events of [`readings`], in a build of `varpulis-engine`
//! alone.

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use varpulis_engine::{Event, Program, Value};

/// The program the fixture was written from.
const READINGS: &str = "
event Reading:
    site: str
    zone: [int]
    value: float
    detail: {str: [float]}
    seq: int

stream Last3 = Reading
    .partition_by(zone)
    .window(3)
    .aggregate(n: count(), total: sum(value))
    .emit(n: n, total: total)

pattern Rise =
    Reading as a
    -> Reading where value > a.value as b
    within 1h
    partition by site

stream Rises = Rise
    .emit(site: a.site, from: a.value, to: b.value, seq: b.seq)
";

/// A float whose shortest text, `0.013000000000000001`, reads back bit for
/// bit through a correctly rounded parse.
const SHORT_OF: f64 = 0.013000000000000001;

fn reading(second: u32, site: &str, zone: &[i64], value: f64, seq: i64) -> Event {
    let detail = Value::map(
        [
            (
                Arc::<str>::from("limits"),
                Value::array(vec![Value::Float(0.5), Value::Float(1.25)]),
            ),
            (
                Arc::<str>::from("steps"),
                Value::array(vec![Value::Float(value), Value::Float(0.2)]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    Event::new_at(
        "Reading",
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("site", site)
    .with_field(
        "zone",
        Value::array(zone.iter().map(|z| Value::Int(*z)).collect()),
    )
    .with_field("value", value)
    .with_field("detail", detail)
    .with_field("seq", seq)
}

/// The fixture was taken after the first three.
fn readings() -> Vec<Event> {
    vec![
        reading(1, "north", &[1, 2], SHORT_OF, 1),
        reading(2, "south", &[3], 2.5, 2),
        reading(3, "north", &[1, 2], 0.01, 3),
        reading(4, "north", &[1, 2], 0.02, 4),
        reading(5, "south", &[3], 3.5, 5),
        reading(6, "south", &[3], 1.5, 6),
        reading(7, "north", &[1, 2], 0.5, 7),
    ]
}

fn compile(source: &str) -> Program {
    Program::compile(source).unwrap_or_else(|e| panic!("{e}"))
}

/// What each event gives: its emits, each as its stream and its payload.
fn outputs(program: &mut Program, events: &[Event]) -> Vec<Vec<(String, String)>> {
    let mut lists: Vec<Vec<(String, String)>> = events
        .iter()
        .map(|event| {
            program
                .feed(event.clone())
                .unwrap()
                .iter()
                .map(|emit| {
                    (
                        emit.stream.clone(),
                        String::from_utf8(emit.to_payload()).unwrap(),
                    )
                })
                .collect()
        })
        .collect();
    lists.push(
        program
            .end_of_input()
            .unwrap()
            .iter()
            .map(|emit| {
                (
                    emit.stream.clone(),
                    String::from_utf8(emit.to_payload()).unwrap(),
                )
            })
            .collect(),
    );
    lists
}

#[test]
fn a_snapshot_written_at_the_base_resumes_as_the_run_that_never_stopped() {
    let fixture = include_bytes!("fixtures/snapshot_with_float_nested_key.json");
    let events = readings();

    let mut never_stopped = compile(READINGS);
    for event in &events[..3] {
        never_stopped.feed(event.clone()).unwrap();
    }
    let mut restored = compile(READINGS);
    restored.restore(fixture).unwrap();

    // The run opened by the first reading holds its float bit for bit.
    let rises = restored.feed(events[3].clone()).unwrap();
    assert!(
        rises.iter().any(|emit| emit.stream == "Rises"
            && matches!(emit.event.get("from"), Some(Value::Float(f)) if f.to_bits() == SHORT_OF.to_bits())),
        "{rises:?}"
    );

    let mut restored = compile(READINGS);
    restored.restore(fixture).unwrap();
    assert_eq!(
        outputs(&mut restored, &events[3..]),
        outputs(&mut never_stopped, &events[3..])
    );
}
