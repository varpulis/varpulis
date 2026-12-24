//! Under processing time, an absence (`A -> NOT B within 1s`) gives its match
//! at the first event after its deadline, however many events come.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use varpulis_core::{Event, Value};
use varpulis_sase::{SaseEngine, SasePattern};

fn step(event_type: &str, alias: &str) -> SasePattern {
    SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(alias.into()),
    }
}

fn a_then_no_b() -> SasePattern {
    SasePattern::Within(
        Box::new(SasePattern::Seq(vec![
            step("A", "a"),
            SasePattern::Not(Box::new(step("B", "b"))),
        ])),
        Duration::from_secs(1),
    )
}

/// One A every `every` ms for three seconds, no B: how many matches the
/// engine gives, and how many deadlines have passed.
fn absences(every: i64, partition: bool) -> (usize, usize) {
    let start = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("timestamp");
    // Before the engine is built: its first cleanup is measured from then.
    varpulis_sase::clock::set_now(Some(start));
    let mut engine = SaseEngine::new(a_then_no_b()).with_processing_time();
    if partition {
        engine = engine.with_partition_by("k".into());
    }
    let mut given = 0;
    let times: Vec<i64> = (0..=3_000 / every).map(|i| i * every).collect();
    for &ms in &times {
        varpulis_sase::clock::set_now(Some(start + TimeDelta::milliseconds(ms)));
        let mut event = Event::new("A").with_field("k", Value::Int(1));
        event.timestamp = start;
        given += engine.process(&event).len();
    }
    varpulis_sase::clock::set_now(None);
    (given, times.iter().filter(|ms| *ms + 1_000 < 3_000).count())
}

#[test]
fn under_processing_time_a_busy_stream_gives_every_absence() {
    for every in [500, 100, 50, 10] {
        for partition in [false, true] {
            let (given, due) = absences(every, partition);
            assert_eq!(given, due, "one A every {every} ms, partition: {partition}");
        }
    }
}
