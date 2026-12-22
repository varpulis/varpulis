//! The clock that ends a pattern's runs under event time: its own, the latest
//! time read less its tolerance, or its host's (`follow_host_clock`), which
//! says with an event, or between two, what time has passed. The matches that
//! one time completes come in time order; those of one deadline by partition
//! key, then in the order the waits started.

use std::time::Duration;

use chrono::{DateTime, Utc};
use varpulis_core::Event;
use varpulis_sase::{MatchResult, SaseEngine, SasePattern};

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap()
}

fn ev(event_type: &str, id: &str, secs: i64) -> Event {
    let mut event = Event::new(event_type)
        .with_field("id", id)
        .with_field("k", &id[..1]);
    event.timestamp = at(secs);
    event
}

/// `A as a -> NOT B`, within ten seconds.
fn a_then_no_b() -> SaseEngine {
    let a = SasePattern::Event {
        event_type: "A".into(),
        predicate: None,
        alias: Some("a".into()),
    };
    let no_b = SasePattern::Not(Box::new(SasePattern::Event {
        event_type: "B".into(),
        predicate: None,
        alias: None,
    }));
    SaseEngine::new(SasePattern::Within(
        Box::new(SasePattern::Seq(vec![a, no_b])),
        Duration::from_secs(10),
    ))
    .with_event_time()
}

/// Each match: the `A` it holds, and the seconds of its deadline.
fn shown(matches: &[MatchResult]) -> Vec<String> {
    matches
        .iter()
        .map(|m| {
            let id = m.captured["a"].get_str("id").unwrap();
            format!("{id}@{}", (m.completed_at.unwrap() - at(0)).num_seconds())
        })
        .collect()
}

/// On its own clock, a pattern goes by the latest time read, whatever the
/// type, and its tolerance holds that back.
#[test]
fn on_its_own_clock_a_pattern_goes_by_the_latest_time_read() {
    let mut engine = a_then_no_b();
    assert!(!engine.follows_host_clock());
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 10)).is_empty());
    assert_eq!(shown(&engine.process(&ev("A", "a3", 11))), ["a1@10"]);

    let mut engine = a_then_no_b().with_max_out_of_orderness(Duration::from_secs(5));
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 15)).is_empty());
    assert_eq!(shown(&engine.process(&ev("A", "a3", 16))), ["a1@10"]);
}

/// On its host's, no event it reads completes anything by itself: it
/// completes what the time told with an event has passed, before it takes
/// that event, and what the host completes between two.
#[test]
fn on_its_hosts_clock_a_pattern_completes_what_it_is_told() {
    let mut engine = a_then_no_b();
    engine.follow_host_clock();
    assert!(engine.follows_host_clock());
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 100)).is_empty());
    // Not past the deadline yet.
    engine.tell(Some(at(10)));
    assert!(engine.process(&ev("A", "a3", 101)).is_empty());
    engine.tell(Some(at(11)));
    assert_eq!(shown(&engine.process(&ev("A", "a4", 102))), ["a1@10"]);
    // A time told goes with one event, and none says nothing.
    engine.tell(None);
    assert!(engine.process(&ev("A", "a5", 500)).is_empty());
    assert!(engine.process(&ev("B", "b", 501)).is_empty());
    assert_eq!(
        shown(&engine.complete_through(at(112))),
        ["a2@110", "a3@111"]
    );
}

/// The wait of a late event, whose deadline its host's clock has passed
/// already, completes with the host's next word, at the same time.
#[test]
fn a_wait_behind_its_hosts_clock_completes_with_the_next_word() {
    let mut engine = a_then_no_b();
    engine.follow_host_clock();
    assert!(engine.complete_through(at(112)).is_empty());
    assert!(engine.process(&ev("A", "a1", 90)).is_empty());
    assert_eq!(shown(&engine.complete_through(at(112))), ["a1@100"]);
}

/// A pattern whose every match comes with an event keeps its own clock,
/// which only drops its runs, whatever its host says.
#[test]
fn a_pattern_that_time_does_not_complete_keeps_its_own_clock() {
    let step = |event_type: &str, alias: &str| SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(alias.into()),
    };
    let pattern = SasePattern::Seq(vec![step("A", "a"), step("B", "b")]);
    let mut engine = SaseEngine::new(SasePattern::Within(
        Box::new(pattern),
        Duration::from_secs(10),
    ))
    .with_event_time();
    engine.follow_host_clock();
    engine.tell(Some(at(5)));
    assert!(!engine.follows_host_clock());
    let _ = engine.process(&ev("A", "a1", 0));
    let _ = engine.process(&ev("A", "a2", 11));
    assert_eq!(engine.stats().active_runs, 1);
}

/// `a` and `b` wait since the same second, `b` since ten seconds before as
/// well: whatever steps the clock takes, the waits of one deadline complete
/// by key, and those of one key in the order they started.
#[test]
fn the_matches_of_one_deadline_come_by_key_then_as_the_waits_started() {
    let reads = [
        ev("A", "b1", 0),
        ev("A", "c1", 10),
        ev("A", "b2", 10),
        ev("A", "a1", 10),
        ev("A", "b3", 10),
        ev("A", "a2", 11),
    ];
    let wanted = ["b1@10", "a1@20", "b2@20", "b3@20", "c1@20", "a2@21"];
    for steps in [&[30][..], &[11, 30], &[20, 21, 22]] {
        let mut engine = a_then_no_b().with_partition_by("k".to_string());
        engine.follow_host_clock();
        for event in &reads {
            assert!(engine.process(event).is_empty());
        }
        let mut given = Vec::new();
        for step in steps {
            given.extend(shown(&engine.complete_through(at(*step))));
        }
        assert_eq!(given, wanted, "by steps {steps:?}");
    }
    // With no key, all in the order the waits started.
    let mut engine = a_then_no_b();
    engine.follow_host_clock();
    for event in &reads {
        assert!(engine.process(event).is_empty());
    }
    assert_eq!(
        shown(&engine.complete_through(at(30))),
        ["b1@10", "c1@20", "b2@20", "a1@20", "b3@20", "a2@21"]
    );
}
