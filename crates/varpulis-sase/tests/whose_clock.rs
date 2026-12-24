//! The clock that ends a pattern's runs under event time: its own, the latest
//! time read less its tolerance, or its host's (`follow_host_clock`), which
//! says between two events what time has passed. The matches that one time
//! completes come in time order; those of one deadline by partition key, then
//! in the order the waits started.

use std::time::Duration;

use chrono::{DateTime, Utc};
use varpulis_core::Event;
use varpulis_sase::{
    EmissionMode, EventTimeConfig, MatchResult, SaseEngine, SasePattern, SelectionStrategy,
};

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
fn shown(matches: impl IntoIterator<Item = MatchResult>) -> Vec<String> {
    let matches = matches.into_iter().map(|m| {
        let id = m.captured["a"].get_str("id").unwrap();
        format!("{id}@{}", (m.completed_at.unwrap() - at(0)).num_seconds())
    });
    matches.collect()
}

/// On its own clock, a pattern goes by the latest time read, whatever the
/// type, and its tolerance holds that back.
#[test]
fn on_its_own_clock_a_pattern_goes_by_the_latest_time_read() {
    let mut engine = a_then_no_b();
    assert!(!engine.follows_host_clock());
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 10)).is_empty());
    assert_eq!(shown(engine.process(&ev("A", "a3", 11))), ["a1@10"]);

    let mut engine = a_then_no_b().with_max_out_of_orderness(Duration::from_secs(5));
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 15)).is_empty());
    assert_eq!(shown(engine.process(&ev("A", "a3", 16))), ["a1@10"]);
}

/// On its host's, no event it reads completes anything by its time: the
/// host completes between two what its clock has passed.
#[test]
fn on_its_hosts_clock_a_pattern_completes_what_its_host_says() {
    let mut engine = a_then_no_b();
    engine.follow_host_clock();
    assert!(engine.follows_host_clock());
    assert!(engine.process(&ev("A", "a1", 0)).is_empty());
    assert!(engine.process(&ev("A", "a2", 100)).is_empty());
    // Not past the deadline yet.
    assert!(engine.complete_through(at(10)).is_empty());
    assert!(engine.process(&ev("A", "a3", 101)).is_empty());
    assert_eq!(shown(engine.complete_through(at(11))), ["a1@10"]);
    assert!(engine.process(&ev("A", "a4", 500)).is_empty());
    assert!(engine.process(&ev("B", "b", 501)).is_empty());
    assert_eq!(
        shown(engine.complete_through(at(112))),
        ["a2@110", "a3@111"]
    );
}

/// So do the calls that measure what they do, with an event-time manager,
/// which gives a pattern on its own clock its watermark, and without one.
#[test]
fn a_measured_call_leaves_the_clock_to_the_host() {
    for managed in [true, false] {
        let mut engine = if managed {
            a_then_no_b().with_event_time_config(EventTimeConfig::default())
        } else {
            a_then_no_b()
        };
        engine.follow_host_clock();
        assert!(engine.process_instrumented(&ev("A", "a1", 0)).is_empty());
        assert!(engine.process_instrumented(&ev("A", "a2", 100)).is_empty());
        assert_eq!(
            shown(engine.complete_through(at(50))),
            ["a1@10"],
            "with a manager: {managed}"
        );
    }
}

/// A closure that an absence follows takes its events while the run waits:
/// its type holds the deadline, as the forbidden one does. The first type
/// does not, nor a closure that another step follows.
#[test]
fn the_type_of_a_closure_an_absence_follows_holds_the_deadline() {
    let step = |event_type: &str| SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(event_type.to_lowercase()),
    };
    let all_b = || SasePattern::KleenePlus(Box::new(step("B")));
    let no_c = || SasePattern::Not(Box::new(step("C")));
    let holding = |steps: Vec<SasePattern>| -> Vec<String> {
        let pattern =
            SasePattern::Within(Box::new(SasePattern::Seq(steps)), Duration::from_secs(10));
        let engine = SaseEngine::new(pattern).with_event_time();
        let mut types: Vec<String> = engine
            .holding_types()
            .iter()
            .map(ToString::to_string)
            .collect();
        types.sort();
        types
    };
    assert_eq!(holding(vec![step("A"), all_b(), no_c()]), ["B", "C"]);
    assert_eq!(holding(vec![step("A"), step("B"), no_c()]), ["C"]);
    assert_eq!(holding(vec![step("A"), all_b(), step("D"), no_c()]), ["C"]);
    assert!(holding(vec![step("A"), all_b(), no_c(), step("D")]).is_empty());
}

/// Under strict contiguity a closure that ends the pattern ends at the first
/// event it refuses: every type the pattern reads holds its deadline. Not one
/// that an absence follows, whose match comes at the deadline all the same.
#[test]
fn every_type_read_holds_the_deadline_of_a_last_closure_under_strict() {
    let step = |event_type: &str| SasePattern::Event {
        event_type: event_type.into(),
        predicate: None,
        alias: Some(event_type.to_lowercase()),
    };
    let first = || SasePattern::And(Box::new(step("A")), Box::new(step("D")));
    let all_b = || SasePattern::KleenePlus(Box::new(step("B")));
    let no_c = || SasePattern::Not(Box::new(step("C")));
    let holding = |steps, strategy, mode| {
        let pattern =
            SasePattern::Within(Box::new(SasePattern::Seq(steps)), Duration::from_secs(10));
        let engine = SaseEngine::new(pattern)
            .with_event_time()
            .with_strategy(strategy)
            .with_emission_mode(mode);
        let types = engine.holding_types();
        let mut types: Vec<String> = types.iter().map(ToString::to_string).collect();
        types.sort();
        types
    };
    let (strict, any) = (
        SelectionStrategy::StrictContiguous,
        SelectionStrategy::SkipTillAnyMatch,
    );
    let last = || vec![first(), no_c(), all_b()];
    for mode in [EmissionMode::Longest, EmissionMode::Subsets] {
        assert_eq!(holding(last(), strict, mode), ["A", "B", "C", "D"]);
        assert_eq!(holding(last(), any, mode), ["B"]);
    }
    assert!(holding(last(), strict, EmissionMode::Each).is_empty());
    let absence = vec![first(), all_b(), no_c()];
    assert_eq!(holding(absence, strict, EmissionMode::Longest), ["B", "C"]);
}

/// The wait of a late event, whose deadline its host's clock has passed
/// already, completes the next time the host says it, at the same time.
#[test]
fn a_wait_behind_its_hosts_clock_completes_when_it_is_said_again() {
    let mut engine = a_then_no_b();
    engine.follow_host_clock();
    assert!(engine.complete_through(at(112)).is_empty());
    assert!(engine.process(&ev("A", "a1", 90)).is_empty());
    assert_eq!(shown(engine.complete_through(at(112))), ["a1@100"]);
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
            given.extend(shown(engine.complete_through(at(*step))));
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
        shown(engine.complete_through(at(30))),
        ["b1@10", "c1@20", "b2@20", "a1@20", "b3@20", "a2@21"]
    );
}
