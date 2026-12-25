//! A closure that ends the pattern (`A -> all B`), and the time that
//! completes its match.
//!
//! - Under the default selection and under `.stnm()`, the closure skips the
//!   events it does not take: a B its condition refuses, an event of
//!   another type, a new start. Under `.strict()` the first event it
//!   refuses ends it; a trend (`.increasing()`) ends at the first event of
//!   its type that breaks it.
//! - Under `.longest()` and `.subsets()` its match comes out when its
//!   `within` passes; the end of the input completes none.
//! - A closure without an alias gives as many matches under `.each()` as
//!   one with an alias.
//! - An absence after a closure completes it at the deadline, in every mode.

use std::time::Duration;

use chrono::{DateTime, Utc};
use varpulis_core::{Event, Value};
use varpulis_sase::{
    CompareOp, EmissionMode, MatchResult, Predicate, SaseEngine, SasePattern, SelectionStrategy,
};

fn time(secs: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(1_700_000_000 + secs, 0).expect("timestamp")
}

fn ev(event_type: &str, x: i64, secs: i64) -> Event {
    let mut event = Event::new(event_type).with_field("x", Value::Int(x));
    event.timestamp = time(secs);
    event
}

fn step(event_type: &str, alias: Option<&str>, predicate: Option<Predicate>) -> SasePattern {
    SasePattern::Event {
        event_type: event_type.into(),
        predicate,
        alias: alias.map(Into::into),
    }
}

fn positive() -> Predicate {
    Predicate::Compare {
        field: "x".into(),
        op: CompareOp::Gt,
        value: Value::Int(0),
    }
}

/// `A as a -> all B [where x > 0] as b`, within `secs` when given.
fn a_then_all_b(filter: Option<Predicate>, secs: Option<u64>) -> SasePattern {
    let p = SasePattern::Seq(vec![
        step("A", Some("a"), None),
        SasePattern::KleenePlus(Box::new(step("B", Some("b"), filter))),
    ]);
    match secs {
        Some(s) => SasePattern::Within(Box::new(p), Duration::from_secs(s)),
        None => p,
    }
}

/// A match as `a=<x> b=[<x>...]`, the closure's events in order.
fn describe(m: &MatchResult) -> String {
    let a = m.captured.get("a").and_then(|e| e.get("x").cloned());
    let bs: Vec<String> = m
        .stack
        .iter()
        .filter(|s| s.event.event_type.as_ref() == "B")
        .map(|s| format!("{:?}", s.event.get("x").cloned().unwrap_or(Value::Null)))
        .collect();
    format!("a={a:?} b=[{}]", bs.join(","))
}

/// Feed `events`: the matches of each, described.
fn feed(engine: &mut SaseEngine, events: &[Event]) -> Vec<Vec<String>> {
    events
        .iter()
        .map(|e| engine.process(e).iter().map(describe).collect())
        .collect()
}

fn x(v: i64) -> String {
    format!("Some(Int({v}))")
}

/// An event that finds no run, of its key when the pattern has one, is judged
/// by itself: what the condition said of the event before, for a run that its
/// `within` has ended since, is not said of it.
#[test]
fn a_start_is_judged_by_itself_once_no_run_is_left() {
    let steps = SasePattern::Seq(vec![
        SasePattern::KleenePlus(Box::new(step("B", Some("b"), Some(positive())))),
        step("A", Some("a"), None),
    ]);
    let pattern = SasePattern::Within(Box::new(steps), Duration::from_secs(10));
    let events = [("B", 5, 0), ("B", -1, 1), ("B", 7, 20), ("A", 1, 21)]
        .map(|(event_type, x, secs)| ev(event_type, x, secs).with_field("k", Value::Int(1)));
    let whole = SaseEngine::new(pattern.clone());
    for mut e in [
        whole,
        SaseEngine::new(pattern).with_partition_by("k".into()),
    ] {
        let out = feed(&mut e, &events);
        assert_eq!(out[3], [format!("a={} b=[Int(7)]", x(1))], "{out:?}");
    }
}

#[test]
fn the_closure_skips_a_b_its_condition_refuses() {
    let mut e = SaseEngine::new(a_then_all_b(Some(positive()), None));
    let out = feed(
        &mut e,
        &[ev("A", 1, 0), ev("B", 5, 1), ev("B", -1, 2), ev("B", 7, 3)],
    );
    assert_eq!(out[1], [format!("a={} b=[Int(5)]", x(1))]);
    assert!(out[2].is_empty(), "{out:?}");
    assert_eq!(out[3], [format!("a={} b=[Int(5),Int(7)]", x(1))]);
}

#[test]
fn a_new_start_opens_a_run_and_ends_none() {
    for strategy in [
        SelectionStrategy::SkipTillAnyMatch,
        SelectionStrategy::SkipTillNextMatch,
    ] {
        let mut e = SaseEngine::new(a_then_all_b(None, None)).with_strategy(strategy);
        let out = feed(
            &mut e,
            &[ev("A", 1, 0), ev("B", 5, 1), ev("A", 2, 2), ev("B", 7, 3)],
        );
        let mut last = out[3].clone();
        last.sort();
        assert_eq!(
            last,
            [
                format!("a={} b=[Int(5),Int(7)]", x(1)),
                format!("a={} b=[Int(7)]", x(2)),
            ],
            "{strategy:?}: {out:?}"
        );
    }
}

#[test]
fn under_strict_contiguity_the_first_refused_event_ends_the_closure() {
    let mut e = SaseEngine::new(a_then_all_b(Some(positive()), None))
        .with_strategy(SelectionStrategy::StrictContiguous);
    let out = feed(
        &mut e,
        &[ev("A", 1, 0), ev("B", 5, 1), ev("B", -1, 2), ev("B", 7, 3)],
    );
    assert_eq!(out[1], [format!("a={} b=[Int(5)]", x(1))]);
    assert!(out[3].is_empty(), "the run ended at the refused B: {out:?}");

    let mut e = SaseEngine::new(a_then_all_b(Some(positive()), None))
        .with_strategy(SelectionStrategy::StrictContiguous)
        .with_emission_mode(EmissionMode::Longest);
    let out = feed(
        &mut e,
        &[ev("A", 1, 0), ev("B", 5, 1), ev("B", 6, 2), ev("B", -1, 3)],
    );
    assert_eq!(out[3], [format!("a={} b=[Int(5),Int(6)]", x(1))]);
}

#[test]
fn under_longest_the_match_comes_out_when_the_within_passes() {
    let mut e = SaseEngine::new(a_then_all_b(None, Some(10)))
        .with_event_time()
        .with_emission_mode(EmissionMode::Longest);
    let out = feed(
        &mut e,
        &[
            ev("A", 1, 0),
            ev("B", 11, 1),
            ev("B", 12, 2),
            ev("B", 13, 3),
            ev("A", 2, 5),
            // Past the first run's deadline (10 s): the run ends with its
            // three Bs, and the B at 20 s is not in it.
            ev("B", 14, 20),
        ],
    );
    assert!(out[..5].iter().all(Vec::is_empty), "{out:?}");
    assert_eq!(out[5], [format!("a={} b=[Int(11),Int(12),Int(13)]", x(1))]);
    // The other runs took no B before their deadlines: no match.
    assert!(e.advance_watermark(time(60)).is_empty());
}

#[test]
fn the_end_of_the_input_completes_no_closure() {
    let mut e = SaseEngine::new(a_then_all_b(None, Some(10)))
        .with_event_time()
        .with_emission_mode(EmissionMode::Longest);
    let out = feed(&mut e, &[ev("A", 1, 0), ev("B", 11, 1), ev("B", 12, 2)]);
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
    // Nothing but time ends it: a watermark short of the deadline does not.
    assert!(e.advance_watermark(time(10)).is_empty());
    let done: Vec<String> = e.advance_watermark(time(11)).iter().map(describe).collect();
    assert_eq!(done, [format!("a={} b=[Int(11),Int(12)]", x(1))]);
}

#[test]
fn under_subsets_the_deadline_brings_one_match_per_subset() {
    let mut e = SaseEngine::new(a_then_all_b(None, Some(10)))
        .with_event_time()
        .with_emission_mode(EmissionMode::Subsets);
    let out = feed(
        &mut e,
        &[
            ev("A", 1, 0),
            ev("B", 11, 1),
            ev("B", 12, 2),
            ev("B", 13, 3),
        ],
    );
    assert!(out.iter().all(Vec::is_empty), "{out:?}");
    assert_eq!(e.advance_watermark(time(11)).len(), 7);
}

#[test]
fn a_trend_that_its_within_ends_is_a_match() {
    // T as first -> all T where v > rising.v as rising, within 10 s: the
    // closure reads its own alias, so it is a trend, `.longest()` by default.
    let rising = Predicate::CompareRef {
        field: "x".into(),
        op: CompareOp::Gt,
        ref_alias: "rising".into(),
        ref_field: "x".into(),
    };
    let p = SasePattern::Within(
        Box::new(SasePattern::Seq(vec![
            step("T", Some("first"), None),
            SasePattern::KleenePlus(Box::new(step("T", Some("rising"), Some(rising)))),
        ])),
        Duration::from_secs(10),
    );
    let mut e = SaseEngine::new(p).with_event_time();
    let count = |events: &[Event], e: &mut SaseEngine| -> Vec<usize> {
        events
            .iter()
            .flat_map(|ev| e.process(ev))
            .map(|m| m.stack.len())
            .collect()
    };
    // 1, 2, 3, 4 rise; the 0 at 20 s is past the 10 s: the trend is a match
    // of four events (the first and three rising).
    let got = count(
        &[
            ev("T", 1, 0),
            ev("T", 2, 1),
            ev("T", 3, 2),
            ev("T", 4, 3),
            ev("T", 0, 20),
        ],
        &mut e,
    );
    assert_eq!(got, [4]);
    // Within the 10 s, a T that breaks the trend ends it.
    let got = count(&[ev("T", 5, 21), ev("T", 6, 22), ev("T", 1, 23)], &mut e);
    assert_eq!(got, [3], "0 then 5 and 6 rise, 1 breaks the trend");
}

#[test]
fn a_closure_without_an_alias_gives_one_match_per_event() {
    // A as a -> all B -> C as c: under `.each()`, one match per B.
    let p = SasePattern::Seq(vec![
        step("A", Some("a"), None),
        SasePattern::KleenePlus(Box::new(step("B", None, None))),
        step("C", Some("c"), None),
    ]);
    let mut e = SaseEngine::new(p).with_emission_mode(EmissionMode::Each);
    let out = feed(
        &mut e,
        &[
            ev("A", 1, 0),
            ev("B", 11, 1),
            ev("B", 12, 2),
            ev("B", 13, 3),
            ev("C", 21, 4),
        ],
    );
    assert_eq!(out[4].len(), 3, "{out:?}");
}

#[test]
fn under_processing_time_a_partition_completes_its_closure_past_the_within() {
    // Partitioned by `k`, in processing time: the next event of the
    // partition past the run's `within` (1 s) brings the closure's match.
    let start = time(0);
    let at = |ms: i64| {
        varpulis_sase::clock::set_now(Some(start + chrono::TimeDelta::milliseconds(ms)));
    };
    let keyed = |event_type: &str, x: i64| ev(event_type, x, 0).with_field("k", Value::Int(1));
    let mut e = SaseEngine::new(a_then_all_b(None, Some(1)))
        .with_processing_time()
        .with_partition_by("k".into())
        .with_emission_mode(EmissionMode::Longest);
    let mut out = Vec::new();
    for (ms, event) in [
        (0, keyed("A", 1)),
        (100, keyed("B", 11)),
        (200, keyed("B", 12)),
        (5_000, keyed("A", 2)),
    ] {
        at(ms);
        out.push(e.process(&event).iter().map(describe).collect::<Vec<_>>());
    }
    varpulis_sase::clock::set_now(None);
    assert!(out[..3].iter().all(Vec::is_empty), "{out:?}");
    assert_eq!(out[3], [format!("a={} b=[Int(11),Int(12)]", x(1))]);
}

#[test]
fn under_processing_time_an_absence_completes_a_closure_in_every_mode() {
    // A as a -> all B as b -> NOT C, within 1 s of processing time: once the
    // wait is over the run gives what it gives when a step completes it.
    let start = time(0);
    let at = |ms: i64| {
        varpulis_sase::clock::set_now(Some(start + chrono::TimeDelta::milliseconds(ms)));
    };
    for (mode, matches) in [
        (EmissionMode::Each, vec!["[Int(11)]", "[Int(11),Int(12)]"]),
        (EmissionMode::Longest, vec!["[Int(11),Int(12)]"]),
        (
            EmissionMode::Subsets,
            vec!["[Int(11)]", "[Int(12)]", "[Int(11),Int(12)]"],
        ),
    ] {
        let absence = SasePattern::Seq(vec![
            step("A", Some("a"), None),
            SasePattern::KleenePlus(Box::new(step("B", Some("b"), None))),
            SasePattern::Not(Box::new(step("C", None, None))),
        ]);
        at(0);
        let mut e = SaseEngine::new(SasePattern::Within(
            Box::new(absence),
            Duration::from_secs(1),
        ))
        .with_processing_time()
        .with_emission_mode(mode);
        let mut out = Vec::new();
        for (ms, event) in [
            (0, ev("A", 1, 0)),
            (100, ev("B", 11, 0)),
            (200, ev("B", 12, 0)),
            (5_000, ev("A", 2, 0)),
        ] {
            at(ms);
            out.push(e.process(&event).iter().map(describe).collect::<Vec<_>>());
        }
        varpulis_sase::clock::set_now(None);
        assert!(out[..3].iter().all(Vec::is_empty), "{mode:?} {out:?}");
        let mut given = out.remove(3);
        given.sort();
        let mut matches: Vec<String> = matches
            .iter()
            .map(|b| format!("a={} b={b}", x(1)))
            .collect();
        matches.sort();
        assert_eq!(given, matches, "{mode:?}");
    }
}
