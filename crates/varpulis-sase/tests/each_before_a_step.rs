//! `each` before a step ([`SasePattern::Each`], `A -> each B`): a copy of the run takes
//! each event that the step takes, and the run stays where it was, for the next.
//!
//! The rule, from the guide: every B that follows continues the match, by itself. The rest
//! is as for any run: the copy waits for the steps after, the `within` is counted from
//! the start, an absence that the run watches ends the run and not the copies that went on,
//! and the matches of one event come in the order of the runs, those of the first B first.
//!
//! Each case here runs with the index of the open runs always on, never on and in its
//! default, partitioned by a field and not: the matches are the same, in the same order.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use varpulis_core::{Event, Value};
use varpulis_sase::{
    BackpressureStrategy, CompareOp, EmissionMode, HeldAhead, MatchResult, PatternBuilder as P,
    Predicate, SaseEngine, SasePattern, SelectionStrategy, StepClocks,
};

/// The events of `text`, a second apart from 1 s on: `B2:3@5` is of type `B` and called
/// `b2`, has 3 as its `k` (0 where none is written) and is stamped at 5 s.
fn events(text: &str) -> Vec<Event> {
    let one = |(at, word): (usize, &str)| {
        let (word, at) = match word.split_once('@') {
            Some((word, at)) => (word, at.parse().expect("a second")),
            None => (word, at as i64 + 1),
        };
        let (name, k) = word.split_once(':').unwrap_or((word, "0"));
        let time = DateTime::from_timestamp(at, 0).expect("a time");
        Event::new(&name[..1])
            .with_timestamp(time)
            .with_field("name", Value::str(name.to_lowercase()))
            .with_field("k", Value::Int(k.parse().expect("a number")))
            .with_field("p", Value::Int(0))
    };
    text.split_whitespace().enumerate().map(one).collect()
}

/// The step that takes events of type `ty`, under the alias `ty` in lower case.
fn on(ty: &str) -> SasePattern {
    P::event_as(ty, &ty.to_lowercase())
}

/// [`on`], for those whose `k` is that of `alias`.
fn of(ty: &str, alias: &str) -> SasePattern {
    compared(ty, &ty.to_lowercase(), CompareOp::Eq, alias)
}

/// The step `ty as own`, whose `k` compares by `op` with that of `alias`.
fn compared(ty: &str, own: &str, op: CompareOp, alias: &str) -> SasePattern {
    SasePattern::Event {
        event_type: ty.into(),
        predicate: Some(Predicate::CompareRef {
            field: "k".into(),
            op,
            ref_alias: alias.into(),
            ref_field: "k".into(),
        }),
        alias: Some(own.into()),
    }
}

fn each(step: SasePattern) -> SasePattern {
    P::each(step)
}

fn name(event: &Event) -> &str {
    event.get("name").and_then(Value::as_str).unwrap_or("?")
}

/// A match as the names of the events that its aliases read, in the aliases' order.
fn shown(found: &MatchResult) -> String {
    let mut read: Vec<_> = found.captured.iter().collect();
    read.sort_by_key(|(alias, _)| *alias);
    read.iter().map(|(_, event)| name(event)).collect()
}

/// What `engine` gives for each event of `text` that completes something: `c1: a1b1c1 a1b2c1`.
fn given(engine: &mut SaseEngine, text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for event in events(text) {
        let found = engine.process_shared(Arc::new(event.clone()));
        if !found.is_empty() {
            let found: Vec<String> = found.iter().map(shown).collect();
            lines.push(format!("{}: {}", name(&event), found.join(" ")));
        }
    }
    lines
}

/// The engines that `pattern` runs on: its index always on, never on, in its default, each
/// without a key and with one that all events share.
fn engines(pattern: &SasePattern) -> Vec<(String, SaseEngine)> {
    let mut engines = Vec::new();
    for index in [Some(true), Some(false), None] {
        for key in [None, Some("p")] {
            let mut engine = SaseEngine::new(pattern.clone()).with_event_time();
            if let Some(index) = index {
                engine = engine.with_predicate_index(index);
            }
            if let Some(key) = key {
                engine = engine.with_partition_by(key.to_string());
            }
            engines.push((format!("index {index:?}, by {key:?}"), engine));
        }
    }
    engines
}

/// `pattern`, set up by `set`, gives `expected` for `text` on each of [`engines`].
fn check(
    pattern: SasePattern,
    set: impl Fn(SaseEngine) -> SaseEngine,
    text: &str,
    expected: &[&str],
) {
    for (which, engine) in engines(&pattern) {
        let mut engine = set(engine);
        assert_eq!(
            given(&mut engine, text),
            expected,
            "{which}\n{pattern:?}\n{text}"
        );
    }
}

fn gives(steps: Vec<SasePattern>, text: &str, expected: &[&str]) {
    check(P::seq(steps), |engine| engine, text, expected);
}

/// The step is the last: a match for each, and none holds a list.
#[test]
fn on_the_last_step_each_event_gives_one_match() {
    let pattern = || vec![on("A"), each(on("B"))];
    gives(
        pattern(),
        "A1 B1 B2 C1 B3",
        &["b1: a1b1", "b2: a1b2", "b3: a1b3"],
    );
    // Of each run that is open, in the order they began.
    gives(
        pattern(),
        "A1 A2 B1 A3 B2",
        &["b1: a1b1 a2b1", "b2: a1b2 a2b2 a3b2"],
    );
    gives(
        vec![on("A"), each(of("B", "a"))],
        "A1:1 A2:2 B1:1 B2:2 B3:3 B4:1",
        &["b1: a1b1", "b2: a2b2", "b4: a1b4"],
    );
    let mut engine = SaseEngine::new(P::seq(pattern())).with_event_time();
    for event in events("A1 B1 B2") {
        for found in engine.process(&event) {
            assert_eq!(found.stack.len(), 2, "{found:?}");
            assert_eq!((found.kleene_truncated, found.unlisted), (0, 0));
        }
    }
    let stats = engine.extended_stats();
    assert_eq!((stats.active_runs, stats.total_runs_created), (1, 1));
}

/// What follows the step completes the copies of all the events before it, in their order.
#[test]
fn each_event_continues_the_match() {
    let pattern = || vec![on("A"), each(on("B")), on("C")];
    gives(pattern(), "A1 B1 B2 C1 C2", &["c1: a1b1c1 a1b2c1"]);
    gives(pattern(), "A1 B1 C1 B2 C2", &["c1: a1b1c1", "c2: a1b2c2"]);
    gives(
        pattern(),
        "A1 A2 B1 B2 C1",
        &["c1: a1b1c1 a2b1c1 a1b2c1 a2b2c1"],
    );
    // Each pair.
    gives(
        vec![on("A"), each(on("B")), each(on("C"))],
        "A1 B1 C1 B2 C2",
        &["c1: a1b1c1", "c2: a1b1c2 a1b2c2"],
    );
    // Each C after the first B.
    gives(
        vec![on("A"), on("B"), each(on("C"))],
        "A1 B1 B2 C1 C2",
        &["c1: a1b1c1", "c2: a1b1c2"],
    );
    // A condition on an earlier step, that of the copy too.
    gives(
        vec![on("A"), each(on("B")), of("C", "b")],
        "A1 B1:1 B2:2 B3:1 C1:2 C2:1 C3:1",
        &["c1: a1b2c1", "c2: a1b1c2 a1b3c2"],
    );
    // The event after the one that the step took, of one type.
    gives(
        vec![on("A"), each(on("B")), P::event_as("B", "c")],
        "A1 B1 B2 B3",
        &["b2: a1b1b2", "b3: a1b2b3"],
    );
    gives(
        vec![on("A"), each(P::event_as("A", "b"))],
        "A1 A2 A3",
        &["a2: a1a2", "a3: a1a3 a2a3"],
    );
}

/// The `within` is counted from the start, for the run that stays and for each copy.
#[test]
fn the_within_is_counted_from_the_start() {
    let pattern = |steps| P::within(P::seq(steps), Duration::from_secs(5));
    for (text, expected) in [
        ("A1@1 B1@2 B2@6 C1@6", &["c1: a1b1c1 a1b2c1"][..]),
        ("A1@1 B1@2 B2@7 C1@7", &[]),
        ("A1@1 B1@2 A2@4 B2@5 C1@7 C2@9", &["c1: a2b2c1"]),
    ] {
        let steps = vec![on("A"), each(on("B")), on("C")];
        check(pattern(steps), |engine| engine, text, expected);
    }
    check(
        pattern(vec![on("A"), each(on("B"))]),
        |engine| engine,
        "A1@1 B1@5 B2@6 B3@7",
        &["b1: a1b1", "b2: a1b2"],
    );
    // Nothing is left of them once the clock has passed it.
    for (which, mut engine) in engines(&pattern(vec![on("A"), each(on("B")), of("C", "b")])) {
        given(&mut engine, "A1@1 B1@2 B2@3 A2@4");
        assert_eq!(engine.stats().active_runs, 4, "{which}");
        given(&mut engine, "D1@7");
        assert_eq!(engine.stats().active_runs, 1, "{which}");
        given(&mut engine, "D1@20");
        assert_eq!(engine.stats().active_runs, 0, "{which}");
    }
}

/// An absence before the step is watched by the run that stays: the event that it forbids
/// ends that run, and not the copies that went on.
#[test]
fn an_absence_ends_the_run_that_stays_and_no_copy() {
    let pattern = || vec![on("A"), P::not(on("X")), each(on("B")), on("C")];
    gives(pattern(), "A1 B1 B2 X1 B3 C1", &["c1: a1b1c1 a1b2c1"]);
    gives(pattern(), "A1 X1 B1 C1", &[]);
    gives(pattern(), "A1 B1 X1 A2 B2 X2 C1", &["c1: a1b1c1 a2b2c1"]);
    // On the last step.
    gives(
        vec![on("A"), P::not(on("X")), each(on("B"))],
        "A1 B1 B2 X1 B3",
        &["b1: a1b1", "b2: a1b2"],
    );
    // After the step, by the copies alone.
    gives(
        vec![on("A"), each(on("B")), P::not(on("X")), on("C")],
        "A1 B1 X1 B2 C1",
        &["c1: a1b2c1"],
    );
    // An event that the absence forbids and that the step takes closes the gap of the
    // copy, and is in that of the run that stays.
    gives(
        vec![on("A"), P::not(P::event("B")), each(on("B")), on("C")],
        "A1 B1 B2 C1",
        &["c1: a1b1c1"],
    );
    // One that ends the pattern is of each copy, and comes with its deadline.
    let steps = vec![on("A"), each(on("B")), P::not(on("X"))];
    let ends = P::within(P::seq(steps), Duration::from_secs(5));
    let any = |engine| engine;
    check(ends.clone(), any, "A1@1 B1@2 B2@3 D1@7", &["d1: a1b1 a1b2"]);
    check(ends, any, "A1@1 B1@2 X1@3 B2@4 D1@7", &["d1: a1b2"]);
}

/// Past the first step of an alternative of an `or`: the first alternative that is complete
/// ends the others, and goes on for each event of its step.
#[test]
fn an_alternative_goes_on_for_each() {
    let first = || P::seq(vec![on("B"), each(on("C"))]);
    let pattern = || vec![on("A"), P::or(first(), on("D")), on("E")];
    gives(pattern(), "A1 B1 C1 C2 E1", &["e1: a1b1c1e1 a1b1c2e1"]);
    gives(pattern(), "A1 B1 C1 D1 C2 E1", &["e1: a1b1c1e1 a1b1c2e1"]);
    gives(pattern(), "A1 B1 D1 C1 E1", &["e1: a1d1e1"]);
    // Two that one event completes: the leftmost, and it goes on.
    let other = || P::seq(vec![on("D"), P::event_as("C", "x")]);
    let ties = "A1 B1 D1 C1 C2";
    gives(
        vec![on("A"), P::or(first(), other())],
        ties,
        &["c1: a1b1c1", "c2: a1b1c2"],
    );
    gives(
        vec![on("A"), P::or(other(), first())],
        ties,
        &["c1: a1d1c1"],
    );
    // In the middle of an alternative, its copies are of one alternative.
    let middle = P::seq(vec![on("B"), each(on("C")), on("F")]);
    let pattern = vec![on("A"), P::or(middle, on("D"))];
    gives(
        pattern.clone(),
        "A1 B1 C1 C2 F1 D1 C3 F2",
        &["f1: a1b1c1f1 a1b1c2f1", "f2: a1b1c3f2"],
    );
    gives(pattern, "A1 B1 C1 C2 D1 F1", &["d1: a1d1"]);
    // At the start, and before and after an `or`.
    gives(
        vec![P::or(first(), on("D"))],
        "B1 C1 D1 C2",
        &["c1: b1c1", "d1: d1", "c2: b1c2"],
    );
    gives(
        vec![
            on("A"),
            each(on("B")),
            P::or(on("C"), on("D")),
            each(on("E")),
        ],
        "A1 B1 D1 B2 E1 C1 E2",
        &["e1: a1b1d1e1", "e2: a1b1d1e2 a1b2c1e2"],
    );
}

/// A copy goes its own way through the alternative. One that is out of it ends neither the
/// others that the step made nor the run that stays.
#[test]
fn a_copy_ends_no_other_way_through_its_alternative() {
    let to_the_c = || P::seq(vec![on("B"), each(on("C")), of("F", "c")]);
    let pattern = |first: SasePattern| vec![on("A"), P::or(first, on("D"))];
    gives(
        pattern(to_the_c()),
        "A1 B1 C1:1 C2:2 F1:2 D1 F2:1 C3:3 F3:3",
        &["f1: a1b1c2f1", "f2: a1b1c1f2", "f3: a1b1c3f3"],
    );
    let then = |steps: Vec<SasePattern>| P::seq([steps, vec![on("E")]].concat());
    check(
        then(pattern(to_the_c())),
        |engine| engine,
        "A1 B1 C1:1 C2:2 F1:2 F2:1 E1",
        &["e1: a1b1c1e1f2 a1b1c2e1f1"],
    );
    // A closure in the alternative: each copy takes its own events, and all give at once.
    let closure = |step: SasePattern| P::seq(vec![step, P::one_or_more(on("C")), of("F", "c")]);
    let after_g = |word: fn(SasePattern) -> SasePattern| {
        pattern(P::seq(vec![on("G"), closure(word(on("B")))]))
    };
    let one = &["f2: a1b1c1f2g1 a1b1c2f2g1"];
    gives(after_g(|step| step), "A1 G1 B1 C1:1 C2:2 F1:1 F2:2", one);
    gives(after_g(each), "A1 G1 B1 C1:1 C2:2 F1:1 F2:2", one);
    gives(
        after_g(each),
        "A1 G1 B1 B2 C1:1 C2:2 F1:1 F2:2",
        &["f2: a1b1c1f2g1 a1b1c2f2g1 a1b2c1f2g1 a1b2c2f2g1"],
    );
}

/// One event that members of several families leave their `or` on settles each family by its
/// own members: every way through the alternative goes on, and a family that another
/// alternative holds goes on too.
#[test]
fn one_event_settles_each_family_apart() {
    let first = P::seq(vec![on("B"), each(on("C")), of("D", "a")]);
    let second = P::seq(vec![on("X"), of("D", "a")]);
    gives(
        vec![on("A"), P::or(first, second), of("E", "a")],
        "A1:1 A2:2 B1 C1 C2 D1:1 X1 E1:1 E2:2 D2:2 E3:2",
        &["e1: a1b1c1d1e1 a1b1c2d1e1", "e3: a2b1c1d2e3 a2b1c2d2e3"],
    );
    // Both leave on one event, by the same alternative and by another.
    let first = P::seq(vec![on("B"), each(on("C")), on("D")]);
    gives(
        vec![
            on("A"),
            P::or(first, P::seq(vec![on("X"), on("D")])),
            on("E"),
        ],
        "A1 B1 C1 C2 X1 A2 X2 D1 E1",
        &["e1: a1b1c1d1e1 a1b1c2d1e1 a2d1e1x2"],
    );
}

/// An alternative whose run an absence ended is open again to the run before the `or`, but
/// not while a copy that the step made goes through it.
#[test]
fn an_alternative_starts_again_once_no_copy_follows_it() {
    let first = || {
        let steps = vec![on("B"), P::not(on("X")), each(on("C")), P::not(on("Y"))];
        P::seq([steps, vec![on("F")]].concat())
    };
    let pattern = || vec![on("A"), P::or(first(), on("D"))];
    for (text, expected) in [
        ("A1 B1 X1 B2 C1 F1", &["f1: a1b2c1f1"][..]),
        ("A1 B1 C1 X1 B2 C2 F1", &["f1: a1b1c1f1"]),
        // Neither of the two is left.
        ("A1 B1 C1 X1 Y1 B2 C2 F1", &["f1: a1b2c2f1"]),
        ("A1 B1 C1 Y1 B2 C2 F1", &["f1: a1b1c2f1"]),
    ] {
        gives(pattern(), text, expected);
    }
    // The event that the step takes and that the absence forbids.
    let own = P::seq(vec![on("B"), P::not(P::event("C")), each(on("C")), on("F")]);
    let pattern = vec![on("A"), P::or(own, on("D"))];
    gives(pattern, "A1 B1 C1 B2 C2 F1", &["f1: a1b1c1f1"]);
}

/// After a closure, each event of the step reads what the closure had taken by then.
#[test]
fn a_closure_goes_on_past_each_event_of_the_step() {
    let pattern = || vec![on("A"), P::one_or_more(on("B")), each(on("C"))];
    let text = "A1 B1 B2 C1 B3 C2";
    gives(
        pattern(),
        text,
        &["c1: a1b1c1 a1b2c1", "c2: a1b1c2 a1b2c2 a1b3c2"],
    );
    let longest = |engine: SaseEngine| engine.with_emission_mode(EmissionMode::Longest);
    check(
        P::seq(pattern()),
        longest,
        text,
        &["c1: a1b2c1", "c2: a1b3c2"],
    );
    // Asked of each event of the closure: each waits for every C of its own.
    gives(
        vec![on("A"), P::one_or_more(on("B")), each(of("C", "b"))],
        "A1 B1:1 B2:2 C1:1 C2:2 C3:1 B3:1 C4:1",
        &[
            "c1: a1b1c1",
            "c2: a1b2c2",
            "c3: a1b1c3",
            "c4: a1b1c4 a1b3c4",
        ],
    );
    // With an absence asked of each, and one that the step's own events are.
    gives(
        vec![
            on("A"),
            P::one_or_more(on("B")),
            P::not(of("X", "b")),
            each(on("C")),
        ],
        "A1 B1:1 B2:2 C1 X1:1 C2",
        &["c1: a1b1c1 a1b2c1", "c2: a1b2c2"],
    );
    gives(
        vec![
            on("A"),
            P::one_or_more(on("B")),
            P::not(of("C", "b")),
            each(on("C")),
        ],
        "A1 B1:1 B2:2 C1:1 C2:2 C3:3",
        &["c1: a1b1c1 a1b2c1", "c2: a1b2c2"],
    );
    // One event is forbidden to the first and taken by the step for both: once.
    let own = |ty: &str| each(P::event_as(ty, "own"));
    gives(
        vec![
            on("A"),
            P::one_or_more(on("B")),
            P::not(of("B", "b")),
            own("B"),
        ],
        "A1 B1:1 B2:2 B3:1 B4:3",
        &["b2: a1b1b2", "b3: a1b1b3 a1b2b3", "b4: a1b2b4 a1b3b4"],
    );
    gives(
        vec![
            on("A"),
            P::one_or_more(on("B")),
            on("C"),
            P::not(of("D", "b")),
            own("D"),
        ],
        "A1 B1:1 B2:2 C1 D1:1 D2:3",
        &["d1: a1b1c1d1 a1b2c1d1", "d2: a1b2c1d2"],
    );
    // A trend.
    gives(
        vec![
            on("A"),
            P::one_or_more(compared("B", "b", CompareOp::Gt, "b")),
            each(on("C")),
        ],
        "A1:0 B1:1 B2:2 C1 B3:3 C2",
        &["c1: a1b2c1", "c2: a1b3c2"],
    );
    // A trend that starts the pattern lasts past an event that the step takes, and that
    // event starts no other.
    gives(
        vec![
            P::one_or_more(compared("A", "a", CompareOp::Gt, "a")),
            own("A"),
        ],
        "A1:5 A2:6 A3:2 A4:7 A5:1",
        &["a3: a2a3", "a5: a4a5"],
    );
}

/// Where the base of a trend is after `each`, every event is the base of a trend of its own.
#[test]
fn a_trend_starts_from_each_base() {
    let trend = P::one_or_more(compared("B", "c", CompareOp::Gt, "c"));
    gives(
        vec![on("A"), each(on("B")), trend, on("D")],
        "A1 B1:3 B2:1 B3:4 D1",
        &["d1: a1b1b3d1 a1b2b3d1"],
    );
}

/// A copy is filed in the index as any run that waits for its step, and the run that stays
/// is there still.
#[test]
fn the_index_holds_the_copies_and_the_run_that_stays() {
    for key in [None, Some("p")] {
        let steps = vec![on("A"), each(of("B", "a")), of("C", "b")];
        let pattern = P::within(P::seq(steps), Duration::from_mins(1));
        let mut engine = SaseEngine::new(pattern)
            .with_event_time()
            .with_predicate_index(true);
        if let Some(key) = key {
            engine = engine.with_partition_by(key.to_string());
        }
        for (event, open) in [
            // The index starts with the first event that finds an open run.
            ("A1:1@1 A2:2@2", 2),
            ("B1:1@3", 3),
            ("B2:1@4", 4),
            ("B3:2@5", 5),
            ("B4:3@6", 5),
        ] {
            assert_eq!(given(&mut engine, event), [""; 0]);
            let held = (engine.parked_run_count(), engine.stats().active_runs);
            assert_eq!(held, (open, open), "{event}, by {key:?}");
        }
        assert_eq!(given(&mut engine, "C1:1@7"), ["c1: a1b1c1 a1b2c1"]);
        assert_eq!(engine.parked_run_count(), 3);
        // Their deadlines too.
        given(&mut engine, "D1@100");
        let held = (engine.parked_run_count(), engine.stats().active_runs);
        assert_eq!(held, (0, 0), "by {key:?}");
    }
}

/// At the bound of open runs, the run goes on with the event itself, as without `each`, and
/// says that it did. A strategy that makes room by ending the oldest ends another run.
#[test]
fn at_the_bound_a_run_takes_the_event_itself() {
    let steps = || P::seq(vec![on("A"), each(of("B", "a")), on("C")]);
    let text = "A1 B1 B2 B3 B4 C1";
    let bound = |engine: SaseEngine| engine.with_max_runs(3);
    check(steps(), bound, text, &["c1: a1b1c1 a1b2c1 a1b3c1"]);
    let oldest = |engine: SaseEngine| {
        engine
            .with_max_runs(3)
            .with_backpressure(BackpressureStrategy::EvictOldest)
    };
    check(steps(), oldest, text, &["c1: a1b3c1 a1b4c1"]);
    for (which, engine) in engines(&steps()) {
        let mut engine = bound(engine);
        for (event, open, dropped) in [
            ("A1 B1 B2", 3, 0),
            ("B3@4", 3, 1),
            // No run waits for it.
            ("B4@5", 3, 1),
        ] {
            given(&mut engine, event);
            let stats = engine.extended_stats();
            let held = (stats.active_runs, stats.total_runs_dropped);
            assert_eq!(held, (open, dropped), "{event}, {which}");
        }
    }
    // The last step makes no copy that stays.
    check(
        P::seq(vec![on("A"), each(on("B"))]),
        |engine| engine.with_max_runs(1),
        "A1 A2 B1 B2",
        &["b1: a1b1", "b2: a1b2"],
    );
}

/// An engine that knows the clock of each type, the latest time read of it: a run past its
/// end waits on for the types that it needs, where they lag, and one that waits for time does
/// so as much longer as its events came late.
struct Lagging {
    engine: SaseEngine,
    clocks: HashMap<String, DateTime<Utc>>,
}

impl Lagging {
    fn new(mut engine: SaseEngine) -> Self {
        engine.follow_host_clock();
        engine.follow_step_clocks(&HeldAhead::default());
        Self {
            engine,
            clocks: HashMap::new(),
        }
    }

    /// What the engine gives for `event`, after what the slowest clock of the types that
    /// hold its waits completes.
    fn give(&mut self, event: Event) -> Vec<String> {
        let clock = self.clocks.entry(event.event_type.to_string());
        let clock = clock.or_insert(event.timestamp);
        let late = (*clock - event.timestamp).to_std().unwrap_or_default();
        *clock = event.timestamp.max(*clock);
        let mut given = Vec::new();
        let holding = self.engine.holding_types();
        let clocks = holding.iter().map(|ty| self.clocks.get(&**ty).copied());
        if let Some(slowest) = clocks.min().flatten() {
            self.engine.end_lateness(slowest);
            given.extend(self.engine.complete_through(slowest).map(|m| shown(&m)));
        }
        let steps = self.engine.asked_types().to_vec();
        let of = |step: usize| self.clocks.get(&*steps[step]).copied();
        let clocks = StepClocks::new(&of).late_by(late);
        let found = self.engine.process_shared_by(Arc::new(event), &clocks);
        given.extend(found.map(|found| shown(&found)));
        given
    }
}

/// At each bound of 2 to 40 runs, `A -> each B -> C` within ten seconds gives for `text` each
/// match that it gives without the word, on the engines that `set` makes of [`engines`].
fn none_is_missing_at_the_bound(text: &str, set: impl Fn(SaseEngine) -> SaseEngine) {
    let pattern = |step| {
        P::within(
            P::seq(vec![on("A"), step, on("C")]),
            Duration::from_secs(10),
        )
    };
    for max in 2..=40 {
        let all = |step: SasePattern| -> Vec<(String, Vec<String>)> {
            let engines = engines(&pattern(step)).into_iter();
            let play = |(which, engine): (String, SaseEngine)| {
                let mut engine = Lagging::new(set(engine.with_max_runs(max)));
                let found = events(text)
                    .into_iter()
                    .flat_map(|event| engine.give(event));
                (which, found.collect())
            };
            engines.map(play).collect()
        };
        for ((which, with), (_, without)) in all(each(on("B"))).into_iter().zip(all(on("B"))) {
            let missing: Vec<_> = without.iter().filter(|m| !with.contains(m)).collect();
            assert!(
                missing.is_empty() && !(max > 8 && without.is_empty()),
                "{which}, {max} runs: {missing:?} missing of {without:?} in {with:?}"
            );
        }
    }
}

/// At the bound, a run that waits past its end for a type that lags goes on with the event
/// itself too.
#[test]
fn at_the_bound_a_run_past_its_end_takes_the_event_itself() {
    let logons = "A1@10 A2@11 A3@12 A4@13 A5@14 A6@15 A7@16 A8@100 A9@101";
    // The sources of B and C are read ninety seconds behind that of A.
    let behind = "B1@7 C1@7 B2@8 C2@8 B3@17 C3@18 B4@19 C4@20";
    none_is_missing_at_the_bound(&format!("{logons} {behind}"), |engine| engine);
}

/// So does one that is alone under its key: the bound counts the runs past their end of all
/// the keys, and the copy of one user's run costs no other its match.
#[test]
fn at_the_bound_a_copy_costs_no_other_key_its_match() {
    let one = |ty: &str, user: i64, after: i64| format!("{ty}{user}:{user}@{}", 9 + user + after);
    let all = |ty: &str, after: i64| (1..=12).map(|user| one(ty, user, after)).collect();
    let (logons, bs, cs): (Vec<_>, Vec<_>, Vec<_>) = (all("A", 0), all("B", 1), all("C", 2));
    let user_by_user = bs.iter().zip(&cs).flat_map(|(b, c)| [b.clone(), c.clone()]);
    let user_by_user: Vec<String> = user_by_user.collect();
    // The sources of B and C are read ninety seconds behind that of A.
    let far = "A13:13@100 A14:14@101 B90:90@7 C90:90@7 B91:91@8 C91:91@8";
    for late in [[bs, cs].concat(), user_by_user] {
        let text = format!("{} {far} {}", logons.join(" "), late.join(" "));
        none_is_missing_at_the_bound(&text, |engine| engine.with_partition_by("k".to_string()));
    }
}

/// At the bound, no wait for time ends for a copy, whichever event opened it: one read late
/// can still forbid its match.
#[test]
fn at_the_bound_a_copy_ends_no_wait() {
    let steps = vec![on("A"), each(on("B")), P::not(on("C"))];
    let pattern = P::within(P::seq(steps), Duration::from_secs(10));
    // The source of the others is read ninety seconds behind that of the first three.
    let copies = "C9@100 B9@100 A9@100 A1@1 A2@2 A3@3 B1@4 B2@5";
    for max in 2..=12 {
        for (which, engine) in engines(&pattern) {
            let mut engine = Lagging::new(engine.with_max_runs(max));
            for event in events(copies) {
                let given = engine.give(event);
                assert!(given.is_empty(), "{which}, {max} runs: {given:?}");
            }
            // By key, the late waits of all the keys are no more than one bound: before this
            // event is read, those beyond it end.
            let given = engine.give(events("C1@6").remove(0));
            assert!(given.is_empty() || which.ends_with(r#"by Some("p")"#));
        }
    }
}

/// Under `.latest()` at the bound, the run that the event was taken by makes no room for its
/// own copy, though its end has passed: the copy takes its place, and the later events of
/// the step are counted as lost.
#[test]
fn at_the_bound_under_latest_the_run_is_spared_for_its_copy() {
    let steps = vec![on("A"), each(on("B")), P::not(on("C"))];
    let pattern = P::within(P::seq(steps), Duration::from_secs(20));
    for (which, engine) in engines(&pattern) {
        let mut engine = Lagging::new(engine.with_max_runs(1).with_latest());
        for event in events("E1@101 A1@78 B1@90") {
            let given = engine.give(event);
            assert!(given.is_empty(), "{which}: {given:?}");
        }
        let stats = engine.engine.extended_stats();
        let counted = (stats.total_runs_created, stats.total_runs_dropped);
        assert_eq!(counted, (1, 1), "{which}");
    }
}

/// At the bound, an alternative of an `or` finds its place as a start does, not as the copy
/// of a step after `each`: a run past its end that nothing awaits makes room, and nothing is
/// counted as lost.
#[test]
fn at_the_bound_an_alternative_finds_its_place_as_a_start_does() {
    let first = P::seq(vec![on("B"), on("C")]);
    let other = P::seq(vec![on("D"), on("E")]);
    let steps = vec![on("A"), P::or(first, other), on("F")];
    let pattern = P::within(P::seq(steps), Duration::from_secs(20));
    for (which, engine) in engines(&pattern) {
        let mut engine = Lagging::new(engine.with_max_runs(1));
        for event in events("A1@72 C1@100 D1@76") {
            let given = engine.give(event);
            assert!(given.is_empty(), "{which}: {given:?}");
        }
        let stats = engine.engine.extended_stats();
        let counted = (stats.total_runs_created, stats.total_runs_dropped);
        assert_eq!(counted, (2, 0), "{which}");
    }
}

/// Under `.latest()`, of the matches that one event completes, that of the run that began
/// last, and of its copies the one made last.
#[test]
fn the_latest_is_that_of_the_last_event() {
    let latest = |engine: SaseEngine| engine.with_latest();
    check(
        P::seq(vec![on("A"), each(on("B")), on("C")]),
        latest,
        "A1 A2 B1 B2 C1 B3 C2",
        &["c1: a2b2c1", "c2: a2b3c2"],
    );
    check(
        P::seq(vec![on("A"), each(on("B"))]),
        latest,
        "A1 A2 B1 B2",
        &["b1: a2b1", "b2: a2b2"],
    );
}

/// Under a strategy that gives an event one place, or that takes the very next, each step
/// takes the first event alone.
#[test]
fn under_the_other_strategies_the_word_says_nothing() {
    let rise = || P::one_or_more(compared("B", "c", CompareOp::Gt, "c"));
    for strategy in [
        SelectionStrategy::SkipTillNextMatch,
        SelectionStrategy::StrictContiguous,
    ] {
        for (with, without) in [
            (
                vec![on("A"), each(on("B")), on("C")],
                vec![on("A"), on("B"), on("C")],
            ),
            (
                vec![on("A"), each(on("B")), rise(), on("D")],
                vec![on("A"), on("B"), rise(), on("D")],
            ),
        ] {
            for text in [
                "A1 B1 B2 C1 C2",
                "A1 B1 C1 A2 A3 B2 C2",
                "A1 B1:3 B2:1 B3:4 D1 A2 B4:5 B5:2 B6:3 D2",
            ] {
                let engine = SaseEngine::new(P::seq(without.clone())).with_event_time();
                let expected = given(&mut engine.with_strategy(strategy), text);
                let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
                let set = |engine: SaseEngine| engine.with_strategy(strategy);
                check(P::seq(with.clone()), set, text, &expected);
            }
        }
    }
}

/// Where the word says nothing, the pattern is that without it: on the first step, on the
/// first of an alternative, on an operand of an `and`.
#[test]
fn elsewhere_the_word_says_nothing() {
    for (with, without) in [
        (vec![each(on("A")), on("B")], vec![on("A"), on("B")]),
        (
            vec![on("A"), P::or(each(on("B")), on("C"))],
            vec![on("A"), P::or(on("B"), on("C"))],
        ),
        (
            vec![on("A"), P::and(each(on("B")), on("C"))],
            vec![on("A"), P::and(on("B"), on("C"))],
        ),
        (
            vec![on("A"), P::not(each(on("B"))), on("C")],
            vec![on("A"), P::not(on("B")), on("C")],
        ),
        (
            vec![on("A"), each(P::one_or_more(on("B"))), on("C")],
            vec![on("A"), P::one_or_more(on("B")), on("C")],
        ),
    ] {
        for text in ["A1 B1 B2 C1 C2", "A1 C1 B1 A2 B2 C2", "A1 A2 C1 C2 B1 B2"] {
            let mut engine = SaseEngine::new(P::seq(without.clone())).with_event_time();
            let expected = given(&mut engine, text);
            let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
            gives(with.clone(), text, &expected);
        }
    }
}
