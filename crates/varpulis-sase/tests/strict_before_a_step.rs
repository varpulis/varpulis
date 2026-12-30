//! `strict` before a step ([`SasePattern::Strict`], `A -> strict B`): the event right after
//! the one that A took, among those that the engine is given in the run's partition, is the
//! step's, or the run is over.
//!
//! Each case here runs on the engines of [`common::engines`]. An engine asks nothing of the
//! type of what it is given: a host gives a pattern the types that it reads.

mod common;

use std::time::Duration;

use common::{check, compared, engines, events, given, gives, of, on};
use varpulis_sase::{
    CompareOp, EmissionMode, HeldAhead, PatternBuilder as P, SaseEngine, SasePattern,
    SelectionStrategy, StepClocks,
};

fn strict(step: SasePattern) -> SasePattern {
    P::strict(step)
}

fn all(ty: &str) -> SasePattern {
    P::one_or_more(on(ty))
}

/// The step takes the event right after the one before it. Any other that the pattern reads
/// ends the run, whatever step it is for, and one that its condition refuses too.
#[test]
fn the_event_right_after_is_the_step_s_or_the_run_is_over() {
    let pattern = || vec![on("A"), strict(on("B"))];
    gives(pattern(), "A1 B1 B2", &["b1: a1b1"]);
    gives(pattern(), "A1 X1 B1", &[]);
    gives(pattern(), "A1 A2 B1", &["b1: a2b1"]);
    let same = || vec![on("A"), strict(of("B", "a"))];
    gives(same(), "A1:1 B1:2 B2:1 A2:1 B3:1", &["b3: a2b3"]);
    // Of the type of the step itself.
    gives(
        vec![on("A"), strict(P::event_as("A", "b"))],
        "A1 A2 A3",
        &["a2: a1a2", "a3: a2a3"],
    );
    gives(
        vec![on("A"), strict(on("B")), strict(on("C"))],
        "A1 B1 C1 A2 B2 B3 C2 A3 C3 B4 C4",
        &["c1: a1b1c1"],
    );
}

/// The steps beside it go on as they do without the word.
#[test]
fn the_other_steps_wait_for_the_first_that_fits() {
    gives(
        vec![on("A"), strict(on("B")), on("C")],
        "A1 B1 A2 B2 C1",
        &["c1: a1b1c1 a2b2c1"],
    );
    gives(
        vec![on("A"), strict(on("B")), on("C")],
        "A1 A2 B1 A3 C1 B2 C2",
        &["c1: a2b1c1"],
    );
    let pattern = || vec![on("A"), on("B"), strict(on("C"))];
    gives(pattern(), "A1 A2 B1 C1", &["c1: a1b1c1 a2b1c1"]);
    // A1 took B1, and what comes right after is not C1.
    gives(pattern(), "A1 B1 A2 C1 B2 C2", &["c2: a2b2c2"]);
    gives(pattern(), "A1 B1 B2 C1", &[]);
}

/// Beside `each`: a copy that waits for the next event ends without it, and the run that
/// stays goes on.
#[test]
fn a_copy_of_each_takes_the_next_event() {
    let after = || vec![on("A"), P::each(on("B")), strict(on("C"))];
    gives(after(), "A1 B1 C1 B2 C2", &["c1: a1b1c1", "c2: a1b2c2"]);
    gives(after(), "A1 B1 B2 C1 C2", &["c1: a1b2c1"]);
    let before = || vec![on("A"), strict(on("B")), P::each(on("C"))];
    gives(before(), "A1 B1 C1 B2 C2", &["c1: a1b1c1", "c2: a1b1c2"]);
    gives(before(), "A1 C1 B1 C2", &[]);
    gives(
        vec![on("A"), P::each(on("B")), strict(on("C")), on("D")],
        "A1 B1 C1 B2 C2 B3 D1",
        &["d1: a1b1c1d1 a1b2c2d1"],
    );
}

/// After a closure, the step comes right after the last event that this took: one that
/// neither takes ends the run.
#[test]
fn after_a_closure_the_next_event_is_one_of_the_two() {
    let pattern = || vec![on("A"), all("B"), strict(on("C"))];
    gives(pattern(), "A1 B1 B2 C1 C2", &["c1: a1b1c1 a1b2c1"]);
    gives(pattern(), "A1 B1 B2 A2 C1", &[]);
    // The first event of the closure is not after the word.
    gives(pattern(), "A1 C1 A2 B1 C2", &["c2: a1b1c2 a2b1c2"]);
    let longest = |engine: SaseEngine| engine.with_emission_mode(EmissionMode::Longest);
    check(P::seq(pattern()), longest, "A1 B1 B2 C1", &["c1: a1b2c1"]);
    let subsets = |engine: SaseEngine| engine.with_emission_mode(EmissionMode::Subsets);
    let expected = ["c1: a1b2c1 a1b1c1 a1b2c1"];
    for step in [on("C"), strict(on("C"))] {
        let steps = vec![on("A"), all("B"), step];
        check(P::seq(steps), subsets, "A1 B1 B2 C1", &expected);
    }
    // Asked of each event of the closure: the event is the next for none of the others.
    let asked = || vec![on("A"), all("B"), strict(of("C", "b"))];
    gives(asked(), "A1 B1:1 B2:2 C1:1 C2:2", &["c1: a1b1c1"]);
    gives(asked(), "A1 B1:1 B2:2 C1:3 C2:2", &[]);
    // One that the closure and the step can both take is the step's.
    let own = strict(P::event_as("B", "c"));
    gives(vec![on("A"), all("B"), own], "A1 B1 B2 B3", &["b2: a1b1b2"]);
    // A trend, whose group is that of its first event.
    let trend = P::one_or_more(compared("B", "b", CompareOp::Gt, "b"));
    gives(
        vec![on("A"), trend, strict(on("C"))],
        "A1:0 B1:1 B2:2 C1 A2:0 B3:1 B4:1 C2",
        &["c1: a1b2c1"],
    );
}

/// After an absence in the middle, the pattern reads what this forbids: such an event comes
/// between the two steps, and one that its condition lets through does too.
#[test]
fn after_an_absence_the_next_event_is_none_of_its_type() {
    for absence in [on("X"), of("X", "a")] {
        let pattern = || vec![on("A"), P::not(absence.clone()), strict(on("C"))];
        gives(pattern(), "A1 C1", &["c1: a1c1"]);
        gives(pattern(), "A1:1 X1:1 C1", &[]);
        gives(pattern(), "A1:1 X1:2 C1", &[]);
        gives(pattern(), "A1 A2 C1", &["c1: a2c1"]);
    }
    // For want of a word before a group: the event right after is a B, or a C.
    for (step, other) in [("B", "C"), ("C", "B")] {
        let pattern = || vec![on("A"), P::not(on(other)), strict(on(step))];
        let (it, last) = (
            step.to_lowercase(),
            format!("A1 {step}1 A2 {other}1 {step}2"),
        );
        gives(pattern(), &last, &[&format!("{it}1: a1{it}1")]);
    }
    let after_a_closure = || vec![on("A"), all("B"), P::not(on("X")), strict(on("C"))];
    gives(after_a_closure(), "A1 B1 C1 A2 B2 X1 C2", &["c1: a1b1c1"]);
    gives(after_a_closure(), "A1 B1 A2 C1", &[]);
}

/// After an `and`, the event right after the one that completes it.
#[test]
fn after_an_and_the_next_event_follows_the_last_operand() {
    let first = || vec![P::and(on("A"), on("B")), strict(on("C"))];
    gives(first(), "A1 B1 C1", &["c1: a1b1c1"]);
    gives(first(), "B1 A1 C1 C2", &["c1: a1b1c1"]);
    // B2 ends the match of A1 and B1. Each B opened a run too, which waits for its A.
    gives(first(), "A1 B1 B2 C1 A2 C2", &["c2: a2b1c2 a2b2c2"]);
    let after = || vec![on("A"), P::and(on("B"), on("C")), strict(on("D"))];
    gives(after(), "A1 B1 A2 C1 D1", &["d1: a1b1c1d1"]);
    gives(after(), "A1 B1 C1 A2 D1", &[]);
}

/// In an alternative of an `or`, past its first step, an event that ends the match there
/// leaves the others open, and this one over: a later event does not start it again.
#[test]
fn an_alternative_is_over_without_its_next_event() {
    let of_two = || {
        let first = P::seq(vec![on("B"), strict(on("C"))]);
        vec![on("A"), P::or(first, on("D"))]
    };
    gives(of_two(), "A1 B1 C1 D1", &["c1: a1b1c1"]);
    gives(of_two(), "A1 B1 B2 C1 D1", &["d1: a1d1"]);
    gives(of_two(), "A1 B1 D1 C1", &["d1: a1d1"]);
    // Alone, the alternative gives nothing either.
    let alone = vec![on("A"), on("B"), strict(on("C"))];
    gives(alone, "A1 B1 B2 C1", &[]);
    // Two of them, each with its own run.
    let both = || {
        let one = |first: &str, last: &str| P::seq(vec![on(first), strict(on(last))]);
        vec![on("A"), P::or(one("B", "C"), one("D", "E"))]
    };
    gives(both(), "A1 B1 D1 E1", &["e1: a1d1e1"]);
    gives(both(), "A1 B1 D1 B2 C1 E1", &[]);
    // Each event goes its own way through it.
    let each = || {
        let first = P::seq(vec![on("B"), P::each(on("C")), strict(on("D"))]);
        vec![on("A"), P::or(first, on("E"))]
    };
    let ways = ["d1: a1b1c2d1", "d2: a1b1c3d2"];
    gives(each(), "A1 B1 C1 C2 D1 C3 D2 E1", &ways);
    gives(each(), "A1 B1 C1 C2 E1", &["e1: a1e1"]);
    // After the `or`, whichever alternative was taken.
    let after = || {
        let first = P::seq(vec![on("A"), on("B")]);
        vec![P::or(first, on("C")), strict(on("D"))]
    };
    gives(after(), "A1 B1 D1 C1 D2", &["d1: a1b1d1", "d2: c1d2"]);
    gives(after(), "A1 B1 C1 D1", &["d1: c1d1"]);
}

/// Before an absence that ends the pattern: the step is the next event, and what comes after
/// it is as without the word.
#[test]
fn the_absence_at_the_end_waits_for_its_time() {
    let steps = vec![on("A"), strict(on("B")), P::not(on("C"))];
    let pattern = || P::within(P::seq(steps.clone()), Duration::from_secs(5));
    let same = |engine: SaseEngine| engine;
    for (text, expected) in [
        ("A1@1 B1@2 B2@3 A2@9", &["a2: a1b1"][..]),
        ("A1@1 B1@2 C1@3 A2@9", &[]),
        ("A1@1 C1@2 B1@3 A2@9", &[]),
    ] {
        check(pattern(), same, text, expected);
    }
}

/// The base of a trend after `strict` is the event right after the step before it: a later one
/// does not take its place.
#[test]
fn a_trend_keeps_the_base_that_comes_next() {
    let trend = || P::one_or_more(compared("B", "c", CompareOp::Gt, "c"));
    let text = "A1 B1:3 B2:1 B3:4 D1";
    gives(
        vec![on("A"), strict(on("B")), trend(), on("D")],
        text,
        &["d1: a1b1b3d1"],
    );
    gives(
        vec![on("A"), on("B"), trend(), on("D")],
        text,
        &["d1: a1b2b3d1"],
    );
    // Past an absence, and past a closure.
    let absence = P::not(on("X"));
    gives(
        vec![on("A"), absence, strict(on("B")), trend(), on("D")],
        text,
        &["d1: a1b1b3d1"],
    );
    let base = strict(P::event_as("E", "b"));
    let trend = P::one_or_more(compared("B", "t", CompareOp::Gt, "t"));
    gives(
        vec![on("A"), all("C"), base, trend, on("D")],
        "A1 C1 E1:3 E2:1 B1:2 B2:4 D1",
        &["d1: a1e1c1d1b2"],
    );
}

/// The `within` is counted from the start. An event past it, or stamped before the last that
/// the run took, is not the one that comes after it.
#[test]
fn time_is_that_of_the_events() {
    let pattern = || {
        P::within(
            P::seq(vec![on("A"), strict(on("B"))]),
            Duration::from_secs(5),
        )
    };
    let same = |engine: SaseEngine| engine;
    check(pattern(), same, "A1@1 B1@6 A2@7 B2@13", &["b1: a1b1"]);
    let late = |engine: SaseEngine| engine.with_max_out_of_orderness(Duration::from_secs(9));
    check(pattern(), late, "A1@5 B1@3 B2@6", &["b2: a1b2"]);
    // A2 is none that comes after A1, and starts a match of its own.
    check(pattern(), late, "A1@5 A2@3 B1@6", &["b1: a1b1 a2b1"]);
}

/// Under `.stnm()`, `.latest()` and beside a `.not()`, a run at the step still takes the next
/// event or ends.
#[test]
fn a_mode_or_a_not_changes_nothing_of_it() {
    let pattern = || P::seq(vec![on("A"), strict(on("B")), P::event_as("A", "c")]);
    let text = "A1 B1 A2 B2 A3 B3 A4";
    let twice = ["a2: a1b1a2", "a3: a2b2a3", "a4: a3b3a4"];
    check(pattern(), |engine| engine, text, &twice);
    let once = |engine: SaseEngine| engine.with_strategy(SelectionStrategy::SkipTillNextMatch);
    check(pattern(), once, text, &["a2: a1b1a2", "a4: a3b3a4"]);
    let last = || P::seq(vec![on("A"), P::each(on("B")), strict(on("C"))]);
    let latest = |engine: SaseEngine| engine.with_latest();
    let expected = ["c1: a2b1c1", "c2: a2b2c2"];
    check(last(), latest, "A1 A2 B1 C1 B2 C2", &expected);
    // The pattern reads what a `.not()` names.
    let not = |engine: SaseEngine| engine.with_negation("X".to_string(), None);
    check(pattern(), not, "A1 X1 B1 A2 B2 A3", &["a3: a2b2a3"]);
}

/// Before every step of a sequence, the word is strict contiguity.
#[test]
fn before_every_step_it_is_strict_contiguity() {
    let with = |step: fn(SasePattern) -> SasePattern| {
        [
            vec![on("A"), step(on("B"))],
            vec![on("A"), step(of("B", "a")), step(on("C"))],
            vec![on("A"), step(P::event_as("A", "b")), step(of("B", "a"))],
            vec![P::or(on("A"), on("B")), step(on("C"))],
            vec![on("A"), P::not(of("B", "a")), step(on("C"))],
        ]
    };
    let contiguous = |engine: SaseEngine| engine.with_strategy(SelectionStrategy::StrictContiguous);
    let texts = [
        "A1 B1 C1 A2 A3 B2 C2 C3",
        "A1:1 B1:1 C1 A2:1 B2:2 C2 B3:1 C3",
        "A1 A2 B1 A3 A4 A5 B2 B3 C1 A6 C2",
        "B1 A1 C1 C2 A2 B2 B3 C3 A3 C4",
        "A1 X1 B1 C1 A2 B2 C2 A3 C3",
    ];
    let mut found = 0;
    for (word, plain) in with(strict).into_iter().zip(with(|step| step)) {
        for text in texts {
            let engine = SaseEngine::new(P::seq(plain.clone())).with_event_time();
            let expected = given(&mut contiguous(engine), text);
            found += expected.len();
            let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
            gives(word.clone(), text, &expected);
            // Under both, it says nothing more.
            check(P::seq(word.clone()), contiguous, text, &expected);
        }
    }
    assert!(found > 20, "{found}");
    // Strict contiguity says it of what the word does not stand before, too: the operands of
    // an `and`, and the first event of a closure.
    let and = || P::seq(vec![P::and(on("A"), on("B")), strict(on("C"))]);
    let both = "A1 A2 B1 C1";
    check(and(), |engine| engine, both, &["c1: a1b1c1 a2b1c1"]);
    check(and(), contiguous, both, &["c1: a2b1c1"]);
    let closure = || P::seq(vec![on("A"), all("B"), strict(on("C"))]);
    let first = "A1 C1 B1 C2";
    check(closure(), |engine| engine, first, &["c2: a1b1c2"]);
    check(closure(), contiguous, first, &[]);
}

/// Where the word says nothing, the pattern is that without it: on the first step, on the
/// first of an alternative, on an operand of an `and`, on an absence and in a closure.
#[test]
fn elsewhere_the_word_says_nothing() {
    for (with, without) in [
        (vec![strict(on("A")), on("B")], vec![on("A"), on("B")]),
        (
            vec![on("A"), P::or(strict(on("B")), on("C"))],
            vec![on("A"), P::or(on("B"), on("C"))],
        ),
        (
            vec![on("A"), P::and(strict(on("B")), on("C"))],
            vec![on("A"), P::and(on("B"), on("C"))],
        ),
        (
            vec![on("A"), P::not(strict(on("B"))), on("C")],
            vec![on("A"), P::not(on("B")), on("C")],
        ),
        (
            vec![on("A"), strict(all("B")), on("C")],
            vec![on("A"), all("B"), on("C")],
        ),
        (
            vec![on("A"), P::one_or_more(strict(on("B"))), on("C")],
            vec![on("A"), all("B"), on("C")],
        ),
    ] {
        for text in [
            "A1 B1 B2 C1 C2",
            "A1 C1 B1 A2 B2 C2",
            "A1 A2 C1 C2 B1 B2",
            "A1 A2 B1 A3 C1",
        ] {
            let mut engine = SaseEngine::new(P::seq(without.clone())).with_event_time();
            let expected = given(&mut engine, text);
            let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
            gives(with.clone(), text, &expected);
        }
    }
}

/// The index files the runs that wait for a step without the word. One that takes the next
/// event is in the list, where every event finds it.
#[test]
fn a_run_that_takes_the_next_event_is_not_filed() {
    for key in [None, Some("p")] {
        let steps = vec![on("A"), of("B", "a"), strict(of("C", "a")), of("D", "a")];
        let mut engine = SaseEngine::new(P::seq(steps))
            .with_event_time()
            .with_predicate_index(true);
        if let Some(key) = key {
            engine = engine.with_partition_by(key.to_string());
        }
        let starts: Vec<String> = (1..=20).map(|k| format!("A{k}:{k}")).collect();
        let starts = starts.join(" ");
        for (text, expected, runs) in [
            (&*starts, &[][..], (20, 20)),
            ("B1:7@21", &[], (20, 19)),
            ("C1:7@22", &[], (20, 20)),
            ("B2:9@23", &[], (20, 19)),
            // Of another key, which nothing but the condition tells: the run of B2 ends.
            ("C2:8@24", &[], (19, 19)),
            ("C3:9@25", &[], (19, 19)),
            ("D1:9@26 D2:7@27", &["d2: a7b1c1d2"], (18, 18)),
        ] {
            assert_eq!(given(&mut engine, text), expected, "{key:?}: {text}");
            let open = (engine.stats().active_runs, engine.parked_run_count());
            assert_eq!(open, runs, "open and filed, by {key:?}, after {text}");
        }
    }
}

/// A source can be read ahead of another. The event that comes next is the one that is read
/// next, as under strict contiguity: the pattern holds none for a run that comes behind it.
#[test]
fn what_is_read_next_comes_next() {
    let pattern = |step| P::within(P::seq(vec![on("A"), step]), Duration::from_secs(10));
    let found = |step: SasePattern, text: &str| {
        let play = |(which, engine): (String, SaseEngine)| {
            let mut engine: SaseEngine = engine;
            engine.follow_step_clocks(&HeldAhead::default());
            let asked = engine.asked_types().to_vec();
            // No clock has come past any event.
            let of = |_: usize| chrono::DateTime::from_timestamp(0, 0);
            let mut given = Vec::new();
            for event in events(text) {
                let clocks = StepClocks::new(&of);
                let found = engine.process_shared_by(std::sync::Arc::new(event), &clocks);
                given.extend(found.map(|found| common::shown(&found)));
            }
            let holds = engine.read_ahead(&StepClocks::new(&of)).is_some();
            (which, asked.len(), given, holds)
        };
        engines(&pattern(step))
            .into_iter()
            .map(play)
            .collect::<Vec<_>>()
    };
    // B1 comes after A1 in time, and is read before it.
    let text = "B1@5 A1@3";
    for (which, _, given, holds) in found(on("B"), text) {
        assert_eq!((given, holds), (vec!["a1b1".to_string()], true), "{which}");
    }
    for (which, _, given, holds) in found(strict(on("B")), text) {
        assert_eq!((given, holds), (vec![], false), "{which}");
    }
    for (which, _, given, _) in found(strict(on("B")), "B1@5 A1@3 B2@4") {
        assert_eq!(given, ["a1b2"], "{which}");
    }
}
