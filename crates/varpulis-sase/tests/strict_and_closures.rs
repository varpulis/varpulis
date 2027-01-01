//! `strict` and closures. Before `all`, the word is said of the closure's first event
//! (`A -> strict all B`); after `all`, of the events that follow it (`A -> all strict B`):
//! an event that the closure does not take ends the closure, and not the run. And `until`, the
//! event that ends a closure (`A -> all B until C`).
//!
//! Each case runs on the engines of [`common::engines`]. An engine asks nothing of the type
//! of what it is given: a host gives a pattern the types that it reads.

#[allow(dead_code)] // the runtime reads the cases as VPL
mod closures;
#[allow(dead_code)] // the other tables use the rest
mod common;

use std::sync::Arc;
use std::time::Duration;

use closures::{listed, pattern, set, within, CASES};
use common::{engines, events, name};
use varpulis_sase::{
    CompareOp, EmissionMode, PatternBuilder as P, Predicate, SaseEngine, SasePattern,
    SelectionStrategy,
};

/// What `engine` gives for each event of `text` that completes something.
fn given(engine: &mut SaseEngine, text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for event in events(text) {
        let found = engine.process_shared(Arc::new(event.clone()));
        if !found.is_empty() {
            let found: Vec<String> = found.iter().map(listed).collect();
            lines.push(format!("{}: {}", name(&event), found.join(" ")));
        }
    }
    lines
}

/// `text`, the events of a run that A1 opens, with another type for each B that comes after
/// the event that closed `all strict B`: the first, once the closure has a B, that is no B
/// that `fits`.
fn without_the_later(text: &str, fits: impl Fn(&str) -> bool) -> String {
    let (mut open, mut closed) = (false, false);
    let read = text.split_whitespace().map(|word| {
        let taken = word.starts_with('B') && fits(word) && !closed;
        closed |= open && !taken;
        open |= taken;
        if closed && word.starts_with('B') {
            word.replacen('B', "X", 1)
        } else {
            word.to_string()
        }
    });
    read.collect::<Vec<_>>().join(" ")
}

/// What follows the closure in the patterns drawn.
const THEN: [&str; 20] = [
    // Under `.each()` alone: in the other modes, the end of the closure gives its match.
    "",
    " -> C",
    " -> strict C",
    " -> each C",
    " -> NOT D -> C",
    " -> C -> D",
    " -> (C and D)",
    " -> (D and C=d)",
    " -> ((D and C=d) or (E -> C))",
    " -> (C or (D -> E))",
    " -> C=b",
    " -> C>b -> D",
    " -> each C=b",
    " -> NOT D=b -> C",
    " -> all C -> D",
    " -> all strict C -> D",
    " -> all C>c -> D",
    " -> NOT D -> strict all C -> E",
    " -> NOT D -> (C or (E -> C))",
    " -> NOT D -> (C and D=c)",
];

/// Numbers below the one asked, drawn from `state`.
fn picker(mut state: u64) -> impl FnMut(usize) -> usize {
    move |n| {
        state = state.wrapping_mul(6_364_136_223_846_793_005);
        state = state.wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % n
    }
}

/// For one run, `all strict B` gives what `all B` gives on the events without the B's that
/// come after the one that closed it.
#[test]
fn a_closed_closure_reads_the_events_without_the_b_s_that_come_later() {
    let mut pick = picker(11);
    let (mut matches, mut changed) = (0, 0);
    for round in 0..800 {
        let then = THEN[round % THEN.len()];
        let condition = ["", "=a"][pick(2)];
        // Before `all` too: both patterns have it.
        let first = ["", "", "strict "][pick(3)];
        let mode = match pick(3) {
            0 if !then.is_empty() => EmissionMode::Longest,
            1 if !then.is_empty() => EmissionMode::Subsets,
            _ => EmissionMode::Each,
        };
        let words: Vec<String> = (1..=4 + pick(8))
            .map(|at| {
                let ty = ["B", "B", "B", "C", "D", "E", "X"][pick(7)];
                format!("{ty}{at}:{}", pick(2))
            })
            .collect();
        let text = format!("A0:0 {}", words.join(" "));
        let read = without_the_later(&text, |b| condition.is_empty() || b.ends_with(":0"));
        let with_the_word = format!("A -> {first}all strict B{condition}{then}");
        let without = format!("A -> {first}all B{condition}{then}");
        let plain = engines(&pattern(&without));
        for ((which, engine), (_, plain)) in
            engines(&pattern(&with_the_word)).into_iter().zip(plain)
        {
            let expected = given(&mut plain.with_emission_mode(mode), &read);
            assert_eq!(
                given(&mut engine.with_emission_mode(mode), &text),
                expected,
                "{with_the_word}, {mode:?}, {which}\n{text}\nread as\n{read}"
            );
            matches += expected.len();
            changed += usize::from(read != text);
        }
    }
    assert!(matches > 1_000 && changed > 2_500, "{matches} {changed}");
}

/// What comes before the closure with an end in the patterns drawn.
const BEFORE: [&str; 9] = [
    "",
    "",
    " -> NOT D",
    " -> F",
    " -> all F",
    " -> all F until E",
    " -> all F until E",
    " -> all F until X",
    " -> all F until E -> NOT D",
];

/// `text`, the events of a run that A0 opens, with another type for each B from the first
/// event on that fits `end`, past the step `before` the closure `all B{condition}`: from the
/// first event of that step on, or past the one that ended it where that step is a closure
/// with an end of its own. Until then, a B that fits `end` is of neither.
fn without_those_past(text: &str, before: &str, condition: &str, end: &str) -> String {
    let fits = |k: &str, condition: &str, last: Option<&str>| match condition {
        "" => true,
        "=a" => k == "0",
        "=b" => last == Some(k),
        more => k > more.trim_start_matches('>'),
    };
    let (_, its_end) = before.split_once(" until ").unwrap_or_default();
    let (mut began, mut waits) = (!before.contains('F'), !before.contains('F'));
    let (mut last, mut ended) = (None, false);
    let read = text.split_whitespace().map(|word| {
        let (ty, (_, k)) = (&word[..1], word.split_once(':').expect("a number"));
        let is_an_end = *ty == end[..1] && fits(k, &end[1..], last);
        let taken = ty == "B" && began && !is_an_end && fits(k, condition, last);
        ended |= waits && is_an_end;
        began |= ty == "F";
        // The closure before is over at its end, or at the first event that this one takes.
        waits |= began && (its_end.is_empty() || its_end.starts_with(ty) || taken);
        if ty == "B" && (ended || (is_an_end && began)) {
            return word.replacen('B', "Y", 1);
        }
        last = Some(k).filter(|_| taken).or(last);
        word.to_string()
    });
    read.collect::<Vec<_>>().join(" ")
}

/// For one run, `all B until C` gives what `all B` gives on the events without the B's from
/// the first C on that comes past the step before.
#[test]
fn a_closure_with_an_end_reads_the_events_without_the_b_s_past_it() {
    let mut pick = picker(64_001);
    // Lines of matches, and logs read with another type for some of their B's: where the step
    // before has no end of its own, and where it has one.
    let (mut matches, mut changed) = ([0, 0], [0, 0]);
    for round in 0..1_600 {
        let then = THEN[round % THEN.len()];
        let beside = then.contains(" and ");
        let before = BEFORE[pick(BEFORE.len()) * usize::from(!beside || pick(3) == 0)];
        let mut strict = || ["", "", "strict "][pick(3)];
        let (first, others) = (strict(), strict());
        let condition = ["", "=a"][pick(2)];
        let end = ["E", "E>0", "E=a", "E=b", "C", "C>0", "D", "B>1", "B=b"][pick(9)];
        let mode = match pick(3) {
            0 if !then.is_empty() => EmissionMode::Longest,
            1 if !then.is_empty() => EmissionMode::Subsets,
            _ => EmissionMode::Each,
        };
        let strategy = match pick(3) {
            0 => SelectionStrategy::SkipTillNextMatch,
            _ => SelectionStrategy::SkipTillAnyMatch,
        };
        // Where the closure ends beside an `and` is seen once two events wait there, one on each
        // side of the end.
        let shape = ["B", "C", &end[..1], "B", "C", "D"];
        let long = 5 + pick(9);
        let words: Vec<String> = (0..long)
            .map(|at| {
                let drawn = ["B", "B", "B", "B", "C", "C", "D", "E", "F", "X"][pick(10)];
                let as_drawn = !beside || pick(5) == 0;
                let ty = if as_drawn {
                    drawn
                } else {
                    shape[at * shape.len() / long]
                };
                format!("{ty}{}:{}", at + 1, pick(3))
            })
            .collect();
        let text = format!("A0:0 {}", words.join(" "));
        let read = without_those_past(&text, before, condition, end);
        let without = format!("A{before} -> {first}all {others}B{condition}");
        let with_the_word = format!("{without} until {end}{then}");
        let plain = engines(&pattern(&format!("{without}{then}")));
        for ((which, engine), (_, plain)) in
            engines(&pattern(&with_the_word)).into_iter().zip(plain)
        {
            let lines = |engine: SaseEngine, text: &str| {
                let engine = engine.with_emission_mode(mode).with_strategy(strategy);
                given(&mut { engine }, text)
            };
            let expected = lines(plain, &read);
            assert_eq!(
                lines(engine, &text),
                expected,
                "{with_the_word}, {mode:?}, {strategy:?}, {which}\n{text}\nread as\n{read}"
            );
            let of = usize::from(before.contains("until"));
            matches[of] += expected.len();
            changed[of] += usize::from(read != text);
        }
    }
    let enough = |found: [usize; 2], least: [usize; 2]| found[0] > least[0] && found[1] > least[1];
    let seen = enough(matches, [1_000, 200]) && enough(changed, [1_500, 250]);
    assert!(seen, "{matches:?} {changed:?}");
}

/// Where each event of the closure waits for its own, the run ends with its closure once none
/// of them waits any more: it is no longer among the open runs.
#[test]
fn a_run_that_waits_for_nothing_ends_with_its_closure() {
    for (which, mut engine) in engines(&pattern("A -> all strict B -> NOT D=b -> C")) {
        let mut open_after = |text: &str| {
            assert!(given(&mut engine, text).is_empty(), "{which}, {text}");
            engine.stats().active_runs
        };
        assert_eq!(open_after("A1@1 B1:1@2 D1:1@3"), 0, "{which}");
        assert_eq!(
            open_after("A2@4 B2:2@5 B3:3@6 D2:2@7"),
            1,
            "{which}: B3 waits"
        );
    }
}

/// A host is told of the event that ends a closure: its type is one that the pattern reads, its
/// clock holds back the matches that time gives, and the pattern needs no `within`.
#[test]
fn a_host_is_told_of_the_event_that_ends_a_closure() {
    let told = |text: &str, how: &str| {
        let engine = set(SaseEngine::new(pattern(text)).with_event_time(), how);
        let reads = engine.has_interest("C");
        let holding = engine.holding_types().join(" ");
        (reads, holding, engine.closure_never_ends())
    };
    let holding = |types: &str| (true, types.to_string(), false);
    assert_eq!(told("A -> all B until C", "longest"), holding("B C"));
    assert_eq!(told("A -> all B until B=b", "longest").1, "B");
    assert_eq!(told("A -> all B until C", ""), holding(""));
    assert_eq!(told("all B until C", "subsets"), holding("B C"));
    assert_eq!(told("A -> all B until C -> D", "longest"), holding(""));
    let types = holding("B C D");
    assert_eq!(told("A -> all B until C -> NOT D", ""), types);
    let without = (false, "B".to_string(), true);
    assert_eq!(told("A -> all B", "longest"), without);
}

/// A condition that reads an event of the closure is asked once there is one, whatever else it
/// says: a C with 9 ends the closure, and neither the run before that nor the start of one.
#[test]
fn what_is_compared_with_the_closure_waits_for_its_first_event() {
    let nine = P::field_eq("k", varpulis_core::Value::Int(9));
    let either = Predicate::Or(Box::new(nine), Box::new(P::field_ref_eq("k", "b", "k")));
    let end = |event_type: &str| SasePattern::Event {
        event_type: event_type.to_string(),
        predicate: Some(either.clone()),
        alias: None,
    };
    let closure = |event_type: &str| P::until(pattern("all B"), end(event_type));
    let later = |event_type| P::seq(vec![pattern("A"), closure(event_type), pattern("D")]);
    let first = P::seq(vec![closure("B"), pattern("D")]);
    for (pattern, text, expected) in [
        (
            later("C"),
            "A1 C1:9 B1:1 C2:2 B2:2 C3:9 B3 D1",
            "d1: a1b1d1 a1b1b2d1",
        ),
        (later("C"), "A1 C1:9 B1:1 C2:1 B2 D1", "d1: a1b1d1"),
        (
            later("B"),
            "A1 B1:9 B2:1 B3:9 B4:1 D1",
            "d1: a1b1d1 a1b1b2d1",
        ),
        (first, "B1:9 B2:1 B3:1 D1", "d1: b1d1 b1b2d1 b2d1 b3d1"),
    ] {
        for (which, mut engine) in engines(&pattern) {
            assert_eq!(given(&mut engine, text), [expected], "{text}, {which}");
        }
    }
}

/// The runs of a trend read the events of their group. The one that ends it is of none.
#[test]
fn a_trend_ends_at_an_event_of_another_group() {
    let compared = |field: &str, op, alias: &str| Predicate::CompareRef {
        field: field.into(),
        op,
        ref_alias: alias.into(),
        ref_field: field.into(),
    };
    let of_a_group = compared("k", CompareOp::Eq, "a");
    let not_less = compared("p", CompareOp::Ge, "b");
    let trend = P::one_or_more(SasePattern::Event {
        event_type: "B".into(),
        predicate: Some(Predicate::And(Box::new(of_a_group), Box::new(not_less))),
        alias: Some("b".into()),
    });
    let pattern = P::seq(vec![
        pattern("A"),
        P::until(trend, P::event("C")),
        pattern("D"),
    ]);
    for (which, mut engine) in engines(&pattern) {
        let lines = given(&mut engine, "A1:1 A2:2 B1:1 B2:2 C1:2 B3:1 B4:2 D1");
        assert_eq!(lines, ["d1: a1b1d1 a2b2d1"], "{which}");
    }
}

/// Said of anything but a closure of one event, `until` says nothing.
#[test]
fn a_step_that_is_no_closure_has_no_end_of_its_own() {
    let until = |step| {
        let steps = vec![pattern("A"), P::until(step, pattern("C")), pattern("D")];
        P::seq(steps)
    };
    for (step, text, expected) in [
        ("B", "A1 C1 B1 C2 D1", "d1: a1b1d1"),
        ("NOT B", "A1 C1 D1", "d1: a1d1"),
        ("(B and E)", "A1 C1 B1 C2 E1 D1", "d1: a1b1e1d1"),
    ] {
        for (which, mut engine) in engines(&until(pattern(step))) {
            assert_eq!(given(&mut engine, text), [expected], "{step}, {which}");
        }
    }
}

/// Each case of the table, on the engines of [`common::engines`].
#[test]
fn each_case_of_the_table() {
    let mut wrong = Vec::new();
    for (point, cases) in CASES {
        for case in *cases {
            let mut pattern = pattern(case.pattern);
            if let Some(within) = within(case.how) {
                pattern = P::within(pattern, Duration::from_secs(within));
            }
            for (which, engine) in engines(&pattern) {
                let lines = given(&mut set(engine, case.how), case.events);
                if lines != case.gives {
                    wrong.push(format!(
                        "{point}\n  {} [{}], {which}\n  {}\n  gives {lines:?}\n  asked {:?}",
                        case.pattern, case.how, case.events, case.gives
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
