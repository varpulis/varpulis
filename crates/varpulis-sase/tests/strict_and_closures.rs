//! `strict` and closures. Before `all`, the word is said of the closure's first event
//! (`A -> strict all B`); after `all`, of the events that follow it (`A -> all strict B`):
//! an event that the closure does not take ends the closure, and not the run.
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
use varpulis_sase::{EmissionMode, PatternBuilder as P, SaseEngine};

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

/// For one run, `all strict B` gives what `all B` gives on the events without the B's that
/// come after the one that closed it.
#[test]
fn a_closed_closure_reads_the_events_without_the_b_s_that_come_later() {
    let mut state = 11_u64;
    let mut pick = |n: usize| {
        state = state.wrapping_mul(6_364_136_223_846_793_005);
        state = state.wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % n
    };
    let then = [
        // Under `.each()` alone: in the other modes, the end of the closure gives its match.
        "",
        " -> C",
        " -> strict C",
        " -> each C",
        " -> NOT D -> C",
        " -> C -> D",
        " -> (C and D)",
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
    ];
    let (mut matches, mut changed) = (0, 0);
    for round in 0..800 {
        let then = then[round % then.len()];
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
