//! The engine against the oracle, case by case.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::engine::{self, Feeding};
use crate::gen::{self, Case, Knobs};
use crate::model::{canon_trace, Ev, Prog, T0};
use crate::oracle;
use crate::rng::Rng;

pub const STREAM: &str = "S";

/// What one case showed.
enum Verdict {
    Same,
    /// The documentation does not decide the case.
    Ambiguous(&'static str),
    /// The engine refused the program or failed the run: not silent.
    Refused(String),
    /// Different, with a loss counter raised: not silent.
    Counted,
    /// Different, and nothing said so.
    Silent,
}

fn judge(prog: &Prog, events: &[Ev]) -> Verdict {
    let expected = match oracle::run(prog, STREAM, events) {
        Ok(t) => t,
        Err(oracle::Ambiguous(why)) => return Verdict::Ambiguous(why),
    };
    let got = match engine::run(&prog.vpl(STREAM), events, Feeding::OneByOne) {
        Ok(o) => o,
        Err(e) => return Verdict::Refused(e),
    };
    if canon_trace(&expected) == canon_trace(&got.trace) {
        Verdict::Same
    } else if got.losses > 0 {
        Verdict::Counted
    } else {
        Verdict::Silent
    }
}

/// Drop every event the difference does not need.
pub fn reduce(events: &[Ev], still_fails: impl Fn(&[Ev]) -> bool) -> Vec<Ev> {
    let mut kept = events.to_vec();
    let mut i = 0;
    while i < kept.len() {
        let mut without = kept.clone();
        without.remove(i);
        if still_fails(&without) {
            kept = without;
        } else {
            i += 1;
        }
    }
    kept
}

pub fn evt_text(events: &[Ev]) -> String {
    let mut out = String::new();
    for ev in events {
        let _ = writeln!(out, "{}", ev.evt());
    }
    out
}

fn report(seed: u64, prog: &Prog, events: &[Ev]) -> String {
    let events = reduce(events, |evs| matches!(judge(prog, evs), Verdict::Silent));
    let vpl = prog.vpl(STREAM);
    let mut out = format!("--- seed {seed} ---\n{vpl}\n{}", evt_text(&events));
    let expected = oracle::run(prog, STREAM, &events).unwrap_or_default();
    let got = engine::run(&vpl, &events, Feeding::OneByOne)
        .map(|o| o.trace)
        .unwrap_or_default();
    let (expected, got) = (canon_trace(&expected), canon_trace(&got));
    for (i, (e, g)) in expected.iter().zip(&got).enumerate() {
        if e != g {
            let at = match events.get(i) {
                Some(ev) => format!("event {} (@{}ms {})", i + 1, ev.ts - T0, ev.ty),
                None => "the end of the input".to_string(),
            };
            let _ = writeln!(out, "at {at}:\n  documented: {e:?}\n  engine:     {g:?}");
        }
    }
    out
}

/// Run `cases()` cases of `make` from the seed of test `test`, and fail on
/// the first silent difference, printing up to five.
pub fn check(test: u64, knobs: &Knobs, make: fn(&mut Rng, &Knobs) -> Case) {
    check_from(crate::first_seed(test), knobs, make);
}

/// [`check`] from a given seed: for a defect too rare to show in the
/// default number of cases from the test's own first seed.
fn check_from(first: u64, knobs: &Knobs, make: fn(&mut Rng, &Knobs) -> Case) {
    let total = crate::cases();
    let (mut same, mut counted) = (0u64, 0u64);
    let mut ambiguous: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut refused: BTreeMap<String, (u64, String)> = BTreeMap::new();
    let mut silent: Vec<String> = Vec::new();
    let mut silent_count = 0u64;
    let mut counted_sample: Option<String> = None;
    for seed in first..first + total {
        let mut rng = Rng::new(seed);
        let (prog, events) = make(&mut rng, knobs);
        match judge(&prog, &events) {
            Verdict::Same => same += 1,
            Verdict::Ambiguous(why) => *ambiguous.entry(why).or_default() += 1,
            Verdict::Refused(e) => {
                let key: String = e.chars().take(60).collect();
                let entry = refused
                    .entry(key)
                    .or_insert_with(|| (0, format!("{e}\n{}", prog.vpl(STREAM))));
                entry.0 += 1;
            }
            Verdict::Counted => {
                counted += 1;
                if counted_sample.is_none() {
                    counted_sample = Some(format!(
                        "seed {seed}\n{}{}",
                        prog.vpl(STREAM),
                        evt_text(&events)
                    ));
                }
            }
            Verdict::Silent => {
                silent_count += 1;
                if silent.len() < 5 {
                    silent.push(report(seed, &prog, &events));
                }
            }
        }
    }
    let skipped: u64 = ambiguous.values().sum();
    let refusals: u64 = refused.values().map(|(n, _)| n).sum();
    println!(
        "{total} cases from seed {first}: {same} agree, {skipped} undecided by the docs, \
         {refusals} refused at load, {counted} differ with a loss counted, {silent_count} differ in silence"
    );
    for (why, n) in &ambiguous {
        println!("  undecided: {n} x {why}");
    }
    for (n, sample) in refused.values() {
        println!("  refused: {n} x {sample}");
    }
    // A loss counted in a run does not say the count is about the
    // difference: one such case is shown, for a reader to judge.
    if let Some(sample) = counted_sample {
        println!("  first case that differs with a loss counted: {sample}");
    }
    // A generator that mostly writes programs the engine refuses, or cases
    // the documentation does not decide, tests nothing.
    assert!(
        same * 4 >= total,
        "only {same} of {total} cases were compared: the generator has drifted"
    );
    assert!(
        silent.is_empty(),
        "{silent_count} of {total} cases differ from the documented result with no error and no loss counted:\n{}",
        silent.join("\n")
    );
}

#[test]
fn filters_match_the_documented_semantics() {
    check(1, &Knobs::default(), gen::filter_case);
}

#[test]
fn sequences_match_the_documented_semantics() {
    check(2, &Knobs::default(), gen::seq_case);
}

#[test]
fn closures_match_the_documented_semantics() {
    check(3, &Knobs::default(), gen::kleene_case);
}

#[test]
fn windows_match_the_documented_semantics() {
    check(4, &Knobs::default(), gen::window_case);
}

#[test]
fn absences_match_the_documented_semantics() {
    check(5, &Knobs::default(), gen::absence_case);
}

#[test]
fn alternatives_match_the_documented_semantics() {
    check(6, &Knobs::default(), gen::either_case);
}

// The defects the default run is kept away from, one knob each: the fix
// un-ignores the test, then sets the knob in `Knobs::default()`.

#[test]
#[ignore = "`e * 0` is 0 whatever `e` is, so a filter on a missing field passes"]
fn filters_with_a_multiplication_by_zero() {
    let knobs = Knobs {
        times_zero: true,
        ..Knobs::default()
    };
    // Rare: seed 1000517 is the first to show it.
    check_from(1_000_500, &knobs, gen::filter_case);
}

#[test]
#[ignore = "`!=` between a string and a number is true"]
fn filters_with_an_inequality_between_a_string_and_a_number() {
    let knobs = Knobs {
        mismatched_inequality: true,
        ..Knobs::default()
    };
    check(1, &knobs, gen::filter_case);
}

#[test]
#[ignore = "a closure that ends a pattern stops at the first event it does not take"]
fn closures_that_end_the_pattern() {
    let knobs = Knobs {
        trailing_closure: true,
        ..Knobs::default()
    };
    check(3, &knobs, gen::kleene_case);
}

#[test]
#[ignore = "an absence is confirmed by the first of its types to pass the deadline, not the slowest"]
fn absences_over_two_event_types() {
    let knobs = Knobs {
        absence_over_two_types: true,
        ..Knobs::default()
    };
    check(5, &knobs, gen::absence_case);
}

#[test]
#[ignore = "in the emit of a sequence, `min(a, b)` and `max(a, b)` return their first argument"]
fn sequences_that_emit_a_min_or_max_of_two_values() {
    let knobs = Knobs {
        min_max_in_sequence_emit: true,
        ..Knobs::default()
    };
    // Rare: seed 2001486 is the first to show it.
    check_from(2_001_400, &knobs, gen::seq_case);
}

#[test]
#[ignore = "with varpulis-runtime's `arrow` feature (any build of the whole workspace) a tumbling time window is a bin on the epoch, not a window opened by its first event; passes in a build of varpulis-engine alone"]
fn tumbling_time_windows_in_every_build() {
    let knobs = Knobs {
        tumbling_time_windows: true,
        ..Knobs::default()
    };
    check(4, &knobs, gen::window_case);
}
