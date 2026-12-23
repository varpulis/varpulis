//! SIGMOD 2014: Deferred predicate enumeration

use std::sync::Arc;

use rustc_hash::FxHashMap;

use super::predicate::eval_predicate;
use super::run::Run;
use super::types::{MatchResult, Predicate, SharedEvent, StackEntry};
use crate::ExprEvaluator;

/// Evaluate the deferred predicate against a specific combination of Kleene events.
///
/// The predicate is evaluated pairwise: each event of the combination is
/// judged with the closure's own `alias` bound to the event before it.
///
/// The alias is the closure's, never the first alias the predicate names:
/// in `k == base.k and v > x.v`, binding `base` to the previous event left
/// `x` unbound, and only one-event combinations passed.
pub(crate) fn evaluate_deferred_predicate(
    pred: &Predicate,
    events: &[SharedEvent],
    alias: Option<&str>,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    if events.len() < 2 {
        return true; // single event cannot violate a cross-event predicate
    }
    let mut ctx = captured.clone();
    for pair in events.windows(2) {
        if let Some(alias) = alias {
            ctx.insert(alias.to_string(), Arc::clone(&pair[0]));
        }
        if !eval_predicate(pred, &pair[1], &ctx, evaluator) {
            return false;
        }
    }
    true
}

/// The run's stack with the closure holding one combination of its events:
/// the closure's other events leave it, and every other entry stays where
/// it is. A subset's match then reads its own events (`count(b)`,
/// `sum(b.x)`), where each one read the whole closure.
///
/// The stack and the capture hold the same `Arc` for a closure event, in a
/// live run and in a restored one.
fn stack_of_combination(
    stack: &[StackEntry],
    closure: &[SharedEvent],
    combination: &[StackEntry],
) -> Vec<StackEntry> {
    stack
        .iter()
        .filter(|entry| {
            !closure.iter().any(|e| Arc::ptr_eq(e, &entry.event))
                || combination
                    .iter()
                    .any(|c| Arc::ptr_eq(&c.event, &entry.event))
        })
        .cloned()
        .collect()
}

/// The closures of a capture, by the alias of their events, in the order
/// they took their first event. A run of `A -> all B -> all C` keeps the
/// events of both closures in one capture.
fn closures_of(aliases: &[Option<String>]) -> Vec<Option<&str>> {
    let mut closures: Vec<Option<&str>> = Vec::new();
    for alias in aliases {
        if !closures.contains(&alias.as_deref()) {
            closures.push(alias.as_deref());
        }
    }
    closures
}

/// Whether `combination` is a match: a non-empty subset of each closure's
/// events. A subset of the capture that takes nothing from one closure
/// does not match `all B -> all C`, which takes one event or more of each.
fn takes_from_each(combination: &[StackEntry], closures: &[Option<&str>]) -> bool {
    !combination.is_empty()
        && closures
            .iter()
            .all(|closure| combination.iter().any(|e| e.alias.as_deref() == *closure))
}

/// Enumerate all valid Kleene combinations, filtering by the deferred predicate.
///
/// Each combination takes a non-empty subset of each closure's events: with
/// two closures, the matches are the product of their subsets.
///
/// Returns one `MatchResult` per valid combination (may be empty if all filtered).
pub(crate) fn enumerate_with_filter(
    run: &mut Run,
    max_results: usize,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Vec<MatchResult> {
    let mut results = Vec::new();
    let kc = match run.kleene_capture.take() {
        Some(kc) => kc,
        None => return results,
    };
    // Every enumerated subset comes out of the same (possibly truncated)
    // capture, so they all carry the same truncation count.
    let truncated = kc.truncated;
    let closures = closures_of(kc.aliases());

    let pred = match &kc.deferred_predicate {
        Some(p) => p.clone(),
        None => {
            // No deferred predicate — just emit all combinations
            let mut combos = kc.iter_combinations();
            let mut stopped_early = false;
            while let Some(combo) = combos.next() {
                if !takes_from_each(&combo, &closures) {
                    continue;
                }
                let mut captured = run.captured.clone();
                for entry in &combo {
                    if let Some(ref alias) = entry.alias {
                        captured.insert(alias.clone(), Arc::clone(&entry.event));
                    }
                }
                let stack = stack_of_combination(&run.stack, &kc.events, &combo);
                results.push(MatchResult {
                    completed_at: None,
                    captured,
                    stack,
                    duration: run.started_at.elapsed(),
                    kleene_truncated: truncated,
                    enumeration_truncated: false,
                });
                if results.len() >= max_results {
                    // Stopping at the cap is only a truncation if something
                    // was left unexplored. Hitting it on the last combination
                    // dropped nothing, and saying otherwise would put a
                    // warning on a complete answer.
                    stopped_early = combos.any(|combo| takes_from_each(&combo, &closures));
                    break;
                }
            }
            if stopped_early {
                for r in &mut results {
                    r.enumeration_truncated = true;
                }
            }
            return results;
        }
    };

    // Enumerate combinations and filter by deferred predicate
    let mut combos = kc.iter_combinations();
    let mut stopped_early = false;
    while let Some(combo) = combos.next() {
        if !takes_from_each(&combo, &closures) {
            continue;
        }
        // The predicate is the first closure's, which made the capture: it
        // judges that closure's events, one after the other.
        let alias = closures.first().copied().flatten();
        let combo_events: Vec<SharedEvent> = combo
            .iter()
            .filter(|e| e.alias.as_deref() == alias)
            .map(|e| Arc::clone(&e.event))
            .collect();
        if evaluate_deferred_predicate(&pred, &combo_events, alias, &run.captured, evaluator) {
            let mut captured = run.captured.clone();
            for entry in &combo {
                if let Some(ref alias) = entry.alias {
                    captured.insert(alias.clone(), Arc::clone(&entry.event));
                }
            }
            let stack = stack_of_combination(&run.stack, &kc.events, &combo);
            results.push(MatchResult {
                completed_at: None,
                captured,
                stack,
                duration: run.started_at.elapsed(),
                kleene_truncated: truncated,
                enumeration_truncated: false,
            });
            if results.len() >= max_results {
                // As above: unexplored combinations are what make this a
                // truncation. Whether any of them would have passed the
                // predicate is exactly the thing that is now unknown, which is
                // why the flag reports "we stopped looking" rather than a
                // count of what was missed.
                stopped_early = combos.any(|combo| takes_from_each(&combo, &closures));
                break;
            }
        }
    }

    if stopped_early {
        for r in &mut results {
            r.enumeration_truncated = true;
        }
    }

    results
}

#[cfg(test)]
mod tests {
    use varpulis_core::{Event, Value};

    use super::*;
    use crate::kleene::KleeneCapture;
    use crate::run::Run;

    fn ev(i: usize) -> SharedEvent {
        let mut e = Event::new("E");
        e.data.insert("i".into(), Value::Int(i as i64));
        Arc::new(e)
    }

    /// Build a run whose closure captured `n` events, so the enumeration has
    /// 2^n - 1 non-empty combinations to walk.
    fn run_with(n: usize) -> Run {
        let mut kc = KleeneCapture::new();
        for i in 0..n {
            kc.extend(ev(i), Some("k".into()));
        }
        let mut run = Run::new(0);
        run.kleene_capture = Some(Box::new(kc));
        run
    }

    /// Each subset's match holds the steps around the closure and its own
    /// closure events, in order: what `count(b)` and `sum(b.x)` read.
    #[test]
    fn each_subset_holds_its_own_closure_events() {
        let (a, c) = (ev(100), ev(200));
        let bs = [ev(1), ev(2)];
        let mut run = Run::new(0);
        run.push(Arc::clone(&a), Some("a".into()));
        let mut kc = KleeneCapture::new();
        for b in &bs {
            run.push(Arc::clone(b), Some("b".into()));
            kc.extend(Arc::clone(b), Some("b".into()));
        }
        run.push(Arc::clone(&c), Some("c".into()));
        run.kleene_capture = Some(Box::new(kc));
        let mut held: Vec<Vec<i64>> = enumerate_with_filter(&mut run, 10, None)
            .iter()
            .map(|m| {
                m.stack
                    .iter()
                    .filter_map(|entry| entry.event.get("i").and_then(Value::as_int))
                    .collect()
            })
            .collect();
        held.sort();
        assert_eq!(
            held,
            [vec![100, 1, 2, 200], vec![100, 1, 200], vec![100, 2, 200]]
        );
    }

    /// With two closures, `A -> all B -> all C`, a match takes a non-empty
    /// subset of each: the matches are the product of their subsets. A
    /// subset of the capture that takes nothing from one closure is none.
    #[test]
    fn a_match_takes_a_subset_of_each_closure() {
        let a = ev(100);
        let (bs, cs) = ([ev(1), ev(2)], [ev(11), ev(12)]);
        let mut run = Run::new(0);
        run.push(Arc::clone(&a), Some("a".into()));
        let mut kc = KleeneCapture::new();
        for (events, alias) in [(&bs, "b"), (&cs, "c")] {
            for e in events {
                run.push(Arc::clone(e), Some(alias.into()));
                kc.extend(Arc::clone(e), Some(alias.into()));
            }
        }
        run.kleene_capture = Some(Box::new(kc));
        let mut held: Vec<Vec<i64>> = enumerate_with_filter(&mut run, 100, None)
            .iter()
            .map(|m| {
                m.stack
                    .iter()
                    .filter_map(|entry| entry.event.get("i").and_then(Value::as_int))
                    .collect()
            })
            .collect();
        held.sort();
        let mut expected = Vec::new();
        for b in [vec![1], vec![1, 2], vec![2]] {
            for c in [vec![11], vec![11, 12], vec![12]] {
                expected.push([vec![100], b.clone(), c].concat());
            }
        }
        expected.sort();
        assert_eq!(held, expected);
    }

    /// Stopping at the cap with only subsets that miss a closure left is no
    /// truncation: none of them is a match.
    #[test]
    fn a_cap_reached_on_the_last_match_of_two_closures_is_no_truncation() {
        let mut run = Run::new(0);
        let mut kc = KleeneCapture::new();
        for (i, alias) in [(1, "b"), (11, "c")] {
            let e = ev(i);
            run.push(Arc::clone(&e), Some(alias.into()));
            kc.extend(e, Some(alias.into()));
        }
        run.kleene_capture = Some(Box::new(kc));
        let results = enumerate_with_filter(&mut run, 1, None);
        assert_eq!(results.len(), 1);
        assert!(!results[0].enumeration_truncated);
    }

    /// The cap on the *result set* used to be applied in silence.
    ///
    /// `kleene_truncated` reports events dropped from a closure. This reports
    /// whole matches dropped from the enumeration, which is a different loss:
    /// the emitted alerts are the first N of an unknown number rather than all
    /// of them, and a detection engineer reading them needs to know which.
    #[test]
    fn stopping_at_the_result_cap_says_so_on_every_match() {
        // 6 events is 63 combinations; asking for 5 leaves 58 unexplored.
        let mut run = run_with(6);
        let results = enumerate_with_filter(&mut run, 5, None);

        assert_eq!(results.len(), 5, "the cap should bound the result set");
        assert!(
            results.iter().all(|r| r.enumeration_truncated),
            "every match from a truncated enumeration must carry the mark"
        );
    }

    /// Reaching the cap on the last combination dropped nothing, and marking
    /// that would put a warning on a complete answer.
    #[test]
    fn an_enumeration_that_finished_is_not_marked_truncated() {
        // 3 events is exactly 7 combinations.
        let mut run = run_with(3);
        let results = enumerate_with_filter(&mut run, 7, None);

        assert_eq!(results.len(), 7, "all combinations should be enumerated");
        assert!(
            results.iter().all(|r| !r.enumeration_truncated),
            "an enumeration that saw every combination is not truncated"
        );
    }

    /// The closure's own alias is the one bound to the previous event, not
    /// the first alias the condition names.
    #[test]
    fn a_deferred_condition_binds_the_closures_alias() {
        use crate::types::CompareOp;

        let point = |k: i64, v: i64| -> SharedEvent {
            Arc::new(
                Event::new("X")
                    .with_field("k", Value::Int(k))
                    .with_field("v", Value::Int(v)),
            )
        };
        // `k == base.k and v > x.v`, base naming an earlier step.
        let pred = Predicate::And(
            Box::new(Predicate::CompareRef {
                field: "k".into(),
                op: CompareOp::Eq,
                ref_alias: "base".into(),
                ref_field: "k".into(),
            }),
            Box::new(Predicate::CompareRef {
                field: "v".into(),
                op: CompareOp::Gt,
                ref_alias: "x".into(),
                ref_field: "v".into(),
            }),
        );
        let mut captured = FxHashMap::default();
        captured.insert("base".to_string(), point(1, 100));

        let rising = [point(1, 1), point(1, 2), point(1, 3)];
        assert!(evaluate_deferred_predicate(
            &pred,
            &rising,
            Some("x"),
            &captured,
            None
        ));
        let falling = [point(1, 3), point(1, 2)];
        assert!(!evaluate_deferred_predicate(
            &pred,
            &falling,
            Some("x"),
            &captured,
            None
        ));
    }

    /// A cap far above the number of combinations is not a truncation either.
    #[test]
    fn a_cap_that_is_never_reached_is_not_a_truncation() {
        let mut run = run_with(3);
        let results = enumerate_with_filter(&mut run, 10_000, None);

        assert_eq!(results.len(), 7);
        assert!(results.iter().all(|r| !r.enumeration_truncated));
    }
}
