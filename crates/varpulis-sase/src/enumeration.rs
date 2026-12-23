//! SIGMOD 2014: Deferred predicate enumeration

use std::sync::Arc;

use rustc_hash::FxHashMap;

use super::kleene::{Combination, KleeneCapture};
use super::predicate::eval_predicate;
use super::run::Run;
use super::types::{MatchResult, Predicate, SharedEvent};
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

/// The matches of a run, one for each combination of the events its closures
/// list ([`KleeneCapture::matches`]): the product of the subsets of each. A
/// closure's deferred predicate leaves out those it refuses.
///
/// A subset's match reads its own events (`count(b)`, `sum(b.x)`): the
/// closures' other events leave its stack, and every other entry stays where
/// it is. `max_results` bounds the matches, whatever the number of closures:
/// past it, each match says that others were left out.
pub(crate) fn enumerate_with_filter(
    run: &mut Run,
    max_results: usize,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Vec<MatchResult> {
    let mut results = Vec::new();
    let Some(capture) = run.kleene_capture.take() else {
        return results;
    };
    // Every enumerated subset comes out of the same (possibly truncated)
    // capture, so they all carry the same truncation count.
    let kleene_truncated = capture.truncated();
    let places: Vec<_> = run
        .stack
        .iter()
        .map(|entry| capture.place_of(&entry.event))
        .collect();
    let mut matches = capture.matches();
    let mut stopped_early = false;
    while let Some(combination) = matches.next() {
        if !holds_together(&capture, &combination, &run.captured, evaluator) {
            continue;
        }
        let mut captured = run.captured.clone();
        for (closure, event) in capture.taken(&combination) {
            if let Some(alias) = closure {
                captured.insert(alias.to_string(), Arc::clone(event));
            }
        }
        let is_taken = |place: &Option<(usize, u32)>| {
            place.is_none_or(|(closure, place)| combination[closure].contains(&place))
        };
        let stack = run.stack.iter().zip(&places);
        results.push(MatchResult {
            completed_at: None,
            captured,
            stack: stack
                .filter(|(_, place)| is_taken(place))
                .map(|(entry, _)| entry.clone())
                .collect(),
            duration: run.started_at.elapsed(),
            kleene_truncated,
            unlisted: 0,
            enumeration_truncated: false,
        });
        if results.len() >= max_results {
            // Stopping at the cap is only a truncation if something was
            // left unexplored. Hitting it on the last combination dropped
            // nothing, and saying otherwise would put a warning on a
            // complete answer. Whether a deferred predicate would have taken
            // any of those left is exactly the thing that is now unknown,
            // which is why the flag reports "we stopped looking" rather than
            // a count of what was missed.
            stopped_early = matches.next().is_some();
            break;
        }
    }
    if stopped_early {
        for r in &mut results {
            r.enumeration_truncated = true;
        }
    }
    results
}

/// Whether `combination` passes the capture's deferred predicate, if it has
/// one. It is the predicate of the closure that made the capture, the first:
/// it judges that closure's events, one after the other.
fn holds_together(
    capture: &KleeneCapture,
    combination: &Combination,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let Some(predicate) = &capture.deferred_predicate else {
        return true;
    };
    let alias = capture.first_alias();
    let events: Vec<SharedEvent> = capture
        .taken(combination)
        .filter(|(closure, _)| *closure == alias)
        .map(|(_, event)| Arc::clone(event))
        .collect();
    evaluate_deferred_predicate(predicate, &events, alias, captured, evaluator)
}

#[cfg(test)]
mod tests {
    use varpulis_core::{Event, Value};

    use super::*;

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

    /// A run whose stack is an event 100, then the events of each closure
    /// of `closures`, each under its alias.
    fn run_of(closures: &[(&str, &[usize])]) -> Run {
        let mut run = Run::new(0);
        run.push(ev(100), Some("a".into()));
        let mut kc = KleeneCapture::new();
        for (alias, events) in closures {
            for &i in *events {
                let e = ev(i);
                run.push(Arc::clone(&e), Some((*alias).into()));
                kc.extend(e, Some((*alias).into()));
            }
        }
        run.kleene_capture = Some(Box::new(kc));
        run
    }

    /// The events each match holds, in the order of its stack.
    fn held(matches: &[MatchResult]) -> Vec<Vec<i64>> {
        let events = |m: &MatchResult| {
            let of = |entry: &crate::StackEntry| entry.event.get("i").and_then(Value::as_int);
            m.stack.iter().filter_map(of).collect()
        };
        matches.iter().map(events).collect()
    }

    /// With two closures, `A -> all B -> all C`, a match takes a non-empty
    /// subset of each: the matches are the product of their subsets, those
    /// of the last closure changing first, each closure's in the order they
    /// come alone. A subset that takes nothing from one closure is none.
    /// Each closure's alias is the last event of its own subset.
    #[test]
    fn a_match_takes_a_subset_of_each_closure() {
        let (b, c) = (("b", &[1, 2][..]), ("c", &[11, 12, 13][..]));
        let alone = |closure| {
            let matches = enumerate_with_filter(&mut run_of(&[closure]), 100, None);
            held(&matches)
        };
        let (of_b, of_c) = (alone(b), alone(c));
        assert_eq!((of_b.len(), of_c.len()), (3, 7));
        let matches = enumerate_with_filter(&mut run_of(&[b, c]), 100, None);
        let mut expected = Vec::new();
        for of_b in &of_b {
            for of_c in &of_c {
                expected.push([&of_b[..], &of_c[1..]].concat());
            }
        }
        assert_eq!(held(&matches), expected);
        for (m, held) in matches.iter().zip(&expected) {
            let last = |alias: &str| m.captured[alias].get("i").and_then(Value::as_int);
            let of_b = held.iter().rfind(|i| **i < 11);
            assert_eq!(
                [last("b"), last("c")],
                [of_b.copied(), held.last().copied()]
            );
        }
    }

    /// Two closures of twenty events have 2^40 combinations, of which the
    /// matches are the first: each is found where the one before it was, and
    /// none that leaves a closure out is walked.
    #[test]
    fn the_first_matches_of_two_full_closures_take_no_walk() {
        let of: Vec<usize> = (0..20).collect();
        let mut run = run_of(&[("b", &of), ("c", &of)]);
        let matches = enumerate_with_filter(&mut run, 10_000, None);
        assert_eq!(matches.len(), 10_000);
        assert!(matches.iter().all(|m| m.enumeration_truncated));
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
    /// `kleene_truncated` reports events a closure does not list. This reports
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
