//! Run advancement logic (hot path)

use std::sync::Arc;

use varpulis_core::Value;

use super::and_op::{AndConfig, AndOption, AndState, NegationInfo};
use super::enumeration::enumerate_with_filter;
use super::kleene::{KleeneCapture, KleeneLimits};
use super::negation::NegationConstraint;
use super::nfa::{Nfa, State, StateType};
use super::predicate::{
    eval_predicate, event_matches_state, expr_references_alias, note_without_value,
    predicate_references_alias, predicate_value, predicate_verdict, quietly, takes,
};
use super::types::{CompareOp, Predicate, StackEntry};

/// Whether `prev` carries every field the condition reads through `alias`:
/// a closure's first event then reads its condition with the alias bound to
/// `prev`, and otherwise in three values ([`step_takes`]).
fn prev_event_has_referenced_fields(
    pred: &Predicate,
    prev: &varpulis_core::Event,
    alias: &str,
) -> bool {
    match pred {
        Predicate::CompareRef {
            ref_alias,
            ref_field,
            ..
        } => ref_alias != alias || prev.get(ref_field).is_some(),
        Predicate::And(l, r) | Predicate::Or(l, r) => {
            prev_event_has_referenced_fields(l, prev, alias)
                && prev_event_has_referenced_fields(r, prev, alias)
        }
        Predicate::Not(inner) => prev_event_has_referenced_fields(inner, prev, alias),
        // Every field the expression reads from the alias; `timestamp` is
        // always there (the event's time when it has no such field).
        Predicate::Expr(expr) => {
            let mut present = true;
            super::predicate::alias_reads(expr, alias, &mut |field| {
                if let Some(field) = field {
                    present &= field == "timestamp" || prev.get(field).is_some();
                }
            });
            present
        }
        Predicate::Compare { .. } => true,
    }
}

/// Whether a closure takes its first event when the alias its condition
/// reads has nothing to compare with: the event is taken unless the
/// condition is false whatever the alias would hold, read in three values
/// ([`first_entry_verdict`]). When a part without a value made it false,
/// the event is noted ([`note_without_value`]). In
/// `(v > x.v * 1.1 and ok == 1) or flag == 2`, an event with `ok == 0` and
/// `flag == 1` is not taken, nor is one without `v` and with `flag == 1`.
pub(crate) fn takes_on_first_entry(
    pred: &Predicate,
    event: &varpulis_core::Event,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    alias: &str,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let (truth, without_value) =
        first_entry_verdict(pred, event, captured, alias, evaluator, Reading::Condition);
    if without_value {
        note_without_value();
    }
    truth != Some(false)
}

/// A part's value in [`first_entry_verdict`]: true, false or unknown
/// (`None`), and whether a part without a value made it false.
type Verdict = (Option<bool>, bool);

/// A part false for want of a value; read for its value, a part without
/// one.
const WITHOUT_VALUE: Verdict = (Some(false), true);

/// A part that reads the alias, whose value turns on what the alias holds.
const UNKNOWN: Verdict = (None, false);

/// How the evaluator reads a part, and [`first_entry_verdict`] with it.
#[derive(Clone, Copy)]
enum Reading {
    /// As the top of a step's condition (the evaluator's `filter_verdict`):
    /// an `and` or an `or` that an operand without a value decides is false
    /// for want of a value.
    Condition,
    /// For its value, as the evaluator reads an `if`'s condition and
    /// branches and the operand of a `not`: `and`, `or` and `xor` always
    /// have one there, an operand without a value counting as false.
    Value,
}

/// [`takes_on_first_entry`]'s reading, once, in the condition's order, each
/// part in the context the evaluator reads it in ([`Reading`]).
///
/// A part that does not read the alias is read as a step reads it
/// ([`predicate_verdict`]), or by its value ([`predicate_value`]): `true`,
/// `false`, or no value for anything else. An operator that reads the
/// alias has no value whatever the alias holds when the evaluator gives it
/// none for an operand without a value, or for a `null` one
/// ([`has_no_value`]): `v > x.v` has none for an event without `v` or whose
/// `v` is `null`, and is false for want of one. Any other part that reads
/// the alias is unknown, and counts nothing.
///
/// `and` stops at its first false operand and `or` at its first true one,
/// unknown operands left behind; read for their value, they have one. `not`
/// reads its operand for its value, and turns true into false, and false or
/// no value into true. An `if` reads its condition and its branches for
/// their value: a condition true or false picks its branch, one without a
/// value gives the `if` none, and under an unknown one the `if` is what both
/// branches are when they agree, and unknown otherwise.
fn first_entry_verdict(
    pred: &Predicate,
    event: &varpulis_core::Event,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    alias: &str,
    evaluator: Option<&dyn ExprEvaluator>,
    reading: Reading,
) -> Verdict {
    use varpulis_core::ast::{BinOp, Expr, UnaryOp};
    if pred.as_inherited().is_some() || !predicate_references_alias(pred, alias) {
        return match reading {
            Reading::Condition => {
                let (holds, without_value) = predicate_verdict(pred, event, captured, evaluator);
                (Some(holds), without_value)
            }
            Reading::Value => predicate_value(pred, event, captured, evaluator)
                .map_or(WITHOUT_VALUE, |holds| (Some(holds), false)),
        };
    }
    let part =
        |p: &Predicate, reading| first_entry_verdict(p, event, captured, alias, evaluator, reading);
    let sub = |e: &Expr, reading| part(&Predicate::Expr(Box::new(e.clone())), reading);
    // Read for its value, an `and` or an `or` has one.
    let logical = |(truth, without_value): Verdict| match reading {
        Reading::Condition => (truth, without_value),
        Reading::Value => (truth, false),
    };
    match pred {
        Predicate::And(l, r) => logical(both(part(l, reading), || part(r, reading))),
        Predicate::Or(l, r) => logical(either(part(l, reading), || part(r, reading))),
        Predicate::Not(inner) => negated(part(inner, Reading::Value)),
        Predicate::Expr(expr) => match expr.as_ref() {
            Expr::Binary {
                op: BinOp::And,
                left,
                right,
            } => logical(both(sub(left, reading), || sub(right, reading))),
            Expr::Binary {
                op: BinOp::Or,
                left,
                right,
            } => logical(either(sub(left, reading), || sub(right, reading))),
            Expr::Unary {
                op: UnaryOp::Not,
                expr: inner,
            } => negated(sub(inner, Reading::Value)),
            Expr::If {
                cond,
                then_branch,
                else_branch,
            } => match sub(cond, Reading::Value) {
                (Some(true), _) => sub(then_branch, Reading::Value),
                (Some(false), false) => sub(else_branch, Reading::Value),
                (Some(false), true) => WITHOUT_VALUE,
                // Under an unknown condition, a part without a value made
                // both branches false only when it did in each.
                (None, _) => {
                    let then = sub(then_branch, Reading::Value);
                    let other = sub(else_branch, Reading::Value);
                    if then.0 == other.0 {
                        (then.0, then.1 && other.1)
                    } else {
                        UNKNOWN
                    }
                }
            },
            _ if has_no_value(expr, event, captured, alias, evaluator) => WITHOUT_VALUE,
            _ => UNKNOWN,
        },
        // `v > x.v` has no value for an event without `v`, and an ordering
        // has none for an event whose `v` is `null`, whatever the alias
        // holds: `truth` (predicate.rs) gives `Missing` without the field,
        // and `compare` gives it for an ordering with `null`, which
        // `values_compare` does not order.
        Predicate::CompareRef { field, op, .. } => match event.get(field) {
            None => WITHOUT_VALUE,
            Some(Value::Null)
                if matches!(
                    op,
                    CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge
                ) =>
            {
                WITHOUT_VALUE
            }
            Some(_) => UNKNOWN,
        },
        // A comparison with a literal reads no alias: read above.
        _ => UNKNOWN,
    }
}

/// Whether `expr`, which reads the alias, has no value whatever the alias
/// holds, as the evaluator reads it. An operator other than `and`, `or`,
/// `xor`, `is` and `not` has none when an operand has none, and an
/// ordering, an arithmetic or a bit operator has none when an operand is
/// `null`. An operand that does not read the alias is read without counting
/// anything (`v` for an event without `v` has no value); one that reads it
/// has none when it is such a part without a value (`v - x.v`). Without an
/// evaluator, an operand's value cannot be read.
fn has_no_value(
    expr: &varpulis_core::ast::Expr,
    event: &varpulis_core::Event,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    alias: &str,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    use varpulis_core::ast::{BinOp, Expr, UnaryOp};
    // The evaluator's generic arms (`eval_inner` in the runtime's
    // evaluator.rs) read every operand first and have no value when one has
    // none: `Expr::Binary` (`let left_val = eval_ref(left, ..)?;`, then
    // `right`) and `Expr::Unary` (`let val = eval_ref(inner, ..)?;`).
    // `and`, `or`, `xor`, `is` and `not` have arms of their own, which give
    // a value without one. An operator added later falls where those arms
    // put it.
    let (first, second, null_gives_none) = match expr {
        Expr::Binary { op, left, right }
            if !matches!(op, BinOp::And | BinOp::Or | BinOp::Xor | BinOp::Is) =>
        {
            (left.as_ref(), Some(right.as_ref()), none_with_null(*op))
        }
        // `arith::negate` and `arith::bit_not` give `null` no value.
        Expr::Unary { op, expr: operand } if !matches!(op, UnaryOp::Not) => (
            operand.as_ref(),
            None,
            matches!(op, UnaryOp::Neg | UnaryOp::BitNot),
        ),
        _ => return false,
    };
    let without_value = |operand: &Expr| {
        if expr_references_alias(operand, alias) {
            has_no_value(operand, event, captured, alias, evaluator)
        } else {
            evaluator.is_some_and(|eval| match eval.eval_uncounted(operand, event, captured) {
                None => true,
                Some(Value::Null) => null_gives_none,
                Some(_) => false,
            })
        }
    };
    without_value(first) || second.is_some_and(without_value)
}

/// Whether `op` has no value when an operand is `null`, whatever the other
/// holds. The evaluator's `binary` (evaluator.rs) orders two numbers, two
/// strings, two timestamps or two durations and nothing else, and gives
/// the arithmetic and bit operators to `varpulis_core::arith::binary`,
/// which combines nothing with `null`. `==` and `!=` have a value with
/// `null`, and so may `in` and `not in`: `null in [x.k, 2]` turns on `x.k`.
fn none_with_null(op: varpulis_core::ast::BinOp) -> bool {
    use varpulis_core::ast::BinOp;
    matches!(
        op,
        BinOp::Lt
            | BinOp::Le
            | BinOp::Gt
            | BinOp::Ge
            | BinOp::Add
            | BinOp::Sub
            | BinOp::Mul
            | BinOp::Div
            | BinOp::Mod
            | BinOp::Pow
            | BinOp::BitAnd
            | BinOp::BitOr
            | BinOp::BitXor
            | BinOp::Shl
            | BinOp::Shr
    )
}

/// `left and right` in three values: `right` is read only when `left` is
/// not false.
fn both(left: Verdict, right: impl FnOnce() -> Verdict) -> Verdict {
    if left.0 == Some(false) {
        return left;
    }
    let right = right();
    match (left.0, right.0) {
        (Some(true), _) | (_, Some(false)) => right,
        _ => UNKNOWN,
    }
}

/// `left or right` in three values: `right` is read only when `left` is
/// not true. When both are false and one of them for want of a value, the
/// `or` is false for want of a value, as a step's `or` is.
fn either(left: Verdict, right: impl FnOnce() -> Verdict) -> Verdict {
    if left.0 == Some(true) {
        return left;
    }
    let right = right();
    match (left.0, right.0) {
        (_, Some(true)) => right,
        (Some(false), Some(false)) => (Some(false), left.1 || right.1),
        _ => UNKNOWN,
    }
}

/// `not part`, its operand read for its value, in three values. A part
/// without a value makes `not` true, as in a step's condition.
fn negated((truth, _): Verdict) -> Verdict {
    (truth.map(|holds| !holds), false)
}
use super::run::{OrFamily, Run};
use super::types::{EmissionMode, MatchResult, SelectionStrategy, SharedEvent};
use crate::clock::Timestamp;
use crate::ExprEvaluator;

/// Number of events this run's Kleene closure matched but had to drop at the
/// cap. Zero when the closure never filled up (the overwhelming majority) and
/// when there is no closure at all.
fn kleene_truncated_count(run: &Run) -> u32 {
    run.kleene_capture.as_ref().map_or(0, |kc| kc.truncated)
}

#[derive(Debug)]
#[allow(dead_code)]
pub(crate) enum RunAdvanceResult {
    Continue,
    Complete(MatchResult),
    /// For `Each` mode: emit a result but keep the run active for more matches
    CompleteAndContinue(MatchResult),
    /// `Subsets` mode: enumerate all subsets of the Kleene capture as separate
    /// matches via the ZDD (or filtered by a deferred predicate).
    CompleteMulti(Vec<MatchResult>),
    /// Run finished without producing a final match. Used by `Each` mode when
    /// a terminator transitions the NFA to Accept after Kleene events were
    /// already emitted during accumulation — emitting again at the terminator
    /// would duplicate.
    Drained,
    Invalidate,
    NoMatch,
}

// Free functions to avoid borrow checker issues

/// Enter any negated step that immediately follows the run's current state.
///
/// A negated step is entered by *arriving at it*, not by consuming an event —
/// "B did not follow" is decided by time passing, and time passing produces no
/// event to advance on. The constraint used to be registered inside the
/// transition loop, which only runs when the next event arrives, so a run
/// waiting for an absence sat at the preceding state with no pending negation
/// and was discarded by the deadline sweep. The absence could never be
/// observed, because observing it required the very event whose non-arrival
/// was the point.
///
/// Returns true when a negation was entered.
pub(crate) fn enter_negation_if_next(nfa: &Nfa, run: &mut Run) -> bool {
    watch_absence_after_closure(nfa, run);
    let transitions = &nfa.states[run.current_state].transitions;
    let Some(&next_id) = transitions
        .iter()
        .find(|&&t| nfa.states[t].negation_info.is_some())
    else {
        return false;
    };
    watch_negations(nfa, run, next_id);
    run.current_state = next_id;
    true
}

/// Whether the negated step `info` belongs to has another step after it
/// (`A -> NOT B -> C`), rather than ending the pattern (`A -> NOT B`).
pub(crate) fn negation_in_middle(nfa: &Nfa, info: &NegationInfo) -> bool {
    nfa.states[info.continue_state].state_type != StateType::Accept
}

/// Whether only negated steps follow the negated step `info` to the end of
/// the pattern: `A -> NOT B`, and `A -> NOT B -> NOT C`, where B cancels the
/// run until the deadline that completes it, as C does.
pub(crate) fn negation_ends_pattern(nfa: &Nfa, info: &NegationInfo) -> bool {
    let next = &nfa.states[info.continue_state];
    if next.state_type == StateType::Accept {
        return true;
    }
    next.epsilon_transitions.is_empty()
        && !next.transitions.is_empty()
        && next.transitions.iter().all(|&t| {
            nfa.states[t]
                .negation_info
                .as_ref()
                .is_some_and(|info| negation_ends_pattern(nfa, info))
        })
}

/// The constraint a run watches for the negated step `info`.
///
/// A negated step in the middle of the pattern holds until the run takes
/// the step after it, and has no deadline of its own: the run's `within`
/// still ends the run, but nothing completes at it. A trailing negated step
/// is completed by the run's deadline.
fn constraint_for(nfa: &Nfa, info: &NegationInfo, run: &Run) -> NegationConstraint {
    let until_next = negation_in_middle(nfa, info);
    NegationConstraint {
        forbidden_type: info.forbidden_type.clone(),
        predicate: info.predicate.clone(),
        deadline: if until_next { None } else { run.deadline },
        event_time_deadline: if until_next {
            None
        } else {
            run.event_time_deadline
        },
        next_state: info.continue_state,
        until_next,
    }
}

/// Attach the constraint of the negated step `neg_id`, and of every negated
/// step right after it (`A -> NOT B -> NOT C -> D` forbids both B and C
/// until D), unless the run already watches it.
pub(crate) fn watch_negations(nfa: &Nfa, run: &mut Run, neg_id: usize) {
    // A run that watches no absence begins now, from its latest event
    // (H45). One attached while it watches others is watched from their
    // earlier time: it sees more, never less.
    if run.pending_negations.is_empty() {
        run.absences_from = run.latest_event_time;
    }
    let mut todo = vec![neg_id];
    while let Some(id) = todo.pop() {
        let Some(info) = nfa.states[id].negation_info.as_ref() else {
            continue;
        };
        if run
            .pending_negations
            .iter()
            .any(|n| n.next_state == info.continue_state)
        {
            continue;
        }
        let constraint = constraint_for(nfa, info, run);
        let until_next = constraint.until_next;
        run.pending_negations.push(constraint);
        if until_next {
            todo.extend(
                nfa.states[info.continue_state]
                    .transitions
                    .iter()
                    .copied()
                    .filter(|&t| nfa.states[t].negation_info.is_some()),
            );
        }
    }
}

/// `A -> all B -> NOT C`: the absence of C is watched from the closure's
/// first event on, while the run stays in the closure to take more B. The
/// run is not moved to the negated step, which would end the closure; the
/// constraint alone forbids C, and its deadline completes the match.
/// `A -> all B -> NOT C -> D` watches C the same way, until D ends the
/// closure.
///
/// A negated step after a closure used to be reached only through the
/// closure's epsilon exit, by the first event that was not a B. That moved
/// the run onto the negated step without its constraint, holding that event
/// on its stack, and no deadline could complete it.
pub(crate) fn watch_absence_after_closure(nfa: &Nfa, run: &mut Run) {
    let state = &nfa.states[run.current_state];
    if !(state.state_type == StateType::Kleene && state.self_loop) {
        return;
    }
    for &eps_id in &state.epsilon_transitions {
        for &next_id in &nfa.states[eps_id].transitions {
            if nfa.states[next_id].negation_info.is_some() {
                watch_negations(nfa, run, next_id);
            }
        }
    }
}

/// What advancing a run did besides the run itself: the copies it forked
/// into the alternatives of an `or`, each with the `seq` of the run it was
/// copied from, and the `or` families one of whose members just left the
/// `or`. The engine ends the other members.
#[derive(Debug, Default)]
pub(crate) struct OrEffects {
    pub forks: Vec<(Run, u64)>,
    pub left: Vec<OrLeft>,
}

/// A member leaving its `or` family's `or`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OrLeft {
    pub family: u64,
    /// The member's [`Run::seq`].
    pub seq: u64,
    /// The member's [`OrFamily::rank`]: on a tie, the lowest wins.
    pub rank: usize,
}

impl OrEffects {
    /// Whether advancing produced nothing for the engine to do.
    pub fn is_empty(&self) -> bool {
        self.forks.is_empty() && self.left.is_empty()
    }
}

#[allow(dead_code)]
pub(crate) fn advance_run(
    nfa: &Nfa,
    strategy: SelectionStrategy,
    run: &mut Run,
    event: &varpulis_core::Event,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
) -> RunAdvanceResult {
    // Legacy wrapper — defaults to Each emission for compatibility with old tests
    advance_run_shared(
        nfa,
        strategy,
        run,
        Arc::new(event.clone()),
        limits,
        Timestamp::now(),
        evaluator,
        EmissionMode::Each,
        &mut OrEffects::default(),
    )
}

/// Complete a run, dispatching on the engine's emission mode.
///
/// - **Each**: matches were already emitted via `CompleteAndContinue` during
///   Kleene accumulation. The terminator should not produce another match;
///   return `Drained` so the caller drops the run silently.
/// - **Longest**: emit a single `Complete` with the longest captured sequence.
/// - **Subsets**: enumerate all non-empty subsets of the Kleene capture and
///   return `CompleteMulti`. This is the SASE+ paper-correct STAM verbose
///   output mode.
///
/// A deferred predicate (Expr-based cross-event constraint) forces enumeration
/// regardless of mode, because the predicate can only be evaluated against
/// concrete event combinations.
fn complete_run(
    run: &mut Run,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
    mode: EmissionMode,
    nfa: &Nfa,
) -> RunAdvanceResult {
    // Only a closure that ends the pattern emits while it accumulates.
    let emitted_while_accumulating = nfa.has_final_kleene();
    // Deferred predicate forces enumeration regardless of mode.
    if let Some(ref kc) = run.kleene_capture {
        if kc.deferred_predicate.is_some() {
            return RunAdvanceResult::CompleteMulti(enumerate_with_filter(
                run,
                limits.max_results,
                evaluator,
            ));
        }
    }

    let has_kleene_capture = run.kleene_capture.is_some();

    match mode {
        // Each mode: if a Kleene was active, matches were already emitted via
        // CompleteAndContinue during accumulation — drain silently to avoid
        // duplicating. If there was no Kleene (regular sequence pattern),
        // emit the single final match normally.
        // Only a closure that ends the pattern emits while it accumulates;
        // after `A -> all B -> C` the match exists once C has arrived, and
        // it is emitted then, once per closure event.
        EmissionMode::Each if has_kleene_capture && emitted_while_accumulating => {
            RunAdvanceResult::Drained
        }
        EmissionMode::Each if has_kleene_capture => {
            RunAdvanceResult::CompleteMulti(each_closure_event(run, nfa.followed_closure_alias()))
        }
        EmissionMode::Each => RunAdvanceResult::Complete(MatchResult {
            completed_at: None,
            kleene_truncated: kleene_truncated_count(run),
            enumeration_truncated: false,
            captured: std::mem::take(&mut run.captured),
            stack: std::mem::take(&mut run.stack),
            duration: run.started_at.elapsed(),
        }),
        // Subsets mode: enumerate all non-empty subsets of the Kleene capture
        // (paper-correct STAM verbose). For non-Kleene patterns, single match.
        EmissionMode::Subsets if has_kleene_capture => RunAdvanceResult::CompleteMulti(
            enumerate_with_filter(run, limits.max_results, evaluator),
        ),
        EmissionMode::Subsets => RunAdvanceResult::Complete(MatchResult {
            completed_at: None,
            kleene_truncated: kleene_truncated_count(run),
            enumeration_truncated: false,
            captured: std::mem::take(&mut run.captured),
            stack: std::mem::take(&mut run.stack),
            duration: run.started_at.elapsed(),
        }),
        // Longest mode: single emit with the last/longest captured sequence.
        EmissionMode::Longest => RunAdvanceResult::Complete(MatchResult {
            completed_at: None,
            kleene_truncated: kleene_truncated_count(run),
            enumeration_truncated: false,
            captured: std::mem::take(&mut run.captured),
            stack: std::mem::take(&mut run.stack),
            duration: run.started_at.elapsed(),
        }),
    }
}

/// The matches a run gives when its `within` elapses. A closure that ends
/// the pattern (`A -> all B`) has then taken every event it will, so its run
/// is a match, not a partial one: under `.each()` it emitted one match per
/// event as it took them, and under `.longest()` and `.subsets()` its match
/// comes out now. Any other run that time ends gives none.
pub(crate) fn complete_at_deadline(
    nfa: &Nfa,
    run: &mut Run,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
    mode: EmissionMode,
) -> Vec<MatchResult> {
    let state = &nfa.states[run.current_state];
    let final_closure =
        state.state_type == StateType::Kleene && state.self_loop && state.has_epsilon_to_accept;
    if mode == EmissionMode::Each || run.invalidated || !final_closure {
        return Vec::new();
    }
    match complete_run(run, limits, evaluator, mode, nfa) {
        RunAdvanceResult::Complete(m) => vec![m],
        RunAdvanceResult::CompleteMulti(ms) => ms,
        _ => Vec::new(),
    }
}

/// `.each()` for a closure followed by another step (`A -> all B -> C`): one
/// match per closure event, emitted when the pattern completes, each with the
/// closure as it stood at that event (so `count(b)` is 1, 2, ... n) and every
/// step after it. It used to emit these while the closure accumulated, before
/// C had arrived or whether it ever would.
///
/// The closure's alias comes from the NFA, not from the capture: a capture
/// restored from a snapshot does not carry it, and a restored run must emit
/// what the live one would have.
fn each_closure_event(run: &mut Run, closure_alias: Option<&str>) -> Vec<MatchResult> {
    let alias = closure_alias.map(str::to_string);
    let kleene_truncated = kleene_truncated_count(run);
    let duration = run.started_at.elapsed();
    let stack = std::mem::take(&mut run.stack);
    let captured = std::mem::take(&mut run.captured);
    let closure: Vec<usize> = match &alias {
        Some(a) => stack
            .iter()
            .enumerate()
            .filter(|(_, e)| e.alias.as_deref() == Some(a.as_str()))
            .map(|(i, _)| i)
            .collect(),
        None => Vec::new(),
    };
    let (Some(alias), false) = (alias, closure.is_empty()) else {
        return vec![MatchResult {
            completed_at: None,
            kleene_truncated,
            enumeration_truncated: false,
            captured,
            stack,
            duration,
        }];
    };
    closure
        .iter()
        .map(|&upto| {
            let stack_upto: Vec<StackEntry> = stack
                .iter()
                .enumerate()
                .filter(|(i, e)| e.alias.as_deref() != Some(alias.as_str()) || *i <= upto)
                .map(|(_, e)| e.clone())
                .collect();
            let mut captured_upto = captured.clone();
            captured_upto.insert(alias.clone(), Arc::clone(&stack[upto].event));
            MatchResult {
                completed_at: None,
                kleene_truncated,
                enumeration_truncated: false,
                captured: captured_upto,
                stack: stack_upto,
                duration,
            }
        })
        .collect()
}

/// PERF-01: Optimized version that takes SharedEvent to avoid redundant cloning.
///
/// Takes the resolved `EmissionMode` from the engine; this controls whether
/// Kleene events emit `CompleteAndContinue` (Each), accumulate silently
/// (Longest), or accumulate into the ZDD for later subset enumeration (Subsets).
///
/// Copies forked into the alternatives of an `or`, and the `or` families
/// the run left, go to `effects`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn advance_run_shared(
    nfa: &Nfa,
    strategy: SelectionStrategy,
    run: &mut Run,
    event: SharedEvent,
    limits: KleeneLimits,
    now: Timestamp,
    evaluator: Option<&dyn ExprEvaluator>,
    mode: EmissionMode,
    effects: &mut OrEffects,
) -> RunAdvanceResult {
    let before = run.current_state;
    let result = advance_inner(
        nfa, strategy, run, event, limits, now, evaluator, mode, effects,
    );
    // The run took an event stamped at or before one a `.not()` clause let
    // pass (`Run::let_pass`): that event is inside the run, which is
    // cancelled, whatever the step completed.
    if run.invalidated {
        return RunAdvanceResult::Invalidate;
    }
    if run.current_state != before && !run.or_families.is_empty() {
        // Past the `or` it was at, the run starts no more alternatives.
        for m in &mut run.or_families {
            m.forked.clear();
        }
        leave_or_families(nfa, run, &mut effects.left);
    }
    result
}

/// Drop the run's memberships of the `or`s it has just left, recording
/// them in `left`.
fn leave_or_families(nfa: &Nfa, run: &mut Run, left: &mut Vec<OrLeft>) {
    if run.or_families.is_empty() {
        return;
    }
    let (state, seq) = (run.current_state, run.seq);
    run.or_families.retain(|m| {
        let gone = nfa.or_groups[m.group].is_left_at(state);
        if gone {
            left.push(OrLeft {
                family: m.family,
                seq,
                rank: m.rank,
            });
        }
        !gone
    });
}

#[allow(clippy::too_many_arguments)]
fn advance_inner(
    nfa: &Nfa,
    strategy: SelectionStrategy,
    run: &mut Run,
    event: SharedEvent,
    limits: KleeneLimits,
    now: Timestamp,
    evaluator: Option<&dyn ExprEvaluator>,
    mode: EmissionMode,
    effects: &mut OrEffects,
) -> RunAdvanceResult {
    let current_state = &nfa.states[run.current_state];

    // NEG-01: Check if event violates any pending negation constraints.
    //
    // An absence in the middle of the pattern (`A -> NOT B -> C`) covers the
    // gap up to the step after it, not that step: the event that takes it
    // closes the gap and is not inside it, even when the forbidden filter
    // fits it too (`A -> NOT B -> B where key == 1`). Such an event is
    // offered to the step after the absence first, and cancels the run only
    // if it does not take it.
    let mut inside_gap = false;
    for neg in &run.pending_negations {
        if neg.is_violated_by(&event, &run.captured, evaluator) {
            if !neg.until_next {
                return RunAdvanceResult::Invalidate;
            }
            inside_gap = true;
        }
    }
    if inside_gap {
        let ctx = Step {
            nfa,
            event: &event,
            limits,
            now,
            evaluator,
            mode,
        };
        // Copies an `or` forked took the event into an alternative; the run
        // they came from did not take it, and the event falls in its gap.
        return match leave_absence(&ctx, run, effects) {
            Followed::Moved(result) => result,
            Followed::Forked | Followed::Nothing => RunAdvanceResult::Invalidate,
        };
    }

    // AND-01: Handle AND states specially
    if current_state.state_type == StateType::And {
        return match offer_to_and(nfa, run, run.current_state, &event, now, limits, evaluator) {
            AndOffer::Completed => finish_and(nfa, run, limits, evaluator, mode),
            AndOffer::Taken => RunAdvanceResult::Continue,
            AndOffer::Refuted => RunAdvanceResult::Invalidate,
            AndOffer::NotTaken => match strategy {
                SelectionStrategy::StrictContiguous => RunAdvanceResult::Invalidate,
                _ => RunAdvanceResult::NoMatch,
            },
        };
    }

    // NEG-01: a run at a negated step. A forbidden event has invalidated it
    // above. At a trailing step the run waits for its deadline; at a step in
    // the middle of the pattern it is open to the steps after it, and the
    // first one it takes ends the absence.
    if current_state.state_type == StateType::Negation {
        let in_middle = current_state
            .negation_info
            .as_ref()
            .is_some_and(|info| negation_in_middle(nfa, info));
        if !in_middle {
            return RunAdvanceResult::NoMatch;
        }
        let ctx = Step {
            nfa,
            event: &event,
            limits,
            now,
            evaluator,
            mode,
        };
        return match follow_past_negation(&ctx, run, run.current_state, effects) {
            Followed::Moved(result) => result,
            Followed::Forked => forked_result(strategy),
            Followed::Nothing => match strategy {
                SelectionStrategy::StrictContiguous => RunAdvanceResult::Invalidate,
                _ => RunAdvanceResult::NoMatch,
            },
        };
    }

    // Check if we're at an accept state
    if current_state.state_type == StateType::Accept {
        return complete_run(run, limits, evaluator, mode, nfa);
    }

    // KLEENE SELF-LOOP: accumulate additional events matching the Kleene state.
    // The first event enters via the transitions loop, which reads the
    // closure's condition once (`step_takes`) and captures the closure's
    // alias; subsequent events match here, the condition reading the event
    // captured under it.
    let kleene_matches =
        current_state.state_type == StateType::Kleene && current_state.self_loop && {
            debug_assert!(
                current_state
                    .alias
                    .as_ref()
                    .is_none_or(|a| run.captured.contains_key(a.as_str())),
                "a run at a closure's self-loop has captured the closure's alias"
            );
            event_matches_state(nfa, &event, current_state, &run.captured, evaluator)
        };
    if kleene_matches {
        // Safety: check Kleene cap before accumulating (prevents 2^n blowup).
        // Record the drop — see `KleeneCapture::truncated`. Silence here is what
        // turned a bounded closure into a wrong answer.
        if let Some(ref mut kc) = run.kleene_capture {
            if kc.next_var >= limits.max_events {
                kc.truncated = kc.truncated.saturating_add(1);
                if kc.truncated == 1 {
                    tracing::warn!(
                        cap = limits.max_events,
                        alias = current_state.alias.as_deref().unwrap_or("<unnamed>"),
                        "Kleene closure reached its event cap; further matching events are \
                         dropped from this run and the emitted match carries \
                         `_kleene_truncated` with the number dropped"
                    );
                }
                return RunAdvanceResult::Continue;
            }
        }

        // PERF(Opt4): Use push_at_kleene to avoid re-allocating captured key
        run.push_at_kleene(Arc::clone(&event), &current_state.alias, now);

        // Always accumulate into kleene_capture so Subsets mode (and deferred
        // predicates) can enumerate at completion. For Subsets mode we need
        // the full ZDD; for other modes we can use the lightweight extend.
        if run.kleene_capture.is_none() {
            let mut kc = KleeneCapture::new();
            if current_state.postponed_predicate.is_some() {
                kc.deferred_predicate = current_state.postponed_predicate.clone();
                kc.needs_zdd = true;
            }
            if mode == EmissionMode::Subsets {
                kc.needs_zdd = true;
            }
            run.kleene_capture = Some(kc);
        }
        if let Some(ref mut kc) = run.kleene_capture {
            if kc.needs_zdd {
                kc.extend(Arc::clone(&event), current_state.alias.clone());
            } else {
                kc.extend_simple(Arc::clone(&event), current_state.alias.clone());
            }
        }

        // Dispatch on emission mode:
        // - Each: emit immediately with current bindings (one match per Kleene
        //   event), when the closure ends the pattern; a closure followed by
        //   another step is no match until that step arrives
        // - Longest/Subsets: silent — emit at terminator/break
        match mode {
            EmissionMode::Each if current_state.has_epsilon_to_accept => {
                return RunAdvanceResult::CompleteAndContinue(MatchResult {
                    completed_at: None,
                    kleene_truncated: kleene_truncated_count(run),
                    enumeration_truncated: false,
                    captured: run.captured.clone(),
                    stack: run.stack.clone(),
                    duration: run.started_at.elapsed(),
                });
            }
            EmissionMode::Each | EmissionMode::Longest | EmissionMode::Subsets => {
                return RunAdvanceResult::Continue;
            }
        }
    }

    // A closure that ends the pattern (`A -> all B`) and did not take the
    // event. Under skip-till-any-match and skip-till-next-match a step skips
    // whatever comes before its event, a B its filter refuses and a new A
    // included, so the run stays open until its `within` elapses
    // (`complete_at_deadline`). It ends here, with its match (under `.each()`
    // already emitted: `complete_run` drains), in two cases: under strict
    // contiguity, where the event breaks it; and for a trend (`.increasing()`,
    // `.decreasing()`, a `where` that reads the closure's own alias), which
    // an event of its own type that does not continue it ends.
    if current_state.state_type == StateType::Kleene
        && current_state.self_loop
        && current_state.has_epsilon_to_accept
    {
        let ends = strategy == SelectionStrategy::StrictContiguous
            || (current_state.is_greedy && !other_type(current_state, &event));
        return if ends {
            complete_run(run, limits, evaluator, mode, nfa)
        } else {
            RunAdvanceResult::NoMatch
        };
    }

    // Check transitions
    let ctx = Step {
        nfa,
        event: &event,
        limits,
        now,
        evaluator,
        mode,
    };
    match follow(&ctx, run, run.current_state, false, effects) {
        Followed::Moved(result) => return result,
        Followed::Forked => return forked_result(strategy),
        Followed::Nothing => {}
    }

    // Check epsilon transitions: the steps after a closure, which the run
    // takes from the closure itself.
    for &eps_id in &current_state.epsilon_transitions {
        let eps_state = &nfa.states[eps_id];

        if eps_state.state_type == StateType::Accept {
            return complete_run(run, limits, evaluator, mode, nfa);
        }

        match follow(&ctx, run, eps_id, true, effects) {
            Followed::Moved(result) => return result,
            Followed::Forked => return forked_result(strategy),
            Followed::Nothing => {}
        }
    }

    match strategy {
        SelectionStrategy::StrictContiguous => RunAdvanceResult::Invalidate,
        _ => RunAdvanceResult::NoMatch,
    }
}

/// What becomes of a run whose event went into `or` alternatives on its
/// copies. It stays, open to the other alternatives; under strict
/// contiguity it cannot take any (the next event would have to start one,
/// and this one is already in its copies), so it ends, silently.
fn forked_result(strategy: SelectionStrategy) -> RunAdvanceResult {
    match strategy {
        SelectionStrategy::StrictContiguous => RunAdvanceResult::Drained,
        _ => RunAdvanceResult::Continue,
    }
}

/// The event being processed, and what processing it needs.
struct Step<'a> {
    nfa: &'a Nfa,
    event: &'a SharedEvent,
    limits: KleeneLimits,
    now: Timestamp,
    evaluator: Option<&'a dyn ExprEvaluator>,
    mode: EmissionMode,
}

/// What following the transitions of one state did.
enum Followed {
    /// No transition took the event.
    Nothing,
    /// The run moved; this is what advancing it produced.
    Moved(RunAdvanceResult),
    /// The event went into `or` alternatives on copies of the run, which
    /// stays where it was.
    Forked,
}

/// How a run at `split` treats the transition to `next`.
enum Plan {
    /// Take it, if the event allows.
    Take,
    /// Take it on a copy of the run: `next` starts an alternative of the
    /// `or` (index given) that needs more events, while another alternative
    /// is still open to the run.
    Fork(usize),
    /// A copy already follows this alternative.
    Skip,
}

fn plan(nfa: &Nfa, run: &Run, split: usize, next: usize) -> Plan {
    if nfa.or_groups.is_empty() {
        return Plan::Take;
    }
    let Some(g) = nfa.or_split(split, next) else {
        return Plan::Take;
    };
    let forked: &[usize] = run
        .or_families
        .iter()
        .find(|m| m.group == g)
        .map_or(&[], |m| m.forked.as_slice());
    if forked.contains(&next) {
        return Plan::Skip;
    }
    let group = &nfa.or_groups[g];
    // An alternative this event completes leaves the `or` at once; a
    // closure commits the run to it (it emits while it accumulates).
    if group.ends.contains(&next) || nfa.states[next].state_type == StateType::Kleene {
        return Plan::Take;
    }
    let others_open = nfa.states[split]
        .transitions
        .iter()
        .any(|&t| t != next && group.entries.contains(&t) && !forked.contains(&t));
    if others_open {
        Plan::Fork(g)
    } else {
        Plan::Take
    }
}

/// Offer the event to the transitions of `split` (the run's state, or a
/// state its closure reaches by an epsilon transition).
#[inline]
fn follow(
    ctx: &Step<'_>,
    run: &mut Run,
    split: usize,
    via_epsilon: bool,
    effects: &mut OrEffects,
) -> Followed {
    let nfa = ctx.nfa;
    if nfa.or_groups.is_empty() {
        // No `or`: nothing to plan, the first transition that takes the
        // event moves the run.
        for &next_id in &nfa.states[split].transitions {
            if via_epsilon && nfa.states[next_id].state_type == StateType::Negation {
                match past_negation_reached_by_epsilon(ctx, run, next_id, effects) {
                    Followed::Nothing => continue,
                    other => return other,
                }
            }
            if other_type(&nfa.states[next_id], ctx.event) {
                continue;
            }
            if let Some(result) = enter(ctx, run, next_id) {
                return Followed::Moved(result);
            }
        }
        return Followed::Nothing;
    }
    let mut forked = false;
    for &next_id in &nfa.states[split].transitions {
        // A negated step after a closure is watched from the closure on
        // (see `watch_absence_after_closure`), not entered.
        if via_epsilon && nfa.states[next_id].state_type == StateType::Negation {
            match past_negation_reached_by_epsilon(ctx, run, next_id, effects) {
                Followed::Nothing => continue,
                Followed::Forked => {
                    forked = true;
                    continue;
                }
                moved => return moved,
            }
        }
        if other_type(&nfa.states[next_id], ctx.event) {
            continue;
        }
        match plan(nfa, run, split, next_id) {
            Plan::Skip => {}
            Plan::Take => {
                if let Some(result) = enter(ctx, run, next_id) {
                    set_rank(nfa, run, split, next_id);
                    return Followed::Moved(result);
                }
            }
            Plan::Fork(g) => {
                let mut copy = run.clone();
                let Some(result) = enter(ctx, &mut copy, next_id) else {
                    continue;
                };
                if !matches!(result, RunAdvanceResult::Continue) {
                    // Not a step into an alternative still open: commit.
                    *run = copy;
                    set_rank(nfa, run, split, next_id);
                    return Followed::Moved(result);
                }
                let rank = entry_rank(nfa, g, next_id);
                let family = match run.or_families.iter_mut().find(|m| m.group == g) {
                    Some(m) => {
                        m.forked.push(next_id);
                        m.family
                    }
                    None => {
                        let family = OrFamily::next_id();
                        run.or_families.push(OrFamily {
                            group: g,
                            family,
                            forked: vec![next_id],
                            rank: 0,
                        });
                        family
                    }
                };
                copy.seq = Run::next_seq();
                copy.or_families.retain(|m| m.group != g);
                copy.or_families.push(OrFamily {
                    group: g,
                    family,
                    forked: Vec::new(),
                    rank,
                });
                leave_or_families(nfa, &mut copy, &mut effects.left);
                effects.forks.push((copy, run.seq));
                forked = true;
            }
        }
    }
    if forked {
        Followed::Forked
    } else {
        Followed::Nothing
    }
}

/// A negated step that a run reaches without entering it: past a closure
/// (`A -> all B -> NOT C -> D`), or right after another negated step
/// (`A -> NOT B -> NOT C -> D`). Its constraint is already watched; a step
/// in the middle of the pattern is crossed to the steps after it, a
/// trailing one waits for the deadline.
fn past_negation_reached_by_epsilon(
    ctx: &Step<'_>,
    run: &mut Run,
    neg_id: usize,
    effects: &mut OrEffects,
) -> Followed {
    let in_middle = ctx.nfa.states[neg_id]
        .negation_info
        .as_ref()
        .is_some_and(|info| negation_in_middle(ctx.nfa, info));
    if !in_middle {
        return Followed::Nothing;
    }
    follow_past_negation(ctx, run, neg_id, effects)
}

/// Offer the event to the steps after the absence the run is watching in
/// the middle of the pattern, and to nothing else: from the negated step
/// the run waits at, or past the closure before it.
fn leave_absence(ctx: &Step<'_>, run: &mut Run, effects: &mut OrEffects) -> Followed {
    let nfa = ctx.nfa;
    let state = &nfa.states[run.current_state];
    if state.state_type == StateType::Negation {
        return follow_past_negation(ctx, run, run.current_state, effects);
    }
    let mut forked = false;
    for &eps_id in &state.epsilon_transitions {
        for &next_id in &nfa.states[eps_id].transitions {
            if nfa.states[next_id].state_type != StateType::Negation {
                continue;
            }
            match past_negation_reached_by_epsilon(ctx, run, next_id, effects) {
                Followed::Nothing => {}
                Followed::Forked => forked = true,
                moved => return moved,
            }
        }
    }
    if forked {
        Followed::Forked
    } else {
        Followed::Nothing
    }
}

/// Offer the event to the steps after the negated step `neg_id`, which is
/// in the middle of the pattern. The step that takes it ends every absence
/// the run was watching until its next step: the run, or the copy an `or`
/// forked, moves on without them. A run the event does not move keeps them.
fn follow_past_negation(
    ctx: &Step<'_>,
    run: &mut Run,
    neg_id: usize,
    effects: &mut OrEffects,
) -> Followed {
    let Some(info) = ctx.nfa.states[neg_id].negation_info.as_ref() else {
        return Followed::Nothing;
    };
    let watched = run.pending_negations.clone();
    run.pending_negations.retain(|n| !n.until_next);
    let followed = follow(ctx, run, info.continue_state, true, effects);
    if !matches!(followed, Followed::Moved(_)) {
        run.pending_negations = watched;
    }
    followed
}

/// Whether `event` cannot move, end or complete `run`, which advancing it
/// would only report as [`RunAdvanceResult::NoMatch`]: the run waits in a
/// plain step, with no absence to watch and no closure exit, and each step
/// it could take next is for another event type. Checked before advancing,
/// it spares most of the runs an event visits the whole advance (under
/// strict contiguity such an event ends the run, so it is advanced).
#[inline]
pub(crate) fn passes_over(
    nfa: &Nfa,
    strategy: SelectionStrategy,
    run: &Run,
    event: &SharedEvent,
) -> bool {
    if strategy == SelectionStrategy::StrictContiguous || !run.pending_negations.is_empty() {
        return false;
    }
    let state = &nfa.states[run.current_state];
    state.state_type == StateType::Normal
        && state.epsilon_transitions.is_empty()
        && state
            .transitions
            .iter()
            .all(|&t| other_type(&nfa.states[t], event))
}

/// Whether `run` could have taken `event` in a step, had the run not hidden
/// it for being stamped before its latest event ([`Run::hides`], H45): a
/// step open to the run, the next of its closure or a step after it, would
/// take the event, its type and its `where` as the step would judge them
/// (the first event of a closure that reads its own alias as
/// [`step_takes`] reads it), or an operand of an `and` the run has not
/// matched would (see [`could_enter`]). The check counts only its answer:
/// a condition that cannot judge the event does not note it
/// ([`quietly`]), and every expression is read through
/// [`ExprEvaluator::eval_uncounted`] ([`Uncounted`]), so what it counts is
/// the same whichever run answers first. An event it says yes to counts in
/// `SaseEngine::total_steps_out_of_order`. A run at a closure, an
/// `and`, an absence or under strict contiguity is offered every event
/// ([`passes_over`]), and a run waits for the event of its own key in a
/// `where`: an `A` hidden from a run at `all B`, a `C` hidden as an
/// absence, an event hidden instead of breaking a run's contiguity, or a
/// process start for another host would not have been a step of the run,
/// and is no loss.
pub(crate) fn could_take(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let uncounted = evaluator.map(Uncounted);
    let evaluator = uncounted.as_ref().map(|e| e as &dyn ExprEvaluator);
    quietly(|| {
        let state = &nfa.states[run.current_state];
        match state.state_type {
            StateType::Normal | StateType::Kleene => {
                (state.self_loop
                    && event_matches_state(nfa, event, state, &run.captured, evaluator))
                    || steps_from(nfa, run, event, run.current_state, evaluator)
                    || state
                        .epsilon_transitions
                        .iter()
                        .any(|&e| steps_from(nfa, run, event, e, evaluator))
            }
            StateType::And | StateType::Negation => could_enter(nfa, run, event, state, evaluator),
            StateType::Start | StateType::Accept => false,
        }
    })
}

/// An evaluator that reads every expression as the one it wraps reads an
/// expression whose losses it does not count
/// ([`ExprEvaluator::eval_uncounted`]): [`could_take`]'s.
struct Uncounted<'a>(&'a dyn ExprEvaluator);

impl ExprEvaluator for Uncounted<'_> {
    fn eval(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &varpulis_core::Event,
        captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    ) -> Option<varpulis_core::Value> {
        self.0.eval_uncounted(expr, event, captured)
    }

    fn eval_uncounted(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &varpulis_core::Event,
        captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    ) -> Option<varpulis_core::Value> {
        self.0.eval_uncounted(expr, event, captured)
    }

    fn indexable_comparisons(&self) -> bool {
        self.0.indexable_comparisons()
    }
}

/// Whether one of the steps after `split` would take `event` for `run`
/// ([`could_take`]).
fn steps_from(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    split: usize,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    nfa.states[split]
        .transitions
        .iter()
        .any(|&next| could_enter(nfa, run, event, &nfa.states[next], evaluator))
}

/// Whether `state`, where `run` is or could go next, would take `event` in
/// a step ([`could_take`]). An absence is no step: the step after it, when
/// one follows, is. An `and` takes the event in an operand the run has not
/// matched: an option of the event's type whose `where` holds, or reads an
/// operand not matched yet, for which the event would wait.
fn could_enter(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    state: &State,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    match state.state_type {
        StateType::Negation => state.negation_info.as_ref().is_some_and(|info| {
            negation_in_middle(nfa, info)
                && steps_from(nfa, run, event, info.continue_state, evaluator)
        }),
        StateType::And => state.and_config.as_ref().is_some_and(|config| {
            let matched = |i: usize| {
                run.and_state
                    .as_ref()
                    .is_some_and(|and| and.is_branch_completed(i))
            };
            config.branches.iter().enumerate().any(|(i, branch)| {
                !matched(i)
                    && branch.options.iter().any(|option| {
                        *event.event_type == option.event_type
                            && (!option.sibling_refs.iter().all(|&r| matched(r))
                                || option
                                    .predicate
                                    .as_ref()
                                    .is_none_or(|p| takes(p, event, &run.captured, evaluator)))
                    })
            })
        }),
        _ => !other_type(state, event) && step_takes(nfa, run, event, state, evaluator),
    }
}

/// Whether `state` is a step for another event type than `event`'s, which
/// [`enter`] would refuse: checked first, it spares the call (and, at an
/// `or`, the copy of the run) for most of the runs an event visits. A
/// negated step and an AND state are entered on their own terms.
#[inline]
fn other_type(state: &State, event: &SharedEvent) -> bool {
    !matches!(state.state_type, StateType::Negation | StateType::And)
        && state
            .event_type
            .as_ref()
            .is_some_and(|et| *event.event_type != *et)
}

/// The position of `entry` among the first states of the alternatives of
/// `or` `g`, in source order.
fn entry_rank(nfa: &Nfa, g: usize, entry: usize) -> usize {
    nfa.or_groups[g]
        .entries
        .iter()
        .position(|&e| e == entry)
        .unwrap_or(usize::MAX)
}

/// The run, a member of the family of the `or` it entered from `split`
/// at `next`, now follows that alternative.
fn set_rank(nfa: &Nfa, run: &mut Run, split: usize, next: usize) {
    if run.or_families.is_empty() {
        return;
    }
    let Some(g) = nfa.or_split(split, next) else {
        return;
    };
    let rank = entry_rank(nfa, g, next);
    if let Some(m) = run.or_families.iter_mut().find(|m| m.group == g) {
        m.rank = rank;
    }
}

/// Whether `state`, a step the run could take next, takes `event`: its type
/// and its `where` ([`event_matches_state`]).
///
/// The first event of a closure whose condition reads the closure's own
/// alias (`v > b.v as b`) has no event of the closure to compare with. When
/// the event before it carries what the condition reads through the alias,
/// the condition reads that event under the alias, as a step reads its
/// condition: `.increasing()` and `.decreasing()` compare the first event
/// with the step before. Otherwise, and when no event comes before it, the
/// condition is read in three values ([`takes_on_first_entry`]).
#[inline]
fn step_takes(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    state: &State,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let first_entry = match (&state.alias, &state.predicate) {
        (Some(alias), Some(predicate))
            if state.state_type == StateType::Kleene
                && state.self_loop
                && !run.captured.contains_key(alias.as_str())
                && predicate_references_alias(predicate, alias) =>
        {
            Some((alias.as_str(), predicate))
        }
        _ => None,
    };
    let Some((alias, predicate)) = first_entry else {
        return event_matches_state(nfa, event, state, &run.captured, evaluator);
    };
    if state
        .event_type
        .as_ref()
        .is_some_and(|et| *event.event_type != *et)
    {
        return false;
    }
    match run.stack.last() {
        Some(prev) if prev_event_has_referenced_fields(predicate, &prev.event, alias) => {
            let mut captured = run.captured.clone();
            captured.insert(alias.to_owned(), Arc::clone(&prev.event));
            takes(predicate, event, &captured, evaluator)
        }
        _ => takes_on_first_entry(predicate, event, &run.captured, alias, evaluator),
    }
}

/// Move the run to `next_id` if the event takes that step; what advancing
/// produced, or `None` when the event does not take it.
#[inline]
fn enter(ctx: &Step<'_>, run: &mut Run, next_id: usize) -> Option<RunAdvanceResult> {
    let Step {
        nfa,
        event,
        limits,
        now,
        evaluator,
        mode,
    } = *ctx;
    let next_state = &nfa.states[next_id];

    // NEG-01: a negated step reached by a transition rather than on arrival:
    // watch its absence.
    if next_state.negation_info.is_some() {
        watch_negations(nfa, run, next_id);
        run.current_state = next_id;
        return Some(RunAdvanceResult::Continue);
    }

    // AND-01: an AND state is entered by an event one of its branches
    // takes. An event none takes leaves the run where it was, free to
    // follow another transition (an `or` alternative).
    if next_state.state_type == StateType::And {
        return match offer_to_and(nfa, run, next_id, event, now, limits, evaluator) {
            AndOffer::Completed => {
                run.current_state = next_id;
                Some(finish_and(nfa, run, limits, evaluator, mode))
            }
            AndOffer::Taken => {
                run.current_state = next_id;
                Some(RunAdvanceResult::Continue)
            }
            AndOffer::NotTaken | AndOffer::Refuted => {
                run.and_state = None;
                None
            }
        };
    }

    if !step_takes(nfa, run, event, next_state, evaluator) {
        return None;
    }
    run.current_state = next_id;
    run.push_at(Arc::clone(event), next_state.alias.clone(), now);

    if next_state.state_type == StateType::Accept {
        return Some(complete_run(run, limits, evaluator, mode, nfa));
    }

    // Arrive at a negated step now rather than on the next event.
    if enter_negation_if_next(nfa, run) {
        return Some(RunAdvanceResult::Continue);
    }

    if next_state.state_type == StateType::Kleene && next_state.self_loop {
        // Always accumulate so Subsets mode can enumerate at completion
        if run.kleene_capture.is_none() {
            let mut kc = KleeneCapture::new();
            if next_state.postponed_predicate.is_some() {
                kc.deferred_predicate = next_state.postponed_predicate.clone();
                kc.needs_zdd = true;
            }
            if mode == EmissionMode::Subsets {
                kc.needs_zdd = true;
            }
            run.kleene_capture = Some(kc);
        }
        if let Some(ref mut kc) = run.kleene_capture {
            if kc.next_var >= limits.max_events {
                kc.truncated = kc.truncated.saturating_add(1);
                if kc.truncated == 1 {
                    tracing::warn!(
                        cap = limits.max_events,
                        alias = next_state.alias.as_deref().unwrap_or("<unnamed>"),
                        "Kleene closure reached its event cap; further matching events \
                         are dropped from this run and the emitted match carries \
                         `_kleene_truncated` with the number dropped"
                    );
                }
                return Some(RunAdvanceResult::Continue);
            }
            if kc.needs_zdd {
                kc.extend(Arc::clone(event), next_state.alias.clone());
            } else {
                kc.extend_simple(Arc::clone(event), next_state.alias.clone());
            }
        }

        // Dispatch on emission mode for the first Kleene entry (Each
        // emits only when the closure ends the pattern)
        return Some(match mode {
            EmissionMode::Each if next_state.has_epsilon_to_accept => {
                RunAdvanceResult::CompleteAndContinue(MatchResult {
                    completed_at: None,
                    kleene_truncated: kleene_truncated_count(run),
                    enumeration_truncated: false,
                    captured: run.captured.clone(),
                    stack: run.stack.clone(),
                    duration: run.started_at.elapsed(),
                })
            }
            EmissionMode::Each | EmissionMode::Longest | EmissionMode::Subsets => {
                RunAdvanceResult::Continue
            }
        });
    }

    Some(RunAdvanceResult::Continue)
}

/// What an AND state did with an event offered to it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AndOffer {
    /// No open branch takes the event.
    NotTaken,
    /// A branch took it, or it waits for the siblings its branch reads.
    Taken,
    /// Every branch has now matched: the run is at the AND's join state.
    Completed,
    /// The event that opened this run can no longer be part of its match
    /// (see [`offer_to_and`]); the run is over.
    Refuted,
}

/// Offer `event` to the AND state `and_id` for `run`, which is at that state
/// or at a state with a transition to it.
///
/// An event takes the first open branch (in source order) with an option
/// (one of the events of an `or` operand, in source order) whose type it has
/// and whose predicate it satisfies. An option whose predicate reads a
/// sibling's alias (`B where id == a.id` next to `A as a`) is judged once
/// that sibling has matched; an event of its type arriving earlier waits in
/// [`AndState::waiting`] and is judged then, oldest first.
///
/// A run that an AND at the start of the pattern opened with a waiting event
/// is anchored on it: it holds no other waiting event (a later one opens a
/// run of its own, under the default selection, and would otherwise show up
/// in two identical matches), and when that event is judged and fails, the
/// run is [`AndOffer::Refuted`].
///
/// Under event time an AND accepts an event stamped before the run's start
/// (any order is the point of an AND) as long as all its events fit in the
/// WITHIN; the window then starts at that event.
pub(crate) fn offer_to_and(
    nfa: &Nfa,
    run: &mut Run,
    and_id: usize,
    event: &SharedEvent,
    now: Timestamp,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
) -> AndOffer {
    let Some(config) = nfa.states[and_id].and_config.as_ref() else {
        return AndOffer::NotTaken;
    };
    // Entering the `and`: its branches come after the run's latest event.
    let mut and_state = run
        .and_state
        .take()
        .unwrap_or_else(|| AndState::after(run.latest_event_time));

    let mut taken = false;
    let mut waits = false;
    'branches: for (idx, branch) in config.branches.iter().enumerate() {
        if and_state.is_branch_completed(idx) {
            continue;
        }
        for option in &branch.options {
            if *event.event_type != option.event_type {
                continue;
            }
            if !option
                .sibling_refs
                .iter()
                .all(|&r| and_state.is_branch_completed(r))
            {
                waits = true;
                continue;
            }
            let pred_matches = option
                .predicate
                .as_ref()
                .is_none_or(|p| takes(p, event, &run.captured, evaluator));
            if pred_matches
                && !refutes_anchor(run, &and_state, config, idx, option, event, evaluator)
                && admit_event_time(run, event)
            {
                complete_and_branch(run, &mut and_state, idx, option, event, now);
                taken = true;
                break 'branches;
            }
        }
    }

    if !taken {
        let offer = if waits && and_state.anchor.is_none() && fits_event_time(run, event) {
            hold_waiting(run, &mut and_state, event, limits)
        } else {
            AndOffer::NotTaken
        };
        let untouched = and_state.completed.iter().all(|c| !c) && and_state.waiting.is_empty();
        run.and_state = (!untouched).then_some(and_state);
        return offer;
    }

    // A completed branch may be what waiting events were waiting for.
    if drain_and_waiting(run, &mut and_state, config, now, evaluator) {
        return AndOffer::Refuted;
    }

    if and_state.all_completed(config.branches.len()) {
        run.current_state = config.join_state;
        run.and_state = None;
        return AndOffer::Completed;
    }
    run.and_state = Some(and_state);
    AndOffer::Taken
}

/// Keep `event` until the siblings its branch reads have matched, within
/// the cap; past it the oldest waiting event leaves, counted. With a cap of
/// zero nothing waits: the event is counted and not taken.
fn hold_waiting(
    run: &Run,
    and_state: &mut AndState,
    event: &SharedEvent,
    limits: KleeneLimits,
) -> AndOffer {
    let cap = limits.max_events as usize;
    if and_state.waiting.len() >= cap {
        and_state.waiting_dropped = and_state.waiting_dropped.saturating_add(1);
        if and_state.waiting_dropped == 1 {
            tracing::warn!(
                cap = limits.max_events,
                "an `and` holds at most this many events waiting for the branch \
                 they refer to; the oldest is dropped and may miss its match"
            );
        }
        if and_state.waiting.is_empty() {
            return AndOffer::NotTaken;
        }
        let dropped = and_state.waiting.remove(0);
        if and_state
            .anchor
            .as_ref()
            .is_some_and(|a| Arc::ptr_eq(a, &dropped))
        {
            and_state.anchor = None;
        }
    }
    if run.stack.is_empty() && and_state.waiting.is_empty() {
        and_state.anchor = Some(Arc::clone(event));
    }
    and_state.waiting.push(Arc::clone(event));
    AndOffer::Taken
}

/// Whether taking `event` into branch `idx` (as `option`) would make the
/// run's anchor (the waiting event that opened it) fail: the anchor's branch
/// would then be judged, against this event, and refuse it. Such an event
/// is left for other runs; this one keeps waiting for a sibling its anchor
/// accepts.
fn refutes_anchor(
    run: &Run,
    and_state: &AndState,
    config: &AndConfig,
    idx: usize,
    option: &AndOption,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let Some(anchor) = and_state.anchor.as_ref() else {
        return false;
    };
    let completed_after = |i: usize| i == idx || and_state.is_branch_completed(i);
    let mut captured = None;
    for (b, branch) in config.branches.iter().enumerate() {
        if completed_after(b) {
            continue;
        }
        for candidate in &branch.options {
            if *anchor.event_type != candidate.event_type {
                continue;
            }
            if !candidate.sibling_refs.iter().all(|&r| completed_after(r)) {
                // Still waiting after this event: nothing is decided yet.
                return false;
            }
            let captured = captured.get_or_insert_with(|| {
                let mut c = run.captured.clone();
                if let Some(alias) = &option.alias {
                    c.insert(alias.clone(), Arc::clone(event));
                }
                c
            });
            if candidate
                .predicate
                .as_ref()
                .is_none_or(|p| eval_predicate(p, anchor, captured, evaluator))
            {
                return false;
            }
        }
    }
    true
}

/// Judge the waiting events whose siblings have now matched, until none
/// can move. `true` when the event that anchors the run failed.
fn drain_and_waiting(
    run: &mut Run,
    and_state: &mut AndState,
    config: &AndConfig,
    now: Timestamp,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    'again: loop {
        let mut i = 0;
        while i < and_state.waiting.len() {
            let event = Arc::clone(&and_state.waiting[i]);
            let mut pending = false;
            for (idx, branch) in config.branches.iter().enumerate() {
                if and_state.is_branch_completed(idx) {
                    continue;
                }
                for option in &branch.options {
                    if *event.event_type != option.event_type {
                        continue;
                    }
                    if !option
                        .sibling_refs
                        .iter()
                        .all(|&r| and_state.is_branch_completed(r))
                    {
                        pending = true;
                        continue;
                    }
                    let pred_matches = option
                        .predicate
                        .as_ref()
                        .is_none_or(|p| eval_predicate(p, &event, &run.captured, evaluator));
                    if pred_matches && admit_event_time(run, &event) {
                        and_state.waiting.remove(i);
                        if and_state
                            .anchor
                            .as_ref()
                            .is_some_and(|a| Arc::ptr_eq(a, &event))
                        {
                            and_state.anchor = None;
                        }
                        complete_and_branch(run, and_state, idx, option, &event, now);
                        // New captures: every waiting event is judged again.
                        continue 'again;
                    }
                }
            }
            if pending {
                i += 1;
                continue;
            }
            // Every branch it could take is judged and refuses it.
            and_state.waiting.remove(i);
            if and_state
                .anchor
                .as_ref()
                .is_some_and(|a| Arc::ptr_eq(a, &event))
            {
                return true;
            }
        }
        return false;
    }
}

fn complete_and_branch(
    run: &mut Run,
    and_state: &mut AndState,
    idx: usize,
    option: &AndOption,
    event: &SharedEvent,
    now: Timestamp,
) {
    and_state.complete_branch(idx, Arc::clone(event));
    run.push_at(Arc::clone(event), option.alias.clone(), now);
}

/// Whether `event` fits in the run's event-time WITHIN together with the
/// events the run holds, in whichever order they came.
fn fits_event_time(run: &Run, event: &SharedEvent) -> bool {
    let (Some(start), Some(deadline)) = (run.event_time_started_at, run.event_time_deadline) else {
        return true;
    };
    if event.timestamp > deadline {
        return false;
    }
    if event.timestamp >= start {
        return true;
    }
    let within = run.event_time_span().unwrap_or(deadline - start);
    let latest = run
        .stack
        .iter()
        .map(|e| e.event.timestamp)
        .max()
        .unwrap_or(start);
    latest - event.timestamp <= within
}

/// [`fits_event_time`], and when `event` is the earliest so far, start the
/// window at it.
fn admit_event_time(run: &mut Run, event: &SharedEvent) -> bool {
    if !fits_event_time(run, event) {
        return false;
    }
    if let (Some(start), Some(deadline)) = (run.event_time_started_at, run.event_time_deadline) {
        if event.timestamp < start {
            let within = run.event_time_span().unwrap_or(deadline - start);
            run.event_time_started_at = Some(event.timestamp);
            run.event_time_deadline = Some(varpulis_core::time_range::add(event.timestamp, within));
        }
    }
    true
}

/// The run's AND has just completed; it is at the join state.
fn finish_and(
    nfa: &Nfa,
    run: &mut Run,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
    mode: EmissionMode,
) -> RunAdvanceResult {
    if nfa.states[run.current_state].state_type == StateType::Accept {
        return complete_run(run, limits, evaluator, mode, nfa);
    }
    // `(A and B) -> NOT C`: the absence starts when the AND completes.
    enter_negation_if_next(nfa, run);
    RunAdvanceResult::Continue
}
