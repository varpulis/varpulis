//! Run advancement logic (hot path)

use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::sync::Arc;

use varpulis_core::beside::Time;
use varpulis_core::event::every_event_has;
use varpulis_core::Value;

use super::and_op::{note_evicted, AndConfig, AndOption, AndState, NegationInfo, WaitingEvent};
use super::completed::Completed;
use super::each::{Asks, Waited};
use super::event_parts::{rest_holds, EventParts};
use super::kleene::KleeneLimits;
use super::negation::NegationConstraint;
use super::nfa::{GroupKey, Nfa, State, StateType};
use super::open_closure::{
    comes_too_late, end_closure_at, ends_late, had_taken, open_closure, HadTaken,
};
use super::predicate::{
    equals, eval_predicate, note_without_value, predicate_references_alias, predicate_value,
    predicate_verdict, quietly, takes, takes_after_base, WasCut,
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
        Predicate::OfTimes { comparison, .. } => {
            prev_event_has_referenced_fields(comparison, prev, alias)
        }
        // Every field the expression reads from the alias; every event has
        // a time and a type.
        Predicate::Expr(expr) => {
            let mut present = true;
            expr.alias_reads_of_times(alias, &mut |field, _| {
                if let Some(field) = field {
                    present &= every_event_has(field) || prev.get(field).is_some();
                }
            });
            present
        }
        Predicate::Compare { .. } | Predicate::LetThrough(_) => true,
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
    let cut = Cell::new(false);
    let (truth, without_value) = first_entry_verdict(
        pred,
        event,
        captured,
        alias,
        evaluator,
        Reading::Condition,
        &cut,
    );
    if without_value {
        note_without_value();
    }
    truth != Some(false) && !cut.get()
}

/// Whether the condition `pred` holds of `event` whatever event the alias names,
/// read in three values ([`first_entry_verdict`]): `kind == "all" or
/// order == p.order` does of a `kind` of `all`, and `not p.vip` turns on `p`. An event
/// without a value that the condition reads is noted, as at a step.
pub(crate) fn holds_whatever_is_taken(
    pred: &Predicate,
    event: &varpulis_core::Event,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    alias: &str,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let cut = Cell::new(false);
    let reading = Reading::Condition;
    let (truth, without_value) =
        first_entry_verdict(pred, event, captured, alias, evaluator, reading, &cut);
    if without_value {
        note_without_value();
    }
    truth == Some(true) && !cut.get()
}

/// What a run holds of a closure, read by the condition that the closure has now: it can have
/// changed since it took them.
#[derive(Default)]
pub(crate) struct OnOtherTerms {
    /// The places, in the list of the closure, of those that wait and that it would not take.
    pub(crate) waiting: Vec<u32>,
    /// Whether it would not take the first of the list, whether it waits or not.
    pub(crate) first: bool,
    /// The last that it would take, whether it waits or not.
    pub(crate) last: Option<SharedEvent>,
}

/// What `run` holds of the closure `alias`, each event read by the condition `own` after the
/// last before it that this takes. Without one, all are taken. Nothing is counted.
pub(crate) fn taken_on_other_terms(
    own: Option<&Predicate>,
    alias: &str,
    run: &Run,
    evaluator: Option<&dyn ExprEvaluator>,
) -> OnOtherTerms {
    let mut read = OnOtherTerms::default();
    let Some(taken) = run.kleene_capture.as_deref() else {
        return read;
    };
    let uncounted = evaluator.map(Uncounted);
    let evaluator = uncounted.as_ref().map(|e| e as &dyn ExprEvaluator);
    let mut captured = captured_in_the_closure(run, alias);
    // The last that the closure took is past those that it lists, where it took more.
    let past = (captured.remove(alias)).filter(|_| taken.past(alias) > 0);
    let mut is_taken = |event: &SharedEvent| {
        let is_taken = own.is_none_or(|own| {
            quietly(|| {
                if captured.contains_key(alias) {
                    takes(own, event, &captured, evaluator)
                } else {
                    takes_on_first_entry(own, event, &captured, alias, evaluator)
                }
            })
        });
        if is_taken {
            captured.insert(alias.to_string(), Arc::clone(event));
        }
        is_taken
    };
    let mut waiting = taken.waiting(alias).map(|(place, _)| place).peekable();
    for (place, event) in (0..).zip(taken.listed(alias)) {
        let waits = waiting.next_if_eq(&place).is_some();
        if !is_taken(event) {
            read.first |= place == 0;
            read.waiting.extend(waits.then_some(place));
        }
    }
    if let Some(past) = &past {
        is_taken(past);
    }
    read.last = captured.remove(alias);
    read
}

/// What `run` held under each alias once its closure `alias` had taken the last event that it
/// lists. A step after the closure can have taken one of the aliases again, its own as well.
fn captured_in_the_closure(run: &Run, alias: &str) -> rustc_hash::FxHashMap<String, SharedEvent> {
    let mut captured = run.captured.clone();
    let listed = run
        .kleene_capture
        .as_deref()
        .map(|taken| taken.listed(alias));
    let last = listed.and_then(|listed| listed.last());
    let is_last = |entry: &StackEntry| last.is_some_and(|last| Arc::ptr_eq(last, &entry.event));
    let Some(at) = run.stack.iter().rposition(is_last) else {
        return captured;
    };
    let (held, after) = run.stack.split_at(at + 1);
    for again in after.iter().filter_map(|entry| entry.alias.as_deref()) {
        let before = held
            .iter()
            .rfind(|entry| entry.alias.as_deref() == Some(again));
        match before {
            Some(entry) => captured.insert(again.to_string(), Arc::clone(&entry.event)),
            None => captured.remove(again),
        };
    }
    captured
}

/// The value `event` holds at `path`, as the evaluator reads the path
/// written on the event's side of a condition ([`varpulis_core::Event::path`]).
/// `None` for no value, and for `null`.
pub(crate) fn read_in_event<'a>(
    event: &'a varpulis_core::Event,
    path: &[String],
) -> Option<Cow<'a, Value>> {
    let value = event.path(path.iter().map(String::as_str))?;
    (!matches!(*value, Value::Null)).then_some(value)
}

/// The value `held`, an event a run holds under an alias, holds at `path`,
/// as the evaluator reads the path written after the alias
/// (`first.meta.site`): the first name is a field of the event, the rest
/// inside each value read. `None` for no value, and for `null`.
pub(crate) fn read_in_held<'a>(
    held: &'a varpulis_core::Event,
    path: &[String],
) -> Option<&'a Value> {
    let (first, inside) = path.split_first()?;
    inside_of(held.get(first), inside).filter(|v| !matches!(v, Value::Null))
}

/// The value read inside `value` along `path`, a map's field after
/// another.
fn inside_of<'a>(value: Option<&'a Value>, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(value?, |value, field| match value {
        Value::Map(map) => map.get(field.as_str()),
        _ => None,
    })
}

/// The event `run` holds under `key`'s alias: under the closure's own,
/// before the trend's first point, the run's last event, the trend's base,
/// as the trend reads it ([`step_takes`]).
pub(crate) fn holder<'r>(
    trend: &State,
    run: &'r Run,
    key: &GroupKey,
) -> Option<&'r varpulis_core::Event> {
    match run.captured.get(key.alias.as_str()) {
        Some(holder) => Some(holder),
        None if trend.alias.as_deref() == Some(key.alias.as_str()) => {
            run.last_event().map(|event| &**event)
        }
        None => None,
    }
}

/// Whether `event` is of the group of `run`, a run at the trend `trend` or
/// waiting for its first point ([`crate::nfa::TrendGroup`]): for each key,
/// the event holds the value the run's event under the key's alias holds,
/// or both hold none (`null` or no value). A trend without keys has one
/// group (per partition).
pub(crate) fn of_the_group(
    trend: &State,
    run: &Run,
    event: &varpulis_core::Event,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let Some(group) = &trend.trend_group else {
        return true;
    };
    group.keys.iter().all(|key| {
        let held = holder(trend, run, key).and_then(|h| read_in_held(h, &key.path));
        let own = read_in_event(event, &key.path);
        same_value(own.as_deref(), held, key.declared, evaluator)
    })
}

/// Whether two runs at the trend `trend`, or waiting for its first point,
/// hold the same value under each key, or both none: the same group, in
/// the same partition ([`of_the_group`]).
pub(crate) fn same_group(
    trend: &State,
    one: &Run,
    other: &Run,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let Some(group) = &trend.trend_group else {
        return true;
    };
    group.keys.iter().all(|key| {
        let value = |run| holder(trend, run, key).and_then(|h| read_in_held(h, &key.path));
        let declared = key.declared_under_the_alias();
        same_value(value(one), value(other), declared, evaluator)
    })
}

/// Two values of a key, of fields `declared` to hold a time if they are: equal, as its
/// `==` compares them, or both none.
fn same_value(
    one: Option<&Value>,
    other: Option<&Value>,
    declared: [Option<Time>; 2],
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    match (one, other) {
        (Some(one), Some(other)) => equals((one, other), declared, evaluator),
        (None, None) => true,
        _ => false,
    }
}

/// Whether `event`, of the trend `trend`'s type, says nothing about the
/// trend: it lacks a field or a field path the trend compares through its
/// own alias, or holds `null` there ([`crate::nfa::TrendGroup::compared`]).
/// Asked of an event the trend did not take: one it takes is in it.
pub(crate) fn says_nothing(trend: &State, event: &varpulis_core::Event) -> bool {
    !other_type_named(trend, &event.event_type)
        && trend.trend_group.as_ref().is_some_and(|group| {
            group
                .compared
                .iter()
                .any(|path| read_in_event(event, path).is_none())
        })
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
///
/// `cut` is set when a part read for its value was cut: what a `not` of it
/// is worth is not known, and the event is not taken.
fn first_entry_verdict(
    pred: &Predicate,
    event: &varpulis_core::Event,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    alias: &str,
    evaluator: Option<&dyn ExprEvaluator>,
    reading: Reading,
    cut: &Cell<bool>,
) -> Verdict {
    use varpulis_core::ast::{BinOp, Expr, UnaryOp};
    if !predicate_references_alias(pred, alias) {
        return match reading {
            Reading::Condition => {
                let (holds, without_value) = predicate_verdict(pred, event, captured, evaluator);
                (Some(holds), without_value)
            }
            Reading::Value => predicate_value(pred, event, captured, evaluator)
                .unwrap_or_else(|WasCut| {
                    cut.set(true);
                    None
                })
                .map_or(WITHOUT_VALUE, |holds| (Some(holds), false)),
        };
    }
    let part = |p: &Predicate, reading| {
        first_entry_verdict(p, event, captured, alias, evaluator, reading, cut)
    };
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
        Predicate::OfTimes { comparison, .. } => part(comparison, reading),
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
        // `Value::vpl_cmp` does not order.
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
        Expr::OfTimes { operation, .. } => {
            return has_no_value(operation, event, captured, alias, evaluator);
        }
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
        if operand.reads_alias(alias) {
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
use super::run::{Arrival, OrFamily, Run};
use super::types::{EmissionMode, SharedEvent};
use crate::ExprEvaluator;

/// What became of a run offered an event. The matches it gives are in
/// [`Effects::completed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum RunAdvanceResult {
    Continue,
    /// The run goes on and has not taken the event, which waits in its `and`,
    /// or in that of the copies an `or` made of it.
    Held,
    /// The run is over, and gives its matches.
    Complete,
    /// For `Each` mode: emit a result but keep the run active for more matches
    CompleteAndContinue,
    /// A copy of the run took the event, and goes on or gave its match; the run is as it
    /// was, and waits for the next that the step takes ([`State::each`]).
    Stays,
    /// Run finished without producing a final match. Used by `Each` mode when
    /// a terminator transitions the NFA to Accept after Kleene events were
    /// already emitted during accumulation — emitting again at the terminator
    /// would duplicate.
    Drained,
    /// A closure that ends the pattern, ended by an event it does not take:
    /// a trend by an event of its type that does not continue it, any
    /// closure under strict contiguity by the next event. The run gives
    /// these matches (none under `.each()`, which gave them as the closure
    /// grew); the event is not in it, so under `.stnm()` it may open a run.
    Broken,
    Invalidate,
    NoMatch,
}

// Free functions to avoid borrow checker issues

/// Enter any negated step that immediately follows the run's current state.
///
/// A negated step is entered by *arriving at it*, not by consuming an event —
/// "B did not follow" is decided by time passing, and time passing produces no
/// event to advance on. So the constraint is registered as the run arrives,
/// not at the next event, whose non-arrival is the point.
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

/// The negated step that follows the closure of `state` when it ends the
/// pattern (`A -> all B -> NOT C`), alone or with those after it.
pub(crate) fn absence_after_closure(nfa: &Nfa, state: &State) -> Option<usize> {
    if state.state_type != StateType::Kleene || !state.self_loop {
        return None;
    }
    state
        .epsilon_transitions
        .iter()
        .flat_map(|&exit| &nfa.states[exit].transitions)
        .copied()
        .find(|&next| {
            let negated = nfa.states[next].negation_info.as_ref();
            negated.is_some_and(|info| info.ends_pattern)
        })
}

/// Whether an absence that ends the pattern follows the closure of `state`
/// (`A -> all B -> NOT C`): a run waits for its deadline in the closure
/// ([`watch_absence_after_closure`]), and takes the B's that come by then.
pub(crate) fn absence_follows_closure(nfa: &Nfa, state: &State) -> bool {
    absence_after_closure(nfa, state).is_some()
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
        asks_each: info.asks_each,
        ends_the_closure: info.ends_the_closure,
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
/// constraint alone forbids C, and its deadline completes the match. Under
/// strict contiguity an event that is no B of the closure ends it, and moves
/// the run there ([`advance_in_closure`]).
/// `A -> all B -> NOT C -> D` watches C the same way, until D ends the
/// closure.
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

/// What advancing a run did besides the run itself: what it gives when it
/// completes, the copies made of it, and the `or` families one of whose members
/// just left the `or`. The engine ends the other members.
#[derive(Debug, Default)]
pub(crate) struct Effects {
    pub completed: Vec<Completed>,
    pub forks: Vec<Fork>,
    pub left: Vec<OrLeft>,
    /// What the closure of each that left lists, where one of its events can wait no more.
    pub listed: Vec<Listed>,
    /// A run could have taken the event had it come in time, as one that [`could_take`] an
    /// event that it hides.
    pub hidden: bool,
}

/// A copy of a run, made as the run was offered an event.
#[derive(Debug)]
pub(crate) struct Fork {
    pub run: Run,
    /// The `seq` of the run it was copied from.
    pub of: u64,
    /// It stands where the run stood before the event, for the events of the
    /// closure that this one does not fit ([`super::each`]). Another copy took the
    /// event: into an alternative of an `or`, or for a step after `each`.
    pub waits: bool,
    /// It took the event for a step after `each` ([`State::each`]).
    pub each: bool,
}

/// A member leaving its `or` family's `or`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OrLeft {
    pub family: u64,
    /// The `or` it left ([`OrFamily::group`]).
    pub group: usize,
    /// The member's [`Run::seq`].
    pub seq: u64,
    /// The member's [`OrFamily::rank`]: on a tie, the lowest wins.
    pub rank: usize,
    /// The member's [`OrFamily::way`]: one of each wins.
    pub way: u64,
}

/// An event that the closure of a run lists, as the run leaves an `or`.
#[derive(Debug)]
pub(crate) struct Listed {
    /// The run's [`Run::seq`].
    pub seq: u64,
    pub event: SharedEvent,
    /// The run had let it go: it waits for nothing there, and gives no match.
    pub gone: bool,
}

impl OrLeft {
    /// Its place in [`OrsLeft`].
    const fn place(&self) -> (u64, usize, usize, u64) {
        (self.family, self.group, self.rank, self.way)
    }

    /// Whether the `or` is over for one that goes this way through it, by those that have
    /// `left` it: all but one that went another way through its alternative.
    pub fn is_over(&self, left: &[Self]) -> bool {
        let (Some(first), Some(last)) = (left.first(), left.last()) else {
            return false;
        };
        // In the order of the alternatives, so between these two all are of one.
        let beside = [first, last].iter().all(|l| l.rank == self.rank);
        !beside || left.binary_search_by_key(&self.way, |l| l.way).is_ok()
    }

    /// Whether it is one of those that have `left`, in the order of their places.
    fn is_among(&self, left: &[Self]) -> bool {
        let at = left.binary_search_by_key(&self.place(), Self::place);
        at.is_ok_and(|at| left[at] == *self)
    }
}

/// What members left of their `or`s on one event, by family, then by `or`, by alternative
/// and by way: what counts for a run is found without a look at the other families.
#[derive(Debug, Default)]
pub(crate) struct OrsLeft {
    left: Vec<OrLeft>,
    /// By family and by `or`, each event of a closure that one of its members had let go,
    /// with what the others left. An `or` is over for an event by those that held it.
    for_one: Vec<(OrLeft, SharedEvent, Vec<OrLeft>)>,
}

impl OrsLeft {
    pub fn new(mut left: Vec<OrLeft>) -> Self {
        left.sort_unstable_by_key(OrLeft::place);
        let for_one = Vec::new();
        Self { left, for_one }
    }

    /// The families, each once.
    pub fn families(&self) -> impl Iterator<Item = u64> + '_ {
        let by_family = self.left.chunk_by(|one, next| one.family == next.family);
        by_family.map(|left| left[0].family)
    }

    /// For `event` of a closure, `left` is what was left of the `or` that `of` is of. The
    /// `or`s come in their order.
    pub fn add(&mut self, of: OrLeft, event: SharedEvent, left: Vec<OrLeft>) {
        self.for_one.push((of, event, Self::new(left).left));
    }

    /// Whether one of those that left had let go an event of its closure.
    pub fn one_had_let_go(&self) -> bool {
        !self.for_one.is_empty()
    }

    /// What was left in `family`.
    pub fn of(&self, family: u64) -> &[OrLeft] {
        self.between(|l| l.family.cmp(&family))
    }

    /// What was left of the `or` numbered `group` in `family`: by all, or by those that
    /// held the `event` of their closure.
    pub fn of_the_or(&self, family: u64, group: usize, event: Option<&SharedEvent>) -> &[OrLeft] {
        if let Some(event) = event {
            let or = |of: &OrLeft| (of.family, of.group);
            let for_one = &self.for_one;
            let from = for_one.partition_point(|(of, ..)| or(of) < (family, group));
            let own = for_one[from..].iter();
            let mut own = own.take_while(|(of, ..)| or(of) == (family, group));
            if let Some((.., left)) = own.find(|(_, of, _)| Arc::ptr_eq(of, event)) {
                return left;
            }
        }
        self.between(|l| (l.family, l.group).cmp(&(family, group)))
    }

    /// Whether `left` is among them.
    pub fn holds(&self, left: &OrLeft) -> bool {
        left.is_among(&self.left)
    }

    /// Whether the `or` that `own` left is over, for the `event` of its closure, by others
    /// than itself.
    pub fn beat(&self, own: &OrLeft, event: Option<&SharedEvent>) -> bool {
        let left = self.of_the_or(own.family, own.group, event);
        own.is_over(left) && !own.is_among(left)
    }

    /// Those that `side` puts neither before nor after what is asked for.
    fn between(&self, side: impl Fn(&OrLeft) -> Ordering) -> &[OrLeft] {
        let from = self.left.partition_point(|l| side(l).is_lt());
        let to = self.left.partition_point(|l| side(l).is_le());
        &self.left[from..to]
    }
}

impl Effects {
    /// Whether the run was copied, or left an `or`.
    pub fn are_to_settle(&self) -> bool {
        !self.forks.is_empty() || !self.left.is_empty()
    }

    /// Whether a copy took the event: one that its `and` holds is not taken.
    pub fn took(&self) -> bool {
        let took = |copy: &Run| !copy.invalidated && !only_holds(copy);
        (self.forks.iter()).any(|fork| !fork.waits && took(&fork.run))
    }
}

/// Whether the run is in an `and` that has taken no event yet, and holds some.
pub(crate) fn only_holds(run: &Run) -> bool {
    run.and_state.as_ref().is_some_and(|and| and.only_holds())
}

#[allow(dead_code)]
pub(crate) fn advance_run(
    nfa: &Nfa,
    run: &mut Run,
    event: &varpulis_core::Event,
    limits: KleeneLimits,
    evaluator: Option<&dyn ExprEvaluator>,
) -> RunAdvanceResult {
    // Legacy wrapper — defaults to Each emission for compatibility with old tests
    advance_run_shared(
        nfa,
        run,
        Arc::new(event.clone()),
        limits,
        &Arrival::in_time(),
        evaluator,
        &EventParts::default(),
        EmissionMode::Each,
        &mut Effects::default(),
    )
}

/// Complete a run, at an event or at the deadline of its last absence,
/// dispatching on the engine's emission mode.
///
/// - **Each**: one match per event of the last closure that a step or an
///   absence follows, of those that wait ([`super::each`]): `None` when none
///   does. Those of a closure that ends the pattern were given as it took each
///   event ([`grown`]): the run gives none.
/// - **Longest**: one match, of all that the run took.
/// - **Subsets**: one match per non-empty subset of what each closure lists.
///
/// A run that went through no closure gives one match. An event that waited no more
/// under `.each()`, before a restore, gives none in another mode
/// ([`Completed::leave_out_gone`]).
pub(crate) fn complete_run(
    run: &mut Run,
    limits: KleeneLimits,
    mode: EmissionMode,
    nfa: &Nfa,
) -> Option<Completed> {
    Some(match mode {
        _ if run.kleene_capture.is_none() => Completed::whole(run),
        EmissionMode::Each if nfa.has_final_kleene() => return None,
        EmissionMode::Each => return Completed::each(run, nfa.followed_closure_alias()),
        EmissionMode::Longest => {
            if !Completed::leave_out_gone(run, nfa.followed_closure_alias(), false) {
                return None;
            }
            Completed::whole(run)
        }
        EmissionMode::Subsets => {
            if !Completed::leave_out_gone(run, nfa.followed_closure_alias(), true) {
                return None;
            }
            Completed::subsets(run, limits.max_results)
        }
    })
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
    mode: EmissionMode,
) -> Option<Completed> {
    let state = &nfa.states[run.current_state];
    let final_closure =
        state.state_type == StateType::Kleene && state.self_loop && state.has_epsilon_to_accept;
    if mode == EmissionMode::Each || run.invalidated || !final_closure {
        return None;
    }
    complete_run(run, limits, mode, nfa)
}

/// PERF-01: Optimized version that takes SharedEvent to avoid redundant cloning.
///
/// Takes the resolved `EmissionMode` from the engine; this controls whether
/// Kleene events emit `CompleteAndContinue` (Each), accumulate silently
/// (Longest), or accumulate for their subsets to be enumerated at the end
/// (Subsets).
///
/// The matches it gives, the copies forked into the alternatives of an `or`,
/// and the `or` families the run left, go to `effects`.
///
/// The parts of each condition that read the event alone were read once
/// for the event, before any run (`parts`, [`EventParts`]): the run reads
/// the rest.
#[allow(clippy::too_many_arguments)]
pub(crate) fn advance_run_shared(
    nfa: &Nfa,
    run: &mut Run,
    event: SharedEvent,
    limits: KleeneLimits,
    arrival: &Arrival,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    mode: EmissionMode,
    effects: &mut Effects,
) -> RunAdvanceResult {
    let before = run.current_state;
    let completed = effects.completed.len();
    let result = advance_inner(
        nfa, run, event, limits, arrival, evaluator, parts, mode, effects,
    );
    // The run took an event stamped at or before one a `.not()` clause let
    // pass (`Run::let_pass`): that event is inside the run, which is
    // cancelled, whatever the step completed.
    if run.invalidated {
        effects.completed.truncate(completed);
        return RunAdvanceResult::Invalidate;
    }
    // Out of the closure that the event ended ([`close`]), it is before the same `or`.
    let at = &nfa.states[before];
    let closed = || at.can_close() && nfa.after_closure(at) == Some(run.current_state);
    if run.current_state != before && !closed() {
        move_past_or(nfa, run, effects);
    }
    result
}

/// `run` has moved. Past the `or` it was at, it starts no more alternatives; and it leaves
/// those that it is out of ([`leave_or_families`]).
fn move_past_or(nfa: &Nfa, run: &mut Run, effects: &mut Effects) {
    for m in &mut run.or_families {
        m.forked.clear();
    }
    leave_or_families(nfa, run, effects);
}

/// Drop the run's memberships of the `or`s it has just left, recording them in
/// [`Effects::left`]. A run whose closure the `and` that it completed has left without an
/// event that waits gives no match: it ends none of the others.
pub(crate) fn leave_or_families(nfa: &Nfa, run: &mut Run, effects: &mut Effects) {
    if run.or_families.is_empty() {
        return;
    }
    let (state, seq) = (run.current_state, run.seq);
    let waited = nfa.waited_in(run);
    let gives = waited.is_none_or(|waited| waited.one_waits(run));
    let before = effects.left.len();
    run.or_families.retain(|m| {
        let gone = nfa.or_groups[m.group].is_left_at(state);
        if gone && gives {
            effects.left.push(m.left_by(seq));
        }
        !gone
    });
    if let Some(waited) = waited.filter(|waited| waited.some_go) {
        if effects.left.len() > before {
            waited.list(run, &mut effects.listed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn advance_inner(
    nfa: &Nfa,
    run: &mut Run,
    event: SharedEvent,
    limits: KleeneLimits,
    arrival: &Arrival,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    mode: EmissionMode,
    effects: &mut Effects,
) -> RunAdvanceResult {
    let current_state = &nfa.states[run.current_state];
    let strict = current_state.strict;
    let step = || Step {
        nfa,
        event: &event,
        limits,
        arrival,
        evaluator,
        parts,
        mode,
        strict,
    };

    // NEG-01: Check if event violates any pending negation constraints.
    //
    // An absence in the middle of the pattern (`A -> NOT B -> C`) covers the
    // gap up to the step after it, not that step: the event that takes it
    // closes the gap and is not inside it, even when the forbidden filter
    // fits it too (`A -> NOT B -> B where key == 1`). Such an event is
    // offered to the step after the absence first, and cancels the run only
    // if it does not take it. An `and` that only holds events has not closed
    // the gap: it is for one of those that came by then to do so
    // (`AndState::before_forbidden`).
    let mut inside_gap = false;
    let mut of_each = false;
    for neg in &run.pending_negations {
        let of_its_type = || *event.event_type == neg.forbidden_type;
        if neg.asks_each && of_its_type() && nfa.waited_in(run).is_some() {
            of_each = true;
        } else if neg.violated_in(&event, &run.captured, evaluator, parts) {
            // The event that ends the closure right after is none of its own. That absence is
            // the last of those that the run watches.
            if neg.ends_the_closure && !inside_gap {
                if current_state.until.is_some() {
                    return read_in_its_closure(&step(), run, effects);
                }
                if comes_before_the_phase(nfa, run, &event, evaluator, parts) {
                    return RunAdvanceResult::NoMatch;
                }
            }
            if !neg.until_next || neg.ends_the_closure {
                return RunAdvanceResult::Invalidate;
            }
            inside_gap = true;
        }
    }
    let in_and = current_state.state_type == StateType::And;
    let mut stays = false;
    if of_each && !in_and && !inside_gap {
        if let Some(result) = forbid_each(&step(), run, effects, &mut stays) {
            return result;
        }
    }
    if inside_gap && !in_and {
        // Copies an `or` forked took the event into an alternative; the run
        // they came from did not take it, and the event falls in its gap.
        let followed = leave_absence(&step(), run, effects);
        // Nor does it leave a gap to the events that the step does not fit.
        effects.forks.retain(|fork| !fork.waits);
        let copies = effects.forks.iter_mut().map(|fork| &mut fork.run);
        for holding in copies.chain(std::iter::once(&mut *run)) {
            if let Some(and) = holding.and_state.as_mut().filter(|and| and.only_holds()) {
                and.note_forbidden();
            }
        }
        return match followed {
            Followed::Moved(result) => result,
            Followed::Forked | Followed::Stays | Followed::Nothing => RunAdvanceResult::Invalidate,
        };
    }

    // AND-01: Handle AND states specially
    if in_and {
        return advance_at_and(&step(), run, effects, inside_gap, of_each);
    }

    // NEG-01: a run at a negated step. A forbidden event has invalidated it
    // above. At a step that ends the pattern, alone or with other negated
    // steps after it, the run waits for its deadline, whatever else comes;
    // at one in the middle of the pattern it is open to the steps after it,
    // and the first one it takes ends the absence.
    if current_state.state_type == StateType::Negation {
        let info = current_state.negation_info.as_ref();
        if info.is_none_or(|info| info.ends_pattern) {
            return RunAdvanceResult::NoMatch;
        }
        if stays {
            return RunAdvanceResult::Continue;
        }
        return match follow_past_negation(&step(), run, run.current_state, effects) {
            Followed::Moved(result) => result,
            Followed::Forked => forked_result(strict, effects),
            Followed::Stays => RunAdvanceResult::Stays,
            Followed::Nothing => not_taken(strict),
        };
    }

    // Check if we're at an accept state
    let ctx = step();
    if current_state.state_type == StateType::Accept {
        return complete(&ctx, run, effects);
    }

    if current_state.state_type == StateType::Kleene && current_state.self_loop {
        return advance_in_closure(&ctx, run, effects, stays);
    }

    // Check transitions
    match follow(&ctx, run, run.current_state, false, effects) {
        Followed::Moved(result) => return result,
        Followed::Forked => return forked_result(strict, effects),
        Followed::Stays => return RunAdvanceResult::Stays,
        Followed::Nothing => {}
    }

    // Check epsilon transitions
    for &eps_id in &current_state.epsilon_transitions {
        let eps_state = &nfa.states[eps_id];

        if eps_state.state_type == StateType::Accept {
            return complete(&ctx, run, effects);
        }

        match follow(&ctx, run, eps_id, true, effects) {
            Followed::Moved(result) => return result,
            Followed::Forked => return forked_result(strict, effects),
            Followed::Stays => return RunAdvanceResult::Stays,
            Followed::Nothing => {}
        }
    }

    not_taken(strict)
}

/// The event at hand is offered to the `and` where `run` waits, and to the closure before it
/// that goes on beside it, unless an operand takes it. `inside_gap`: the absence that the run
/// watches forbids it; `of_each`: one asked of each event of the closure may.
#[inline(never)]
fn advance_at_and(
    ctx: &Step<'_>,
    run: &mut Run,
    effects: &mut Effects,
    inside_gap: bool,
    of_each: bool,
) -> RunAdvanceResult {
    let offer = offer_to_and(ctx, run, run.current_state, None);
    if matches!(offer, AndOffer::NotTaken | AndOffer::Held) {
        let and_state = run.and_state.as_mut();
        if inside_gap && !and_state.is_some_and(|and| and.note_forbidden()) {
            return RunAdvanceResult::Invalidate;
        }
        if of_each {
            if let Some(waited) = ctx.nfa.waited_in(run) {
                let forbidden = forbidden_to(ctx, waited, run);
                hold_apart(waited, run, &forbidden, effects);
                if !waited.one_waits(run) {
                    return RunAdvanceResult::Invalidate;
                }
            }
        }
        if ctx.nfa.states[run.current_state].closure.is_some() {
            if let Some(result) = take_beside_the_and(ctx, run, effects) {
                return result;
            }
        }
    }
    match offer {
        AndOffer::Completed => finish_and(ctx, run, effects),
        AndOffer::Taken => RunAdvanceResult::Continue,
        AndOffer::Held => RunAdvanceResult::Held,
        AndOffer::Refuted => RunAdvanceResult::Invalidate,
        // An event stamped too long before those the run holds is hidden
        // from it.
        AndOffer::NotTaken if ctx.strict && fits_event_time(run, None, ctx.event) => {
            RunAdvanceResult::Invalidate
        }
        AndOffer::NotTaken => RunAdvanceResult::NoMatch,
    }
}

/// What becomes of a run that did not take an event offered to the steps that it waits
/// for: it waits on, or ends when it was to take the next one (`strict`,
/// [`State::strict`]).
const fn not_taken(strict: bool) -> RunAdvanceResult {
    if strict {
        RunAdvanceResult::Invalidate
    } else {
        RunAdvanceResult::NoMatch
    }
}

/// The places in the list of the closure `waited` of the events that wait and that
/// the event at hand is forbidden to, by the absences that `run` watches and that
/// are asked of each.
fn forbidden_to(ctx: &Step<'_>, waited: &Waited, run: &mut Run) -> Vec<u32> {
    let mut asked = run.pending_negations.iter().filter(|a| a.asks_each);
    if !asked.any(|absence| {
        *ctx.event.event_type == absence.forbidden_type
            && waited.absence_may_forbid(absence.next_state, run, ctx.event)
    }) {
        return Vec::new();
    }
    let watched = std::mem::take(&mut run.pending_negations);
    let answers = waited.ask(run, |_, captured| {
        let mut of_each = watched.iter().filter(|absence| absence.asks_each);
        of_each.any(|a| a.violated_in(ctx.event, captured, ctx.evaluator, ctx.parts))
    });
    run.pending_negations = watched;
    answers.yes
}

/// The event at hand is of the type that an absence asked of each event of the
/// closure forbids ([`super::each`]). In the middle of the pattern it is offered to
/// the step after the absence first, as when the absence is asked of the run;
/// then the events that it is forbidden to, and that the step did not take it for,
/// wait no more. What became of the run, or `None` when it goes on and the event
/// with it: the closure may take the event yet. `stays`: a copy of the run took the event
/// for the step, which is after `each`, and it is not to be offered it again.
#[cold]
fn forbid_each(
    ctx: &Step<'_>,
    run: &mut Run,
    effects: &mut Effects,
    stays: &mut bool,
) -> Option<RunAdvanceResult> {
    let waited = ctx.nfa.waited_in(run)?;
    let forbidden = forbidden_to(ctx, waited, run);
    if forbidden.is_empty() {
        return None;
    }
    let mut asked = run.pending_negations.iter().filter(|a| a.asks_each);
    let followed = if asked.any(|absence| absence.until_next) {
        leave_absence(ctx, run, effects)
    } else {
        Followed::Nothing
    };
    for at in 0..effects.forks.len() {
        let fork = &mut effects.forks[at];
        if fork.waits {
            waited.let_go(&mut fork.run, &forbidden);
        } else if (fork.run.and_state.as_deref()).is_some_and(AndState::only_holds) {
            // The `and` that an alternative begins with holds the event.
            let theirs = held_apart(waited, &mut fork.run, &forbidden);
            let (of, each) = (fork.of, fork.each);
            effects.forks.extend(theirs.map(|mut run| {
                run.seq = Run::next_seq();
                let waits = false;
                Fork {
                    run,
                    of,
                    waits,
                    each,
                }
            }));
        }
    }
    (effects.forks).retain(|fork| !fork.waits || waited.one_waits(&fork.run));
    match followed {
        Followed::Moved(RunAdvanceResult::Held) => {
            hold_apart(waited, run, &forbidden, effects);
            Some(if waited.one_waits(run) {
                RunAdvanceResult::Held
            } else {
                RunAdvanceResult::Invalidate
            })
        }
        Followed::Moved(result) => Some(result),
        Followed::Forked | Followed::Stays | Followed::Nothing => {
            *stays = matches!(followed, Followed::Stays);
            waited.let_go(run, &forbidden);
            let over = waited.is_over(ctx.nfa, run, ctx.limits.max_events);
            over.then_some(RunAdvanceResult::Invalidate)
        }
    }
}

/// The `and` where `run` is only holds events, and the absence before it forbids
/// the event at hand to the events of the closure at `places`. They wait on when
/// the absence can have ended with an event held by then
/// ([`AndState::note_forbidden`]), in a copy of the run when others wait too.
fn hold_apart(waited: &Waited, run: &mut Run, places: &[u32], effects: &mut Effects) {
    if let Some(mut theirs) = held_apart(waited, run, places) {
        theirs.seq = waited.number_after(run);
        effects.forks.push(Fork {
            run: theirs,
            of: run.seq,
            waits: true,
            each: false,
        });
    }
}

/// The copy of `run` where the events at `places` wait on ([`hold_apart`]), when others wait
/// too: `run` is theirs alone otherwise.
fn held_apart(waited: &Waited, run: &mut Run, places: &[u32]) -> Option<Run> {
    if places.is_empty() {
        return None;
    }
    let mut theirs = run.clone();
    waited.let_go(run, places);
    if !(theirs.and_state.as_mut()).is_some_and(|and| and.note_forbidden()) {
        return None;
    }
    waited.keep(&mut theirs, places);
    if !waited.one_waits(run) {
        *run = theirs;
        return None;
    }
    theirs.go_its_own_way();
    Some(theirs)
}

/// Advance a run at a closure, which has taken its first event: entering it
/// took that one, its condition read by [`step_takes`].
///
/// An event that a step after the closure takes goes to that step, whether
/// or not the closure's own condition fits it: the closure ends there. A
/// trend is the exception, and takes what continues it: `.increasing()`,
/// `.decreasing()`, or a `where` that reads the closure's own alias. A closure
/// whose events fit no step after it is asked first too
/// ([`State::excludes_next`]).
///
/// An event that neither takes leaves the run as it is, open until its
/// `within` elapses, or ends it:
///
/// - where the run takes the next event ([`State::strict`]), any event. A
///   closure that ends the pattern gives its match. One that an absence
///   follows to the end of the pattern waits for the deadline of that
///   absence, out of the closure. Any other run is over.
/// - an event of the type and the group of a trend that ends the pattern,
///   when it does not continue it: the trend gives its match. An event of
///   another group, or one without the value the trend compares, leaves the
///   trend as it is.
///
/// An event that the closure does not take, where the run goes on, ends the closure alone
/// when each of its events comes right after the one before ([`State::unbroken`]). So does the
/// one that the closure has for its end ([`State::until`]): the closure is not asked whether it
/// takes it, and it is offered to the steps after first.
///
/// Where `each` stands before the step after the closure, a copy of the run takes the
/// event for it, and the run stays in the closure, which reads the event as if the step
/// had not taken it: a later event of the step comes after all that the closure took by
/// then. `stays`: a copy has taken it already.
fn advance_in_closure(
    ctx: &Step<'_>,
    run: &mut Run,
    effects: &mut Effects,
    mut stays: bool,
) -> RunAdvanceResult {
    let &Step {
        nfa, event, strict, ..
    } = ctx;
    let closure = &nfa.states[run.current_state];
    if closure.until.is_some()
        && closure.ends_at(event, &run.captured, ctx.evaluator, ctx.parts, true)
    {
        return leave_at_its_end(ctx, run, closure, effects, stays);
    }
    let ends_pattern = closure.has_epsilon_to_accept;
    let steps_first = !(ends_pattern || closure.is_greedy || closure.excludes_next);

    let mut forked = false;
    if steps_first && !stays {
        match leave_closure(ctx, run, closure, effects) {
            Followed::Moved(result) => return result,
            // Each alternative of an `or` reads the events as if it stood
            // alone: for those still open to the run, the closure goes on.
            Followed::Forked => forked = true,
            Followed::Stays => stays = true,
            Followed::Nothing => {}
        }
    }

    debug_assert!(
        closure
            .alias
            .as_deref()
            .is_none_or(|a| run.captured.contains_key(a)),
        "a run at a closure's self-loop has captured the closure's alias"
    );
    if fits_closure(ctx, run, closure) {
        return grow(ctx, run, closure, effects);
    }

    if ends_pattern {
        let ends = strict
            || (closure.is_greedy
                && !other_type(closure, event)
                && of_the_group(closure, run, event, ctx.evaluator)
                && !says_nothing(closure, event));
        if !ends {
            return RunAdvanceResult::NoMatch;
        }
        complete(ctx, run, effects);
        return RunAdvanceResult::Broken;
    }

    if !steps_first && !stays {
        match leave_closure(ctx, run, closure, effects) {
            Followed::Moved(result) => return result,
            Followed::Forked => forked = true,
            Followed::Stays => stays = true,
            Followed::Nothing => {}
        }
    }
    if closure.unbroken && !strict {
        if !close(nfa, run, closure) {
            return RunAdvanceResult::Invalidate;
        }
        if closure.until.is_some() {
            run.watch_the_end_from(event);
        }
    }
    if forked {
        return forked_result(strict, effects);
    }
    if stays {
        return RunAdvanceResult::Stays;
    }
    if !strict {
        return RunAdvanceResult::NoMatch;
    }
    wait_out(nfa, run, closure)
}

/// The event ends `closure`, where `run` is, for a run that was to take it and does not: the run
/// waits for the deadline of the absence that follows the closure to the end of the pattern, out
/// of the closure, or it is over.
fn wait_out(nfa: &Nfa, run: &mut Run, closure: &State) -> RunAdvanceResult {
    match absence_after_closure(nfa, closure) {
        Some(absence) => {
            run.current_state = absence;
            RunAdvanceResult::NoMatch
        }
        None => RunAdvanceResult::Invalidate,
    }
}

/// Advance a run at a closure, at the event that the closure has for its end
/// ([`State::until`]): one that ends the pattern gives its match. Otherwise the run is out of
/// the closure, and the event is offered to the steps after it from there: an `and` that holds
/// it goes on without the closure. `stays` as for [`advance_in_closure`].
#[inline(never)]
fn leave_at_its_end(
    ctx: &Step<'_>,
    run: &mut Run,
    closure: &State,
    effects: &mut Effects,
    stays: bool,
) -> RunAdvanceResult {
    if closure.has_epsilon_to_accept {
        complete(ctx, run, effects);
        return RunAdvanceResult::Broken;
    }
    if !close(ctx.nfa, run, closure) {
        return RunAdvanceResult::Invalidate;
    }
    run.watch_the_end_from(ctx.event);
    let followed = if stays {
        Followed::Stays
    } else {
        leave_closure(ctx, run, closure, effects)
    };
    match followed {
        Followed::Moved(result) => result,
        Followed::Forked => forked_result(ctx.strict, effects),
        Followed::Stays => RunAdvanceResult::Stays,
        Followed::Nothing if ctx.strict => wait_out(ctx.nfa, run, closure),
        Followed::Nothing => RunAdvanceResult::NoMatch,
    }
}

/// Whether `event`, which ends the closure to come, is read late, once an event has ended the
/// closure before, which has an end of its own, and is stamped before that one: it is for
/// neither. One that ends the closure before too could be the event that did.
#[inline(never)]
fn comes_before_the_phase(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    run.watches_from_after(event)
        && nfa
            .closure_with_an_end(run)
            .is_some_and(|before| !before.ends_at(event, &run.captured, evaluator, parts, false))
}

/// Advance a run at a closure with an end of its own, at an event that ends the closure after it
/// (`all B until C -> all D until E`). That one is not open before this one is over: the event
/// is for no step after, and says nothing of what comes next. This closure takes it, or ends at
/// it, or does not read it.
#[inline(never)]
fn read_in_its_closure(ctx: &Step<'_>, run: &mut Run, effects: &mut Effects) -> RunAdvanceResult {
    let closure = &ctx.nfa.states[run.current_state];
    let is_its_end = closure.ends_at(ctx.event, &run.captured, ctx.evaluator, ctx.parts, true);
    if !is_its_end && fits_closure(ctx, run, closure) {
        return grow(ctx, run, closure, effects);
    }
    if (closure.unbroken || is_its_end) && !ctx.strict && !close(ctx.nfa, run, closure) {
        return RunAdvanceResult::Invalidate;
    }
    if is_its_end {
        run.watch_the_end_from(ctx.event);
    }
    not_taken(ctx.strict)
}

/// Whether the event fits the condition of `closure`, which has taken its first.
#[allow(clippy::inline_always)] // a run in its closure costs no other call
#[inline(always)]
fn fits_closure(ctx: &Step<'_>, run: &Run, closure: &State) -> bool {
    let (evaluator, parts) = (ctx.evaluator, ctx.parts);
    step_matches(ctx.event, closure, &run.captured, evaluator, parts, true)
}

/// `closure` takes the event, which fits it.
#[allow(clippy::inline_always)] // a run in its closure costs no other call
#[inline(always)]
fn grow(ctx: &Step<'_>, run: &mut Run, closure: &State, effects: &mut Effects) -> RunAdvanceResult {
    let event = Arc::clone(ctx.event);
    if !take_in_closure(ctx, run, closure) {
        // The event is the closure's last, and past the ones it lists:
        // under `.each()` too it gives no match of its own.
        run.take_past_the_list(event, closure.alias.as_deref(), ctx.arrival);
        return RunAdvanceResult::Continue;
    }
    // PERF(Opt4): Use push_at_kleene to avoid re-allocating captured key
    run.push_at_kleene(event, &closure.alias, *ctx.arrival);
    grown(ctx, run, closure, effects)
}

/// The closure before the `and` where `run` is takes the event, which no operand has, when it
/// goes on ([`open_closure`]) and the event is one of its own: `None` when it does not.
/// The event leaves the closure if an operand takes one that waits: as one that waits, it can
/// open a run of its own. One that the closure has for its end ([`State::until`]) ends it there,
/// and what waits in the `and` goes on waiting, the event too where an operand holds it.
#[inline(never)]
fn take_beside_the_and(
    ctx: &Step<'_>,
    run: &mut Run,
    effects: &mut Effects,
) -> Option<RunAdvanceResult> {
    let closure = open_closure(ctx.nfa, run)?;
    if comes_too_late(run, ctx.event)
        && !ends_late(ctx.nfa, run, ctx.event, ctx.evaluator, ctx.parts)
    {
        // As one in its closure, which hides the event.
        effects.hidden |= could_grow(run, ctx.event, closure, ctx.evaluator, ctx.parts);
        return None;
    }
    if closure.until.is_some()
        && closure.ends_at(ctx.event, &run.captured, ctx.evaluator, ctx.parts, true)
    {
        if let Some(and) = run.and_state.as_deref_mut() {
            and.closure_is_over = true;
        }
        return None;
    }
    if !fits_closure(ctx, run, closure) {
        return None;
    }
    Some(match grow(ctx, run, closure, effects) {
        RunAdvanceResult::Continue => RunAdvanceResult::Held,
        ended => ended,
    })
}

/// End `closure`, where the run is, at an event that it does not take: the run goes on without
/// it, from where it waits for the next step ([`Nfa::after_closure`]). Whether something can
/// come of it: where the events of the closure each wait for their own, one waits.
///
/// The run has taken nothing: it is before the `or` that follows, and its copies in there.
fn close(nfa: &Nfa, run: &mut Run, closure: &State) -> bool {
    if let Some(after) = nfa.after_closure(closure) {
        run.current_state = after;
    }
    let Some(waited) = nfa.waited_in(run) else {
        return true;
    };
    if waited.some_are_gone(run) {
        waited.name_the_last(run);
    }
    waited.one_waits(run)
}

/// Offer the event to the steps after `closure`, where the run is.
fn leave_closure(
    ctx: &Step<'_>,
    run: &mut Run,
    closure: &State,
    effects: &mut Effects,
) -> Followed {
    let exits = closure.epsilon_transitions.iter();
    Followed::first_moved(exits.map(|&exit| follow(ctx, run, exit, true, effects)))
}

/// `closure` takes the event, in the capture of the run: whether the event
/// is among those it lists, whatever the emission mode.
fn take_in_closure(ctx: &Step<'_>, run: &mut Run, closure: &State) -> bool {
    let listed = run.kleene_capture.get_or_insert_with(Box::default).take(
        ctx.event,
        closure.alias.as_deref(),
        ctx.limits.max_events,
    );
    if !listed {
        if let Some(waited) = &ctx.nfa.waited {
            waited.note_past_the_list(closure.id);
        }
    }
    listed
}

/// What `closure` gives once the run has taken an event into it: under
/// `.each()`, when it ends the pattern, its match as it stands, one per
/// event. Otherwise it is silent: a closure followed by another step is no
/// match until that step arrives, and `.longest()` and `.subsets()` give
/// theirs as the closure ends.
///
/// Where something follows the closure, an event that does not meet the condition
/// on those that give a match ([`State::gives`]) waits for nothing. The run is over
/// when no other event waits and the closure lists no more.
fn grown(
    ctx: &Step<'_>,
    run: &mut Run,
    closure: &State,
    effects: &mut Effects,
) -> RunAdvanceResult {
    if ctx.mode != EmissionMode::Each || !closure.has_epsilon_to_accept {
        if closure.gives.is_some() {
            closure.let_the_last_go(run, ctx.nfa, ctx.event, ctx.evaluator);
            let waited = ctx.nfa.waited_in(run);
            if waited.is_some_and(|waited| waited.is_over(ctx.nfa, run, ctx.limits.max_events)) {
                return RunAdvanceResult::Drained;
            }
        }
        return RunAdvanceResult::Continue;
    }
    effects.completed.push(Completed::so_far(run));
    RunAdvanceResult::CompleteAndContinue
}

/// What becomes of a run whose event went into `or` alternatives on its
/// copies. It stays, open to the other alternatives; one that was to take
/// the next event (`strict`) cannot take any (that event would have to start
/// one, and this one is already in its copies), so it ends, silently.
fn forked_result(strict: bool, effects: &Effects) -> RunAdvanceResult {
    if strict {
        RunAdvanceResult::Drained
    } else if effects.took() {
        RunAdvanceResult::Continue
    } else {
        RunAdvanceResult::Held
    }
}

/// The event being processed, and what processing it needs.
pub(crate) struct Step<'a> {
    pub nfa: &'a Nfa,
    pub event: &'a SharedEvent,
    pub limits: KleeneLimits,
    pub arrival: &'a Arrival,
    pub evaluator: Option<&'a dyn ExprEvaluator>,
    /// The parts of the conditions that read the event alone, read once
    /// for it.
    pub parts: &'a EventParts,
    pub mode: EmissionMode,
    /// Whether the run was to take it, or to end ([`State::strict`]).
    pub strict: bool,
}

/// What following the transitions of one state did.
#[derive(Clone, Copy)]
enum Followed {
    /// No transition took the event.
    Nothing,
    /// The run moved; this is what advancing it produced.
    Moved(RunAdvanceResult),
    /// The event went into `or` alternatives on copies of the run, which
    /// stays where it was.
    Forked,
    /// A step after `each` took the event on a copy of the run, which is as it was
    /// ([`copy_enters`]).
    Stays,
}

// Each run offered an event gives one of these back through several calls,
// whether it completes or not: it stays in a register.
const _: () = assert!(size_of::<Followed>() <= size_of::<usize>());

impl Followed {
    /// What `ways` did, each tried in turn until one moves the run.
    fn first_moved(ways: impl Iterator<Item = Self>) -> Self {
        let mut done = Self::Nothing;
        for way in ways {
            match way {
                Self::Nothing => {}
                Self::Forked | Self::Stays => done = way,
                moved => return moved,
            }
        }
        done
    }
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
    effects: &mut Effects,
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
            if nfa.states[next_id].each {
                if copy_enters(ctx, run, next_id, effects) {
                    return Followed::Stays;
                }
                continue;
            }
            if let Some(result) = enter(ctx, run, next_id, effects) {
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
                done => return done,
            }
        }
        if other_type(&nfa.states[next_id], ctx.event) {
            continue;
        }
        // It starts no alternative of an `or`: nothing else is open to the run.
        if nfa.states[next_id].each {
            if copy_enters(ctx, run, next_id, effects) {
                return Followed::Stays;
            }
            continue;
        }
        match plan(nfa, run, split, next_id) {
            Plan::Skip => {}
            Plan::Take => {
                if let Some(result) = enter(ctx, run, next_id, effects) {
                    set_rank(nfa, run, split, next_id);
                    return Followed::Moved(result);
                }
            }
            Plan::Fork(g) => {
                let mut copy = run.clone();
                let Some(result) = enter(ctx, &mut copy, next_id, effects) else {
                    continue;
                };
                if !matches!(result, RunAdvanceResult::Continue | RunAdvanceResult::Held) {
                    // Not a step into an alternative still open: commit.
                    *run = copy;
                    set_rank(nfa, run, split, next_id);
                    return Followed::Moved(result);
                }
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
                            way: 0,
                        });
                        family
                    }
                };
                copy.seq = Run::next_seq();
                join_ors(nfa, &mut copy, family, split, next_id);
                leave_or_families(nfa, &mut copy, effects);
                effects.forks.push(Fork {
                    run: copy,
                    of: run.seq,
                    waits: false,
                    each: false,
                });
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
    effects: &mut Effects,
) -> Followed {
    let info = ctx.nfa.states[neg_id].negation_info.as_ref();
    if info.is_none_or(|info| info.ends_pattern) {
        return Followed::Nothing;
    }
    follow_past_negation(ctx, run, neg_id, effects)
}

/// Offer the event to the steps after the absence the run is watching in
/// the middle of the pattern, and to nothing else: from the negated step
/// the run waits at, or past the closure before it.
fn leave_absence(ctx: &Step<'_>, run: &mut Run, effects: &mut Effects) -> Followed {
    let nfa = ctx.nfa;
    let state = &nfa.states[run.current_state];
    if state.state_type == StateType::Negation {
        return follow_past_negation(ctx, run, run.current_state, effects);
    }
    let exits = state.epsilon_transitions.iter();
    let next = exits.flat_map(|&exit| &nfa.states[exit].transitions);
    let negated = next.filter(|&&next| nfa.states[next].state_type == StateType::Negation);
    Followed::first_moved(
        negated.map(|&next| past_negation_reached_by_epsilon(ctx, run, next, effects)),
    )
}

/// Offer the event to the steps after the negated step `neg_id`, which is
/// in the middle of the pattern. The step that takes it ends every absence
/// the run was watching until its next step: the run, or the copy an `or`
/// forked, moves on without them. A run the event does not move keeps them,
/// and so do one whose `and` only holds the event and the copy that waits on for the
/// events of a closure that the step does not fit.
fn follow_past_negation(
    ctx: &Step<'_>,
    run: &mut Run,
    neg_id: usize,
    effects: &mut Effects,
) -> Followed {
    let Some(info) = ctx.nfa.states[neg_id].negation_info.as_ref() else {
        return Followed::Nothing;
    };
    let watched = std::mem::take(&mut run.pending_negations);
    run.pending_negations = watched.iter().filter(|n| !n.until_next).cloned().collect();
    let followed = follow(ctx, run, info.continue_state, true, effects);
    for fork in &mut effects.forks {
        if fork.waits || only_holds(&fork.run) {
            fork.run.pending_negations.clone_from(&watched);
        }
    }
    if !matches!(followed, Followed::Moved(_)) || only_holds(run) {
        run.pending_negations = watched;
    }
    followed
}

/// A condition a run may read for an event: see [`waits_at`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum Waiting {
    /// The condition of the step at this state.
    Step(usize),
    /// The `where` of an option of an `and`: the AND state, the branch, the
    /// option.
    Option(usize, usize, usize),
    /// The condition of the negated step whose absence confirms the run to
    /// this state (`NegationConstraint::next_state`).
    Absence(usize),
    /// The condition of the event that ends the closure at this state.
    Until(usize),
}

/// Each condition that advancing `run` may read for an event of type
/// `event_type`, as [`advance_inner`] reads them: each absence the run
/// watches, and those before the anchor of the trend it waits for
/// ([`State::hold_the_base`]), which are read whether or not they hold its
/// base already; then each step its state leads to, as though none took the
/// event: the closure's own step, the steps after its state and after
/// each epsilon transition, past a negated step in the middle of the
/// pattern, and the operands of an `and` the run has not matched. A
/// transition a copy of the run follows is not the run's ([`plan`]). The
/// engine reads the parts of these conditions that read the event alone
/// before any run ([`EventParts`]).
pub(crate) fn waits_at(nfa: &Nfa, run: &Run, event_type: &str, wait: &mut impl FnMut(Waiting)) {
    for neg in &run.pending_negations {
        if neg.forbidden_type == event_type {
            wait(Waiting::Absence(neg.next_state));
        }
    }
    let state = &nfa.states[run.current_state];
    let hold_the_base = state.hold_the_base.iter();
    for info in hold_the_base.filter_map(|&absence| nfa.states[absence].negation_info.as_ref()) {
        if info.forbidden_type == event_type {
            wait(Waiting::Absence(info.continue_state));
        }
    }
    match state.state_type {
        StateType::And => {
            options_waiting(state, matched_in(run), event_type, wait);
            if let Some(closure) = open_closure(nfa, run) {
                if !other_type_named(closure, event_type) {
                    wait(Waiting::Step(closure.id));
                }
                if closure.ends_at_type(event_type) {
                    wait(Waiting::Until(closure.id));
                }
            }
        }
        StateType::Negation => {
            if let Some(info) = state
                .negation_info
                .as_ref()
                .filter(|info| negation_in_middle(nfa, info))
            {
                steps_waiting(nfa, run, info.continue_state, true, event_type, wait, 0);
            }
        }
        StateType::Start | StateType::Accept => {}
        StateType::Normal | StateType::Kleene => {
            let closure = state.state_type == StateType::Kleene && state.self_loop;
            if closure && !other_type_named(state, event_type) {
                wait(Waiting::Step(run.current_state));
            }
            if state.ends_at_type(event_type) {
                wait(Waiting::Until(run.current_state));
            }
            // A closure that ends the pattern reads nothing else.
            if closure && state.has_epsilon_to_accept {
                return;
            }
            steps_waiting(nfa, run, run.current_state, false, event_type, wait, 0);
            for &eps_id in &state.epsilon_transitions {
                if nfa.states[eps_id].state_type == StateType::Accept {
                    return;
                }
                steps_waiting(nfa, run, eps_id, true, event_type, wait, 0);
            }
        }
    }
}

/// The steps after `split` that [`follow`] offers an event of type
/// `event_type` to, for [`waits_at`]. `depth` bounds the negated steps
/// crossed.
fn steps_waiting(
    nfa: &Nfa,
    run: &Run,
    split: usize,
    via_epsilon: bool,
    event_type: &str,
    wait: &mut impl FnMut(Waiting),
    depth: usize,
) {
    if depth > nfa.states.len() {
        return;
    }
    for &next_id in &nfa.states[split].transitions {
        let next = &nfa.states[next_id];
        if via_epsilon && next.state_type == StateType::Negation {
            if let Some(info) = next
                .negation_info
                .as_ref()
                .filter(|info| negation_in_middle(nfa, info))
            {
                steps_waiting(
                    nfa,
                    run,
                    info.continue_state,
                    true,
                    event_type,
                    wait,
                    depth + 1,
                );
            }
            continue;
        }
        if other_type_named(next, event_type)
            || (!nfa.or_groups.is_empty() && matches!(plan(nfa, run, split, next_id), Plan::Skip))
        {
            continue;
        }
        match next.state_type {
            // Entered without reading: its absence is watched.
            StateType::Negation => {}
            StateType::And => options_waiting(next, |_| false, event_type, wait),
            _ => wait(Waiting::Step(next_id)),
        }
    }
}

/// [`waits_at`] for runs that the index files at `state`
/// ([`crate::run_index`]): at an `and`, for its operands in `lacked`, a bit
/// each, those that a run there has not matched.
pub(crate) fn filed_waits_at(
    nfa: &Nfa,
    state: usize,
    lacked: u64,
    event_type: &str,
    wait: &mut impl FnMut(Waiting),
) {
    let state = &nfa.states[state];
    if state.and_config.is_some() {
        return options_waiting(state, |i| lacked >> i & 1 == 0, event_type, wait);
    }
    if let [next] = state.transitions[..] {
        match nfa.states[next].and_config {
            Some(_) => options_waiting(&nfa.states[next], |_| false, event_type, wait),
            None => wait(Waiting::Step(next)),
        }
    }
}

/// Whether a run has matched an operand of its `and`, by its place.
fn matched_in(run: &Run) -> impl Fn(usize) -> bool + '_ {
    let and_state = run.and_state.as_deref();
    move |i| and_state.is_some_and(|and| and.is_branch_completed(i))
}

/// The options of the AND state `state` that [`offer_to_and`] reads an
/// event of type `event_type` with: each in a branch that is not `matched`
/// (none is as a run enters the `and`).
fn options_waiting(
    state: &State,
    matched: impl Fn(usize) -> bool,
    event_type: &str,
    wait: &mut impl FnMut(Waiting),
) {
    let Some(config) = state.and_config.as_ref() else {
        return;
    };
    for (idx, branch) in config.branches.iter().enumerate() {
        if matched(idx) {
            continue;
        }
        for (at, option) in branch.options.iter().enumerate() {
            if option.event_type == event_type {
                wait(Waiting::Option(state.id, idx, at));
            }
        }
    }
}

/// [`other_type`] for an event of type `event_type`.
fn other_type_named(state: &State, event_type: &str) -> bool {
    !matches!(state.state_type, StateType::Negation | StateType::And)
        && state.event_type.as_ref().is_some_and(|et| et != event_type)
}

/// Whether `event` cannot move, end or complete `run`, which advancing it
/// would only report as [`RunAdvanceResult::NoMatch`]: the run waits in a
/// plain step, with no absence to watch and no closure exit, and each step
/// it could take next is for another event type, or it is in an `and`, with
/// no absence to watch, and no operand that it lacks takes this type. Checked before advancing,
/// it spares most of the runs an event visits the whole advance (such an event ends a run
/// that takes the next one, [`State::strict`], so it is advanced).
#[inline]
pub(crate) fn passes_over(nfa: &Nfa, run: &Run, event: &SharedEvent) -> bool {
    let state = &nfa.states[run.current_state];
    // The type that a pending absence forbids is none that the state of the run takes.
    if state.strict || !run.pending_negations.is_empty() {
        return false;
    }
    match state.state_type {
        StateType::Normal => {
            state.epsilon_transitions.is_empty()
                && state
                    .transitions
                    .iter()
                    .all(|&t| other_type(&nfa.states[t], event))
        }
        StateType::And => {
            !lacks_an_operand_for(state, run, event)
                && (state.closure.is_none()
                    || open_closure(nfa, run).is_none_or(|closure| {
                        other_type(closure, event) && !closure.ends_at_type(&event.event_type)
                    }))
        }
        _ => false,
    }
}

/// Whether an operand that `run` lacks, of its `and` at `state`, takes the type of
/// `event`. Not in the way of the runs that are in no `and`.
#[inline(never)]
fn lacks_an_operand_for(state: &State, run: &Run, event: &SharedEvent) -> bool {
    let mut lacks = false;
    options_waiting(state, matched_in(run), &event.event_type, &mut |_| {
        lacks = true;
    });
    lacks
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
/// the same whichever run answers first. The parts that read the event
/// alone are those the engine read once for the event ([`EventParts`]),
/// which counted them, the run hiding the event or not. An event it says yes to counts in
/// `SaseEngine::total_steps_out_of_order`. A run at a closure, at an
/// absence or that takes the next event is offered every event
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
    parts: &EventParts,
) -> bool {
    let state = &nfa.states[run.current_state];
    let closure = if state.self_loop {
        Some(state)
    } else {
        open_closure(nfa, run)
    };
    closure.is_some_and(|closure| could_grow(run, event, closure, evaluator, parts))
        || a_step_could_take(nfa, run, event, evaluator, parts)
}

/// Whether a step that `run` waits for would take `event`, which the run hides, its closure
/// left aside. The check counts only its answer ([`could_take`]).
pub(crate) fn a_step_could_take(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    let uncounted = evaluator.map(Uncounted);
    let evaluator = uncounted.as_ref().map(|e| e as &dyn ExprEvaluator);
    quietly(|| {
        let state = &nfa.states[run.current_state];
        match state.state_type {
            StateType::Normal | StateType::Kleene => {
                steps_from(nfa, run, event, run.current_state, evaluator, parts)
                    || state
                        .epsilon_transitions
                        .iter()
                        .any(|&e| steps_from(nfa, run, event, e, evaluator, parts))
            }
            StateType::And | StateType::Negation => {
                could_enter(nfa, run, event, state, evaluator, parts)
            }
            StateType::Start | StateType::Accept => false,
        }
    })
}

/// Whether the condition of `closure`, where `run` is or that goes on beside its `and`, fits
/// `event`, which the run hides. The check counts only its answer ([`could_take`]).
fn could_grow(
    run: &Run,
    event: &SharedEvent,
    closure: &State,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    let uncounted = evaluator.map(Uncounted);
    let evaluator = uncounted.as_ref().map(|e| e as &dyn ExprEvaluator);
    quietly(|| step_matches(event, closure, &run.captured, evaluator, parts, false))
}

/// An evaluator that reads every expression as the one it wraps reads an
/// expression whose losses it does not count
/// ([`ExprEvaluator::eval_uncounted`]): [`could_take`]'s.
pub(crate) struct Uncounted<'a>(pub(crate) &'a dyn ExprEvaluator);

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

    fn lets_through(&self, stream: usize, event: &varpulis_core::Event) -> bool {
        self.0.lets_through(stream, event)
    }

    fn apart(&self, ask: &mut dyn FnMut()) {
        self.0.apart(ask);
    }

    fn was_cut(&self) -> bool {
        self.0.was_cut()
    }

    fn compare(&self, left: &Value, right: &Value, op: CompareOp, _: bool) -> Option<bool> {
        self.0.compare(left, right, op, false)
    }

    fn indexable_comparisons(&self) -> bool {
        self.0.indexable_comparisons()
    }

    fn reads_only_events(&self, expr: &varpulis_core::ast::Expr) -> bool {
        self.0.reads_only_events(expr)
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
    parts: &EventParts,
) -> bool {
    nfa.states[split]
        .transitions
        .iter()
        .filter(|&&next| !matches!(plan(nfa, run, split, next), Plan::Skip))
        .any(|&next| could_enter(nfa, run, event, &nfa.states[next], evaluator, parts))
}

/// Whether `state`, where `run` is or could go next, would take `event` in
/// a step ([`could_take`]). An absence is no step: the step after it, when
/// one follows, is. An `and` takes the event in an operand the run has not
/// matched: an option of the event's type whose `where` holds, or, when it
/// reads an operand not matched yet, for which the event would wait.
fn could_enter(
    nfa: &Nfa,
    run: &Run,
    event: &SharedEvent,
    state: &State,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    if state.asks != Asks::Nothing {
        if let Some(waited) = nfa.waited_in(run) {
            if state.asks == Asks::Each {
                let left = left_to_ask(waited, state, run, event, evaluator, parts, false);
                let Some(left) = left else {
                    return false;
                };
                let takes = |captured: &_| rest_holds(Some(left), event, captured, evaluator);
                return waited.one_says(run, takes);
            }
            if !waited.one_waits(run) {
                return false;
            }
        }
    }
    match state.state_type {
        StateType::Negation => state.negation_info.as_ref().is_some_and(|info| {
            negation_in_middle(nfa, info)
                && steps_from(nfa, run, event, info.continue_state, evaluator, parts)
        }),
        StateType::And => state.and_config.as_ref().is_some_and(|config| {
            let matched = |i: usize| {
                run.and_state
                    .as_ref()
                    .is_some_and(|and| and.is_branch_completed(i))
            };
            config.branches.iter().enumerate().any(|(i, branch)| {
                !matched(i)
                    && branch.options.iter().enumerate().any(|(at, option)| {
                        if *event.event_type != option.event_type {
                            return false;
                        }
                        let whole = option.predicate.as_ref();
                        let reading = parts.option(state.id, i, at, whole, event, evaluator, false);
                        if option.sibling_refs.iter().all(|&r| matched(r)) {
                            rest_holds(reading, event, &run.captured, evaluator)
                        } else {
                            reading.is_some()
                        }
                    })
            })
        }),
        _ => !other_type(state, event) && step_takes(run, event, state, evaluator, parts, false),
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

/// `run` follows the alternative that starts at `next`, as a member of
/// `family` in each `or` it enters there from `split`.
pub(crate) fn join_ors(nfa: &Nfa, run: &mut Run, family: u64, split: usize, next: usize) {
    for group in nfa.or_splits(split, next) {
        let mut entries = nfa.or_groups[group].entries.iter();
        run.or_families.retain(|m| m.group != group);
        run.or_families.push(OrFamily {
            group,
            family,
            forked: Vec::new(),
            rank: entries.position(|&e| e == next).unwrap_or(usize::MAX),
            way: 0,
        });
    }
}

/// The run, if it is a member of the family of the `or` it entered from
/// `split` at `next`, now follows that alternative.
fn set_rank(nfa: &Nfa, run: &mut Run, split: usize, next: usize) {
    if run.or_families.is_empty() {
        return;
    }
    let entered = nfa.or_split(split, next);
    let member = run.or_families.iter().find(|m| Some(m.group) == entered);
    if let Some(family) = member.map(|m| m.family) {
        join_ors(nfa, run, family, split, next);
    }
}

/// Whether `state`, a step, takes `event` for a run that captured
/// `captured`: its type, then its condition. The parts of the condition
/// that read the event alone are those the engine read once for the event
/// ([`EventParts::step`]); the run reads the rest. `checked`: the engine
/// read them before the runs (see `EventParts::rest_of`).
#[inline]
pub(crate) fn step_matches(
    event: &varpulis_core::Event,
    state: &State,
    captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    checked: bool,
) -> bool {
    if state
        .event_type
        .as_ref()
        .is_some_and(|et| *event.event_type != *et)
    {
        return false;
    }
    rest_holds(
        parts.step(state, event, evaluator, checked),
        event,
        captured,
        evaluator,
    )
}

/// What is left to ask, for `event`, of each event of the closure `waited` that waits in
/// `run`, by `state`, a step that asks each: its condition without the parts that read the
/// event alone, as [`step_matches`] reads it. `None` when it takes the event for none of
/// them, by its type, by those parts, or at a look ([`super::each::Look`]).
#[inline]
#[allow(clippy::option_option)] // as `Reading`
fn left_to_ask<'a>(
    waited: &Waited,
    state: &'a State,
    run: &Run,
    event: &varpulis_core::Event,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &'a EventParts,
    checked: bool,
) -> super::event_parts::Reading<'a> {
    let of_another_type = |ty: &String| *event.event_type != *ty;
    if state.event_type.as_ref().is_some_and(of_another_type) {
        return None;
    }
    let left = parts.step(state, event, evaluator, checked)?;
    let may_take = waited.step_may_take(state.id, run, event);
    may_take.then_some(left)
}

/// Whether `state`, a step the run could take next, takes `event`: its type
/// and its `where` ([`step_matches`]).
///
/// The first event of a closure whose condition reads the closure's own
/// alias (`v > b.v as b`) has no event of the closure to compare with. The
/// parts that read the event alone, read once for the event, decide first:
/// they read no alias. When the event before it carries what the rest of
/// the condition reads through the alias, the rest reads that event under
/// the alias, as a step reads its condition: `.increasing()` and
/// `.decreasing()` compare the first event with the step before. Otherwise,
/// and when no event comes before it, the rest is read in three values
/// ([`takes_on_first_entry`]), the keys of a trend's group excepted: an
/// event of another group than the event before it is not taken
/// ([`of_the_group`]).
#[inline]
fn step_takes(
    run: &Run,
    event: &SharedEvent,
    state: &State,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    checked: bool,
) -> bool {
    let first_entry = state
        .alias
        .as_deref()
        .filter(|alias| state.is_greedy && !run.captured.contains_key(*alias));
    let Some(alias) = first_entry else {
        return step_matches(event, state, &run.captured, evaluator, parts, checked);
    };
    if state
        .event_type
        .as_ref()
        .is_some_and(|et| *event.event_type != *et)
    {
        return false;
    }
    let Some(rest) = parts.step(state, event, evaluator, checked) else {
        return false;
    };
    // The part that reads the alias is in the rest.
    let Some(predicate) = rest else {
        return true;
    };
    match run.last_event() {
        Some(prev) if prev_event_has_referenced_fields(predicate, prev, alias) => {
            takes_after_base(predicate, event, &run.captured, alias, prev, evaluator)
        }
        prev => {
            (prev.is_none() || of_the_group(state, run, event, evaluator))
                && takes_on_first_entry(predicate, event, &run.captured, alias, evaluator)
        }
    }
}

/// Move the run to `next_id` if the event takes that step; what advancing
/// produced, or `None` when the event does not take it.
#[inline]
fn enter(
    ctx: &Step<'_>,
    run: &mut Run,
    next_id: usize,
    effects: &mut Effects,
) -> Option<RunAdvanceResult> {
    if ctx.nfa.states[next_id].asks == Asks::Nothing {
        enter_whole(ctx, run, next_id, effects)
    } else {
        enter_for_each(ctx, run, next_id, effects)
    }
}

/// [`enter`] the step `next_id`, which `each` stands before ([`State::each`]), on a copy of
/// the run: the copy goes on with the event, and the run waits for the next. Whether the
/// step took it.
///
/// A copy that the event completes gives its match under the number of the run, among
/// those of the runs that the event completes too.
#[inline(never)]
fn copy_enters(ctx: &Step<'_>, run: &mut Run, next_id: usize, effects: &mut Effects) -> bool {
    let Step { nfa, event, .. } = *ctx;
    let next_state = &nfa.states[next_id];
    let asks_nothing = next_state.asks == Asks::Nothing;
    // The run is copied for an event that the step takes.
    let takes = if asks_nothing {
        step_takes(run, event, next_state, ctx.evaluator, ctx.parts, true)
    } else {
        may_take_for_one(ctx, run, next_state)
    };
    if !takes {
        return false;
    }
    let forks = effects.forks.len();
    let mut copy = run.clone();
    let result = if asks_nothing {
        take(ctx, &mut copy, next_id, effects)
    } else {
        let Some(result) = enter_for_each(ctx, &mut copy, next_id, effects) else {
            return false;
        };
        // The events of the closure that the step does not fit wait in the run, with
        // those that it does.
        effects.forks.truncate(forks);
        result
    };
    let goes_on = result == RunAdvanceResult::Continue;
    if goes_on {
        copy.seq = Run::next_seq();
    }
    copy.go_its_own_way();
    move_past_or(nfa, &mut copy, effects);
    if goes_on {
        effects.forks.push(Fork {
            run: copy,
            of: run.seq,
            waits: false,
            each: true,
        });
    }
    true
}

/// Whether the step takes the event for one of the events of the closure that wait. True
/// where it asks them nothing one by one: [`enter_for_each`] says then what it takes.
fn may_take_for_one(ctx: &Step<'_>, run: &mut Run, next_state: &State) -> bool {
    let (event, evaluator) = (ctx.event, ctx.evaluator);
    let Some(waited) = ctx.nfa.waited_in(run) else {
        return true;
    };
    if next_state.asks == Asks::Any {
        return true;
    }
    let left = left_to_ask(waited, next_state, run, event, evaluator, ctx.parts, true);
    let Some(left) = left else { return false };
    let answers = waited.ask(run, |_, captured| {
        rest_holds(Some(left), event, captured, evaluator)
    });
    !answers.yes.is_empty()
}

/// [`enter`] where the step asks something of the events of the closure before it
/// that wait ([`super::each`]). It takes the event for those that it fits, and a
/// copy of the run waits on for the others: there is none where the step takes the next
/// event ([`State::strict`]), for it is not the next of theirs.
#[inline(never)]
fn enter_for_each(
    ctx: &Step<'_>,
    run: &mut Run,
    next_id: usize,
    effects: &mut Effects,
) -> Option<RunAdvanceResult> {
    let nfa = ctx.nfa;
    let next_state = &nfa.states[next_id];
    let of_another_type = |ty: &String| *ctx.event.event_type != *ty;
    if next_state.negation_info.is_none()
        && next_state.event_type.as_ref().is_some_and(of_another_type)
    {
        return None;
    }
    let Some(waited) = nfa.waited_in(run) else {
        return enter_whole(ctx, run, next_id, effects);
    };
    if next_state.asks == Asks::Any {
        // Each waits: the step reads the last that the closure took, listed or not.
        if !waited.some_are_gone(run) {
            return enter_whole(ctx, run, next_id, effects);
        }
        // Put back when the closure goes on: it takes more events after its last, or what ends
        // it beside an `and` is compared with that one.
        let last = waited.name_the_last(run)?;
        let entered = enter_whole(ctx, run, next_id, effects);
        let goes_on = |run| open_closure(nfa, run).is_some_and(State::end_reads_it);
        if entered.is_none() || goes_on(&*run) {
            waited.name(run, last);
        }
        return entered;
    }
    let (event, evaluator) = (ctx.event, ctx.evaluator);
    let left = left_to_ask(waited, next_state, run, event, evaluator, ctx.parts, true)?;
    let answers = waited.ask(run, |_, captured| {
        rest_holds(Some(left), event, captured, evaluator)
    });
    if answers.yes.is_empty() {
        return None;
    }
    if answers.others && !ctx.strict {
        effects.forks.push(Fork {
            run: waited.for_the_others(nfa, run, &answers.yes),
            of: run.seq,
            waits: true,
            each: false,
        });
    }
    waited.keep(run, &answers.yes);
    Some(take(ctx, run, next_id, effects))
}

/// [`enter`] where the step is asked once for the run.
#[inline]
fn enter_whole(
    ctx: &Step<'_>,
    run: &mut Run,
    next_id: usize,
    effects: &mut Effects,
) -> Option<RunAdvanceResult> {
    let Step {
        nfa,
        event,
        evaluator,
        parts,
        ..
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
    // takes, or holds. Another leaves the run where it was, free to
    // follow another transition (an `or` alternative).
    if next_state.state_type == StateType::And {
        let at = &nfa.states[run.current_state];
        let closure = (at.state_type == StateType::Kleene && at.self_loop).then_some(at);
        return match offer_to_and(ctx, run, next_id, closure) {
            AndOffer::Completed => {
                run.current_state = next_id;
                Some(finish_and(ctx, run, effects))
            }
            AndOffer::Taken => {
                run.current_state = next_id;
                Some(RunAdvanceResult::Continue)
            }
            AndOffer::Held => {
                run.current_state = next_id;
                Some(RunAdvanceResult::Held)
            }
            AndOffer::NotTaken | AndOffer::Refuted => {
                run.and_state = None;
                None
            }
        };
    }

    if !step_takes(run, event, next_state, evaluator, parts, true) {
        return None;
    }
    Some(take(ctx, run, next_id, effects))
}

/// The step `next_id` takes the event.
#[inline]
fn take(ctx: &Step<'_>, run: &mut Run, next_id: usize, effects: &mut Effects) -> RunAdvanceResult {
    let nfa = ctx.nfa;
    let next_state = &nfa.states[next_id];
    run.current_state = next_id;
    run.push_at(
        Arc::clone(ctx.event),
        next_state.alias.clone(),
        *ctx.arrival,
    );

    if next_state.state_type == StateType::Accept {
        return complete(ctx, run, effects);
    }

    // Arrive at a negated step now rather than on the next event.
    if enter_negation_if_next(nfa, run) {
        return RunAdvanceResult::Continue;
    }

    if next_state.state_type == StateType::Kleene && next_state.self_loop {
        take_in_closure(ctx, run, next_state);
        return grown(ctx, run, next_state, effects);
    }

    RunAdvanceResult::Continue
}

/// What an AND state did with an event offered to it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AndOffer {
    /// No open branch takes the event.
    NotTaken,
    /// It waits for the siblings its branch reads: no branch has taken it.
    Held,
    /// A branch took it.
    Taken,
    /// Every branch has now matched: the run is at the AND's join state.
    Completed,
    /// The run is over: the event that opened it can no longer be part of its
    /// match (see [`offer_to_and`]), the absence before the AND did not hold,
    /// or, under strict contiguity, no branch takes an event that waited.
    Refuted,
}

/// Offer `event` to the AND state `and_id` for `run`, which is at that state
/// or at a state with a transition to it.
///
/// An event takes the first open branch (in source order) with an option
/// (one of the events of an `or` operand, in source order) whose type it has
/// and whose predicate it satisfies. An option whose predicate reads a
/// sibling's alias (`B where id == a.id` next to `A as a`) is judged once
/// that sibling has matched. What the predicate says of the event alone is
/// read as the event comes, whichever sibling has matched: an event that it
/// refuses is none of the option's. One of its type arriving earlier waits in
/// [`AndState::waiting`] with the options that may take it, and the rest of
/// their predicates is judged then, oldest first.
///
/// A run that an AND at the start of the pattern opened with a waiting event
/// is anchored on it: its match holds that event. An event that would leave
/// the anchor no branch is not the run's, whether it comes or waited. It opens
/// a run of its own, under the default selection. So a match comes from the
/// run of its first event, and from no other.
///
/// An event that cannot be in one match with those the run holds for certain,
/// the ones it took and its anchor, is not taken and does not wait. That is
/// judged as it comes, by the conditions that read no sibling still to come,
/// and by what the equalities say of fields through any number of siblings
/// ([`crate::and_op::EqualFields`]).
///
/// An event that waits is not taken. An absence before the AND goes on until
/// a branch takes one ([`AndState::before_forbidden`]); under strict
/// contiguity one that no branch takes at last ends the run.
///
/// Under event time an AND takes its events in any order, after the one that
/// [`AndState::after`] says. Where it says none, the AND opens the pattern and
/// accepts an event stamped before the run's start as long as all its events fit
/// in the WITHIN; the window then starts at that event.
///
/// An option reads the parts of its `where` that read the event alone as
/// the engine read them once for the event ([`EventParts::option`]), then
/// the rest.
///
/// `closure` is the closure the run is at, if any, with the AND after it.
/// An event the AND would only hold has not ended the closure: one that the
/// closure's condition fits is the closure's. `None` for a run at the AND, which
/// holds what it can whether the closure goes on beside it or not.
pub(crate) fn offer_to_and(
    ctx: &Step<'_>,
    run: &mut Run,
    and_id: usize,
    closure: Option<&State>,
) -> AndOffer {
    let Step {
        nfa,
        event,
        limits,
        arrival,
        evaluator,
        parts,
        strict,
        ..
    } = *ctx;
    let Some(config) = nfa.states[and_id].and_config.as_ref() else {
        return AndOffer::NotTaken;
    };
    let operands = Operands {
        beside: nfa.states[and_id].closure.map(|at| &nfa.states[at]),
        id: and_id,
        config,
        parts,
        evaluator,
        strict,
    };
    // Entering the `and`: its branches come after the run's latest event.
    let mut and_state = run.and_state.take().unwrap_or_else(|| {
        let mut entered = AndState::after(run.latest_event_time);
        entered.closure_is_over = closure.is_none() && operands.beside.is_some();
        Box::new(entered)
    });

    let mut taken = false;
    let mut waits: Vec<(usize, usize)> = Vec::new();
    'branches: for (idx, branch) in config.branches.iter().enumerate() {
        if and_state.is_branch_completed(idx) {
            continue;
        }
        for (at, option) in branch.options.iter().enumerate() {
            if *event.event_type != option.event_type {
                continue;
            }
            let whole = option.predicate.as_ref();
            let reading = parts.option(and_id, idx, at, whole, event, evaluator, true);
            if !and_state.siblings_matched(option) {
                if reading.is_some() {
                    waits.push((idx, at));
                }
                continue;
            }
            if rest_holds(reading, event, &run.captured, evaluator)
                && operands.has_its_fields(run, &and_state, (idx, at), event)
                && operands.leaves_room(run, &and_state, (idx, at), event)
                && admit_event_time(run, and_state.anchor.as_ref(), event)
            {
                complete_and_branch(run, &mut and_state, idx, option, event, arrival);
                operands.end_closure(run, &and_state, event, None);
                // A step has ended the absences before the `and`.
                run.pending_negations.retain(|absence| !absence.until_next);
                taken = true;
                break 'branches;
            }
        }
    }

    if !taken {
        let holds = !waits.is_empty()
            && (waits.iter()).any(|&its| operands.can_wait(run, &and_state, its, event))
            && fits_event_time(run, and_state.anchor.as_ref(), event)
            && !closure.is_some_and(|c| fits_closure(ctx, run, c));
        let offer = if holds {
            let goes_on = and_state.only_holds() && !and_state.closure_is_over;
            let beside = operands.beside.filter(|_| goes_on);
            let at_hand = WaitingEvent {
                event: Arc::clone(event),
                options: waits,
                place: arrival.place,
                had_taken: beside.and_then(|closure| had_taken(closure, run)),
            };
            operands.hold(run, &mut and_state, at_hand, limits)
        } else {
            AndOffer::NotTaken
        };
        if matches!(offer, AndOffer::Taken | AndOffer::Held) {
            // The run holds it from now on.
            run.late = run.late.max(arrival.late);
        }
        let untouched = and_state.only_holds() && and_state.waiting.is_empty();
        run.and_state = (!untouched).then_some(and_state);
        return offer;
    }

    // A completed branch may be what waiting events were waiting for.
    if operands.drain_waiting(run, &mut and_state, arrival) {
        return AndOffer::Refuted;
    }

    if and_state.all_completed(config.branches.len()) {
        // Nothing waits any more: no branch is left to wait for.
        run.current_state = config.join_state;
        run.and_state = None;
        return AndOffer::Completed;
    }
    run.and_state = Some(and_state);
    AndOffer::Taken
}

/// The operands of the AND state `id`, and what reads their conditions.
struct Operands<'a> {
    /// The closure before the `and` that goes on while it only holds events
    /// ([`State::closure`]).
    beside: Option<&'a State>,
    id: usize,
    config: &'a AndConfig,
    parts: &'a EventParts,
    evaluator: Option<&'a dyn ExprEvaluator>,
    /// Under strict contiguity.
    strict: bool,
}

impl Operands<'_> {
    /// Whether `event`, taken by the option `its`, has the fields equal that
    /// the run's match has, to those of the events the run took.
    fn has_its_fields(
        &self,
        run: &Run,
        and_state: &AndState,
        its: (usize, usize),
        event: &SharedEvent,
    ) -> bool {
        let equal = self.parts.equal(self.id);
        let matched = |branch| and_state.is_branch_completed(branch);
        equal.with_the_taken(its, event, &run.captured, matched, self.evaluator)
    }

    /// Whether the option `its` holds for `event` in the conditions that it
    /// can read now: those that read no sibling still to come and, with
    /// `beside`, an event that another option takes, only those that read it.
    fn holds_so_far(
        &self,
        run: &Run,
        and_state: &AndState,
        its: (usize, usize),
        event: &SharedEvent,
        beside: Option<(&SharedEvent, (usize, usize))>,
    ) -> bool {
        let mut with_it = None;
        let taken = beside.map(|(_, (branch, _))| branch);
        let mut conditions = self.parts.conditions(self.id, its).iter();
        conditions.all(|(siblings, condition)| {
            let there = |&s: &usize| Some(s) == taken || and_state.is_branch_completed(s);
            let reads_it = taken.is_none_or(|branch| siblings.contains(&branch));
            if !(reads_it && siblings.iter().all(there)) {
                return true;
            }
            let captured = match beside {
                None => &run.captured,
                Some((beside, (branch, at))) => with_it.get_or_insert_with(|| {
                    let mut captured = run.captured.clone();
                    if let Some(alias) = &self.config.branches[branch].options[at].alias {
                        captured.insert(alias.to_string(), Arc::clone(beside));
                    }
                    captured
                }),
            };
            eval_predicate(condition, event, captured, self.evaluator)
        })
    }

    /// Whether `event` can wait for the option `its`: what the run holds for
    /// certain does not keep it out of the match.
    fn can_wait(
        &self,
        run: &Run,
        and_state: &AndState,
        its: (usize, usize),
        event: &SharedEvent,
    ) -> bool {
        self.has_its_fields(run, and_state, its, event)
            && self.holds_so_far(run, and_state, its, event, None)
            && self.leaves_room(run, and_state, its, event)
    }

    /// Whether the run's anchor (the waiting event that opened it) still has
    /// an operand once the option `its` takes `event`: one that can take it
    /// beside that event and those the run took.
    fn leaves_room(
        &self,
        run: &Run,
        and_state: &AndState,
        its: (usize, usize),
        event: &SharedEvent,
    ) -> bool {
        let Some(WaitingEvent {
            event: anchor,
            options,
            ..
        }) = and_state.waiting_anchor()
        else {
            return true;
        };
        let equal = self.parts.equal(self.id);
        Arc::ptr_eq(anchor, event)
            || options.iter().any(|&own| {
                own.0 != its.0
                    && !and_state.is_branch_completed(own.0)
                    && equal.between((anchor, own), (event, its), self.evaluator)
                    && self.has_its_fields(run, and_state, own, anchor)
                    && self.holds_so_far(run, and_state, own, anchor, None)
                    && self.holds_so_far(run, and_state, own, anchor, Some((event, its)))
                    && self.holds_so_far(run, and_state, its, event, Some((anchor, own)))
            })
    }

    /// Keep the event at hand until the siblings that the options it waits for
    /// read have matched, within the cap; past it the oldest waiting event leaves,
    /// the anchor excepted, and is counted. Where none can leave, it is the
    /// event at hand.
    fn hold(
        &self,
        run: &Run,
        and_state: &mut AndState,
        at_hand: WaitingEvent,
        limits: KleeneLimits,
    ) -> AndOffer {
        // Under strict contiguity each event that waits needs an operand.
        if self.strict && and_state.waiting.len() >= self.config.branches.len() {
            return AndOffer::Refuted;
        }
        if and_state.waiting.len() >= limits.max_events as usize {
            let oldest = usize::from(and_state.waiting_anchor().is_some());
            if oldest >= and_state.waiting.len() {
                self.evicted(limits);
                return AndOffer::NotTaken;
            }
            let left = and_state.leaves(oldest, false);
            if fits_event_time(run, and_state.anchor.as_ref(), &left) {
                self.evicted(limits);
            }
            if self.is_over(and_state) {
                return AndOffer::Refuted;
            }
        }
        if run.stack.is_empty() && and_state.waiting.is_empty() {
            and_state.anchor = Some(Arc::clone(&at_hand.event));
        }
        and_state.waiting.push(at_hand);
        AndOffer::Held
    }

    /// Count an event that leaves at the cap while an operand could take it,
    /// and say so once in the log.
    fn evicted(&self, limits: KleeneLimits) {
        note_evicted();
        self.config.cap_told.call_once(|| {
            tracing::warn!(
                cap = limits.max_events,
                "a run holds at most this many events of an `and` that wait for the \
                 operand they read; past it the oldest leaves, counts in \
                 `and_events_evicted`, and may miss its match. `partition by` keeps \
                 the events of other keys out"
            );
        });
    }

    /// Whether the run is over, an event that waited having left with no
    /// branch: under strict contiguity, or as none is left that could have
    /// ended the absence before the AND in time.
    fn is_over(&self, and_state: &AndState) -> bool {
        self.strict || and_state.before_forbidden == Some(0)
    }

    /// Whether the option `(branch, at)` takes `event`, which waited for it,
    /// for a run that captured `captured`: what is left of its `where` holds.
    fn take(
        &self,
        (branch, at): (usize, usize),
        event: &SharedEvent,
        captured: &rustc_hash::FxHashMap<String, SharedEvent>,
    ) -> bool {
        let whole = self.config.branches[branch].options[at].predicate.as_ref();
        self.parts
            .rest_of_option(self.id, branch, at, whole)
            .is_none_or(|rest| eval_predicate(rest, event, captured, self.evaluator))
    }

    /// An operand has taken `event`: the closure before the `and` holds what came before it.
    /// `had` as for [`end_closure_at`].
    fn end_closure(
        &self,
        run: &mut Run,
        and_state: &AndState,
        event: &SharedEvent,
        had: Option<&HadTaken>,
    ) {
        if let Some(closure) = self.beside {
            end_closure_at(closure, run, and_state, event, had);
        }
    }

    /// Judge the waiting events whose siblings have now matched, until none
    /// can move. `true` when the run is over.
    fn drain_waiting(&self, run: &mut Run, and_state: &mut AndState, arrival: &Arrival) -> bool {
        'again: loop {
            let mut i = 0;
            while let Some(waiting) = and_state.waiting.get(i) {
                let mut pending = false;
                for &(idx, at) in &waiting.options {
                    if and_state.is_branch_completed(idx) {
                        continue;
                    }
                    let option = &self.config.branches[idx].options[at];
                    if !and_state.siblings_matched(option) {
                        pending =
                            pending || self.can_wait(run, and_state, (idx, at), &waiting.event);
                        continue;
                    }
                    if self.take((idx, at), &waiting.event, &run.captured)
                        && self.has_its_fields(run, and_state, (idx, at), &waiting.event)
                        && self.leaves_room(run, and_state, (idx, at), &waiting.event)
                        && admit_event_time(run, and_state.anchor.as_ref(), &waiting.event)
                    {
                        let (place, had) = (waiting.place, waiting.had_taken.clone());
                        let event = and_state.leaves(i, true);
                        let its_own = Arrival { place, ..*arrival };
                        complete_and_branch(run, and_state, idx, option, &event, &its_own);
                        self.end_closure(run, and_state, &event, had.as_ref());
                        // New captures: every waiting event is judged again.
                        continue 'again;
                    }
                }
                if pending {
                    i += 1;
                    continue;
                }
                // Every branch it could take refuses it, or would: another event
                // has made that sure before the siblings it waits for.
                let anchor = and_state.is_anchor(&waiting.event);
                and_state.leaves(i, false);
                if anchor || self.is_over(and_state) {
                    return true;
                }
            }
            return false;
        }
    }
}

fn complete_and_branch(
    run: &mut Run,
    and_state: &mut AndState,
    idx: usize,
    option: &AndOption,
    event: &SharedEvent,
    arrival: &Arrival,
) {
    and_state.complete_branch(idx, (event.timestamp, arrival.place));
    run.push_at(Arc::clone(event), option.alias.clone(), *arrival);
}

/// Whether `event` fits in the run's event-time WITHIN together with the
/// events the run took and the one that opened it, in whichever order they
/// came. `anchor`: that one, while it waits (the run's own `and` is asked too).
fn fits_event_time(run: &Run, anchor: Option<&SharedEvent>, event: &SharedEvent) -> bool {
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
        .map(|e| &e.event)
        .chain(anchor.or_else(|| run.and_state.as_ref()?.anchor.as_ref()))
        .map(|e| e.timestamp)
        .max()
        .unwrap_or(start);
    latest - event.timestamp <= within
}

/// [`fits_event_time`], and when `event` is the earliest so far, start the
/// window at it ([`Run::start_no_later_than`]).
fn admit_event_time(run: &mut Run, anchor: Option<&SharedEvent>, event: &SharedEvent) -> bool {
    if !fits_event_time(run, anchor, event) {
        return false;
    }
    run.start_no_later_than(event.timestamp);
    true
}

/// The run's AND has just completed; it is at the join state.
fn finish_and(ctx: &Step<'_>, run: &mut Run, effects: &mut Effects) -> RunAdvanceResult {
    if ctx.nfa.states[run.current_state].state_type == StateType::Accept {
        return complete(ctx, run, effects);
    }
    // `(A and B) -> NOT C`: the absence starts when the AND completes.
    enter_negation_if_next(ctx.nfa, run);
    RunAdvanceResult::Continue
}

/// The event completes `run`: what it gives goes to `effects` ([`complete_run`]).
fn complete(ctx: &Step<'_>, run: &mut Run, effects: &mut Effects) -> RunAdvanceResult {
    match complete_run(run, ctx.limits, ctx.mode, ctx.nfa) {
        Some(completed) => {
            effects.completed.push(completed);
            RunAdvanceResult::Complete
        }
        None => RunAdvanceResult::Drained,
    }
}
