//! Predicate evaluation and classification

use std::cell::{Cell, OnceCell};
use std::cmp::Ordering;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_core::beside::{self, Time};
use varpulis_core::value::LONG_TEXT;
use varpulis_core::{Event, Value};

#[cfg(test)]
use super::nfa::{Nfa, State};
use super::types::{CompareOp, Predicate, SharedEvent};
use crate::ExprEvaluator;

// ============================================================================
// PREDICATE EVALUATION
// ============================================================================

thread_local! {
    /// Set when a step's condition had no true/false value for the event
    /// being processed on this thread. The engine reads and clears it once
    /// per event (`SaseEngine::total_events_without_value`).
    static WITHOUT_VALUE: Cell<bool> = const { Cell::new(false) };
}

/// A step's condition could not judge the event being processed.
pub(crate) fn note_without_value() {
    WITHOUT_VALUE.with(|c| c.set(true));
}

/// Whether a step's condition could not judge the event since the last
/// call, and clear it.
pub(crate) fn take_without_value() -> bool {
    WITHOUT_VALUE.with(|c| c.replace(false))
}

/// What `judge` says, without noting the event when a condition cannot
/// judge it: a run that asks whether it could have taken an event does not
/// judge the event (see `advance::could_take`).
pub(crate) fn quietly(judge: impl FnOnce() -> bool) -> bool {
    let noted = take_without_value();
    let verdict = judge();
    take_without_value();
    if noted {
        note_without_value();
    }
    verdict
}

/// Whether `state` takes `event` for a run that captured `captured`, its
/// condition read whole. The engine reads a step's condition through
/// `advance::step_matches`, which reads the parts that read the event alone
/// once per event.
#[cfg(test)]
pub(crate) fn event_matches_state(
    _nfa: &Nfa,
    event: &Event,
    state: &State,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    if let Some(ref expected_type) = state.event_type {
        if &*event.event_type != expected_type {
            return false;
        }
    }

    match state.predicate {
        Some(ref predicate) => takes(predicate, event, captured, evaluator),
        None => true,
    }
}

/// Whether a step's condition holds for `event`; when it does not for want
/// of a value, the event is noted (see [`note_without_value`]).
pub(crate) fn takes(
    predicate: &Predicate,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    noting(predicate_verdict(predicate, event, captured, evaluator))
}

/// [`takes`] for the first point of a trend, its condition read with `base`,
/// the event before that point, under `alias`, the trend's own alias, which
/// the run has captured nothing under.
pub(crate) fn takes_after_base(
    predicate: &Predicate,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    alias: &str,
    base: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    debug_assert!(!captured.contains_key(alias), "the trend holds a point");
    let held = WithBase {
        captured,
        alias,
        base,
        all: OnceCell::new(),
    };
    noting(predicate_verdict(predicate, event, &held, evaluator))
}

/// Whether a condition holds, by its verdict ([`predicate_verdict`]), an
/// event it could not judge noted.
#[inline]
fn noting((holds, without_value): (bool, bool)) -> bool {
    if without_value {
        note_without_value();
    }
    holds
}

/// The earlier events a condition reads, by alias.
pub(crate) trait Held {
    /// The event under `alias`.
    fn under(&self, alias: &str) -> Option<&SharedEvent>;

    /// All of them, as an evaluator reads them.
    fn all(&self) -> &FxHashMap<String, SharedEvent>;
}

impl Held for FxHashMap<String, SharedEvent> {
    #[inline]
    fn under(&self, alias: &str) -> Option<&SharedEvent> {
        self.get(alias)
    }

    #[inline]
    fn all(&self) -> &FxHashMap<String, SharedEvent> {
        self
    }
}

/// The events a run captured, and `base` under `alias`. A comparison of two
/// fields reads them where they are; they are put together only for a part
/// an evaluator reads.
struct WithBase<'a> {
    captured: &'a FxHashMap<String, SharedEvent>,
    alias: &'a str,
    base: &'a SharedEvent,
    all: OnceCell<FxHashMap<String, SharedEvent>>,
}

impl Held for WithBase<'_> {
    #[inline]
    fn under(&self, alias: &str) -> Option<&SharedEvent> {
        if alias == self.alias {
            Some(self.base)
        } else {
            self.captured.get(alias)
        }
    }

    fn all(&self) -> &FxHashMap<String, SharedEvent> {
        self.all.get_or_init(|| {
            let mut all = self.captured.clone();
            all.insert(self.alias.to_owned(), Arc::clone(self.base));
            all
        })
    }
}

/// What a condition is worth, read as the runtime's expression evaluator
/// reads it: a step and a `.where()` holding the same condition must decide
/// alike, so every case below is one of the evaluator's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    /// No value: a field the event does not carry, `null`, two values that
    /// do not compare (`"a" > 1`).
    Missing,
    /// A value that is not a boolean, which `not` cannot negate (`not 5`).
    NotBool,
    /// Cut: reading it takes more than there is left to spend
    /// ([`ExprEvaluator::was_cut`]). What it would be worth is not known, so
    /// neither is what its `not` is worth. An `or` holds by its other
    /// operand.
    Cut,
}

impl Truth {
    const fn of(holds: bool) -> Self {
        if holds {
            Self::True
        } else {
            Self::False
        }
    }

    /// What an expression that `eval` has just read is worth as a condition.
    fn of_value(value: Option<Value>, eval: &dyn ExprEvaluator) -> Self {
        match value {
            Some(Value::Bool(b)) => Self::of(b),
            None if eval.was_cut() => Self::Cut,
            None | Some(Value::Null) => Self::Missing,
            Some(_) => Self::NotBool,
        }
    }

    /// As an operand of `and` or `or`, which counts as false without a value.
    const fn decided(self) -> Self {
        match self {
            Self::True | Self::Cut => self,
            Self::False | Self::Missing | Self::NotBool => Self::False,
        }
    }
}

/// The value of a condition, two-valued for `and`, `or` and `not` as in the
/// evaluator: an operand without a value counts as false there, and `not`
/// of a condition without a value holds (`selection and not filter` must
/// not exclude every event that lacks the filter's field).
fn truth<H: Held>(
    predicate: &Predicate,
    event: &Event,
    captured: &H,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Truth {
    match predicate {
        Predicate::Compare { field, op, value } => match event.get(field) {
            Some(ev) => compare(ev, value, *op, evaluator),
            None => Truth::Missing,
        },
        Predicate::CompareRef {
            field,
            op,
            ref_alias,
            ref_field,
        } => {
            let event_value = event.get(field);
            let ref_value = captured.under(ref_alias).and_then(|e| e.get(ref_field));
            match (event_value, ref_value) {
                (Some(ev), Some(rv)) => compare(ev, rv, *op, evaluator),
                _ => Truth::Missing,
            }
        }
        Predicate::OfTimes {
            comparison,
            declared,
        } => {
            let (field, op, with) = match comparison.as_ref() {
                Predicate::Compare { field, op, value } => (field, *op, Some(value)),
                Predicate::CompareRef {
                    field,
                    op,
                    ref_alias,
                    ref_field,
                } => {
                    let held = captured.under(ref_alias);
                    (field, *op, held.and_then(|e| e.get(ref_field)))
                }
                _ => return Truth::Missing,
            };
            match event.get(field).zip(with) {
                Some(sides) => compare_times(sides, op, *declared, evaluator),
                None => Truth::Missing,
            }
        }
        Predicate::And(left, right) => match truth(left, event, captured, evaluator) {
            Truth::True => truth(right, event, captured, evaluator).decided(),
            left => left.decided(),
        },
        Predicate::Or(left, right) => match truth(left, event, captured, evaluator) {
            Truth::True => Truth::True,
            left => match truth(right, event, captured, evaluator).decided() {
                Truth::False => left.decided(),
                right => right,
            },
        },
        Predicate::Not(inner) => match truth(inner, event, captured, evaluator) {
            Truth::True => Truth::False,
            Truth::False | Truth::Missing => Truth::True,
            Truth::NotBool => Truth::Missing,
            Truth::Cut => Truth::Cut,
        },
        Predicate::Expr(expr) => match (expr.literal(), evaluator) {
            // A literal needs no evaluator.
            (varpulis_core::ast::Expr::Bool(b), _) => Truth::of(*b),
            (_, Some(eval)) => Truth::of_value(eval.eval(expr, event, captured.all()), eval),
            // Without an evaluator an expression has no value.
            (_, None) => Truth::Missing,
        },
        Predicate::LetThrough(stream) => {
            Truth::of(evaluator.is_some_and(|eval| eval.lets_through(*stream, event)))
        }
    }
}

/// Whether `predicate` holds for `event`, and whether a condition without a
/// true/false value decided that it does not: the verdict a `.where()` gives
/// (the runtime's `filter_verdict`). `and` and `or` stop at the operand that
/// decides; an operand that decides against the event for want of a value
/// makes the event one dropped for want of a value. A stream that does not let
/// the event through ([`Predicate::LetThrough`]) never does: it counts it. Nor
/// does an operand that is cut, which its evaluator counts.
pub(crate) fn predicate_verdict<H: Held>(
    predicate: &Predicate,
    event: &Event,
    captured: &H,
    evaluator: Option<&dyn ExprEvaluator>,
) -> (bool, bool) {
    match predicate {
        Predicate::And(left, right) => {
            let (l, l_without_value) = predicate_verdict(left, event, captured, evaluator);
            if !l {
                return (false, l_without_value);
            }
            predicate_verdict(right, event, captured, evaluator)
        }
        Predicate::Or(left, right) => {
            let (l, l_without_value) = predicate_verdict(left, event, captured, evaluator);
            if l {
                return (true, false);
            }
            let (r, r_without_value) = predicate_verdict(right, event, captured, evaluator);
            (r, !r && (l_without_value || r_without_value))
        }
        Predicate::Expr(expr) => match (expr.literal(), evaluator) {
            (varpulis_core::ast::Expr::Bool(b), _) => (*b, false),
            (_, Some(eval)) => eval.verdict(expr, event, captured.all()),
            (_, None) => (false, true),
        },
        _ => match truth(predicate, event, captured, evaluator) {
            Truth::True => (true, false),
            Truth::False | Truth::Cut => (false, false),
            Truth::Missing | Truth::NotBool => (false, true),
        },
    }
}

/// Whether `predicate` holds for `event`.
pub(crate) fn eval_predicate(
    predicate: &Predicate,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    truth(predicate, event, captured, evaluator) == Truth::True
}

/// The value of `predicate`, as the evaluator reads an `if`'s condition:
/// `true` or `false`, and `None` for any other value or none. `and`, `or`
/// and `not` are two-valued there: `flag > 0 and v > 0.0` is false for an
/// event without `flag`, where `flag > 0` alone has no value. `Err` when it
/// was cut.
pub(crate) fn predicate_value(
    predicate: &Predicate,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Result<Option<bool>, WasCut> {
    Ok(match truth(predicate, event, captured, evaluator) {
        Truth::True => Some(true),
        Truth::False => Some(false),
        Truth::Missing | Truth::NotBool => None,
        Truth::Cut => return Err(WasCut),
    })
}

/// A condition was cut: whether it holds is not known.
pub(crate) struct WasCut;

/// A comparison as the evaluator makes it: `==` and `!=` have a value
/// (`Value::vpl_equals`) but beside a duration or a date and a text that writes
/// neither, an ordering only between values that compare (`Value::vpl_ordered`).
///
/// One that walks through two lists, two maps or two long texts is made by
/// the evaluator ([`ExprEvaluator::compare`]): any other takes nothing.
#[inline]
fn compare(
    left: &Value,
    right: &Value,
    op: CompareOp,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Truth {
    let walk = || walked(left, right, op, evaluator).map_or(Truth::Cut, Truth::of);
    match op {
        CompareOp::Eq | CompareOp::NotEq => {
            let is_equality = op == CompareOp::Eq;
            let says = move |equal| Truth::of(equal == is_equality);
            left.vpl_equals_at_once(right, says, walk, || Truth::Missing)
        }
        // Two texts are read up to the end of the shorter.
        _ => match (left, right) {
            (Value::Str(a), Value::Str(b)) if a.len().min(b.len()) > LONG_TEXT => walk(),
            _ => left
                .vpl_ordered(right, |order| orders(order, op))
                .map_or(Truth::Missing, Truth::of),
        },
    }
}

/// [`compare`], of two values of which one is of a field declared to hold a time
/// ([`beside::as_declared`]).
fn compare_times(
    (left, right): (&Value, &Value),
    op: CompareOp,
    declared: [Option<Time>; 2],
    evaluator: Option<&dyn ExprEvaluator>,
) -> Truth {
    match beside::as_declared([left, right], declared) {
        Some([left, right]) => compare(&left, &right, op, evaluator),
        None => compare(left, right, op, evaluator),
    }
}

/// Whether `left == right`, of two fields that are `declared` to hold a time, if they
/// are.
pub(crate) fn equals(
    (left, right): (&Value, &Value),
    declared: [Option<Time>; 2],
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let said = match declared {
        [None, None] => compare(left, right, CompareOp::Eq, evaluator),
        declared => compare_times((left, right), CompareOp::Eq, declared, evaluator),
    };
    said == Truth::True
}

/// What [`compare`] says where nothing walks: `None` for a walk, and for two values
/// that do not compare.
#[inline]
pub(crate) fn compare_at_once(left: &Value, right: &Value, op: CompareOp) -> Option<bool> {
    match op {
        CompareOp::Eq | CompareOp::NotEq => {
            let is_equality = op == CompareOp::Eq;
            let says = move |equal| Some(equal == is_equality);
            left.vpl_equals_at_once(right, says, || None, || None)
        }
        _ if left.is_walked() && right.is_walked() => None,
        _ => left.vpl_ordered(right, |order| orders(order, op)),
    }
}

/// [`compare_at_once`], of two values of which one is of a field declared to hold a
/// time ([`beside::as_declared`]).
#[inline(never)]
pub(crate) fn compare_times_at_once(
    (left, right): (&Value, &Value),
    op: CompareOp,
    declared: [Option<Time>; 2],
) -> Option<bool> {
    match beside::as_declared([left, right], declared) {
        Some([left, right]) => compare_at_once(&left, &right, op),
        None => compare_at_once(left, right, op),
    }
}

/// `left op right`, a walk ([`Value::is_walked`]), made by `evaluator`:
/// `None` when it was cut.
#[cold]
fn walked(
    left: &Value,
    right: &Value,
    op: CompareOp,
    evaluator: Option<&dyn ExprEvaluator>,
) -> Option<bool> {
    match evaluator {
        Some(eval) => eval.compare(left, right, op, true),
        None => Some(compare_values(left, right, op)),
    }
}

/// Whether `left` and `right` are one value (`Value::vpl_eq`), for two that the
/// engine compares outside a condition: a walk is `evaluator`'s to make, as in
/// [`compare`], and one that is cut finds them different.
pub(crate) fn are_equal(
    left: &Value,
    right: &Value,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    left.vpl_eq_at_once(right)
        .or_else(|| walked(left, right, CompareOp::Eq, evaluator))
        .unwrap_or(false)
}

// ============================================================================
// HELPER FUNCTIONS
// ============================================================================

pub(crate) fn compare_values(left: &Value, right: &Value, op: CompareOp) -> bool {
    let equal = || left.vpl_equals(right, None, &|_, _| Some(()));
    match op {
        CompareOp::Eq => equal() == Some(true),
        CompareOp::NotEq => equal() == Some(false),
        _ => left.vpl_ordered(right, |order| orders(order, op)) == Some(true),
    }
}

/// Whether `op` holds between two values in this `order`.
const fn orders(order: Ordering, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => order.is_eq(),
        CompareOp::NotEq => order.is_ne(),
        CompareOp::Lt => order.is_lt(),
        CompareOp::Le => order.is_le(),
        CompareOp::Gt => order.is_gt(),
        CompareOp::Ge => order.is_ge(),
    }
}

// ============================================================================
// PREDICATES OF A CLOSURE
// ============================================================================

/// Classification of a predicate relative to a Kleene closure variable.
///
/// - **Consistent**: it reads the event at hand, constants and other aliases:
///   its answer does not depend on what the closure has taken.
/// - **Inconsistent**: it reads the closure's own alias (`a[i].price >
///   a[i-1].price`): it compares an event with the one the closure took before
///   it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateClass {
    /// It does not depend on what the closure has taken.
    Consistent,
    /// It reads the event the closure took last.
    Inconsistent,
}

/// Classify a predicate as consistent or inconsistent for a Kleene state.
///
/// A predicate is *inconsistent* if it contains `CompareRef` nodes that
/// reference the same alias as the Kleene variable (cross-event comparison).
pub fn classify_predicate(pred: &Predicate, alias: Option<&str>) -> PredicateClass {
    match pred {
        Predicate::Compare { .. } | Predicate::LetThrough(_) => PredicateClass::Consistent,
        Predicate::CompareRef { ref_alias, .. } => {
            if alias.is_some_and(|a| a == ref_alias) {
                PredicateClass::Inconsistent
            } else {
                PredicateClass::Consistent
            }
        }
        Predicate::And(l, r) | Predicate::Or(l, r) => {
            let lc = classify_predicate(l, alias);
            let rc = classify_predicate(r, alias);
            if lc == PredicateClass::Inconsistent || rc == PredicateClass::Inconsistent {
                PredicateClass::Inconsistent
            } else {
                PredicateClass::Consistent
            }
        }
        Predicate::Not(inner) => classify_predicate(inner, alias),
        Predicate::OfTimes { comparison, .. } => classify_predicate(comparison, alias),
        Predicate::Expr(expr) => {
            if let Some(a) = alias {
                if expr.reads_alias(a) {
                    PredicateClass::Inconsistent
                } else {
                    PredicateClass::Consistent
                }
            } else {
                PredicateClass::Consistent
            }
        }
    }
}

/// Check if a predicate references a specific alias (used for Kleene self-reference detection).
pub fn predicate_references_alias(pred: &Predicate, alias: &str) -> bool {
    match pred {
        Predicate::CompareRef { ref_alias, .. } => ref_alias == alias,
        Predicate::And(l, r) | Predicate::Or(l, r) => {
            predicate_references_alias(l, alias) || predicate_references_alias(r, alias)
        }
        Predicate::Not(inner) => predicate_references_alias(inner, alias),
        Predicate::OfTimes { comparison, .. } => predicate_references_alias(comparison, alias),
        // The test the validator makes of a step's condition (E017).
        Predicate::Expr(expr) => expr.reads_alias(alias),
        Predicate::Compare { .. } | Predicate::LetThrough(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::nfa::StateType;

    /// Helper to build a simple event with one field.
    fn make_event(event_type: &str, field: &str, value: Value) -> Event {
        Event::new(event_type).with_field(field, value)
    }

    /// Helper to build a minimal NFA state for event_matches_state tests.
    fn make_state(event_type: Option<&str>, predicate: Option<Predicate>) -> State {
        let mut s = State::new(0, StateType::Normal);
        if let Some(et) = event_type {
            s.event_type = Some(et.to_string());
        }
        s.predicate = predicate;
        s
    }

    /// A trend's condition reads its base under the trend's own alias, and
    /// the run's other events under theirs: compared by the engine, or
    /// given to the evaluator.
    #[test]
    fn a_first_point_is_read_after_the_base() {
        use varpulis_core::ast::{BinOp, Expr};

        /// `t.v < v` and `s.v < v`, as the runtime reads them.
        struct Above;
        impl ExprEvaluator for Above {
            fn eval(
                &self,
                expr: &Expr,
                event: &Event,
                captured: &FxHashMap<String, SharedEvent>,
            ) -> Option<Value> {
                let Expr::Binary { left, .. } = expr else {
                    return None;
                };
                let Expr::Member { expr, member } = left.as_ref() else {
                    return None;
                };
                let Expr::Ident(alias) = expr.as_ref() else {
                    return None;
                };
                let held = captured.get(alias)?.get(member)?;
                let above = compare_values(event.get(member)?, held, CompareOp::Gt);
                Some(Value::Bool(above))
            }
        }

        let above = |alias: &str| {
            let compared = Predicate::CompareRef {
                field: "v".into(),
                op: CompareOp::Gt,
                ref_alias: alias.into(),
                ref_field: "v".into(),
            };
            let evaluated = Predicate::Expr(Box::new(Expr::Binary {
                op: BinOp::Lt,
                left: Box::new(Expr::Member {
                    expr: Box::new(Expr::Ident(alias.into())),
                    member: "v".into(),
                }),
                right: Box::new(Expr::Ident("v".into())),
            }));
            [compared, evaluated]
        };
        let at = |v: i64| Arc::new(make_event("T", "v", Value::Int(v)));
        let captured = FxHashMap::from_iter([("s".to_string(), at(5))]);
        let base = at(2);
        let takes = |condition: &Predicate, v: i64| {
            takes_after_base(condition, &at(v), &captured, "t", &base, Some(&Above))
        };
        for condition in above("t") {
            assert_eq!([2, 3].map(|v| takes(&condition, v)), [false, true]);
        }
        for condition in above("s") {
            assert_eq!([5, 6].map(|v| takes(&condition, v)), [false, true]);
        }
    }

    // ======================================================================
    // compare_values tests
    // ======================================================================

    #[test]
    fn test_compare_values_eq_integers() {
        assert!(compare_values(
            &Value::Int(42),
            &Value::Int(42),
            CompareOp::Eq
        ));
        assert!(!compare_values(
            &Value::Int(42),
            &Value::Int(43),
            CompareOp::Eq
        ));
    }

    #[test]
    fn test_compare_values_lt_floats() {
        assert!(compare_values(
            &Value::Float(1.0),
            &Value::Float(2.0),
            CompareOp::Lt
        ));
        assert!(!compare_values(
            &Value::Float(2.0),
            &Value::Float(1.0),
            CompareOp::Lt
        ));
        assert!(!compare_values(
            &Value::Float(1.0),
            &Value::Float(1.0),
            CompareOp::Lt
        ));
    }

    #[test]
    fn test_compare_values_ge_mixed_int_float() {
        assert!(compare_values(
            &Value::Int(10),
            &Value::Float(9.5),
            CompareOp::Ge
        ));
        assert!(compare_values(
            &Value::Float(10.0),
            &Value::Int(10),
            CompareOp::Ge
        ));
        assert!(!compare_values(
            &Value::Int(9),
            &Value::Float(9.5),
            CompareOp::Ge
        ));
    }

    #[test]
    fn test_compare_values_noteq_strings() {
        let a = Value::str("hello");
        let b = Value::str("world");
        assert!(compare_values(&a, &b, CompareOp::NotEq));
        assert!(!compare_values(&a, &a, CompareOp::NotEq));
    }

    #[test]
    fn test_compare_values_le_strings() {
        let a = Value::str("abc");
        let b = Value::str("abd");
        assert!(compare_values(&a, &b, CompareOp::Le));
        assert!(compare_values(&a, &a, CompareOp::Le));
        assert!(!compare_values(&b, &a, CompareOp::Lt));
    }

    // ======================================================================
    // eval_predicate tests
    // ======================================================================

    #[test]
    fn test_eval_predicate_simple_compare_match() {
        let event = make_event("Trade", "price", Value::Float(150.0));
        let pred = Predicate::Compare {
            field: "price".to_string(),
            op: CompareOp::Gt,
            value: Value::Float(100.0),
        };
        let captured = FxHashMap::default();
        assert!(eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_simple_compare_no_match() {
        let event = make_event("Trade", "price", Value::Float(50.0));
        let pred = Predicate::Compare {
            field: "price".to_string(),
            op: CompareOp::Gt,
            value: Value::Float(100.0),
        };
        let captured = FxHashMap::default();
        assert!(!eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_missing_field_returns_false() {
        let event = make_event("Trade", "volume", Value::Int(500));
        let pred = Predicate::Compare {
            field: "price".to_string(),
            op: CompareOp::Eq,
            value: Value::Float(100.0),
        };
        let captured = FxHashMap::default();
        assert!(!eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_and_both_true() {
        let event = Event::new("Trade")
            .with_field("price", Value::Float(150.0))
            .with_field("volume", Value::Int(1000));
        let pred = Predicate::And(
            Box::new(Predicate::Compare {
                field: "price".to_string(),
                op: CompareOp::Gt,
                value: Value::Float(100.0),
            }),
            Box::new(Predicate::Compare {
                field: "volume".to_string(),
                op: CompareOp::Ge,
                value: Value::Int(500),
            }),
        );
        let captured = FxHashMap::default();
        assert!(eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_or_one_true() {
        let event = make_event("Trade", "price", Value::Float(50.0));
        let pred = Predicate::Or(
            Box::new(Predicate::Compare {
                field: "price".to_string(),
                op: CompareOp::Gt,
                value: Value::Float(100.0),
            }),
            Box::new(Predicate::Compare {
                field: "price".to_string(),
                op: CompareOp::Lt,
                value: Value::Float(60.0),
            }),
        );
        let captured = FxHashMap::default();
        assert!(eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_not_inverts() {
        let event = make_event("Trade", "price", Value::Float(150.0));
        let pred = Predicate::Not(Box::new(Predicate::Compare {
            field: "price".to_string(),
            op: CompareOp::Lt,
            value: Value::Float(100.0),
        }));
        let captured = FxHashMap::default();
        // price=150 is NOT < 100, so Not(false) = true
        assert!(eval_predicate(&pred, &event, &captured, None));
    }

    #[test]
    fn test_eval_predicate_compare_ref() {
        let event_b = make_event("Sell", "price", Value::Float(200.0));
        let captured_a = Arc::new(make_event("Buy", "price", Value::Float(100.0)));
        let mut captured: FxHashMap<String, SharedEvent> = FxHashMap::default();
        captured.insert("a".to_string(), captured_a);

        let pred = Predicate::CompareRef {
            field: "price".to_string(),
            op: CompareOp::Gt,
            ref_alias: "a".to_string(),
            ref_field: "price".to_string(),
        };
        // event_b.price (200) > captured_a.price (100) => true
        assert!(eval_predicate(&pred, &event_b, &captured, None));
    }

    // ======================================================================
    // event_matches_state tests
    // ======================================================================

    #[test]
    fn test_event_matches_state_correct_type() {
        let nfa = Nfa::new();
        let event = make_event("Trade", "price", Value::Float(100.0));
        let state = make_state(Some("Trade"), None);
        let captured = FxHashMap::default();
        assert!(event_matches_state(&nfa, &event, &state, &captured, None));
    }

    #[test]
    fn test_event_matches_state_wrong_type() {
        let nfa = Nfa::new();
        let event = make_event("Quote", "price", Value::Float(100.0));
        let state = make_state(Some("Trade"), None);
        let captured = FxHashMap::default();
        assert!(!event_matches_state(&nfa, &event, &state, &captured, None));
    }

    #[test]
    fn test_event_matches_state_no_event_type_matches_anything() {
        let nfa = Nfa::new();
        let event = make_event("Anything", "x", Value::Int(1));
        let state = make_state(None, None);
        let captured = FxHashMap::default();
        assert!(event_matches_state(&nfa, &event, &state, &captured, None));
    }

    // ======================================================================
    // predicate_verdict tests
    // ======================================================================

    #[test]
    fn a_comparison_without_a_value_is_told_from_a_false_one() {
        let captured = FxHashMap::default();
        let gt = |value| Predicate::Compare {
            field: "x".into(),
            op: CompareOp::Gt,
            value,
        };
        let b = make_event("A", "x", Value::str("b"));
        assert_eq!(
            predicate_verdict(&gt(Value::str("a")), &b, &captured, None),
            (true, false)
        );
        assert_eq!(
            predicate_verdict(&gt(Value::Int(1)), &b, &captured, None),
            (false, true)
        );
        // `not` of a comparison without a value holds, as in a `.where()`.
        assert!(eval_predicate(
            &Predicate::Not(Box::new(gt(Value::Int(1)))),
            &b,
            &captured,
            None
        ));
        // A NaN is a number: it compares false, with a value.
        let nan = make_event("A", "x", Value::Float(f64::NAN));
        assert_eq!(
            predicate_verdict(&gt(Value::Int(1)), &nan, &captured, None),
            (false, false)
        );
    }

    /// Its stream 1 lets the events with an `x` through.
    struct OneStream;

    impl ExprEvaluator for OneStream {
        fn eval(
            &self,
            _: &varpulis_core::ast::Expr,
            _: &Event,
            _: &FxHashMap<String, SharedEvent>,
        ) -> Option<Value> {
            None
        }

        fn lets_through(&self, stream: usize, event: &Event) -> bool {
            stream == 1 && event.get("x").is_some()
        }
    }

    #[test]
    fn a_stream_answers_for_the_event_and_the_step_counts_nothing_for_it() {
        let captured = FxHashMap::default();
        let verdict = |predicate: &Predicate, event: &Event| {
            predicate_verdict(predicate, event, &captured, Some(&OneStream))
        };
        let through = Predicate::LetThrough(1);
        let with = make_event("A", "x", Value::Int(5));
        let without = Event::new("A");
        assert_eq!(verdict(&through, &with), (true, false));
        assert_eq!(verdict(&through, &without), (false, false));
        assert_eq!(verdict(&Predicate::LetThrough(2), &with), (false, false));
        // Without an evaluator no stream answers.
        assert_eq!(
            predicate_verdict(&through, &with, &captured, None),
            (false, false)
        );
        assert!(!predicate_references_alias(&through, "a"));

        // The step's own condition after it counts.
        let step = Predicate::And(
            Box::new(through),
            Box::new(Predicate::Compare {
                field: "y".into(),
                op: CompareOp::Eq,
                value: Value::Int(1),
            }),
        );
        assert_eq!(verdict(&step, &with), (false, true));
        assert_eq!(verdict(&step, &without), (false, false));
    }

    // ======================================================================
    // classify_predicate tests
    // ======================================================================

    #[test]
    fn test_classify_simple_compare_is_consistent() {
        let pred = Predicate::Compare {
            field: "price".to_string(),
            op: CompareOp::Gt,
            value: Value::Float(100.0),
        };
        assert_eq!(
            classify_predicate(&pred, Some("a")),
            PredicateClass::Consistent
        );
    }

    #[test]
    fn test_classify_compare_ref_same_alias_is_inconsistent() {
        let pred = Predicate::CompareRef {
            field: "price".to_string(),
            op: CompareOp::Gt,
            ref_alias: "a".to_string(),
            ref_field: "price".to_string(),
        };
        assert_eq!(
            classify_predicate(&pred, Some("a")),
            PredicateClass::Inconsistent
        );
    }

    #[test]
    fn test_classify_compare_ref_different_alias_is_consistent() {
        let pred = Predicate::CompareRef {
            field: "price".to_string(),
            op: CompareOp::Gt,
            ref_alias: "b".to_string(),
            ref_field: "price".to_string(),
        };
        assert_eq!(
            classify_predicate(&pred, Some("a")),
            PredicateClass::Consistent
        );
    }

    #[test]
    fn test_classify_and_propagates_inconsistency() {
        let consistent = Predicate::Compare {
            field: "x".to_string(),
            op: CompareOp::Eq,
            value: Value::Int(1),
        };
        let inconsistent = Predicate::CompareRef {
            field: "price".to_string(),
            op: CompareOp::Gt,
            ref_alias: "a".to_string(),
            ref_field: "price".to_string(),
        };
        let combined = Predicate::And(Box::new(consistent), Box::new(inconsistent));
        assert_eq!(
            classify_predicate(&combined, Some("a")),
            PredicateClass::Inconsistent
        );
    }

    #[test]
    fn test_classify_not_propagates_inner_class() {
        let inner = Predicate::CompareRef {
            field: "price".to_string(),
            op: CompareOp::Gt,
            ref_alias: "a".to_string(),
            ref_field: "price".to_string(),
        };
        let pred = Predicate::Not(Box::new(inner));
        assert_eq!(
            classify_predicate(&pred, Some("a")),
            PredicateClass::Inconsistent
        );
    }
}
