// SPDX-License-Identifier: MIT OR Apache-2.0
//! SASE+ Pattern Matching Engine
//!
//! Patterns over event streams, run by an NFA that keeps the events each
//! partial match has taken, after SASE (Wu, Diao, Rizvi, "High-Performance
//! Complex Event Processing over Streams", SIGMOD 2006) and SASE+ (Agrawal,
//! Diao, Gyllstrom, Immerman, "Efficient Pattern Matching over Event Streams",
//! SIGMOD 2008).
//!
//! Key features:
//! - NFA-based pattern matching with stack for Kleene closure
//! - Event selection ([`SelectionStrategy`]): each step takes the next event
//!   that fits it, or the very next one; there is no skip-till-any-match
//! - Negation support with temporal windows
//! - Runs kept apart by the value of a field (partition by)
//!
//! Pattern syntax supported:
//! - SEQ(A, B, C): Sequence of events
//! - AND(A, B): Both events in any order
//! - OR(A, B): Either event
//! - NOT(A): Negation (absence of event)
//! - A+: Kleene plus (one or more)
//! - A*: Kleene star (zero or more)
//! - WITHIN(pattern, duration): Temporal constraint

// Module declarations
mod advance;
mod ahead;
mod and_op;
mod backpressure;
mod builder;
pub mod clock;
mod completed;
mod deadlines;
mod each;
mod engine;
mod event_index;
mod event_parts;
mod event_time;
mod fingerprint;
mod fits;
mod interval_tree;
mod kept;
mod kleene;
mod late_step;
mod metrics;
mod negation;
mod nfa;
mod open_closure;
mod partition;
pub(crate) mod predicate;
mod run;
mod run_index;
mod steps;
#[cfg(test)]
mod trend_differential;
mod types;

// Re-export all public types to maintain API compatibility
pub use ahead::{HeldAhead, ReadAhead};
pub use and_op::{AndBranch, AndConfig, AndOption, AndState, NegationInfo, WaitingEvent};
pub use backpressure::{
    BackpressureError, BackpressureStrategy, ProcessResult, ProcessStats, ProcessWarning,
    SaseExtendedStats,
};
pub use builder::PatternBuilder;
pub use clock::Timestamp;
pub use completed::Matches;
pub use engine::{
    SaseEngine, INDEX_BY_TYPE_OFF_RUNS, INDEX_BY_TYPE_ON_RUNS, INDEX_OFF_RUNS, INDEX_ON_RUNS,
};
pub use event_index::EventTypeIndex;
pub use event_time::{EventTimeConfig, EventTimeManager, EventTimeResult};
pub use fingerprint::Fingerprint;
#[doc(hidden)]
pub use fits::{Held, Paths, Stands};
pub use kleene::KleeneCapture;
pub use metrics::{LatencyHistogram, MetricsSummary, SaseMetrics};
pub use negation::NegationConstraint;
pub use nfa::{is_unnamed_closure, Nfa, NfaCompiler, OrGroup, State, StateType, UNNAMED_CLOSURE};
pub use open_closure::HadTaken;
pub use partition::Partition;
pub use predicate::{classify_predicate, PredicateClass};
pub use run::{Arrival, OrFamily, Run};
// ---------------------------------------------------------------------------
// Expression evaluator trait (abstraction for engine dependency)
// ---------------------------------------------------------------------------
use rustc_hash::FxHashMap;
pub use steps::StepClocks;
pub use types::{
    CompareOp, EmissionMode, GlobalNegation, MatchResult, Predicate, SasePattern, SaseStats,
    SelectionStrategy, SharedEvent, StackEntry, TimeSemantics, MAX_ENUMERATION_RESULTS,
    MAX_KLEENE_EVENTS,
};
use varpulis_core::{Event, Value};

/// Context for evaluating sequence expressions within SASE predicates.
///
/// This provides captured events from prior sequence steps so that
/// cross-event comparisons (e.g., `a.price < b.price`) can be evaluated.
#[derive(Debug, Clone, Default)]
pub struct SequenceContext {
    /// Captured events by alias
    pub captured: FxHashMap<String, Event>,
    /// Previous event in sequence (accessible as `$`)
    pub previous: Option<Event>,
}

/// Trait for evaluating custom expressions in SASE predicates.
///
/// Implementations bridge the SASE engine to a host expression evaluator
/// (e.g., the VPL runtime engine's `eval_filter_expr`).
pub trait ExprEvaluator: Send + Sync {
    /// Evaluate an expression against an event and captured context.
    ///
    /// Returns `Some(Value)` on success, `None` if the expression cannot be evaluated.
    fn eval(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value>;

    /// Whether `expr`, a step's condition, holds for `event`, and whether a
    /// condition without a true/false value decided that it does not (a
    /// missing field, a type mismatch, a failed call). An event a step
    /// drops for want of a value is counted
    /// ([`SaseEngine::total_events_without_value`]).
    ///
    /// The default reads [`ExprEvaluator::eval`]: a boolean decides, any
    /// other outcome is a drop for want of a value. An evaluator whose
    /// `and` and `or` stop at the operand that decides overrides it, so
    /// that `a and b` decided by a false `b` is not counted when `a` merely
    /// had a value.
    fn verdict(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> (bool, bool) {
        match self.eval(expr, event, captured) {
            Some(Value::Bool(holds)) => (holds, false),
            _ => (false, true),
        }
    }

    /// [`ExprEvaluator::eval`] for a reading that counts nothing: every
    /// expression read to check whether a run could have taken an event it
    /// hides for being stamped before the run's latest event, a check that
    /// counts only its answer ([`SaseEngine::total_steps_out_of_order`]).
    /// An implementation that counts what goes wrong in an evaluation (a
    /// value left out, a call cut past a depth limit) counts nothing here.
    /// The default is `eval`.
    fn eval_uncounted(
        &self,
        expr: &varpulis_core::ast::Expr,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
    ) -> Option<Value> {
        self.eval(expr, event, captured)
    }

    /// Whether the stream numbered `stream`, which only filters, lets `event`
    /// through ([`Predicate::LetThrough`]). An engine asks as the event comes.
    /// Of one it held it asks when a snapshot gives it back without what it
    /// waits for, or without the closure that took it, and at no other time.
    ///
    /// The default knows no stream, and refuses the event.
    fn lets_through(&self, stream: usize, event: &Event) -> bool {
        let _ = (stream, event);
        false
    }

    /// Run `ask`, which reads conditions of events that an engine has kept since
    /// they came. An evaluator that bounds what an event may spend takes nothing
    /// there from the one at hand: each reading has all that one may take, so its
    /// answer is the same whenever it is asked. The default runs it.
    fn apart(&self, ask: &mut dyn FnMut()) {
        ask();
    }

    /// Whether the expression this evaluator has just read, which had no
    /// value, was cut: reading it takes more than there is left to spend.
    /// Whether the condition it is in holds is then not known, and neither
    /// is its `not`. The default, `false`, is an evaluator that cuts
    /// nothing.
    fn was_cut(&self) -> bool {
        false
    }

    /// `left op right`, which the engine compares itself, when it walks
    /// through two lists, two maps, or two texts of more than 256 bytes. An
    /// evaluator that bounds what a condition may spend pays for the walk,
    /// up to the first difference, and gives `None` when it cuts it, as an
    /// expression that is cut has no value. `counted` is `false` for a
    /// reading that counts nothing ([`ExprEvaluator::eval_uncounted`]).
    ///
    /// The default makes the comparison.
    fn compare(&self, left: &Value, right: &Value, op: CompareOp, counted: bool) -> Option<bool> {
        let _ = counted;
        Some(predicate::compare_values(left, right, op))
    }

    /// Whether `key`, that of an event's partition, may be walked through to
    /// be hashed and compared with the others: a list, a map, or a text of
    /// more than 256 bytes. `false` when an evaluator that bounds what is
    /// spent cuts the walk: the event then has no key. The default is
    /// `true`.
    fn hashes(&self, key: &Value) -> bool {
        let _ = key;
        true
    }

    /// Whether this evaluator reads expressions the way the predicate index
    /// assumes: a bare name is a field of the event (missing: no value), and
    /// `alias.f` a field of the captured event (missing: no value);
    /// `+ - * /` on integers and floats follow the runtime evaluator
    /// (checked integer arithmetic, `f64` otherwise, no division by zero,
    /// no value for a float that is not finite);
    /// `==` and `!=` have a value between any two values, equality being
    /// `Value::vpl_eq`; `< <= > >=` have one between two numbers and between
    /// two strings, ordered by `Value::vpl_cmp`, a NaN comparing false, and
    /// none between a number or a string and a value of another kind.
    ///
    /// When `true`, the index also files runs under comparisons written as
    /// expressions (`a.id == id`, `price > a.p * 1.05`). The default,
    /// `false`, files no run waiting for a step that compares an expression
    /// with an earlier event: the index could not tell when the comparison
    /// has no value, and every such run is visited.
    fn indexable_comparisons(&self) -> bool {
        false
    }

    /// Whether `expr` reads nothing but events: the event it is given, and
    /// under the alias of an earlier step the event a run captured there.
    /// A call reads more when its result may differ between two calls: a
    /// function the program or a host defines. A builtin this evaluator
    /// computes from its arguments alone does not.
    ///
    /// A part of a step's condition that names no earlier step, and reads
    /// nothing but events, gives every run waiting at the step the same
    /// verdict: the engine reads it once per event, before any run. The
    /// default, `false`, leaves every expression to each run.
    fn reads_only_events(&self, expr: &varpulis_core::ast::Expr) -> bool {
        let _ = expr;
        false
    }
}
