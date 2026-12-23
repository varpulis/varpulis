//! Core SASE+ types and constants

use std::sync::Arc;
use std::time::Duration;

use rustc_hash::FxHashMap;
use varpulis_core::{Event, Value};

use crate::clock::Timestamp;

/// Shared event reference for efficient cloning in pattern matching.
/// Using Arc allows multiple pattern runs to share the same event data
/// without expensive deep copies.
pub type SharedEvent = Arc<Event>;

/// Safety cap on the events a single Kleene closure lists.
///
/// A pattern with two closures lists as many of each. With n events the ZDD
/// enumerates up to 2^n - 1 combinations: 20 events → ~1 M (safe); 30 → ~1 B
/// (OOM risk). The events a closure takes past them are counted
/// ([`MatchResult::kleene_truncated`]), and the last of them is the
/// closure's last ([`MatchResult::captured`]).
///
/// Defined in `varpulis-core` next to the validator warning that tells rule
/// authors about it (`W003`), so the documented cap and the enforced cap are
/// the same number by construction.
pub const MAX_KLEENE_EVENTS: u32 = varpulis_core::validate::MAX_KLEENE_EVENTS;

/// Safety cap on results emitted by `enumerate_with_filter`.
/// Prevents unbounded memory growth when the deferred predicate
/// passes most combinations of a large Kleene closure.
pub const MAX_ENUMERATION_RESULTS: usize = 10_000;

// ============================================================================
// PATTERN EXPRESSION AST
// ============================================================================

/// A SASE+ pattern expression
#[derive(Debug, Clone)]
pub enum SasePattern {
    /// Match a single event type with optional predicate.
    Event {
        /// The event type name to match.
        event_type: String,
        /// Optional filter predicate.
        predicate: Option<Predicate>,
        /// Optional alias for capturing the matched event.
        alias: Option<String>,
    },
    /// Sequence: SEQ(A, B, C) - events must occur in order
    Seq(Vec<SasePattern>),
    /// Conjunction: AND(A, B) - both must occur (any order)
    And(Box<SasePattern>, Box<SasePattern>),
    /// Disjunction: OR(A, B) - either must occur
    Or(Box<SasePattern>, Box<SasePattern>),
    /// Negation: NOT(A) - event must NOT occur
    Not(Box<SasePattern>),
    /// Kleene plus: A+ (one or more occurrences)
    KleenePlus(Box<SasePattern>),
    /// Kleene star: A* (zero or more occurrences)
    KleeneStar(Box<SasePattern>),
    /// Temporal constraint: pattern within duration
    Within(Box<SasePattern>, Duration),
}

/// Predicate for event filtering
#[derive(Debug, Clone)]
pub enum Predicate {
    /// Field comparison: field op value
    Compare {
        /// Event field name to compare.
        field: String,
        /// Comparison operator.
        op: CompareOp,
        /// Constant value to compare against.
        value: Value,
    },
    /// Field reference comparison: field op alias.field
    CompareRef {
        /// Event field name on the current event.
        field: String,
        /// Comparison operator.
        op: CompareOp,
        /// Alias of the previously captured event.
        ref_alias: String,
        /// Field name on the referenced captured event.
        ref_field: String,
    },
    /// Logical AND
    And(Box<Predicate>, Box<Predicate>),
    /// Logical OR
    Or(Box<Predicate>, Box<Predicate>),
    /// Logical NOT
    Not(Box<Predicate>),
    /// Custom expression
    Expr(Box<varpulis_core::ast::Expr>),
}

/// The name [`Predicate::inherited`] marks a condition with: no identifier
/// VPL can spell, so no condition a user writes holds it.
const INHERITED_MARK: &str = "#inherited";

impl Predicate {
    /// `condition`, the `.where()` of a stream that a step names, as part of
    /// that step's condition.
    ///
    /// The engine takes an event for the step only where `condition` holds,
    /// reads it on the event alone (no captured event), and counts nothing
    /// for it: neither an event it could not judge nor a call cut in it. The
    /// stream itself runs on the same events and counts those once. The
    /// evaluator counts what it alone meets
    /// ([`ExprEvaluator::eval_inherited`](crate::ExprEvaluator::eval_inherited)).
    ///
    /// The mark is an `and` whose left operand is an expression no VPL can
    /// spell: code that walks the tree without knowing the mark sees a
    /// conjunct it cannot plan, followed by the condition.
    pub fn inherited(condition: Self) -> Self {
        Self::And(
            Box::new(Self::Expr(Box::new(varpulis_core::ast::Expr::Ident(
                INHERITED_MARK.to_string(),
            )))),
            Box::new(condition),
        )
    }

    /// The condition [`Predicate::inherited`] marked, if this is one.
    pub(crate) fn as_inherited(&self) -> Option<&Self> {
        match self {
            Self::And(mark, condition)
                if matches!(
                    mark.as_ref(),
                    Self::Expr(e) if matches!(e.as_ref(), varpulis_core::ast::Expr::Ident(name) if name == INHERITED_MARK)
                ) =>
            {
                Some(condition)
            }
            _ => None,
        }
    }
}

/// Comparison operators for predicate evaluation.
///
/// Used in SASE+ predicates to filter events based on field values.
///
/// # Example
///
/// ```rust,no_run
/// use varpulis_sase::{CompareOp, Predicate};
/// use varpulis_core::Value;
///
/// let pred = Predicate::Compare {
///     field: "temperature".to_string(),
///     op: CompareOp::Gt,
///     value: Value::Float(100.0),
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    /// Equality (`==`)
    Eq,
    /// Inequality (`!=`)
    NotEq,
    /// Less than (`<`)
    Lt,
    /// Less than or equal (`<=`)
    Le,
    /// Greater than (`>`)
    Gt,
    /// Greater than or equal (`>=`)
    Ge,
}

/// A stack entry for Kleene closure handling
#[derive(Debug, Clone)]
pub struct StackEntry {
    /// Captured event (Arc for efficient sharing across runs)
    pub event: SharedEvent,
    /// Alias for this capture, shared with the step that took the event
    pub alias: Option<Arc<str>>,
    /// Timestamp of capture
    pub timestamp: Timestamp,
}

/// Event selection strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionStrategy {
    /// Skip-till-any-match: most permissive, can skip irrelevant events
    SkipTillAnyMatch,
    /// Skip-till-next-match: contiguous matching for Kleene
    SkipTillNextMatch,
    /// Strict contiguous: no skipping allowed
    StrictContiguous,
}

/// How a Kleene pattern produces output matches.
///
/// Selection strategy controls how runs are spawned and which events extend
/// them. Emission mode is the orthogonal concern of how many `MatchResult`s
/// each completed run produces.
///
/// Default is `Each` for all Kleene patterns. Use `.longest()` for an
/// aggregate-style emit-once-at-completion, or `.subsets()` for the
/// paper-correct STAM verbose enumeration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmissionMode {
    /// Emit on every Kleene event extension (linear in Kleene size).
    /// Default for all Kleene patterns.
    Each,
    /// Emit once when the Kleene completes (terminator or break),
    /// with the longest captured sequence. Default for `.increasing()`/
    /// `.decreasing()` (monotonic) patterns.
    Longest,
    /// Emit one match per non-empty subset of the Kleene capture
    /// (2^N − 1 matches). Paper-correct STAM verbose mode.
    /// Capped at `MAX_ENUMERATION_RESULTS` for safety.
    Subsets,
}

/// Result of pattern matching
#[derive(Debug, Clone)]
pub struct MatchResult {
    /// The last event each step took, by alias (Arc for zero-copy access):
    /// of a closure that took more events than it lists, one `stack` does
    /// not hold.
    pub captured: FxHashMap<String, SharedEvent>,
    /// The events the run took, in the order it took them: in time order, but
    /// for those of an `and`, which come in any order. A closure has
    /// [`MAX_KLEENE_EVENTS`] of them at most.
    pub stack: Vec<StackEntry>,
    /// Match duration
    pub duration: Duration,
    /// How many events the closures of this match took past the
    /// [`MAX_KLEENE_EVENTS`] each lists, which are not in `stack`.
    ///
    /// Zero for every match that was not truncated. When non-zero the runtime
    /// stamps `_kleene_truncated` onto the emitted event, so a count derived
    /// from the closure is visibly a floor rather than the truth.
    pub kleene_truncated: u32,
    /// How many events of this match are not in `stack`: those that the
    /// closures it holds whole took past the ones they list. A match of
    /// `.each()` holds its last closure up to one event of the list, and one of
    /// `.subsets()` holds a subset of each list.
    pub unlisted: u32,
    /// Whether the enumeration that produced this match stopped at
    /// [`MAX_ENUMERATION_RESULTS`] with combinations still unexplored.
    ///
    /// A different truncation from `kleene_truncated`, and one the engine used
    /// to perform in silence: that one drops *events* from a closure, this one
    /// drops whole *matches* from the result set. A detection engineer reading
    /// ten thousand alerts needs to know whether that is all of them or the
    /// first ten thousand of an unknown number, because the two call for
    /// different responses.
    ///
    /// No count, deliberately. Knowing how many were dropped would mean
    /// enumerating them, which is the work the cap exists to avoid.
    pub enumeration_truncated: bool,
    /// The event time that completed the match when time did, not an
    /// event: the deadline of its absence, or of the `within` that ended
    /// its closure. The match is dated there, whichever clock passed the
    /// deadline and however late. None for a match an event completed.
    pub completed_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// SASE+ Pattern Matching Engine
/// Global negation condition for invalidating active runs
#[derive(Debug, Clone)]
pub struct GlobalNegation {
    /// Event type that triggers negation
    pub event_type: String,
    /// Optional predicate (with access to captured events)
    pub predicate: Option<Predicate>,
}

/// Time semantics for the engine
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimeSemantics {
    /// Processing time: use wall-clock time (no watermarks needed)
    #[default]
    ProcessingTime,
    /// Event time: use event timestamps with watermark-based window completion
    EventTime,
}

/// Engine statistics snapshot.
#[derive(Debug, Clone)]
pub struct SaseStats {
    /// Number of partial-match runs held. Where a host keeps the runs that
    /// wait for a step (`SaseEngine::follow_step_clocks`), a few of them can be
    /// over: `SaseEngine::open_run_count` leaves those out.
    pub active_runs: usize,
    /// Number of partition buckets in use.
    pub partitions: usize,
    /// Number of states in the compiled NFA.
    pub nfa_states: usize,
}
