//! Core SASE+ types and constants

use std::sync::Arc;
use std::time::Duration;

use rustc_hash::FxHashMap;
use varpulis_core::beside::Time;
use varpulis_core::{Event, Value};

use crate::clock::Timestamp;

/// Shared event reference for efficient cloning in pattern matching.
/// Using Arc allows multiple pattern runs to share the same event data
/// without expensive deep copies.
pub type SharedEvent = Arc<Event>;

/// Safety cap on the events a single Kleene closure lists.
///
/// A pattern with two closures lists as many of each. The events a closure
/// takes past them are counted ([`MatchResult::kleene_truncated`]), and the
/// last of them is the closure's last ([`MatchResult::captured`]).
///
/// Defined in `varpulis-core` next to the validator warning that tells rule
/// authors about it (`W003`), so the documented cap and the enforced cap are
/// the same number by construction.
pub const MAX_KLEENE_EVENTS: u32 = varpulis_core::validate::MAX_KLEENE_EVENTS;

/// How many matches one run gives under `.subsets()`, at most: the first ones,
/// each of which says that there were more
/// ([`MatchResult::enumeration_truncated`]).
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
    /// Each event that the step takes continues the match (`A -> each B`): a copy of the
    /// run takes it, and the run waits for the next. It holds an [`Event`](Self::Event)
    /// that follows another step; anywhere else, and under a strategy that gives an event
    /// to one run or to the next step alone, it says nothing.
    Each(Box<SasePattern>),
    /// The step takes the event right after the one before it, or the run ends there
    /// (`A -> strict B`): the next one that the pattern receives in the run's partition. It
    /// holds an [`Event`](Self::Event) that follows another step, or a closure
    /// ([`KleenePlus`](Self::KleenePlus)), of which it says it of the first event
    /// (`A -> strict all B`). Around the event of a closure it says it of those that follow
    /// the first (`A -> all strict B`): one that the closure does not take ends the closure,
    /// and the run waits for the step after it. Anywhere else it says nothing.
    /// [`SelectionStrategy::StrictContiguous`] says it of every step, of the operands of an
    /// `and` and of the events of a closure.
    Strict(Box<SasePattern>),
    /// A closure ([`KleenePlus`](Self::KleenePlus), or one after [`Strict`](Self::Strict)), and
    /// the [`Event`](Self::Event) that ends it (`A -> all B until C`): past the step before the
    /// closure, or its first event where it comes first, the closure takes none from the first C
    /// on. The run keeps what it took and waits for the step after the closure, which is offered
    /// that C first; a run whose closure has taken nothing is over. Where the step before is a
    /// closure with an end of its own (`A -> all B until C -> all D until C`), that is from the
    /// event that ended it on: until then a C is for that one alone. The condition of C reads the
    /// steps before and the last event of the closure; one that reads an event of the closure
    /// fits none before there is one. The C is in no match: its alias says nothing. Around
    /// anything but a closure it says nothing.
    Until(Box<SasePattern>, Box<SasePattern>),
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
    /// A comparison of which a side is a field that the program declares `timestamp`
    /// or `duration`: a text there is read as the one that it writes
    /// ([`varpulis_core::beside`]).
    #[doc(hidden)]
    OfTimes {
        /// A [`Self::Compare`] or a [`Self::CompareRef`].
        comparison: Box<Self>,
        /// What the event's field is declared, and what it is compared with.
        declared: [Option<Time>; 2],
    },
    /// Logical AND
    And(Box<Predicate>, Box<Predicate>),
    /// Logical OR
    Or(Box<Predicate>, Box<Predicate>),
    /// Logical NOT
    Not(Box<Predicate>),
    /// Custom expression
    Expr(Box<varpulis_core::ast::Expr>),
    /// The stream of this number lets the event through: what a step asks
    /// that names a stream which only filters, and takes the events of its
    /// source ([`ExprEvaluator::lets_through`]). It reads the event alone, and
    /// the step counts nothing for it: the stream runs on the same events, and
    /// counts there those it cannot judge.
    ///
    /// [`ExprEvaluator::lets_through`]: crate::ExprEvaluator::lets_through
    LetThrough(usize),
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

/// Event selection strategy: which events open a run, and which a run takes.
///
/// The names of the first two are not those of the SASE+ paper (SIGMOD 2008,
/// section 2): both take the next event that fits each step, which the paper
/// calls skip-till-next-match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionStrategy {
    /// The default (`.stam()` in VPL): every event that can start the pattern
    /// opens a run, and each step takes the next event that fits it. A run
    /// never leaves out an event that fits, so this is not the paper's
    /// skip-till-any-match.
    SkipTillAnyMatch,
    /// `.stnm()`: as the default, and an event that a run takes, to extend or
    /// to complete it, opens no other run.
    SkipTillNextMatch,
    /// `.strict()`: each step takes the very next event the pattern receives, as after
    /// [`SasePattern::Strict`].
    StrictContiguous,
}

/// How a Kleene pattern produces output matches.
///
/// Selection strategy controls how runs are spawned and which events extend
/// them. Emission mode is the orthogonal concern of how many `MatchResult`s
/// each completed run produces.
///
/// Default is `Each` for all Kleene patterns. Use `.longest()` for an
/// aggregate-style emit-once-at-completion, or `.subsets()` for one match per
/// subset of what the closures took.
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
    /// (2^N − 1 matches).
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
    /// Whether it is asked of each event of the last closure that waits: it ends
    /// the wait of those that it fits, and the run once none waits. None waits in a
    /// closure that ends the pattern: it ends the run where it holds whatever the
    /// closure takes.
    pub(crate) asks_each: bool,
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
