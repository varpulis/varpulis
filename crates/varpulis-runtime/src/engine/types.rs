//! Type definitions for the Varpulis engine
//!
//! This module contains all the structs, enums and type definitions used by the engine.

use std::collections::{btree_map, BTreeMap, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::ast::{ConfigValue, Expr, SasePatternExpr};
use varpulis_core::{PartitionKey, Value};

use crate::aggregation::Aggregator;
use crate::event::SharedEvent;
use crate::join::JoinBuffer;
use crate::sase::SaseEngine;
use crate::window::{
    CountWindow, PartitionedSessionWindow, PartitionedSlidingWindow, PartitionedTumblingWindow,
    SessionWindow, SlidingCountWindow, SlidingWindow, TumblingWindow,
};

// =============================================================================
// Public Types (exported from crate)
// =============================================================================

/// Configuration block parsed from VPL
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub name: String,
    pub values: HashMap<String, ConfigValue>,
}

/// User-defined function
#[derive(Debug, Clone)]
pub struct UserFunction {
    pub name: String,
    pub params: Vec<(String, varpulis_core::Type)>, // (name, type)
    pub return_type: Option<varpulis_core::Type>,
    pub body: Vec<varpulis_core::span::Spanned<varpulis_core::Stmt>>,
}

/// Engine performance metrics
#[derive(Debug, Clone)]
pub struct EngineMetrics {
    pub events_processed: u64,
    pub output_events_emitted: u64,
    pub streams_count: usize,
}

/// What an engine has let go of without an error, counted since it was built.
///
/// Each number is a detection the engine may have missed, so a host
/// publishes them: before these counters, every one of them was silent.
///
/// On an [`crate::Engine`], the run counters and
/// `sequence_steps_out_of_order` are part of a checkpoint and restoring one
/// sets them to the checkpoint's values, while `filters_without_value` is
/// not and keeps counting. `varpulis-engine`'s
/// `Program::losses` evens this out: there all of them count since the
/// `Program` was built, whatever is restored.
///
/// In event time, a program restored from a snapshot goes on as the
/// program that never stopped, under any budget: each later event adds the
/// same to each counter, and gives the same results in the same order,
/// whether the program was just compiled or went on past the snapshot. This
/// holds for the snapshots this version writes, which keep the times of
/// sequences, windows and joins to the nanosecond. One written by an
/// earlier version keeps some of them to the millisecond, and a restore
/// from it can take, refuse or order otherwise the events of one
/// millisecond. Sequences under processing time
/// (`VARPULIS_SASE_TIME=processing`) follow the wall clock, which goes on
/// while a program is stopped, and are left out. A snapshot does not keep
/// the state of a `.forecast()`, and a restore leaves it as it is: in a
/// newly compiled program, the forecast learns again from the events that
/// follow, its warm-up first; in one that ran, it keeps what it learned.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LossCounters {
    /// Pattern runs that were never opened because the pattern already held
    /// its maximum of concurrent runs (see [`crate::Engine::set_max_runs`]).
    /// Each is a match the pattern could not find.
    pub runs_dropped: u64,
    /// Open pattern runs closed early to make room for a new one, under an
    /// eviction backpressure strategy. Not used by the default strategy.
    pub runs_evicted: u64,
    /// Events discarded because a condition had no true/false value: a
    /// missing field, a type mismatch, a failed call. The event was treated
    /// as not matching.
    ///
    /// Counted for each event a `.where()`, a `.having()` or a `.pattern()`
    /// matcher discarded, and for each event a sequence step's condition (a
    /// `where` on a step, a `-> NOT` step, a `.not()`) could not judge for a
    /// run waiting there, once however many runs it was offered to. A step
    /// reads first, once per event and before any run, the `.where()` of the
    /// stream it names, then the parts of its condition that read the event
    /// alone (they name no earlier step and call only builtin functions), in
    /// the order written. It reads them whenever a run waits at the step, even
    /// when every run waiting hides the event (stamped before a run's latest
    /// event). An absence reads them whenever a run watches it, and a `.not()`
    /// whenever the sequence holds a run; in a partitioned sequence, these are
    /// the runs of the event's partition. A run in a closure waits at the
    /// closure and at the step after it, and a run before an `or` waits at each
    /// alternative it is still open to: each of these steps reads its parts
    /// that read the event alone, and they count, even when another of them
    /// takes the event. A step after the first, an absence or a `.not()` that
    /// has no run to read for reads nothing and counts nothing. Each run then
    /// reads its equalities with fields of earlier events (those the steps
    /// before it took, named by their aliases), then its other comparisons with
    /// them, then the rest, up to the first part that does not hold or has no
    /// value. An event counts when a part read once per event has no value on
    /// it, or when a comparison a run reads has none, even if a part of the
    /// rest would reject it. Every run that would read a comparison without a
    /// value is offered the event, so, while the input event's budget lasts,
    /// the count does not depend on how many runs wait, nor on how the engine
    /// finds them. A step that names a stream which only filters takes that
    /// stream's `.where()` too, and leaves its count to the stream, which
    /// judges the same events. As [`LossCounters::calls_cut`], it counts
    /// judgments per operator, so one event can count at several operators.
    ///
    /// A partitioned window or aggregate, and a join, count here each event
    /// they drop for want of its key field. A join counts too each event a
    /// restore drops as its field gives no key, nor the text the snapshot
    /// filed it under.
    pub filters_without_value: u64,
    /// Periods of a `timer()` that passed without firing because its clock
    /// jumped past more than one deadline at once: the timer fired once, for
    /// the latest of them, and skipped the others. Counted by
    /// `varpulis-engine`'s `Program`, which fires the timers; an
    /// [`crate::Engine`] fires none and leaves it at 0.
    pub timer_periods_skipped: u64,
    /// Events an evaluation was cut for: a user-function call in it nested
    /// deeper than the runtime's limit (`MAX_CALL_DEPTH`: 256 calls, 64 in
    /// WebAssembly), it went past its budget of steps or bytes
    /// ([`crate::EvalBudget`]) or past what the budget of the input event
    /// that caused it had left (ADR-009), or a list or map it built nested
    /// deeper than [`crate::MAX_VALUE_DEPTH`] levels. A `.where()` or a
    /// `.pattern()` matcher that dropped its events, an `.emit()` or a
    /// `.process()` that emitted nothing, an `.enrich()` key that looked
    /// nothing up, a sequence step's condition that matched nothing, an
    /// alert not sent, a `.print()` value and each after it in its line, or
    /// a `.log()` text, written as `null`. The whole evaluation fails, not
    /// only the part that was cut, so no `coalesce` or `is_null` turns it
    /// into a value. A line in the log says why, at most every ten seconds
    /// per thread.
    ///
    /// It counts too each event the engine did not copy because the copy
    /// went past the bytes its input event had left (ADR-009): an event a
    /// stream passes on under its own name, the output's copy, the copy an
    /// `.enrich()` or a `.score()` makes, the event a `.forecast()` makes
    /// with the fields of the event it forecasts on, the copy a side output
    /// takes. That event goes no further.
    ///
    /// Counted once per event per operator, however many evaluations the
    /// operator made for it: one per run a sequence offered the event to,
    /// one per field of an `.emit()` or a `.select()`.
    ///
    /// This counter and [`LossCounters::filters_without_value`] count
    /// judgments, one per event at each operator that judged it: an event
    /// that the `.where()` of two streams cannot judge counts twice.
    pub calls_cut: u64,
    /// Values left out because their expression had none: each field an
    /// `.emit()`, a `.select()` or an `emit` statement of a `.process()`
    /// function left out, each key a map literal left out
    /// (`{"a": missing, "b": 1}` is `{"b": 1}`), each event an aggregate
    /// skipped because the expression it aggregates had no value on it
    /// (`max(x ** 2)` on an `x` whose square is past the 64-bit integers),
    /// each aggregate a window left out of its result because it is past
    /// the floats or has no value (`sum(x)` over two readings of 1e308, and
    /// `1.0 / sum(x)` with it), and each `forecast_time` a forecast left
    /// out because its expected wait is past the 64-bit integers.
    ///
    /// It counts too each `.to()` topic without a value, whose event is not
    /// sent to that connector, and each `.enrich()` key without a value,
    /// which looks nothing up and caches nothing: its event goes on with the
    /// fallback, or no further. A topic and a key are text: a string as it
    /// is, and an integer, a float or a boolean as `to_string` writes it.
    /// Null, a list, a map, a timestamp and a duration give none, and are a
    /// topic or a key without a value.
    ///
    /// It counts in the stream whose operator evaluated the expression,
    /// whatever that operator is: a `.where()`, a `.having()`, a sequence
    /// step's condition, a `.pattern()` matcher, a `merge()` source's
    /// `.where()`, an `.enrich()` key. A step's condition counts a value it
    /// leaves out in the order the step reads its parts (see
    /// [`LossCounters::filters_without_value`]): once per event in a part that
    /// reads the event alone, which the step reads once per event before any
    /// run whenever a run waits there, even one that hides the event, and once
    /// for each run that reads any other part that leaves it out. A run in a
    /// closure waits at the closure and at the step after it, and a run before
    /// an `or` waits at each alternative it is still open to: the parts read
    /// once of each of these steps count, even when another of them takes the
    /// event. A part read after the comparisons with earlier events counts only
    /// for the runs whose comparisons hold. While the input event's budget
    /// lasts, the count does not depend on how the engine finds the runs, with
    /// the predicate index or without.
    ///
    /// The causes are those of a condition without a value: a field the
    /// event does not carry, a division by zero, an integer past 64 bits, a
    /// float past the floats or not a number (`1.0e200 * 1.0e200`,
    /// `sqrt(-1.0)`), a duration below zero or past 292 years, a float
    /// read as an integer that is not finite or is past 64 bits (a slice
    /// or a range bound), a position outside a list (`get(xs, 5)` on five
    /// elements), a call that fails, an `if` whose condition has no value.
    /// An aggregate of a bare field (`sum(x)`) reads the events that carry
    /// it and counts none. A field whose call was cut is counted in
    /// [`LossCounters::calls_cut`] alone.
    ///
    /// Counted once per value at each operator that leaves it out: a
    /// `.select()` field that a later `.emit()` reads again counts at
    /// both, and an event in two sliding windows at each aggregate that
    /// skips it.
    ///
    /// It counts too the fields a pattern's match leaves out of the maps it
    /// builds of the events it took, which `first(a)`, `last(a)`, `a[i]`
    /// and `collect(a.f)` read. So that no value the engine builds nests
    /// past [`crate::MAX_VALUE_DEPTH`] levels, a field nests at most 63
    /// levels in the map of `first(a)` or `last(a)`, and 62 in a map of
    /// `a[i]`, which `collect(a.f)` reads too. A deeper one is left out:
    /// reading it there has no value, and `collect(a.f)` leaves it out of
    /// its list, while `a.f` reads it on the match. A field counts once for
    /// each event the match took, when a map the match builds of that event
    /// leaves it out, whether an event or time completed the match.
    pub values_left_out: u64,
    /// Events whose time fields (`@timestamp`, `ts`, `timestamp`, `UtcTime`,
    /// `TimeCreated`) gave no time in an accepted form, or that came in with
    /// `@time_unreadable: true`: each was placed at the latest time the
    /// engine had read of its type, else of any type, else left at its
    /// arrival time, and `timestamp` has no value on it. A restore counts
    /// each event the runs of its snapshot hold stamped outside the clocks'
    /// range, once however many runs hold it: a snapshot written before
    /// the engine read times only inside that range can hold one
    /// ([`crate::Engine::restore_checkpoint`]).
    pub times_unreadable: u64,
    /// Events whose time fields gave no time in an accepted form, and that
    /// took the time their host gave for them instead (a fallback time
    /// hint, `varpulis-engine`'s `Program::feed_json_with_time`). Each has
    /// a usable time, so it is not counted in
    /// [`LossCounters::times_unreadable`]; the time is only as right as the
    /// host's, and the fields need fixing. Counted by `varpulis-engine`'s
    /// `Program`, which takes the hint; an [`crate::Engine`] takes none and
    /// leaves it at 0.
    pub times_unreadable_replaced: u64,
    /// Events dropped for coming too late: by a stream that declares
    /// `.allowed_lateness()`, before it reads them, when they are stamped
    /// before its clock less that lateness (the other streams of their
    /// type read them); or at a time window (tumbling, sliding or session,
    /// partitioned or not), stamped before the end of a window it belongs
    /// to that has given its result, or opening a window whose end the
    /// clock had already passed. No window takes such an event. A count
    /// window takes every event. A join drops an event older than the
    /// latest time it had taken from the event's source less its window, or
    /// than the latest time it had taken from any source less twice its
    /// window: the event joins nothing, gives nothing in an outer join, is
    /// not held and moves no clock.
    ///
    /// Counted once per event at each place that drops it: at each stream
    /// whose lateness drops it, at a window or at a join. An event that the
    /// windows of two streams let go of counts at each of them. A late
    /// event routed to a side output is not counted.
    pub late_events: u64,
    /// Streams that [`crate::Engine::reload`] started over, dropping what
    /// their window, pattern, join, trend aggregate or forecast held, as
    /// the new program declares them otherwise. A change to the `.emit()`
    /// that shapes a stream's output alone keeps what it holds. Each such
    /// stream also gets a warning that names it, logged and in the
    /// [`ReloadReport`]. Counted once per stream at each reload, whether or
    /// not it held anything then; a stream that holds nothing across
    /// events (a filter) is not counted. `varpulis-engine`'s `Program` does
    /// not reload and leaves it at 0.
    pub streams_reset: u64,
    /// Events a sequence's open run did not take because they are stamped
    /// before the latest event the run had taken, when the run could have
    /// taken them in a step: a `B` stamped before its run's `A` does not
    /// follow it. Such an event can still start a run, and be taken by a
    /// run whose latest event is not later than it, so a count here is a
    /// match the sequence may have missed because its events came out of
    /// order.
    ///
    /// Counted once per event at each pattern that hid it, however many of
    /// its runs did. An event that a run hid only as an absence it is
    /// stamped before (`-> NOT C`, `.not(C)`), or that would have broken
    /// its `.strict()` contiguity, is not counted: the run is right to
    /// ignore it. A pattern under processing time hides nothing.
    pub sequence_steps_out_of_order: u64,
}

impl LossCounters {
    /// Every kind of loss, by the name of its field, with its count, zeros
    /// included, in the order of the fields.
    ///
    /// A host that reports each kind, as a metric label or a log line,
    /// takes the kinds from here: with a list of its own, a kind added
    /// later would be left out of its reports without a word.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, u64)> {
        // Every field, by name: a field added to the struct and not here
        // does not compile.
        let Self {
            runs_dropped,
            runs_evicted,
            filters_without_value,
            timer_periods_skipped,
            calls_cut,
            values_left_out,
            times_unreadable,
            times_unreadable_replaced,
            late_events,
            streams_reset,
            sequence_steps_out_of_order,
        } = *self;
        [
            ("runs_dropped", runs_dropped),
            ("runs_evicted", runs_evicted),
            ("filters_without_value", filters_without_value),
            ("timer_periods_skipped", timer_periods_skipped),
            ("calls_cut", calls_cut),
            ("values_left_out", values_left_out),
            ("times_unreadable", times_unreadable),
            ("times_unreadable_replaced", times_unreadable_replaced),
            ("late_events", late_events),
            ("streams_reset", streams_reset),
            ("sequence_steps_out_of_order", sequence_steps_out_of_order),
        ]
        .into_iter()
    }

    /// Each kind of `self` and `other` combined by `f`, kind by kind:
    /// `now.zip_with(base, u64::saturating_sub)` counts since `base`.
    #[must_use]
    pub fn zip_with(self, other: Self, mut f: impl FnMut(u64, u64) -> u64) -> Self {
        let Self {
            runs_dropped,
            runs_evicted,
            filters_without_value,
            timer_periods_skipped,
            calls_cut,
            values_left_out,
            times_unreadable,
            times_unreadable_replaced,
            late_events,
            streams_reset,
            sequence_steps_out_of_order,
        } = self;
        Self {
            runs_dropped: f(runs_dropped, other.runs_dropped),
            runs_evicted: f(runs_evicted, other.runs_evicted),
            filters_without_value: f(filters_without_value, other.filters_without_value),
            timer_periods_skipped: f(timer_periods_skipped, other.timer_periods_skipped),
            calls_cut: f(calls_cut, other.calls_cut),
            values_left_out: f(values_left_out, other.values_left_out),
            times_unreadable: f(times_unreadable, other.times_unreadable),
            times_unreadable_replaced: f(
                times_unreadable_replaced,
                other.times_unreadable_replaced,
            ),
            late_events: f(late_events, other.late_events),
            streams_reset: f(streams_reset, other.streams_reset),
            sequence_steps_out_of_order: f(
                sequence_steps_out_of_order,
                other.sequence_steps_out_of_order,
            ),
        }
    }
}

/// Report from a hot reload operation
#[derive(Debug, Clone, Default)]
pub struct ReloadReport {
    /// Streams that were added
    pub streams_added: Vec<String>,
    /// Streams that were removed
    pub streams_removed: Vec<String>,
    /// Streams that were updated (definition changed)
    pub streams_updated: Vec<String>,
    /// Streams whose state was preserved (windows, aggregators)
    pub state_preserved: Vec<String>,
    /// Streams whose state had to be reset
    pub state_reset: Vec<String>,
    /// Non-fatal warnings during reload
    pub warnings: Vec<String>,
}

impl ReloadReport {
    pub const fn is_empty(&self) -> bool {
        self.streams_added.is_empty()
            && self.streams_removed.is_empty()
            && self.streams_updated.is_empty()
    }
}

/// Source connector binding from .from() declarations
#[derive(Debug, Clone)]
pub struct SourceBinding {
    pub connector_name: String,
    pub event_type: String,
    pub topic_override: Option<String>,
    /// Extra parameters from .from() (e.g., client_id, qos) — excludes topic
    pub extra_params: HashMap<String, String>,
}

/// Sink connector binding from a stream's `.to()` declaration.
///
/// What an embedding host needs to publish an output event: which stream it
/// came from, which connector it was routed to, and the topic when the
/// program named one statically. A topic computed per event
/// (`dynamic_topic`) is not resolved here; the host reads it from the event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkBinding {
    pub stream: String,
    pub connector_name: String,
    /// Static topic from `.to(connector, topic: "...")`, if any.
    pub topic: Option<String>,
    /// The topic is an expression evaluated per event.
    pub dynamic_topic: bool,
}

/// Named SASE+ pattern definition
#[derive(Debug, Clone)]
pub struct NamedPattern {
    /// Pattern name
    pub name: String,
    /// SASE+ pattern expression (SEQ, AND, OR, NOT)
    pub expr: SasePatternExpr,
    /// Optional time constraint
    pub within: Option<Expr>,
    /// Optional partition key expression
    pub partition_by: Option<Expr>,
}

// =============================================================================
// Internal Types (crate-visible)
// =============================================================================

/// Runtime stream definition
#[allow(dead_code)]
pub struct StreamDefinition {
    pub name: String,
    /// Cached `Arc<str>` of the stream name — avoids repeated `String→Arc<str>` conversions
    /// in the hot path (output event renaming, emit/sequence event construction).
    pub name_arc: Arc<str>,
    pub source: RuntimeSource,
    /// What the stream runs. A path that changes them places its
    /// `.aggregate()`s anew ([`Self::place_aggregates`]).
    pub operations: Vec<RuntimeOp>,
    /// The indices of its `.aggregate()`s among `operations`, in order: a
    /// time window that closes leaves its last instant on those after it
    /// (`dispatch::date_aggregates`). Derived from `operations` by
    /// [`Self::place_aggregates`].
    pub aggregates: Box<[usize]>,
    /// SASE+ pattern matching engine (NFA-based, primary engine for sequences)
    pub sase_engine: Option<SaseEngine>,
    /// Join buffer for correlating events from multiple sources
    pub join_buffer: Option<JoinBuffer>,
    /// Mapping from event type to join source name (for join streams)
    pub event_type_to_source: FxHashMap<String, String>,
    /// Hamlet aggregator for trend aggregation mode
    pub hamlet_aggregator: Option<crate::hamlet::HamletAggregator>,
    /// Shared Hamlet aggregator reference (when multi-query sharing is active)
    pub shared_hamlet_ref: Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    /// PST-based pattern forecaster (when .forecast() is used)
    pub pst_forecaster: Option<crate::pst::PatternMarkovChain>,
    /// Last raw event that entered the pipeline (used by Forecast op to learn
    /// from every event even when the Sequence op clears current_events).
    pub last_raw_event: Option<crate::event::SharedEvent>,
    /// Events a `.where()` or `.having()` predicate let through as false
    /// because it had no true/false value: a missing field, a type mismatch,
    /// a failed call.
    pub filters_without_value: u64,
    /// Evaluations of this stream in which a user-function call was cut
    /// (see `evaluator::MAX_CALL_DEPTH`).
    pub calls_cut: u64,
    /// Values this stream left out because their expression had none (see
    /// [`LossCounters::values_left_out`]).
    pub values_left_out: u64,
    /// Enrichment provider + cache (when .enrich() is used, async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub enrichment: Option<(
        Arc<dyn crate::enrichment::EnrichmentProvider>,
        Arc<crate::enrichment::EnrichmentCache>,
    )>,
    /// Optional backpressure buffer configuration for this stream's input channel (async-runtime only)
    #[cfg(feature = "async-runtime")]
    #[allow(dead_code)]
    pub buffer_config: Option<crate::backpressure::StageBufferConfig>,
    /// What the program declared: a reload keeps this stream's state only
    /// when the new program declares it the same.
    pub declared: Declared,
}

impl StreamDefinition {
    /// Place its `.aggregate()`s from its operations. Every path that
    /// changes `operations` calls it: the load, `Engine::add_filter`, and a
    /// reload that gives the stream the new program's output operators.
    pub fn place_aggregates(&mut self) {
        self.aggregates = aggregates_among(&self.operations).collect();
    }

    /// Whether its `.aggregate()`s are where its operations hold them, as
    /// [`Self::place_aggregates`] leaves them. A close checks it in a debug
    /// build.
    pub fn aggregates_in_place(&self) -> bool {
        aggregates_among(&self.operations).eq(self.aggregates.iter().copied())
    }
}

/// The indices of the `.aggregate()`s among `ops`, in order.
fn aggregates_among(ops: &[RuntimeOp]) -> impl Iterator<Item = usize> + '_ {
    ops.iter()
        .enumerate()
        .filter(|(_, op)| {
            matches!(
                op,
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_)
            )
        })
        .map(|(i, _)| i)
}

/// A stream as its program declares it: its source, its operators, and the
/// named pattern it reads, constants substituted. Two streams declared the
/// same run the same.
#[derive(Debug, PartialEq)]
pub struct Declared {
    pub source: varpulis_core::ast::StreamSource,
    pub ops: Vec<varpulis_core::ast::StreamOp>,
    /// The expression, `within` and key of the named pattern it reads.
    pub pattern: Option<(SasePatternExpr, Option<Expr>, Option<Expr>)>,
}

#[cfg(feature = "async-runtime")]
impl Declared {
    /// Whether `new` declares the stream as this does but for its
    /// `.emit()`: the same source, named pattern and operators, an
    /// `.emit()` in the same place. An `.emit()` only shapes the output:
    /// the load refuses it before `->` (E022), and after it any operator
    /// but `.to()`, `.print()`, `.log()`, `.alert()` and the settings that
    /// hold wherever they are written (E023).
    pub fn differs_in_output_only(&self, new: &Self) -> bool {
        use varpulis_core::ast::StreamOp;
        self.source == new.source
            && self.pattern == new.pattern
            && self.ops.len() == new.ops.len()
            && self.ops.iter().zip(&new.ops).all(|(old, new)| {
                old == new
                    || (matches!(old, StreamOp::Emit { .. })
                        && matches!(new, StreamOp::Emit { .. }))
            })
    }
}

/// Source of events for a stream
pub enum RuntimeSource {
    EventType(String),
    Stream(String),
    Join(Vec<String>),
    /// Merge multiple event types with optional filters
    Merge(Vec<MergeSource>),
    /// Periodic timer source
    Timer(TimerConfig),
}

impl RuntimeSource {
    /// Get a description of this source for logging
    pub fn describe(&self) -> String {
        match self {
            Self::EventType(t) => format!("event:{t}"),
            Self::Stream(s) => format!("stream:{s}"),
            Self::Join(sources) => format!("join:{}", sources.join(",")),
            Self::Merge(sources) => format!("merge:{} sources", sources.len()),
            Self::Timer(config) => {
                format!("timer:{}ms", config.interval_ns / 1_000_000)
            }
        }
    }
}

/// Configuration for a periodic timer source
pub struct TimerConfig {
    /// Interval between timer fires in nanoseconds
    pub interval_ns: u64,
    /// Optional initial delay before first fire in nanoseconds
    pub initial_delay_ns: Option<u64>,
    /// Event type name for timer events (e.g., "Timer_MyStream")
    pub timer_event_type: String,
}

/// A source in a merge construct with optional filter
#[allow(dead_code)]
pub struct MergeSource {
    pub name: String,
    pub event_type: String,
    pub filter: Option<varpulis_core::ast::Expr>,
}

/// Compile-time analysis carried on [`RuntimeOp::Sequence`]: which Kleene
/// aliases the downstream pipeline actually references.
///
/// When a Kleene/sequence match completes, the builder in `pipeline.rs` used to
/// construct — for every match and every alias — a `_events_{alias}` array (a
/// deep clone of every captured event) plus per-field numeric aggregates and a
/// distinct count. For a closure like `News -> all Tick as tick` fed N events
/// that is O(N) memory per match and O(N²) overall, which OOMs on long runs.
///
/// Most of that is dead: the evaluator only reads the `_events_{alias}` array
/// for positional access (`alias[i]`) or `collect(alias.field)`, and only reads
/// the aggregates for `sum/avg/min/max/distinct_count(alias.field)`. This struct
/// records which aliases are referenced by each so the builder skips the rest.
///
/// The cheap per-alias fields (`_count_{alias}`, `_first_{alias}`,
/// `_last_{alias}`) are always built and are not gated by this analysis.
///
/// Correctness bias: over-inclusion is safe (builds something unused);
/// under-inclusion drops a field a pipeline reads. The analysis is deliberately
/// conservative — when in doubt, include.
#[derive(Debug, Clone, Default)]
pub struct SequenceMatchConfig {
    /// Aliases read via positional index (`alias[i]`) or `collect(alias.field)`.
    /// These require the full `_events_{alias}` array to be materialized.
    pub aliases_needing_events: FxHashSet<String>,
    /// Aliases read via `sum/avg/min/max/distinct_count(alias.field)`.
    /// These require the per-field numeric/distinct aggregates.
    pub aliases_needing_aggs: FxHashSet<String>,
    /// Aliases read as `alias.timestamp`, `first(alias).timestamp`,
    /// `last(alias).timestamp` or `alias[i].timestamp`. The match event then
    /// carries each captured event's time, in epoch milliseconds.
    pub timestamp_aliases: FxHashSet<String>,
    /// Aliases read as `alias.event_type` and its kin. The match event then
    /// carries each captured event's type.
    pub event_type_aliases: FxHashSet<String>,
    /// The stream has no `.emit()`: its match events go on as they are to
    /// the streams that read it, which may read any alias's time or type.
    pub all_timestamps: bool,
}

/// Runtime operations that can be applied to a stream
#[allow(dead_code)]
pub enum RuntimeOp {
    /// Filter with closure (for sequence filters with context)
    WhereClosure(Box<dyn Fn(&SharedEvent) -> bool + Send + Sync>),
    /// Filter with expression (evaluated at runtime with user functions)
    WhereExpr(varpulis_core::ast::Expr),
    /// Window with optional partition support
    Window(WindowType),
    /// Partitioned window - maintains separate windows per partition key (tumbling)
    PartitionedWindow(PartitionedWindowState),
    /// Partitioned sliding count window - maintains separate sliding windows per partition key
    PartitionedSlidingCountWindow(PartitionedSlidingCountWindowState),
    Aggregate(AggregatorState),
    /// Partitioned aggregate - maintains separate aggregators per partition key
    PartitionedAggregate(PartitionedAggregatorState),
    /// Having filter - filter aggregation results (post-aggregate filtering)
    Having(varpulis_core::ast::Expr),
    /// Select/projection with computed fields
    Select(SelectConfig),
    Emit(EmitConfig),
    /// Emit with expression evaluation for computed fields
    EmitExpr(EmitExprConfig),
    /// Print to stdout
    Print(PrintConfig),
    /// Log with level
    Log(LogConfig),
    /// Sequence operation - index into sequence_tracker steps.
    ///
    /// Carries a compile-time analysis of which Kleene aliases the downstream
    /// pipeline actually references, so the per-match builder can skip the
    /// expensive per-alias structures (`_events_{alias}` arrays, per-field
    /// aggregates) that nothing reads. See [`SequenceMatchConfig`].
    Sequence(SequenceMatchConfig),
    /// Pattern matching with lambda expression
    Pattern(PatternConfig),
    /// Process with expression: `.process(expr)` - evaluates for side effects (emit)
    Process(varpulis_core::ast::Expr),
    /// Send to connector: `.to(ConnectorName)`
    To(ToConfig),
    /// Trend aggregation via Hamlet engine (replaces Sequence for this stream)
    TrendAggregate(TrendAggregateConfig),
    /// ONNX model scoring: extract input fields, run inference, add output fields
    #[allow(dead_code)]
    Score(ScoreConfig),
    /// PST-based pattern forecasting: predict pattern completion probability and time
    Forecast(ForecastConfig),
    /// External connector enrichment: lookup reference data and inject fields
    Enrich(EnrichConfig),
    /// Alert notification: send webhook with event data as side-effect
    Alert(AlertConfig),
}

impl RuntimeOp {
    /// Return a short human-readable name for this operation.
    ///
    /// Used by the topology builder to create operation summaries.
    pub const fn summary_name(&self) -> &'static str {
        match self {
            Self::WhereClosure(_) => "Filter",
            Self::WhereExpr(_) => "Filter",
            Self::Window(_) => "Window",
            Self::PartitionedWindow(_) => "PartitionedWindow",
            Self::PartitionedSlidingCountWindow(_) => "PartitionedSlidingCountWindow",
            Self::Aggregate(_) => "Aggregate",
            Self::PartitionedAggregate(_) => "PartitionedAggregate",
            Self::Having(_) => "Having",
            Self::Select(_) => "Select",
            Self::Emit(_) => "Emit",
            Self::EmitExpr(_) => "EmitExpr",
            Self::Print(_) => "Print",
            Self::Log(_) => "Log",
            Self::Sequence(_) => "Sequence",
            Self::Pattern(_) => "Pattern",
            Self::Process(_) => "Process",
            Self::To(_) => "Sink",
            Self::TrendAggregate(_) => "TrendAggregate",
            Self::Score(_) => "Score",
            Self::Forecast(_) => "Forecast",
            Self::Enrich(_) => "Enrich",
            Self::Alert(_) => "Alert",
        }
    }
}

/// Configuration for trend aggregation via Hamlet engine
pub struct TrendAggregateConfig {
    /// Fields to compute: (output_alias, aggregate_function)
    pub fields: Vec<(String, crate::greta::GretaAggregate)>,
    /// Query ID in the Hamlet aggregator
    pub query_id: crate::greta::QueryId,
    /// Field-based aggregate info for runtime computation (sum/avg/min/max)
    pub field_aggregates: Vec<FieldAggregateInfo>,
    /// Maps type index (u16) to event type name (for count_events resolution)
    pub type_index_to_name: Vec<String>,
    /// Accumulated events across invocations (persists between execute_op calls)
    pub accumulated: Vec<SharedEvent>,
    /// Trend window in milliseconds (the WITHIN duration). `accumulated` is
    /// bounded to this event-time window so it cannot grow without limit.
    /// 0 means "no WITHIN clause": a defensive count cap applies instead.
    pub window_ms: u64,
}

/// Info for computing field-based aggregates at runtime.
/// Populated at compile time from `sum_trends(alias.field)` etc.
pub struct FieldAggregateInfo {
    /// Output alias in the emitted event (e.g., "total")
    pub output_alias: String,
    /// Aggregate function name: "sum", "avg", "min", "max"
    pub func: String,
    /// Event type to filter on (e.g., "sensor_reading")
    pub event_type: String,
    /// Field name to aggregate (e.g., "temperature")
    pub field_name: String,
}

/// Configuration for PST-based pattern forecasting
#[allow(dead_code)]
pub struct ForecastConfig {
    /// Minimum probability to emit forecast events.
    pub confidence_threshold: f64,
    /// Forecast horizon in nanoseconds.
    pub horizon_ns: u64,
    /// Events before forecasting starts.
    pub warmup_events: u64,
    /// Maximum PST context depth.
    pub max_depth: usize,
    /// Whether Hawkes intensity modulation is enabled.
    pub hawkes: bool,
    /// Whether conformal prediction intervals are enabled.
    pub conformal: bool,
}

/// Configuration for `.alert()` webhook notifications
pub struct AlertConfig {
    /// Webhook URL to POST alert payload
    pub webhook_url: Option<String>,
    /// Optional message template with `{field}` interpolation
    pub message_template: Option<String>,
}

/// Configuration for external connector enrichment
#[allow(dead_code)]
pub struct EnrichConfig {
    /// Name of the connector to use for lookups
    pub connector_name: String,
    /// Expression to evaluate as the lookup key
    pub key_expr: varpulis_core::ast::Expr,
    /// Fields to extract from the enrichment response
    pub fields: Vec<String>,
    /// Cache TTL in nanoseconds (None = no caching)
    pub cache_ttl_ns: Option<u64>,
    /// Timeout in nanoseconds (default 5s)
    pub timeout_ns: u64,
    /// Fallback value when there is no lookup result: the lookup failed or
    /// timed out, or the key had no value (None = skip event)
    pub fallback: Option<varpulis_core::Value>,
}

/// Configuration for ONNX model scoring
#[allow(dead_code)]
pub struct ScoreConfig {
    #[cfg(feature = "onnx")]
    pub model: std::sync::Arc<crate::scoring::OnnxModel>,
    pub input_fields: Vec<String>,
    pub output_fields: Vec<String>,
    pub batch_size: usize,
}

/// Topic specification for `.to()` operations — static or dynamic
#[allow(dead_code)]
pub enum TopicSpec {
    /// Static topic string resolved at compile time (current behavior)
    Static(String),
    /// Dynamic topic resolved per event from an expression
    Dynamic(varpulis_core::ast::Expr),
}

/// Configuration for .to() connector routing
#[allow(dead_code)]
pub struct ToConfig {
    pub connector_name: String,
    /// Topic specification: static string, dynamic expression, or None (use connector default)
    pub topic: Option<TopicSpec>,
    /// Cache key for sink lookup (connector_name or connector_name::topic)
    pub sink_key: String,
    /// Extra parameters from .to() (e.g., client_id, qos) — excludes topic
    #[allow(dead_code)]
    pub extra_params: HashMap<String, String>,
}

/// Configuration for select/projection operation
pub struct SelectConfig {
    /// Fields to include: (output_name, expression) with pre-interned names.
    pub fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)>,
}

/// Result of processing a stream
pub struct StreamProcessResult {
    /// Events produced by .emit() — sent to output channel AND downstream
    pub emitted_events: Vec<SharedEvent>,
    /// Output events to feed to dependent streams (with stream name as event_type)
    pub output_events: Vec<SharedEvent>,
    /// Number of events sent to connector sinks via .to() operations
    pub sink_events_sent: u64,
}

/// The earliest time each key's count window holds, kept by time with how
/// many keys hold it: the earliest of them all comes without going through
/// the keys.
#[derive(Debug, Default)]
pub struct HeldByKey(BTreeMap<DateTime<Utc>, usize>);

impl HeldByKey {
    /// A key's earliest time went from `was` to `now`.
    fn moved(&mut self, was: Option<DateTime<Utc>>, now: Option<DateTime<Utc>>) {
        if was == now {
            return;
        }
        if let Some(was) = was {
            if let btree_map::Entry::Occupied(mut keys) = self.0.entry(was) {
                if *keys.get() > 1 {
                    *keys.get_mut() -= 1;
                } else {
                    keys.remove();
                }
            }
        }
        if let Some(now) = now {
            *self.0.entry(now).or_default() += 1;
        }
    }

    /// The earliest of the keys' earliest times.
    fn earliest(&self) -> Option<DateTime<Utc>> {
        self.0.keys().next().copied()
    }

    /// Worked out anew from each key's earliest time.
    fn of(times: impl Iterator<Item = Option<DateTime<Utc>>>) -> Self {
        let mut held = Self::default();
        for at in times {
            held.moved(None, at);
        }
        held
    }
}

/// A count window per value of a key field, `.partition_by(<field>)`.
/// Two events share a key when `==` calls their values equal; an event
/// without the field joins no window, and is counted in `without_key`.
pub struct PartitionedWindowState {
    pub partition_key: String,
    pub window_size: usize, // For count-based windows
    /// Each key's window. One put here other than by [`Self::add`] calls
    /// for [`Self::note_restored`].
    pub windows: FxHashMap<PartitionKey, CountWindow>,
    /// Events dropped for want of the key field.
    pub without_key: u64,
    /// The earliest time each key's window holds.
    held: HeldByKey,
}

impl PartitionedWindowState {
    pub fn new(partition_key: String, window_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            windows: FxHashMap::default(),
            without_key: 0,
            held: HeldByKey::default(),
        }
    }

    pub fn add(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let Some(key) = event.get(&self.partition_key).map(PartitionKey::of) else {
            self.without_key += 1;
            return None;
        };

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| CountWindow::new(self.window_size));

        let was = window.earliest_held();
        let given = window.add_shared(event);
        self.held.moved(was, window.earliest_held());
        given
    }

    /// The earliest time of an event any key's window holds
    /// ([`CountWindow::earliest_held`]).
    pub fn earliest_held(&self) -> Option<DateTime<Utc>> {
        self.held.earliest()
    }

    /// After the windows were put back from a snapshot: the earliest time
    /// each holds, worked out anew.
    pub fn note_restored(&mut self) {
        self.held = HeldByKey::of(self.windows.values().map(CountWindow::earliest_held));
    }
}

/// A sliding count window per value of a key field, keyed as
/// [`PartitionedWindowState`] is.
pub struct PartitionedSlidingCountWindowState {
    pub partition_key: String,
    pub window_size: usize,
    pub slide_size: usize,
    /// Each key's window. One put here other than by [`Self::add`] calls
    /// for [`Self::note_restored`].
    pub windows: FxHashMap<PartitionKey, SlidingCountWindow>,
    /// Events dropped for want of the key field.
    pub without_key: u64,
    /// The earliest time each key's window gives again.
    held: HeldByKey,
}

impl PartitionedSlidingCountWindowState {
    pub fn new(partition_key: String, window_size: usize, slide_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            slide_size,
            windows: FxHashMap::default(),
            without_key: 0,
            held: HeldByKey::default(),
        }
    }

    pub fn add(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let Some(key) = event.get(&self.partition_key).map(PartitionKey::of) else {
            self.without_key += 1;
            return None;
        };

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| SlidingCountWindow::new(self.window_size, self.slide_size));

        let was = window.earliest_held();
        let given = window.add_shared(event);
        self.held.moved(was, window.earliest_held());
        given
    }

    /// The earliest time of an event any key's window gives again
    /// ([`SlidingCountWindow::earliest_held`]).
    pub fn earliest_held(&self) -> Option<DateTime<Utc>> {
        self.held.earliest()
    }

    /// After the windows were put back from a snapshot: the earliest time
    /// each gives again, worked out anew.
    pub fn note_restored(&mut self) {
        self.held = HeldByKey::of(self.windows.values().map(SlidingCountWindow::earliest_held));
    }
}

/// State for non-partitioned `.aggregate(...)`.
///
/// Phase 3a wrapper around [`Aggregator`] that owns a persistent
/// [`crate::arrow_bridge::SchemaCache`] and dispatches between the
/// row-oriented path and a single-group columnar path. Without this
/// wrapper, the pipeline executor was rebuilding a fresh `SchemaCache`
/// on every window fire (see `pipeline.rs` pre-phase-3a) and the four
/// aggregate functions in `sum/avg/min/max` each ran their own pass over
/// the same column.
#[derive(Debug)]
pub struct AggregatorState {
    pub aggregator_template: Aggregator,
    /// Schema cache reused across calls so every fire doesn't re-infer the
    /// event schema. Only populated on the columnar fast path.
    #[cfg(feature = "arrow")]
    pub(crate) schema_cache: crate::arrow_bridge::SchemaCache,
    /// While the pipeline runs what a time window gave as it closed, that
    /// window's last instant, which the aggregate gives its result: the
    /// close leaves it here for the run and takes it off after. `None` on
    /// every other run.
    pub(crate) last_instant: Option<chrono::DateTime<chrono::Utc>>,
}

impl AggregatorState {
    pub fn new(aggregator: Aggregator) -> Self {
        Self {
            aggregator_template: aggregator,
            #[cfg(feature = "arrow")]
            schema_cache: crate::arrow_bridge::SchemaCache::new(),
            last_instant: None,
        }
    }

    /// Entry point called by the pipeline executor. Dispatches between the
    /// row-oriented path (always available) and the single-group columnar
    /// path (behind `arrow` feature, gated on batch size and supported
    /// aggregate-function set).
    pub fn apply(&mut self, events: &[SharedEvent]) -> IndexMap<String, Value> {
        #[cfg(feature = "arrow")]
        {
            if events.len() >= crate::arrow_bridge::ARROW_BATCH_THRESHOLD
                && self.aggregator_template.supported_for_columnar()
            {
                if let Some(result) = self.apply_columnar(events) {
                    return result;
                }
                // Fall through to the row path on any error — schema
                // inference failure, unexpected column type, etc.
            }
        }
        self.apply_row(events)
    }

    /// Row-oriented path — delegates to `Aggregator::apply_shared`. This is
    /// the fallback for small batches, unsupported aggregate functions,
    /// and columnar errors. Exposed as `#[doc(hidden)] pub` so benchmarks
    /// can measure each path independently.
    #[doc(hidden)]
    pub fn apply_row(&mut self, events: &[SharedEvent]) -> IndexMap<String, Value> {
        self.aggregator_template.apply_shared(events)
    }

    /// Single-group columnar path. Builds a `RecordBatch`, feeds it to
    /// [`crate::arrow_aggregate::NonPartitionedColumnarAggregator`], and
    /// drains the single-group result into `IndexMap<String, Value>`.
    ///
    /// Returns `None` on any failure (schema inference, RecordBatch
    /// conversion, accumulator construction); the caller falls back to
    /// the row path.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    pub fn apply_columnar(&mut self, events: &[SharedEvent]) -> Option<IndexMap<String, Value>> {
        use crate::arrow_aggregate::grouped::AggSpec;
        use crate::arrow_aggregate::{make_accumulator_for, NonPartitionedColumnarAggregator};

        let schema = self.schema_cache.get_or_infer(events);
        if !self.columnar_reads_whole(events, &schema) {
            return None;
        }
        let batch = crate::arrow_bridge::events_to_record_batch(events, &schema).ok()?;

        let specs: Vec<AggSpec> = self
            .aggregator_template
            .iter_specs()
            .map(|(alias, func_name, field)| {
                let accumulator = make_accumulator_for(func_name)?;
                Some(AggSpec {
                    alias: alias.clone(),
                    accumulator,
                    field: field.clone(),
                })
            })
            .collect::<Option<Vec<_>>>()?;

        let mut agg = NonPartitionedColumnarAggregator::try_new(specs).ok()?;
        agg.update(&batch).ok()?;
        Some(agg.drain())
    }

    /// Whether the columnar path reads every aggregated field of `events`
    /// as the row path does ([`crate::arrow_bridge::column_reads_whole`]).
    #[cfg(feature = "arrow")]
    fn columnar_reads_whole(&self, events: &[SharedEvent], schema: &arrow_schema::Schema) -> bool {
        columnar_reads_whole(&self.aggregator_template, events, schema)
    }
}

/// [`AggregatorState::columnar_reads_whole`], for any aggregator.
#[cfg(feature = "arrow")]
fn columnar_reads_whole(
    aggregator: &Aggregator,
    events: &[SharedEvent],
    schema: &arrow_schema::Schema,
) -> bool {
    aggregator.iter_specs().all(|(_, _, field)| {
        field
            .as_deref()
            .is_none_or(|field| crate::arrow_bridge::column_reads_whole(events, schema, field))
    })
}

/// An aggregate per value of a key field.
///
/// `.partition_by(<field>)` before `.aggregate()`. Two events share a group
/// when `==` calls their keys equal ([`PartitionKey`]); an event without
/// the field joins no group, and is counted in `without_key`.
#[derive(Debug)]
pub struct PartitionedAggregatorState {
    pub partition_key: String,
    /// `partition_key`, as each result's field name.
    pub(crate) key_field: Arc<str>,
    pub aggregator_template: Aggregator,
    /// Events dropped for want of the key field.
    pub without_key: u64,
    /// Schema cache reused across calls so every fire doesn't re-infer the
    /// event schema. Only populated on the columnar fast path.
    #[cfg(feature = "arrow")]
    pub(crate) schema_cache: crate::arrow_bridge::SchemaCache,
    /// While the pipeline runs what a time window gave as it closed, that
    /// window's last instant, which the aggregate gives its result: the
    /// close leaves it here for the run and takes it off after. `None` on
    /// every other run.
    pub(crate) last_instant: Option<chrono::DateTime<chrono::Utc>>,
}

impl PartitionedAggregatorState {
    pub fn new(partition_key: String, aggregator: Aggregator) -> Self {
        Self {
            key_field: Arc::from(partition_key.as_str()),
            partition_key,
            aggregator_template: aggregator,
            without_key: 0,
            #[cfg(feature = "arrow")]
            schema_cache: crate::arrow_bridge::SchemaCache::new(),
            last_instant: None,
        }
    }

    /// Entry point called by the pipeline executor. Dispatches between the
    /// row-oriented path (always available) and the streaming columnar
    /// path (behind `arrow` feature, gated on batch size and supported
    /// aggregate-function set). The results come by key, in the order of
    /// [`PartitionKey`].
    pub fn apply(
        &mut self,
        events: &[SharedEvent],
    ) -> Vec<(PartitionKey, IndexMap<String, Value>)> {
        #[cfg(feature = "arrow")]
        {
            // Columnar fast path. Criteria:
            //   1. Batch is large enough to amortize the RecordBatch
            //      conversion overhead (`ARROW_BATCH_THRESHOLD` events).
            //   2. Every aggregation function is one of sum/avg/min/max/count
            //      (the phase-1 supported set — `StdDev`, `Percentile`,
            //      `First`, `Last`, etc. still go row-oriented).
            if events.len() >= crate::arrow_bridge::ARROW_BATCH_THRESHOLD
                && self.aggregator_template.supported_for_columnar()
            {
                if let Some(results) = self.apply_columnar(events) {
                    return results;
                }
                // Fall through to the row path on any error (schema
                // inference failure, unexpected column type, etc.). The
                // row path is always correct, just slower.
            }
        }
        self.apply_row(events)
    }

    /// Row-oriented path — the original implementation. Preserved both as
    /// a fallback and for aggregation functions the columnar path doesn't
    /// support yet. This is the hot path for batches smaller than
    /// `ARROW_BATCH_THRESHOLD` and for pipelines that use StdDev /
    /// Percentile / First / Last / etc.
    ///
    /// Exposed as `#[doc(hidden)] pub` so internal tests and benchmarks
    /// can measure each path directly. NOT part of the public API and
    /// may change without notice.
    #[doc(hidden)]
    pub fn apply_row(
        &mut self,
        events: &[SharedEvent],
    ) -> Vec<(PartitionKey, IndexMap<String, Value>)> {
        // The close of a partitioned window gives the events of one key:
        // nothing to group.
        if let Some(first) = events.first().and_then(|e| e.get(&self.partition_key)) {
            let key = PartitionKey::of(first);
            if events[1..].iter().all(|e| {
                e.get(&self.partition_key)
                    .is_some_and(|value| key.is_key_of(value))
            }) {
                return vec![(key, self.aggregator_template.apply_shared(events))];
            }
        }

        // Group events by partition key - use Arc::clone to avoid deep clones
        let mut partitions: FxHashMap<PartitionKey, Vec<SharedEvent>> = FxHashMap::default();

        for event in events {
            match event.get(&self.partition_key) {
                Some(value) => partitions
                    .entry(PartitionKey::of(value))
                    .or_default()
                    .push(Arc::clone(event)),
                None => self.without_key += 1,
            }
        }

        let mut results: Vec<_> = partitions
            .into_iter()
            .map(|(key, partition_events)| {
                let result = self.aggregator_template.apply_shared(&partition_events);
                (key, result)
            })
            .collect();
        results.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        results
    }

    /// Streaming columnar path. Converts `events` to a RecordBatch, runs
    /// one bulk `arrow_row::RowConverter` hash pass over the partition-key
    /// column, and updates per-group accumulators in SIMD-friendly loops.
    ///
    /// Returns `None` on any failure (unknown field name, schema mismatch,
    /// unsupported column type); the caller falls back to the row path.
    ///
    /// Exposed as `#[doc(hidden)] pub` so internal tests and benchmarks
    /// can measure each path directly. NOT part of the public API and
    /// may change without notice.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    pub fn apply_columnar(
        &mut self,
        events: &[SharedEvent],
    ) -> Option<Vec<(PartitionKey, IndexMap<String, Value>)>> {
        use crate::arrow_aggregate::grouped::AggSpec;
        use crate::arrow_aggregate::{make_accumulator_for, ColumnarGroupedAggregator};

        // 1. Infer schema & build RecordBatch for all events. A batch the
        //    columns would not read as the row path does takes the row
        //    path: a key missing or of another kind, or a field whose
        //    values the column would turn into nulls.
        let schema = self.schema_cache.get_or_infer(events);
        if !crate::arrow_bridge::column_is_a_key(events, &schema, &self.partition_key)
            || !columnar_reads_whole(&self.aggregator_template, events, &schema)
        {
            return None;
        }
        let batch = crate::arrow_bridge::events_to_record_batch(events, &schema).ok()?;

        // 2. Locate the partition key field in the inferred schema.
        let key_field = schema.field_with_name(&self.partition_key).ok()?.clone();

        // 3. Build one accumulator per (alias, func_name, field) spec.
        //    `supported_for_columnar()` already guaranteed every func is
        //    in the sum/avg/min/max/count set, so `make_accumulator_for`
        //    should never return None — but we still handle it to avoid
        //    panicking inside an aggregator.
        let specs: Vec<AggSpec> = self
            .aggregator_template
            .iter_specs()
            .map(|(alias, func_name, field)| {
                let accumulator = make_accumulator_for(func_name)?;
                Some(AggSpec {
                    alias: alias.clone(),
                    accumulator,
                    field: field.clone(),
                })
            })
            .collect::<Option<Vec<_>>>()?;

        let mut agg = ColumnarGroupedAggregator::try_new(&[key_field], specs).ok()?;

        // 4. Feed the batch (one call in phase 1; phase 2 streams).
        agg.update(&batch).ok()?;
        let mut results = agg.drain_as_row_results();
        results.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Some(results)
    }
}

/// Configuration for pattern matching
#[allow(dead_code)]
pub struct PatternConfig {
    pub name: String,
    pub matcher: varpulis_core::ast::Expr,
}

/// Configuration for print operation
pub struct PrintConfig {
    pub exprs: Vec<varpulis_core::ast::Expr>,
}

/// Configuration for log operation
pub struct LogConfig {
    pub level: String,
    pub message: Option<String>,
    pub data_field: Option<String>,
}

/// Types of windows supported
pub enum WindowType {
    Tumbling(TumblingWindow),
    Sliding(SlidingWindow),
    Count(CountWindow),
    SlidingCount(SlidingCountWindow),
    PartitionedTumbling(PartitionedTumblingWindow),
    PartitionedSliding(PartitionedSlidingWindow),
    Session(SessionWindow),
    PartitionedSession(PartitionedSessionWindow),
}

/// Where one `.emit()` item's value comes from.
///
/// The two used to be collapsed into a single `String`, with the runtime
/// guessing: look the name up as a field, and if it is missing, emit the name
/// itself as a string. So `.emit(severity: "critical")` on an event carrying a
/// field called `critical` emitted that field's value, and `.emit(k: k)` where
/// `k` was absent emitted the literal `"k"`. Which of the two you got depended
/// on the event's shape at runtime, and adding an unrelated arithmetic item to
/// the same `.emit()` moved the whole thing onto the expression path and
/// changed the answer again.
#[derive(Debug, Clone)]
pub enum EmitSource {
    /// `.emit(out: field)` — copy the named field. Absent field, absent output.
    Field(String),
    /// `.emit(out: "text")` — a literal, never a field lookup.
    Literal(varpulis_core::Value),
}

/// Configuration for simple emit operation
#[allow(dead_code)]
pub struct EmitConfig {
    /// (output_name, source). Output names are pre-interned `Arc<str>` so the
    /// per-event emit loop clones a pointer instead of re-allocating the key
    /// for every emitted event.
    pub fields: Vec<(std::sync::Arc<str>, EmitSource)>,
    pub target_context: Option<String>,
    /// `.emit as Alert(...)`: the type of the emitted events; the stream's
    /// name when `None`.
    pub event_type: Option<std::sync::Arc<str>>,
}

/// Configuration for emit with expressions
#[allow(dead_code)]
pub struct EmitExprConfig {
    /// (output_name, expression) with pre-interned output names.
    pub fields: Vec<(std::sync::Arc<str>, varpulis_core::ast::Expr)>,
    pub target_context: Option<String>,
    /// `.emit as Alert(...)`: the type of the emitted events; the stream's
    /// name when `None`.
    pub event_type: Option<std::sync::Arc<str>>,
}

/// Configuration for late data handling in watermark-based windowing.
#[allow(dead_code)]
pub struct LateDataConfig {
    /// How much lateness to tolerate beyond the watermark.
    /// Events arriving within this window after watermark advancement are still processed.
    pub allowed_lateness: chrono::Duration,
    /// Optional stream name to route late events that exceed allowed_lateness.
    /// If None, late events are dropped.
    pub side_output_stream: Option<String>,
}

// =============================================================================
// Parity tests — row-oriented vs columnar PartitionedAggregatorState::apply
// =============================================================================
//
// These tests sit inside the `types` module so they have access to the
// private `apply_row` and `apply_columnar` methods. The core guarantee:
// for any input, the two paths produce equivalent results (modulo float
// reassociation). This is the regression gate for the streaming columnar
// grouped aggregator.

#[cfg(all(test, feature = "arrow"))]
mod arrow_parity_tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::aggregation::{Aggregator, Avg, Count, Max, Min, Sum};
    use crate::event::Event;

    /// Normalise an `apply` result to a sorted-by-key representation so
    /// we can compare the two paths without caring about iteration order.
    fn normalise(
        results: Vec<(PartitionKey, IndexMap<String, Value>)>,
    ) -> BTreeMap<PartitionKey, BTreeMap<String, Value>> {
        results
            .into_iter()
            .map(|(k, inner)| (k, inner.into_iter().collect()))
            .collect()
    }

    /// Compare two normalised results, treating `Value::Float` equality
    /// via tolerance and every other variant via exact equality. Returns
    /// the first mismatch as a formatted string, or None on equality.
    fn diff(
        row: &BTreeMap<PartitionKey, BTreeMap<String, Value>>,
        col: &BTreeMap<PartitionKey, BTreeMap<String, Value>>,
        tol: f64,
    ) -> Option<String> {
        if row.len() != col.len() {
            return Some(format!(
                "partition count mismatch: row={}, col={}",
                row.len(),
                col.len()
            ));
        }
        for (k, row_inner) in row {
            let Some(col_inner) = col.get(k) else {
                return Some(format!("partition '{k}' missing in columnar output"));
            };
            if row_inner.len() != col_inner.len() {
                return Some(format!(
                    "partition '{k}' alias count mismatch: row={}, col={}",
                    row_inner.len(),
                    col_inner.len()
                ));
            }
            for (alias, row_v) in row_inner {
                let Some(col_v) = col_inner.get(alias) else {
                    return Some(format!("alias '{alias}' missing in partition '{k}'"));
                };
                match (row_v, col_v) {
                    (Value::Float(a), Value::Float(b)) => {
                        if !a.is_finite() && !b.is_finite() {
                            continue;
                        }
                        if (a - b).abs() > tol {
                            return Some(format!(
                                "float mismatch in '{k}'.'{alias}': row={a}, col={b}"
                            ));
                        }
                    }
                    (Value::Null, Value::Null) => {}
                    (Value::Int(a), Value::Int(b)) => {
                        if a != b {
                            return Some(format!(
                                "int mismatch in '{k}'.'{alias}': row={a}, col={b}"
                            ));
                        }
                    }
                    (a, b) => {
                        if a != b {
                            return Some(format!(
                                "value mismatch in '{k}'.'{alias}': row={a:?}, col={b:?}"
                            ));
                        }
                    }
                }
            }
        }
        None
    }

    /// Build a state freshly configured with sum/avg/min/max/count on `value`.
    fn make_state() -> PartitionedAggregatorState {
        PartitionedAggregatorState::new(
            "device_id".to_string(),
            Aggregator::new()
                .add("s", Box::new(Sum), Some("value".to_string()))
                .add("a", Box::new(Avg), Some("value".to_string()))
                .add("mn", Box::new(Min), Some("value".to_string()))
                .add("mx", Box::new(Max), Some("value".to_string()))
                .add("c", Box::new(Count), None),
        )
    }

    /// Synthetic events matching scenario 02's shape: `n_devices` distinct
    /// device ids, each receiving `per_device` events with sequential
    /// float values.
    fn make_events(n_devices: usize, per_device: usize) -> Vec<SharedEvent> {
        let mut events = Vec::with_capacity(n_devices * per_device);
        for i in 0..(n_devices * per_device) {
            let dev = i % n_devices;
            let v = (i as f64) * 1.5 + 10.0;
            let e = Event::new("Reading")
                .with_field("device_id", Value::Str(format!("d{dev}").into()))
                .with_field("value", Value::Float(v));
            events.push(Arc::new(e));
        }
        events
    }

    #[test]
    fn scenario_02_shape_row_matches_columnar() {
        // 100 devices × 1000 events per device = 100k events, 100 groups.
        // Matches `benchmarks/arroyo-comparison/scenarios/02_aggregation`.
        let events = make_events(100, 1000);
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed for a homogeneous schema"),
        );
        if let Some(msg) = diff(&row, &col, 1e-6) {
            panic!("scenario-02 parity failed: {msg}");
        }
    }

    #[test]
    fn sparse_groups_row_matches_columnar() {
        // Extreme sparsity: 50 devices × 1 event each — worst case for
        // row path (one event per group means per-event overhead dominates).
        let events = make_events(50, 1);
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        if let Some(msg) = diff(&row, &col, 1e-9) {
            panic!("sparse groups parity failed: {msg}");
        }
    }

    #[test]
    fn dense_few_groups_row_matches_columnar() {
        // 2 devices × 5000 events each — the "analytics" shape.
        let events = make_events(2, 5000);
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        if let Some(msg) = diff(&row, &col, 1e-5) {
            panic!("dense groups parity failed: {msg}");
        }
    }

    #[test]
    fn single_group_row_matches_columnar() {
        // Everyone is on "d0" — degenerate case, tests that the columnar
        // path handles `total_groups == 1` correctly.
        let mut events = Vec::new();
        for i in 0..200 {
            events.push(Arc::new(
                Event::new("Reading")
                    .with_field("device_id", Value::Str("d0".into()))
                    .with_field("value", Value::Float(i as f64)),
            ));
        }
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        if let Some(msg) = diff(&row, &col, 1e-9) {
            panic!("single group parity failed: {msg}");
        }
    }

    #[test]
    fn handles_int_partition_key() {
        // The row path keys an Int by its value; the columnar path hashes
        // it through RowConverter on Int64. Both should produce the same
        // group identity.
        let mut events = Vec::new();
        for i in 0..100 {
            events.push(Arc::new(
                Event::new("Reading")
                    .with_field("device_id", Value::Int(i % 5))
                    .with_field("value", Value::Float(i as f64 * 2.0)),
            ));
        }
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        if let Some(msg) = diff(&row, &col, 1e-9) {
            panic!("int partition key parity failed: {msg}");
        }
    }

    #[test]
    fn handles_nan_values() {
        // Scatter NaN into the value column. The columns would skip it
        // without a word, so the batch takes the row path, where sum, avg,
        // min and max each skip it and count it (M22).
        use crate::engine::evaluator::values_left_out;
        let mut events = Vec::new();
        for i in 0..200 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading")
                    .with_field("device_id", Value::Str(format!("d{}", i % 4).into()))
                    .with_field("value", Value::Float(v)),
            ));
        }
        assert!(make_state().apply_columnar(&events).is_none());
        let row = normalise(make_state().apply_row(&events));
        let before = values_left_out();
        let out = normalise(make_state().apply(&events));
        assert_eq!(values_left_out() - before, 20 * 4);
        if let Some(msg) = diff(&row, &out, 0.0) {
            panic!("NaN handling parity failed: {msg}");
        }
    }

    #[test]
    fn empty_input_is_empty_output() {
        let events: Vec<SharedEvent> = vec![];
        // apply() dispatches to row path for empty input (below threshold).
        let out = make_state().apply(&events);
        assert!(out.is_empty());
    }

    // ---- Phase 3a: non-partitioned AggregatorState parity ----

    /// Build a non-partitioned `AggregatorState` with sum/avg/min/max/count on `value`.
    fn make_np_state() -> AggregatorState {
        AggregatorState::new(
            Aggregator::new()
                .add("s", Box::new(Sum), Some("value".to_string()))
                .add("a", Box::new(Avg), Some("value".to_string()))
                .add("mn", Box::new(Min), Some("value".to_string()))
                .add("mx", Box::new(Max), Some("value".to_string()))
                .add("c", Box::new(Count), None),
        )
    }

    /// Compare two `IndexMap<String, Value>` results allowing float tolerance.
    fn diff_single(
        row: &IndexMap<String, Value>,
        col: &IndexMap<String, Value>,
        tol: f64,
    ) -> Option<String> {
        if row.len() != col.len() {
            return Some(format!(
                "alias count mismatch: row={}, col={}",
                row.len(),
                col.len()
            ));
        }
        for (alias, row_v) in row {
            let Some(col_v) = col.get(alias) else {
                return Some(format!("alias '{alias}' missing in columnar output"));
            };
            match (row_v, col_v) {
                (Value::Float(a), Value::Float(b)) if (a - b).abs() > tol => {
                    return Some(format!("float mismatch on '{alias}': row={a}, col={b}"));
                }
                (a, b) if a != b => {
                    return Some(format!("value mismatch on '{alias}': row={a:?}, col={b:?}"));
                }
                _ => {}
            }
        }
        None
    }

    #[test]
    fn np_bulk_row_matches_columnar() {
        // 5000 events, no partition key. Both paths must agree.
        let events = make_events(1, 5000);
        let row = make_np_state().apply_row(&events);
        let col = make_np_state()
            .apply_columnar(&events)
            .expect("columnar path should succeed");
        if let Some(msg) = diff_single(&row, &col, 1e-5) {
            panic!("non-partitioned bulk parity failed: {msg}");
        }
    }

    #[test]
    fn np_handles_nan_values() {
        // As `handles_nan_values`, with one group.
        use crate::engine::evaluator::values_left_out;
        let mut events = Vec::new();
        for i in 0..500 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading").with_field("value", Value::Float(v)),
            ));
        }
        assert!(make_np_state().apply_columnar(&events).is_none());
        let row = make_np_state().apply_row(&events);
        let before = values_left_out();
        let out = make_np_state().apply(&events);
        assert_eq!(values_left_out() - before, 50 * 4);
        if let Some(msg) = diff_single(&row, &out, 0.0) {
            panic!("non-partitioned NaN parity failed: {msg}");
        }
    }

    /// 40 readings of 1e308, past the batch the columnar path takes: their
    /// sum and their average are past the floats. Each path leaves both out
    /// of the result and counts them; `min`, `max` and `count` stay.
    #[test]
    fn np_a_sum_past_the_floats_is_left_out_on_both_paths() {
        use crate::engine::evaluator::values_left_out;
        let events: Vec<SharedEvent> = (0..40)
            .map(|_| Arc::new(Event::new("Reading").with_field("value", Value::Float(1e308))))
            .collect();
        let before = values_left_out();
        let col = make_np_state()
            .apply_columnar(&events)
            .expect("columnar path should succeed");
        assert_eq!(values_left_out() - before, 2);
        let before = values_left_out();
        let row = make_np_state().apply_row(&events);
        assert_eq!(values_left_out() - before, 2);
        for out in [&col, &row] {
            assert!(!out.contains_key("s") && !out.contains_key("a"), "{out:?}");
            assert_eq!(out.get("mx"), Some(&Value::Float(1e308)));
            assert_eq!(out.get("c"), Some(&Value::Int(40)));
        }
    }

    /// As above, in two groups of 20: each group's sum and average are left
    /// out and counted.
    #[test]
    fn a_sum_past_the_floats_is_left_out_of_each_group_on_both_paths() {
        use crate::engine::evaluator::values_left_out;
        let events: Vec<SharedEvent> = (0..40)
            .map(|i| {
                Arc::new(
                    Event::new("Reading")
                        .with_field("device_id", Value::Str(format!("d{}", i % 2).into()))
                        .with_field("value", Value::Float(1e308)),
                )
            })
            .collect();
        let before = values_left_out();
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        assert_eq!(values_left_out() - before, 4);
        let before = values_left_out();
        let row = normalise(make_state().apply_row(&events));
        assert_eq!(values_left_out() - before, 4);
        for out in [&col, &row] {
            assert_eq!(out.len(), 2);
            for group in out.values() {
                assert!(
                    !group.contains_key("s") && !group.contains_key("a"),
                    "{group:?}"
                );
                assert_eq!(group.get("c"), Some(&Value::Int(20)));
            }
        }
    }

    #[test]
    fn np_persistent_schema_cache() {
        // Phase 3a-specific: two successive `apply()` calls must re-use
        // the state's SchemaCache. We can't observe the cache directly,
        // but we can call apply twice in a row and confirm that the
        // second call still returns correct results (which it wouldn't
        // if cache reuse broke the schema-inference path).
        let mut state = make_np_state();
        let events_a = make_events(1, 100);
        let events_b = make_events(1, 100);
        let out_a = state.apply(&events_a);
        let out_b = state.apply(&events_b);
        // Both inputs are identical shapes → identical outputs.
        assert_eq!(out_a.get("s"), out_b.get("s"));
        assert_eq!(out_a.get("c"), out_b.get("c"));
    }

    /// 40 readings of `value`, the first `first` and the others `rest`,
    /// every one keyed `device_id: key(i)`.
    fn readings(
        first: Option<Value>,
        rest: Value,
        key: impl Fn(usize) -> Value,
    ) -> Vec<SharedEvent> {
        (0..40)
            .map(|i| {
                let mut event = Event::new("Reading").with_field("device_id", key(i));
                let value = if i == 0 {
                    first.clone()
                } else {
                    Some(rest.clone())
                };
                if let Some(value) = value {
                    event = event.with_field("value", value);
                }
                Arc::new(event)
            })
            .collect()
    }

    /// The schema is the first event's: an int there made the column an int
    /// column, and the floats after it nulls, dropped from the sum; a first
    /// event without the field, or with a string, left every value out.
    #[test]
    fn a_batch_the_columns_would_misread_takes_the_row_path() {
        let device = |i: usize| Value::str(if i.is_multiple_of(2) { "d0" } else { "d1" });
        for first in [Some(Value::Int(1)), None, Some(Value::str("x"))] {
            let events = readings(first.clone(), Value::Float(1.5), device);
            assert!(
                make_np_state().apply_columnar(&events).is_none(),
                "{first:?}"
            );
            assert!(make_state().apply_columnar(&events).is_none(), "{first:?}");
            let row = make_np_state().apply_row(&events);
            assert_eq!(make_np_state().apply(&events), row, "{first:?}");
            let row = make_state().apply_row(&events);
            assert_eq!(make_state().apply(&events), row, "{first:?}");
        }
        // Ints throughout, or ints then floats in a float column, are read
        // whole.
        let ints = readings(Some(Value::Int(1)), Value::Int(2), device);
        assert!(make_np_state().apply_columnar(&ints).is_some());
        let floats_first = readings(Some(Value::Float(0.5)), Value::Int(2), device);
        assert!(make_np_state().apply_columnar(&floats_first).is_some());
    }

    /// A NaN, or a string in a float column, drops out of a columnar sum
    /// without a word; the row path counts it in `values_left_out` (M22),
    /// so such a batch takes the row path. An event without the field, or
    /// with null, is passed over by both.
    #[test]
    fn a_value_the_row_path_would_count_takes_the_row_path() {
        use crate::engine::evaluator::values_left_out;
        let device = |i: usize| Value::str(if i.is_multiple_of(2) { "d0" } else { "d1" });
        let with_fifth = |value: Option<Value>| {
            let mut events = readings(Some(Value::Float(0.5)), Value::Float(1.5), device);
            let mut fifth = Event::new("Reading").with_field("device_id", device(5));
            if let Some(value) = value {
                fifth = fifth.with_field("value", value);
            }
            events[5] = Arc::new(fifth);
            events
        };
        for skipped in [Value::Float(f64::NAN), Value::str("x")] {
            let events = with_fifth(Some(skipped.clone()));
            assert!(
                make_np_state().apply_columnar(&events).is_none(),
                "{skipped:?}"
            );
            assert!(
                make_state().apply_columnar(&events).is_none(),
                "{skipped:?}"
            );
            // Sum, avg, min and max each skip it, and count it.
            let before = values_left_out();
            let result = make_np_state().apply(&events);
            assert_eq!(values_left_out() - before, 4, "{skipped:?}");
            assert_eq!(result.get("s"), Some(&Value::Float(0.5 + 1.5 * 38.0)));
        }
        for passed in [None, Some(Value::Null)] {
            let events = with_fifth(passed.clone());
            let columns = make_np_state().apply_columnar(&events);
            assert_eq!(
                columns,
                Some(make_np_state().apply_row(&events)),
                "{passed:?}"
            );
            let before = values_left_out();
            make_np_state().apply_row(&events);
            assert_eq!(values_left_out(), before, "{passed:?}");
        }
        // A group of no number has a null sum on both paths.
        let mut events = readings(Some(Value::Float(0.5)), Value::Float(1.5), device);
        events.push(Arc::new(
            Event::new("Reading").with_field("device_id", Value::str("d2")),
        ));
        let columns = make_state().apply_columnar(&events).expect("read whole");
        assert_eq!(columns, make_state().apply_row(&events));
        assert_eq!(columns[2].1.get("s"), Some(&Value::Null));
    }

    /// The columnar path groups by its key column only when the column
    /// holds every key as it is: `7` and `"7"` would share a null there,
    /// as would `7.0` and `7.5` keys in an int column, or a keyless event.
    #[test]
    fn a_key_the_columns_would_misread_takes_the_row_path() {
        let mixed = |i: usize| {
            if i.is_multiple_of(2) {
                Value::Int(7)
            } else {
                Value::str("7")
            }
        };
        let floats = |i: usize| Value::Float(if i.is_multiple_of(2) { 7.0 } else { 7.5 });
        let mut keyless = readings(Some(Value::Float(1.0)), Value::Float(1.5), |_| {
            Value::str("d0")
        });
        keyless.push(Arc::new(
            Event::new("Reading").with_field("value", Value::Float(9.0)),
        ));
        for events in [
            readings(Some(Value::Float(1.0)), Value::Float(1.5), mixed),
            readings(Some(Value::Float(1.0)), Value::Float(1.5), floats),
            keyless,
        ] {
            assert!(make_state().apply_columnar(&events).is_none());
            let mut row_state = make_state();
            let row = row_state.apply_row(&events);
            let mut state = make_state();
            assert_eq!(state.apply(&events), row);
            assert_eq!(state.without_key, row_state.without_key);
        }
        // Two keys of two kinds, two groups; the keyless event, counted.
        let events = readings(Some(Value::Float(1.0)), Value::Float(1.5), mixed);
        assert_eq!(make_state().apply(&events).len(), 2);
        let mut keyless = readings(Some(Value::Float(1.0)), Value::Float(1.5), |_| {
            Value::str("d0")
        });
        keyless.push(Arc::new(
            Event::new("Reading").with_field("value", Value::Float(9.0)),
        ));
        let mut state = make_state();
        let out = state.apply(&keyless);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].1["c"], Value::Int(40));
        assert_eq!(state.without_key, 1);
    }

    #[test]
    fn np_empty_input_returns_zero_aggregates() {
        // The non-partitioned path delegates empty input to the row path
        // (under the ARROW_BATCH_THRESHOLD gate). The row path returns an
        // IndexMap with all aliases populated — count=0, sum=null, etc.
        // This behaviour predates phase 3a and must be preserved.
        let events: Vec<SharedEvent> = vec![];
        let out = make_np_state().apply(&events);
        assert_eq!(out.len(), 5, "should have all 5 aliases present");
        assert_eq!(out.get("c"), Some(&Value::Int(0)));
    }
}

#[cfg(test)]
mod loss_counters_tests {
    use super::LossCounters;

    fn numbered() -> LossCounters {
        LossCounters {
            runs_dropped: 1,
            runs_evicted: 2,
            filters_without_value: 3,
            timer_periods_skipped: 4,
            calls_cut: 5,
            values_left_out: 6,
            times_unreadable: 7,
            times_unreadable_replaced: 8,
            late_events: 9,
            streams_reset: 10,
            sequence_steps_out_of_order: 11,
        }
    }

    /// `iter()` gives every kind under its field's name, zeros included,
    /// so that a host reports each one without a list of its own.
    #[test]
    fn every_kind_is_given_under_its_name() {
        let counters = numbered();
        let kinds: Vec<(&str, u64)> = counters.iter().collect();
        // `Debug` writes each field as `name: count`.
        let debug = format!("{counters:?}");
        for (name, count) in &kinds {
            assert!(
                debug.contains(&format!("{name}: {count},"))
                    || debug.contains(&format!("{name}: {count} }}")),
                "{name}: {debug}"
            );
        }
        assert_eq!(kinds.len(), debug.matches(": ").count(), "{debug}");
        let counts: Vec<u64> = kinds.iter().map(|(_, count)| *count).collect();
        assert_eq!(counts, (1..=11).collect::<Vec<u64>>());
        assert!(LossCounters::default().iter().all(|(_, count)| count == 0));
        assert_eq!(LossCounters::default().iter().count(), 11);
    }

    /// `zip_with` combines two counters kind by kind.
    #[test]
    fn zip_with_combines_each_kind() {
        let counters = numbered();
        let doubled = counters.zip_with(counters, u64::saturating_add);
        for ((name, twice), (_, once)) in doubled.iter().zip(counters.iter()) {
            assert_eq!(twice, 2 * once, "{name}");
        }
        let base = LossCounters {
            late_events: 10,
            calls_cut: 2,
            ..LossCounters::default()
        };
        let since = counters.zip_with(base, u64::saturating_sub);
        assert_eq!(
            since.iter().map(|(_, count)| count).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 3, 6, 7, 8, 0, 10, 11]
        );
    }
}

#[cfg(test)]
mod held_by_key_tests {
    use std::sync::Arc;

    use chrono::{DateTime, Duration};

    use super::{PartitionedSlidingCountWindowState, PartitionedWindowState};
    use crate::event::Event;
    use crate::window::{CountWindow, SlidingCountWindow};

    /// A count window per key holds back to the earliest time any key's
    /// window holds, as events come in, fill windows and slide them; and
    /// so it does once windows put back from a snapshot are noted, as
    /// events go on coming in.
    #[test]
    fn a_count_window_per_key_holds_the_earliest_of_its_keys() {
        let base = DateTime::from_timestamp(1_600_000_000, 0).unwrap();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for (size, slide) in [(1, 1), (2, 1), (3, 2), (2, 3)] {
            let mut count = PartitionedWindowState::new("k".into(), size);
            let mut sliding = PartitionedSlidingCountWindowState::new("k".into(), size, slide);
            let mut restored: Option<(PartitionedWindowState, PartitionedSlidingCountWindowState)> =
                None;
            for i in 0..400 {
                let event = Arc::new(
                    Event::new("T")
                        .with_timestamp(base + Duration::seconds((next() % 60) as i64))
                        .with_field("k", (next() % 4) as i64),
                );
                count.add(Arc::clone(&event));
                sliding.add(Arc::clone(&event));
                let want = count
                    .windows
                    .values()
                    .filter_map(CountWindow::earliest_held)
                    .min();
                assert_eq!(count.earliest_held(), want, "count {size}, event {i}");
                let want_sliding = sliding
                    .windows
                    .values()
                    .filter_map(SlidingCountWindow::earliest_held)
                    .min();
                assert_eq!(
                    sliding.earliest_held(),
                    want_sliding,
                    "sliding {size}/{slide}, event {i}"
                );
                if let Some((count_back, sliding_back)) = restored.as_mut() {
                    count_back.add(Arc::clone(&event));
                    sliding_back.add(event);
                    assert_eq!(
                        count_back.earliest_held(),
                        want,
                        "count {size} put back, {i}"
                    );
                    assert_eq!(
                        sliding_back.earliest_held(),
                        want_sliding,
                        "sliding {size}/{slide} put back, event {i}"
                    );
                } else if i == 200 {
                    // Put back as a restore does: each key's window from its
                    // own snapshot, then noted.
                    let mut count_back = PartitionedWindowState::new("k".into(), size);
                    for (key, window) in &count.windows {
                        let mut back = CountWindow::new(size);
                        back.restore(&window.checkpoint());
                        count_back.windows.insert(key.clone(), back);
                    }
                    count_back.note_restored();
                    assert_eq!(count_back.earliest_held(), want, "count {size} put back");
                    let mut sliding_back =
                        PartitionedSlidingCountWindowState::new("k".into(), size, slide);
                    for (key, window) in &sliding.windows {
                        let mut back = SlidingCountWindow::new(size, slide);
                        back.restore(&window.checkpoint());
                        sliding_back.windows.insert(key.clone(), back);
                    }
                    sliding_back.note_restored();
                    assert_eq!(
                        sliding_back.earliest_held(),
                        want_sliding,
                        "sliding {size}/{slide} put back"
                    );
                    restored = Some((count_back, sliding_back));
                }
            }
        }
    }
}
