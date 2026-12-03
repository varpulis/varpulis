//! Type definitions for the Varpulis engine
//!
//! This module contains all the structs, enums and type definitions used by the engine.

use std::collections::HashMap;
use std::sync::Arc;

use indexmap::IndexMap;
use rustc_hash::{FxHashMap, FxHashSet};
use varpulis_core::ast::{ConfigValue, Expr, SasePatternExpr};
use varpulis_core::Value;

use crate::aggregation::Aggregator;
use crate::event::SharedEvent;
use crate::join::JoinBuffer;
use crate::sase::SaseEngine;
use crate::window::{
    BinnedSlidingWindow, CountWindow, PartitionedBinnedSlidingWindow, PartitionedSessionWindow,
    PartitionedSlidingWindow, PartitionedTumblingWindow, SessionWindow, SlidingCountWindow,
    SlidingWindow, TumblingWindow,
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
/// On an [`crate::Engine`], the run counters are part of a checkpoint and
/// restoring one sets them to the checkpoint's values, while
/// `filters_without_value` is not and keeps counting. `varpulis-engine`'s
/// `Program::losses` evens this out: there all of them count since the
/// `Program` was built, whatever is restored.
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
    /// Counted for each event a `.where()` or a `.pattern()` matcher
    /// discarded, and for each event a sequence step's condition (a `where`
    /// on a step, a `-> NOT` step, a `.not()`) could not judge for a run
    /// waiting there, once however many runs it was offered to. A step that
    /// names a stream which only filters takes that stream's `.where()` too,
    /// and leaves its count to the stream, which judges the same events.
    /// As [`LossCounters::calls_cut`], it counts judgments per operator, so
    /// one event can count at several operators.
    pub filters_without_value: u64,
    /// Periods of a `timer()` that passed without firing because its clock
    /// jumped past more than one deadline at once: the timer fired once, for
    /// the latest of them, and skipped the others. Counted by
    /// `varpulis-engine`'s `Program`, which fires the timers; an
    /// [`crate::Engine`] fires none and leaves it at 0.
    pub timer_periods_skipped: u64,
    /// Events an evaluation failed for because a user-function call in it
    /// nested deeper than the runtime's limit (`MAX_CALL_DEPTH`: 256 calls,
    /// 64 in WebAssembly): a `.where()` or a `.pattern()` matcher that
    /// dropped its events, an `.emit()` or a `.process()` that emitted
    /// nothing, an `.enrich()` key that looked nothing up, a sequence step's
    /// condition that matched nothing. The whole evaluation fails, not only
    /// the call, so no `coalesce` or `is_null` turns it into a value.
    ///
    /// Counted once per event per operator, however many evaluations the
    /// operator made for it: one per run a sequence offered the event to,
    /// one per field of an `.emit()` or a `.select()`.
    ///
    /// This counter and [`LossCounters::filters_without_value`] count
    /// judgments, one per event at each operator that judged it: an event
    /// that the `.where()` of two streams cannot judge counts twice.
    pub calls_cut: u64,
    /// Events whose time fields (`@timestamp`, `ts`, `timestamp`, `UtcTime`,
    /// `TimeCreated`) gave no time in an accepted form, or that came in with
    /// `@time_unreadable: true`: each was placed at the latest time the
    /// engine had read of its type, else of any type, else left at its
    /// arrival time, and `timestamp` has no value on it.
    pub times_unreadable: u64,
    /// Events dropped for coming too late: behind the watermark by more
    /// than a stream's `.allowed_lateness()` allows; within it, at a
    /// `.watermark()` tumbling or sliding window whose windows for the event
    /// had all given their result; or, with the `arrow` feature, at the
    /// columnar `.window().aggregate()` that had already flushed the
    /// event's bin. The other windows count no late event. Without
    /// `.watermark()`, a tumbling window takes it into the window open when
    /// it comes, a sliding one keeps it only while it is within its span of
    /// the latest event, and a session one takes it into the open session
    /// and measures the next gap from its time. A `.watermark()` session
    /// window puts it in another session once it has given the event's.
    ///
    /// Counted once per event at each place that drops it: before any
    /// stream (the watermark), or at a window. An event that the windows of
    /// two streams let go of counts at each of them. A late event routed to
    /// a side output is not counted.
    pub late_events: u64,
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
    pub operations: Vec<RuntimeOp>,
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
    /// Events a `.where()` predicate let through as false because it had no
    /// true/false value: a missing field, a type mismatch, a failed call.
    pub filters_without_value: u64,
    /// Evaluations of this stream in which a user-function call was cut
    /// (see `evaluator::MAX_CALL_DEPTH`).
    pub calls_cut: u64,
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
    /// The stream has no `.emit()`: its match events go on as they are to
    /// the streams that read it, which may read any alias's time.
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
    /// Phase-2 fused operator: tumbling window + partitioned aggregate, with
    /// columnar streaming accumulator state living per `(bin, group_idx)`
    /// across arriving event batches. The compiler emits this in place of
    /// `Window(PartitionedTumbling) → PartitionedAggregate` whenever the
    /// `arrow` feature is enabled and the aggregator only uses
    /// columnar-supported functions (sum/avg/min/max/count).
    ///
    /// Semantics differ from `PartitionedTumbling` in that bins are
    /// **absolutely aligned** (`bin_start = floor(ts / bin_ms) * bin_ms`)
    /// rather than per-partition-origin. This matches Flink/Arroyo and
    /// most user expectations of "tumble every N seconds of wall clock".
    #[cfg(feature = "arrow")]
    PartitionedWindowedColumnarAggregate(PartitionedWindowedColumnarAggregateState),
    /// Phase-3b fused operator: tumbling window + non-partitioned columnar
    /// aggregate. Non-partitioned mirror of
    /// [`Self::PartitionedWindowedColumnarAggregate`] emitted by the
    /// compiler in place of `Window(Tumbling) → Aggregate` when no
    /// `.partition_by(...)` is present and the aggregator uses only
    /// columnar-supported functions (sum/avg/min/max/count).
    #[cfg(feature = "arrow")]
    WindowedColumnarAggregate(WindowedColumnarAggregateState),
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
    /// Deduplicate events by expression value (or entire event if None)
    Distinct(DistinctState),
    /// Pass at most N events, then stop the stream
    Limit(LimitState),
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
            #[cfg(feature = "arrow")]
            Self::PartitionedWindowedColumnarAggregate(_) => "PartitionedWindowedColumnarAggregate",
            #[cfg(feature = "arrow")]
            Self::WindowedColumnarAggregate(_) => "WindowedColumnarAggregate",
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
            Self::Distinct(_) => "Distinct",
            Self::Limit(_) => "Limit",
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
    /// Fallback value when lookup fails (None = skip event)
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

/// Default capacity for distinct state LRU cache
pub const DISTINCT_LRU_CAPACITY: usize = 100_000;

/// State for .distinct() — tracks seen values to deduplicate events
pub struct DistinctState {
    /// Optional expression to evaluate for distinct key; None = entire event
    pub expr: Option<varpulis_core::ast::Expr>,
    /// LRU cache of seen value representations (bounded to prevent unbounded growth)
    pub seen: hashlink::LruCache<String, ()>,
}

/// State for .limit(n) — passes at most `max` events
pub struct LimitState {
    pub max: usize,
    pub count: usize,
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

/// State for partitioned windows - maintains separate windows per partition key
pub struct PartitionedWindowState {
    pub partition_key: String,
    pub window_size: usize, // For count-based windows
    pub windows: FxHashMap<String, CountWindow>,
}

impl PartitionedWindowState {
    pub fn new(partition_key: String, window_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            windows: FxHashMap::default(),
        }
    }

    pub fn add(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| CountWindow::new(self.window_size));

        window.add_shared(event)
    }
}

/// State for partitioned sliding count windows - maintains separate sliding windows per partition key
pub struct PartitionedSlidingCountWindowState {
    pub partition_key: String,
    pub window_size: usize,
    pub slide_size: usize,
    pub windows: FxHashMap<String, SlidingCountWindow>,
}

impl PartitionedSlidingCountWindowState {
    pub fn new(partition_key: String, window_size: usize, slide_size: usize) -> Self {
        Self {
            partition_key,
            window_size,
            slide_size,
            windows: FxHashMap::default(),
        }
    }

    pub fn add(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| SlidingCountWindow::new(self.window_size, self.slide_size));

        window.add_shared(event)
    }
}

/// State for non-partitioned `.aggregate(...)`.
///
/// Phase 3a wrapper around [`Aggregator`] that owns a persistent
/// [`crate::arrow_bridge::SchemaCache`] and dispatches between the
/// row-oriented path and a single-group columnar path. Without this
/// wrapper, the pipeline executor was rebuilding a fresh `SchemaCache`
/// on every window fire (see `pipeline.rs` pre-phase-3a) and the four
/// aggregate functions in `sum/avg/min/max` each ran their own
/// `arrow_arith::aggregate::*` pass over the same column.
#[derive(Debug)]
pub struct AggregatorState {
    pub aggregator_template: Aggregator,
    /// Schema cache reused across calls so every fire doesn't re-infer the
    /// event schema. Only populated on the columnar fast path.
    #[cfg(feature = "arrow")]
    pub(crate) schema_cache: crate::arrow_bridge::SchemaCache,
}

impl AggregatorState {
    pub fn new(aggregator: Aggregator) -> Self {
        Self {
            aggregator_template: aggregator,
            #[cfg(feature = "arrow")]
            schema_cache: crate::arrow_bridge::SchemaCache::new(),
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
}

/// State for partitioned aggregators
#[derive(Debug)]
pub struct PartitionedAggregatorState {
    pub partition_key: String,
    pub aggregator_template: Aggregator,
    /// Schema cache reused across calls so every fire doesn't re-infer the
    /// event schema. Only populated on the columnar fast path.
    #[cfg(feature = "arrow")]
    pub(crate) schema_cache: crate::arrow_bridge::SchemaCache,
}

impl PartitionedAggregatorState {
    pub fn new(partition_key: String, aggregator: Aggregator) -> Self {
        Self {
            partition_key,
            aggregator_template: aggregator,
            #[cfg(feature = "arrow")]
            schema_cache: crate::arrow_bridge::SchemaCache::new(),
        }
    }

    /// Entry point called by the pipeline executor. Dispatches between the
    /// row-oriented path (always available) and the streaming columnar
    /// path (behind `arrow` feature, gated on batch size and supported
    /// aggregate-function set).
    pub fn apply(&mut self, events: &[SharedEvent]) -> Vec<(String, IndexMap<String, Value>)> {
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
    pub fn apply_row(&mut self, events: &[SharedEvent]) -> Vec<(String, IndexMap<String, Value>)> {
        // Group events by partition key - use Arc::clone to avoid deep clones
        let mut partitions: FxHashMap<String, Vec<SharedEvent>> = FxHashMap::default();

        for event in events {
            let key = event.get(&self.partition_key).map_or_else(
                || "default".to_string(),
                |v| v.to_partition_key().into_owned(),
            );
            partitions.entry(key).or_default().push(Arc::clone(event));
        }

        // Apply aggregator to each partition using apply_shared
        let mut results = Vec::new();
        for (key, partition_events) in partitions {
            let result = self.aggregator_template.apply_shared(&partition_events);
            results.push((key, result));
        }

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
    ) -> Option<Vec<(String, IndexMap<String, Value>)>> {
        use crate::arrow_aggregate::grouped::AggSpec;
        use crate::arrow_aggregate::{make_accumulator_for, ColumnarGroupedAggregator};

        // 1. Infer schema & build RecordBatch for all events.
        let schema = self.schema_cache.get_or_infer(events);
        let batch = crate::arrow_bridge::events_to_record_batch(events, &schema).ok()?;

        // 2. Locate the partition key field in the inferred schema. If
        //    the field isn't present (e.g. all events had it null and
        //    `infer_schema` skipped it), fall back to the row path —
        //    which handles that case via `map_or_else("default", ..)`.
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
        Some(agg.drain_as_row_results())
    }
}

/// Phase-3b fused tumbling-window + non-partitioned columnar aggregate.
///
/// Non-partitioned analog of `PartitionedWindowedColumnarAggregateState`.
/// Wraps a `crate::arrow_aggregate::streaming::StreamingWindow`
/// (bin-keyed single-group streaming aggregator) plus the per-bin
/// duration.
///
/// Emitted by `engine::compilation` when `Window(Tumbling) → Aggregate`
/// is seen without a preceding `.partition_by(...)` and every
/// aggregation function is in the columnar-supported set.
#[cfg(feature = "arrow")]
pub struct WindowedColumnarAggregateState {
    pub bin_duration_ms: i64,
    pub(crate) inner: crate::arrow_aggregate::streaming::StreamingWindow,
}

#[cfg(feature = "arrow")]
impl std::fmt::Debug for WindowedColumnarAggregateState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WindowedColumnarAggregateState")
            .field("bin_duration_ms", &self.bin_duration_ms)
            .field("inner", &self.inner)
            .finish()
    }
}

#[cfg(feature = "arrow")]
impl WindowedColumnarAggregateState {
    /// Build the fused operator from a bin duration and a phase-1
    /// [`crate::aggregation::Aggregator`]. Returns `None` if the
    /// aggregator uses any function the columnar path doesn't support.
    /// Callers must gate with `Aggregator::supported_for_columnar()`
    /// first; this is a defensive double-check.
    pub fn try_new(
        bin_duration_ms: i64,
        aggregator: &crate::aggregation::Aggregator,
    ) -> Option<Self> {
        let template =
            crate::arrow_aggregate::streaming::StreamingNonPartitionedTemplate::from_aggregator(
                aggregator,
            )?;
        let inner =
            crate::arrow_aggregate::streaming::StreamingWindow::new(template, bin_duration_ms);
        Some(Self {
            bin_duration_ms,
            inner,
        })
    }

    /// Ingest a batch, flush any bins whose end is at or below the
    /// watermark. Returns `(bin_start_ms, per-alias results)` for each
    /// flushed bin.
    pub fn ingest_and_flush(
        &mut self,
        events: &[SharedEvent],
    ) -> Vec<(i64, IndexMap<String, Value>)> {
        self.inner.ingest_and_flush(events)
    }

    /// Force-flush all remaining bins (engine shutdown / end-of-stream).
    #[allow(dead_code)]
    pub fn flush_all(&mut self) -> Vec<(i64, IndexMap<String, Value>)> {
        self.inner.flush_all()
    }

    /// Flush the bins the event clock `wm_ms` has closed.
    pub fn flush_through(&mut self, wm_ms: i64) -> Vec<(i64, IndexMap<String, Value>)> {
        self.inner.flush_through(wm_ms)
    }

    /// Events dropped because their bin had already been flushed
    /// ([`LossCounters::late_events`]).
    pub fn late_events(&self) -> u64 {
        self.inner.late_dropped()
    }
}

/// State for the phase-2 fused tumbling-window + partitioned columnar
/// aggregate operator. Lives behind the `arrow` feature flag.
///
/// Wraps a [`crate::arrow_aggregate::streaming::StreamingPartitionedWindow`]
/// (the bin-keyed streaming aggregator) plus the per-bin duration. The
/// pipeline dispatcher hands incoming events to `ingest_and_flush` and
/// converts the row-shaped output back to `AggregationResult` events.
#[cfg(feature = "arrow")]
pub struct PartitionedWindowedColumnarAggregateState {
    pub partition_key: String,
    pub bin_duration_ms: i64,
    pub(crate) inner: crate::arrow_aggregate::streaming::StreamingPartitionedWindow,
}

#[cfg(feature = "arrow")]
impl std::fmt::Debug for PartitionedWindowedColumnarAggregateState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionedWindowedColumnarAggregateState")
            .field("partition_key", &self.partition_key)
            .field("bin_duration_ms", &self.bin_duration_ms)
            .field("inner", &self.inner)
            .finish()
    }
}

#[cfg(feature = "arrow")]
impl PartitionedWindowedColumnarAggregateState {
    /// Build the fused operator from a partition key, bin duration, and
    /// a phase-1 [`crate::aggregation::Aggregator`]. Returns `None` if
    /// the aggregator uses any function the columnar path doesn't
    /// support — callers must gate with `Aggregator::supported_for_columnar()`
    /// first; this is a defensive double-check.
    pub fn try_new(
        partition_key: String,
        bin_duration_ms: i64,
        aggregator: &crate::aggregation::Aggregator,
    ) -> Option<Self> {
        let template =
            crate::arrow_aggregate::streaming::StreamingAggregatorTemplate::from_aggregator(
                partition_key.clone(),
                aggregator,
            )?;
        let inner = crate::arrow_aggregate::streaming::StreamingPartitionedWindow::new(
            template,
            bin_duration_ms,
        );
        Some(Self {
            partition_key,
            bin_duration_ms,
            inner,
        })
    }

    /// Hand a batch of events to the streaming aggregator, drain any
    /// bins flushed by the watermark advance, and return them in
    /// `(bin_start_ms, partition_key, agg_results)` form.
    pub fn ingest_and_flush(
        &mut self,
        events: &[SharedEvent],
    ) -> Vec<(i64, String, IndexMap<String, Value>)> {
        self.inner.ingest_and_flush(events)
    }

    /// Force-flush all remaining bins (engine shutdown / end-of-stream).
    /// Wired into the engine teardown path so the final partial windows
    /// aren't lost. Currently unused on the steady-state hot path.
    #[allow(dead_code)]
    pub fn flush_all(&mut self) -> Vec<(i64, String, IndexMap<String, Value>)> {
        self.inner.flush_all()
    }

    /// Flush the bins the event clock `wm_ms` has closed.
    pub fn flush_through(&mut self, wm_ms: i64) -> Vec<(i64, String, IndexMap<String, Value>)> {
        self.inner.flush_through(wm_ms)
    }

    /// Events dropped because their bin had already been flushed
    /// ([`LossCounters::late_events`]).
    pub fn late_events(&self) -> u64 {
        self.inner.late_dropped()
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
    BinnedSliding(BinnedSlidingWindow),
    PartitionedBinnedSliding(PartitionedBinnedSlidingWindow),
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
        results: Vec<(String, IndexMap<String, Value>)>,
    ) -> BTreeMap<String, BTreeMap<String, Value>> {
        results
            .into_iter()
            .map(|(k, inner)| (k, inner.into_iter().collect()))
            .collect()
    }

    /// Compare two normalised results, treating `Value::Float` equality
    /// via tolerance and every other variant via exact equality. Returns
    /// the first mismatch as a formatted string, or None on equality.
    fn diff(
        row: &BTreeMap<String, BTreeMap<String, Value>>,
        col: &BTreeMap<String, BTreeMap<String, Value>>,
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
        // Row path's to_partition_key() renders Int as its decimal
        // string; the columnar path hashes it through RowConverter on
        // Int64. Both should produce the same group identity.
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
        // Scatter NaN into the value column. Both paths should skip
        // NaN when computing sum/avg/min/max.
        let mut events = Vec::new();
        for i in 0..200 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading")
                    .with_field("device_id", Value::Str(format!("d{}", i % 4).into()))
                    .with_field("value", Value::Float(v)),
            ));
        }
        let row = normalise(make_state().apply_row(&events));
        let col = normalise(
            make_state()
                .apply_columnar(&events)
                .expect("columnar path should succeed"),
        );
        if let Some(msg) = diff(&row, &col, 1e-6) {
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
        let mut events = Vec::new();
        for i in 0..500 {
            let v = if i % 10 == 0 { f64::NAN } else { i as f64 };
            events.push(Arc::new(
                Event::new("Reading").with_field("value", Value::Float(v)),
            ));
        }
        let row = make_np_state().apply_row(&events);
        let col = make_np_state()
            .apply_columnar(&events)
            .expect("columnar path should succeed");
        if let Some(msg) = diff_single(&row, &col, 1e-6) {
            panic!("non-partitioned NaN parity failed: {msg}");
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
