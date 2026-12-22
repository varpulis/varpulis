//! Main execution engine for Varpulis
//!
//! This module provides the core engine that processes events and executes
//! stream definitions written in VPL.

mod at_load;
#[cfg(feature = "async-runtime")]
mod barrier;
mod budget;
#[cfg(feature = "async-runtime")]
mod builder;
mod compilation;
pub mod compiler;
mod dispatch;
pub mod error;
pub mod evaluator;
pub mod graph;
mod pattern_analyzer;
pub mod physical_plan;
mod pipeline;
pub mod planner;
mod router;
mod sequence_analysis;
#[cfg(test)]
mod session_reads_agreement_tests;
#[cfg(feature = "async-runtime")]
mod sink_factory;
pub mod topology;
pub mod topology_builder;
pub mod trace;
#[cfg(all(test, feature = "async-runtime"))]
mod trend_aggregate_tests;
mod types;

// Re-export public types
use std::sync::Arc;

#[cfg(feature = "async-runtime")]
pub use barrier::{BarrierError, SourceCommitCoordinator};
pub use budget::{EvalBudget, MAX_VALUE_DEPTH};
#[cfg(feature = "async-runtime")]
pub use builder::EngineBuilder;
use chrono::{DateTime, Duration, Utc};
// Re-export evaluator for use by other modules (e.g., SASE+)
pub use evaluator::eval_filter_expr;
use rustc_hash::{FxHashMap, FxHashSet};
#[cfg(feature = "async-runtime")]
pub use sink_factory::SinkConnectorAdapter;
#[cfg(feature = "async-runtime")]
use tokio::sync::mpsc;
use tracing::{info, warn};
// Re-export NamedPattern from types
pub use types::NamedPattern;
pub use types::{
    AggregatorState, EngineConfig, EngineMetrics, LossCounters, PartitionedAggregatorState,
    ReloadReport, SinkBinding, SourceBinding, UserFunction,
};
// Re-export internal types for use within the engine module
use types::{RuntimeOp, RuntimeSource, StreamDefinition, WindowType};
use varpulis_core::ast::{ConfigItem, Program, Stmt};
use varpulis_core::{time_range, Value};

#[cfg(feature = "async-runtime")]
use crate::connector;
#[cfg(feature = "async-runtime")]
use crate::context::ContextMap;
use crate::event::{Event, SharedEvent};
#[cfg(feature = "async-runtime")]
use crate::metrics::Metrics;
use crate::sase_persistence::SaseCheckpointExt;
use crate::sequence::SequenceContext;
use crate::udf::UdfRegistry;
use crate::watermark::PerSourceWatermarkTracker;
use crate::window::{CountWindow, SlidingCountWindow};

/// The `tracing` target of what a program writes itself: `.log()`, at the
/// level it names, and `.alert(message: ...)`, at `info`.
pub const PROGRAM_LOG_TARGET: &str = "varpulis_runtime::program";

/// The `tracing` target of the warnings a load logs for its program, which
/// the validator gives with their place
/// ([`varpulis_core::validate::validate_hosted`]).
pub const VALIDATOR_LOG_TARGET: &str = "varpulis_runtime::validator";

/// Output channel type enumeration for zero-copy or owned event sending.
/// Only available with async-runtime (requires tokio mpsc channels).
#[cfg(feature = "async-runtime")]
#[derive(Debug)]
pub(super) enum OutputChannel {
    /// Legacy channel that requires cloning (for backwards compatibility)
    Owned(mpsc::Sender<Event>),
    /// Zero-copy channel using SharedEvent (Arc<Event>)
    Shared(mpsc::Sender<SharedEvent>),
    /// Drop output events entirely (long-running headless/quiet pipelines).
    ///
    /// Distinct from `None`, which *collects* outputs into an internal
    /// buffer for `process_batch_sync_collect` — unbounded over a long run.
    Discard,
}

/// An event on its way to the output, in the form each output takes:
/// moved out of its `Arc` when the engine holds it alone (a `SharedEvent`
/// passed by value), copied when something else still holds it (one
/// passed by reference, as the stream's output events hold what it
/// emits). Each copy is held until the event's input event is done, and
/// comes off its bytes (see `evaluator::hold_copy`): `None` past them, and
/// the event is not sent.
pub(super) trait ToOutput {
    /// The event for a SharedEvent channel, in its output form.
    #[cfg(feature = "async-runtime")]
    fn shared(self) -> Option<SharedEvent>;
    /// The event for the Owned channel and the buffer of `sync_collect`,
    /// in its output form.
    fn owned(self) -> Option<Event>;
}

impl ToOutput for SharedEvent {
    #[cfg(feature = "async-runtime")]
    #[inline]
    fn shared(self) -> Option<SharedEvent> {
        if varpulis_core::event_time::is_output_form(&self) {
            Some(self)
        } else {
            self.owned().map(Arc::new)
        }
    }

    #[inline]
    fn owned(self) -> Option<Event> {
        let mut output = match Arc::try_unwrap(self) {
            Ok(output) => output,
            Err(shared) => pipeline::copied(&shared)?,
        };
        varpulis_core::event_time::as_output(&mut output);
        Some(output)
    }
}

impl ToOutput for &SharedEvent {
    #[cfg(feature = "async-runtime")]
    #[inline]
    fn shared(self) -> Option<SharedEvent> {
        if varpulis_core::event_time::is_output_form(self) {
            Some(Arc::clone(self))
        } else {
            self.owned().map(Arc::new)
        }
    }

    #[inline]
    fn owned(self) -> Option<Event> {
        let mut output = pipeline::copied(self)?;
        varpulis_core::event_time::as_output(&mut output);
        Some(output)
    }
}

/// The main Varpulis engine
pub struct Engine {
    /// Registered stream definitions
    pub(super) streams: FxHashMap<String, StreamDefinition>,
    /// Event routing: maps event types to stream names
    pub(super) router: router::EventRouter,
    /// User-defined functions
    pub(super) functions: FxHashMap<String, UserFunction>,
    /// Named patterns for reuse
    pub(super) patterns: FxHashMap<String, NamedPattern>,
    /// Configuration blocks (e.g., mqtt, kafka)
    pub(super) configs: FxHashMap<String, EngineConfig>,
    /// Mutable variables accessible across events
    pub(super) variables: FxHashMap<String, Value>,
    /// Tracks which variables are declared as mutable (var vs let)
    pub(super) mutable_vars: FxHashSet<String>,
    /// What each evaluation of the program's expressions may spend.
    pub(super) eval_budget: EvalBudget,
    /// What each input event may spend across the evaluations it causes.
    pub(super) event_budget: EvalBudget,
    /// Declared connectors from VPL (async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub(super) connectors: FxHashMap<String, connector::ConnectorConfig>,
    /// Source connector bindings from .from() declarations
    pub(super) source_bindings: Vec<SourceBinding>,
    /// Sink registry for .to() operations (async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub(super) sinks: sink_factory::SinkRegistry,
    /// Output event sender (None for benchmark/quiet mode - skips cloning overhead).
    /// Only available with async-runtime (requires tokio mpsc channels).
    #[cfg(feature = "async-runtime")]
    pub(super) output_channel: Option<OutputChannel>,
    /// Collected output events buffer for sync/WASM mode (used by process_batch_sync_collect).
    pub(super) collected_outputs: Vec<Event>,
    /// Metrics
    pub(super) events_processed: u64,
    /// Events whose time fields gave no usable time
    /// ([`LossCounters::times_unreadable`]).
    pub(super) times_unreadable: u64,
    /// The latest time read of an input event of any type the program
    /// reads, `timer()` fires aside: where an event with no usable time is
    /// placed when none of its type has been read (see `Engine::place`).
    pub(super) latest_event_time: Option<DateTime<Utc>>,
    /// The same per type: where an event with no usable time is placed.
    /// Only the types the program reads have one.
    pub(super) latest_event_time_by_type: FxHashMap<Arc<str>, DateTime<Utc>>,
    /// Events dropped behind the watermark ([`LossCounters::late_events`]);
    /// the windows count their own.
    pub(super) late_events: u64,
    /// Streams a reload started over ([`LossCounters::streams_reset`]).
    pub(super) streams_reset: u64,
    /// Events the output, or a side output, did not take because the copy
    /// they needed was past the bytes their input event had left
    /// ([`LossCounters::calls_cut`]); the streams count their own.
    pub(super) copies_cut: u64,
    pub(super) output_events_emitted: u64,
    /// Prometheus metrics (async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub(super) metrics: Option<Metrics>,
    /// Context assignments for multi-threaded execution (async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub(super) context_map: ContextMap,
    /// Per-source watermark tracker for event-time processing
    pub(super) watermark_tracker: Option<PerSourceWatermarkTracker>,
    /// Each input event type's clock: the latest timestamp read of that type.
    /// Its first input event with a usable time starts it, even one that
    /// every stream of the type drops for coming too late.
    /// A time window closes once the clocks of the types feeding it have
    /// passed its end (plus the out-of-orderness its stream declares), on any
    /// event of those types, not only one that reaches the window.
    pub(super) source_clocks: FxHashMap<String, DateTime<Utc>>,
    /// For a live host: how long a source may send nothing before its event
    /// time moves on with the wall clock (see [`Self::set_idle_grace`]).
    pub(super) idle_grace: Option<std::time::Duration>,
    /// Per input event type, the latest event time read and the wall-clock
    /// instant its last input event came at, one that every stream of the
    /// type drops included; kept only while an idle grace is set.
    pub(super) source_seen: FxHashMap<String, (DateTime<Utc>, std::time::Instant)>,
    /// The time of the first input event read, and the wall-clock instant
    /// it was read at (after a restore, the latest time the snapshot had
    /// read, at the restore); kept only while an idle grace is set. A type
    /// that can cancel an absence and has not been read is quiet from then.
    pub(super) first_read: Option<(DateTime<Utc>, std::time::Instant)>,
    /// The clock of a type not read yet, once it has been quiet past the
    /// idle grace since [`Self::first_read`]: it releases the absences that
    /// type would hold back. None while it holds them.
    pub(super) unread_clock: Option<DateTime<Utc>>,
    /// The streams holding a time window or an absence, upstream first, with
    /// the types feeding them (`dispatch::WindowCloser`); `None` once the
    /// streams have changed, after a restore, and once a type that streams
    /// make gets a clock (`made_unclocked`). An input type is in it before
    /// it has a clock, and holds nothing back until then.
    pub(super) window_close_order: Option<Arc<[dispatch::WindowCloser]>>,
    /// The list a clock's close runs a stream's closed time windows from, a
    /// few at a time (`dispatch::CLOSES_AT_ONCE`), kept from one close to
    /// the next so that a close takes no allocation for it; empty between
    /// closes.
    pub(super) closes: Vec<dispatch::DatedEvents>,
    /// What a pass has worked out ahead for the streams after the first in
    /// close order with streams below it and something due, by their place
    /// in close order, kept from one pass to the next so that a pass takes
    /// no allocation for them (`dispatch::pass`).
    pub(super) pass_times: Vec<dispatch::Ahead>,
    /// How often a pass on the clocks closed something of a stream, ever: a
    /// window, or an absence it completed, counted once per stream and step
    /// of a pass. A batch reads whether a pass closed anything from it
    /// (`dispatch::CloseGate`).
    pub(super) pass_closes: u64,
    /// Where the pass under way stands with the patterns that time
    /// completes (`dispatch::PassHold`).
    pub(super) pass_hold: dispatch::PassHold,
    /// The types feeding the streams of the close order, each once, where
    /// a pass reads their clocks (`dispatch::WindowCloser`): worked out with
    /// the close order.
    pub(super) pass_sources: Vec<String>,
    /// Whether a stream of the close order has a pattern that time
    /// completes, which holds what a pass gives it (`dispatch::PassHold`):
    /// worked out with the close order.
    pub(super) pass_patterns: bool,
    /// The clock of each of `pass_sources`, read as a pass of several
    /// streams starts: no clock moves in a pass. Kept from one pass to the
    /// next so that a pass takes no allocation for them.
    pub(super) pass_clocks: Vec<Option<DateTime<Utc>>>,
    /// By place in close order, whether the pattern of that stream has read
    /// every type that holds its deadlines back
    /// (`SaseEngine::awaits_an_unread_type`): once it has, it has while the
    /// close order stands, since only a restore takes a type's clock back,
    /// and a restore works the order out again. Empty while the close order
    /// has no pattern that time completes (`pass_patterns`).
    pub(super) patterns_read: Vec<bool>,
    /// What reaches each stream that declares `.allowed_lateness()`, which
    /// its clock waits for (`dispatch::Upstream`); `None` once the streams
    /// have changed, after a restore, and once a type that streams make gets
    /// a clock (`made_unclocked`). An input type is in it before it has a
    /// clock, and holds nothing back until then.
    pub(super) lateness_sources: Option<Arc<FxHashMap<String, dispatch::Upstream>>>,
    /// Whether a batch may leave out the passes after its events that close
    /// nothing (`dispatch::GateShape`), worked out with `window_close_order`
    /// and forgotten with it.
    pub(super) batch_gate_shape: Option<dispatch::GateShape>,
    /// The types that streams make, that a stream reads, and that
    /// `window_close_order` or `lateness_sources` left out for having no
    /// clock yet: the first event of one from outside with a usable time
    /// starts its clock, whether a stream reads that event or every stream
    /// of the type drops it for coming too late, and both are worked out
    /// again with it.
    pub(super) made_unclocked: rustc_hash::FxHashSet<String>,
    /// What a stream declared with `.watermark(out_of_order: X)`: its windows
    /// close that much later on the clock.
    pub(super) window_out_of_order: FxHashMap<String, Duration>,
    /// Late data configurations per stream
    pub(super) late_data_configs: FxHashMap<String, types::LateDataConfig>,
    /// Context name when running inside a context thread (used for unique connector IDs)
    pub(super) context_name: Option<String>,
    /// Topic prefix for multi-tenant Kafka/MQTT isolation (prepended to all topic names)
    pub(super) topic_prefix: Option<String>,
    /// Cluster identity prefix for transactional sink IDs (e.g. Kafka `transactional.id`).
    ///
    /// When the same pipeline runs on multiple workers (replicas), each worker's
    /// sink must have a globally unique `transactional.id` — otherwise the Kafka
    /// broker's transaction coordinator fences one producer the moment another
    /// with the same id calls `init_transactions`. The cluster worker sets this
    /// prefix to `"{group_id}-{pipeline_name}-{worker_id}"` so the auto-generated
    /// id is `"varpulis-{group_id}-{pipeline_name}-{worker_id}-{name}"`. When
    /// `None`, the legacy `"varpulis-{name}"` format is used (single-process
    /// deployments — no replica conflict possible).
    pub(super) transactional_id_prefix: Option<String>,
    /// Shared Hamlet aggregators for multi-query optimization
    pub(super) shared_hamlet_aggregators:
        Vec<std::sync::Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    /// Auto-checkpointing manager (None = checkpointing disabled)
    pub(super) checkpoint_manager: Option<crate::persistence::CheckpointManager>,
    /// When true, the compiler skips columnar-aggregate fusion so windowed
    /// aggregate state stays in checkpointable ops (the classic
    /// `Window`+`Aggregate` path). Set before `load()` — e.g. via
    /// [`EngineBuilder::plan_checkpointing`] — because fusion happens during
    /// `load()` while `enable_checkpointing` runs afterwards. Without this,
    /// the fused columnar ops carry state that checkpoint/restore does not
    /// capture, silently breaking exactly-once on the default (arrow) build.
    ///
    /// Async checkpoint manager for non-blocking persistence (Chandy-Lamport mode)
    #[cfg(feature = "async-runtime")]
    pub(super) async_checkpoint_manager: Option<crate::persistence::AsyncCheckpointManager>,
    /// Connector credentials store for secure profile resolution (async-runtime only)
    #[cfg(feature = "async-runtime")]
    pub(super) credentials_store: Option<Arc<connector::credentials::CredentialsStore>>,
    /// Whether the engine sends to the connectors its program names in
    /// `.to()`. One made by [`Engine::new_sync`] does not: it resolves no
    /// credentials, builds no sink and opens no dead letter queue.
    #[cfg(feature = "async-runtime")]
    pub(super) delivers: bool,
    /// Custom DLQ file path (defaults to "varpulis-dlq.jsonl")
    pub(super) dlq_path: Option<std::path::PathBuf>,
    /// DLQ configuration (rotation limits etc.)
    pub(super) dlq_config: crate::dead_letter::DlqConfig,
    /// Shared DLQ instance (created during load())
    pub(super) dlq: Option<Arc<crate::dead_letter::DeadLetterQueue>>,
    /// Physical plan snapshot for introspection (built during load_program)
    pub(super) physical_plan: Option<physical_plan::PhysicalPlan>,
    /// Registry for native Rust UDFs (scalar + aggregate)
    pub(super) udf_registry: UdfRegistry,
    /// Pipeline trace collector (zero-cost when disabled)
    pub(super) trace_collector: trace::TraceCollector,
    /// Source offset registry: connector name → (partition → last-consumed offset).
    ///
    /// Sources (currently only Kafka) push their highest-consumed offset per
    /// partition into this map as events flow into the engine. At checkpoint
    /// time the map is snapshotted into `EngineCheckpoint::source_offsets`,
    /// and on commit the source is asked to persist those offsets to its
    /// own group-coordinator or equivalent. This is the input-side half of
    /// end-to-end exactly-once, paired with the 2PC sink interface.
    pub(super) source_offsets: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, std::collections::HashMap<i32, i64>>>,
    >,
    /// Source pause flag for distributed checkpoint barrier alignment.
    ///
    /// Set via [`pause_sources`](Self::pause_sources) when a checkpoint barrier
    /// arrives at the worker; source connectors that have cloned the handle
    /// via [`source_pause_handle`](Self::source_pause_handle) observe the flag
    /// in their poll loop and stop pulling new events from external systems
    /// (Kafka, MQTT, etc.). In-flight batches already submitted via
    /// `process_batch*` continue draining so the next checkpoint snapshot is
    /// coherent. Pause window target: <50ms (drain current 256-event batch +
    /// checkpoint + prepare).
    pub(super) source_paused: std::sync::Arc<std::sync::atomic::AtomicBool>,

    /// Set once this engine has been fenced out of its partition.
    ///
    /// Owned here rather than in `varpulis-cluster` because the dependency runs
    /// cluster -> runtime, so the runtime cannot name the cluster's fence
    /// guard. Same shape as `source_paused`: the runtime owns an
    /// `Arc<AtomicBool>` and hands out a handle.
    pub(super) fenced: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Count of events that entered the engine via `process_batch*` (or
    /// `process` / `process_shared`) while [`source_paused`] was set.
    /// Observability hook — lets tests and operators verify that the pause
    /// signal reached the connectors. A non-zero value means a source pushed
    /// events past the pause flag, either because it was already mid-batch
    /// when the flag flipped (expected) or because it ignored the flag.
    pub(super) events_ingested_while_paused: u64,
    /// Highest checkpoint id whose `commit_sinks` has been issued by this
    /// engine instance. Updated by [`commit_sinks`](Self::commit_sinks)
    /// after the commit pass completes; read by recovery helpers (Task 3.2)
    /// to skip a redundant `commit_sinks(id)` when this engine has already
    /// committed at or beyond `id`. Defaults to `0` for fresh engines.
    pub(super) last_committed_epoch: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("Engine");
        s.field("streams", &self.streams.keys().collect::<Vec<_>>())
            .field("functions", &self.functions.keys().collect::<Vec<_>>())
            .field("patterns", &self.patterns.keys().collect::<Vec<_>>())
            .field("configs", &self.configs.keys().collect::<Vec<_>>());
        #[cfg(feature = "async-runtime")]
        s.field("connectors", &self.connectors.keys().collect::<Vec<_>>())
            .field("context_map", &self.context_map);
        s.field("events_processed", &self.events_processed)
            .field("output_events_emitted", &self.output_events_emitted)
            .field("context_name", &self.context_name)
            .field("topic_prefix", &self.topic_prefix)
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Create an [`EngineBuilder`] for fluent engine construction (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn builder() -> EngineBuilder {
        EngineBuilder::new()
    }

    /// Create engine with an owned output channel (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn new(output_tx: mpsc::Sender<Event>) -> Self {
        Self::new_internal(Some(OutputChannel::Owned(output_tx)))
    }

    /// Create engine without output channel (for benchmarking - skips Event cloning overhead).
    /// Available in both async and WASM builds.
    pub fn new_benchmark() -> Self {
        #[cfg(feature = "async-runtime")]
        {
            Self::new_internal(None)
        }
        #[cfg(not(feature = "async-runtime"))]
        {
            Self::new_sync()
        }
    }

    /// Create engine with optional output channel (async-runtime only, legacy API).
    #[cfg(feature = "async-runtime")]
    pub fn new_with_optional_output(output_tx: Option<mpsc::Sender<Event>>) -> Self {
        Self::new_internal(output_tx.map(OutputChannel::Owned))
    }

    /// Create engine with zero-copy SharedEvent output channel (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn new_shared(output_tx: mpsc::Sender<SharedEvent>) -> Self {
        Self::new_internal(Some(OutputChannel::Shared(output_tx)))
    }

    /// Set the connector credentials store for profile resolution (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn set_credentials_store(&mut self, store: Arc<connector::credentials::CredentialsStore>) {
        self.credentials_store = Some(store);
    }

    /// Internal constructor for async-runtime builds with output channel support.
    #[cfg(feature = "async-runtime")]
    fn new_internal(output_channel: Option<OutputChannel>) -> Self {
        Self {
            streams: FxHashMap::default(),
            router: router::EventRouter::new(),
            functions: FxHashMap::default(),
            patterns: FxHashMap::default(),
            configs: FxHashMap::default(),
            variables: FxHashMap::default(),
            mutable_vars: FxHashSet::default(),
            eval_budget: EvalBudget::DEFAULT,
            event_budget: EvalBudget::EVENT_DEFAULT,
            connectors: FxHashMap::default(),
            source_bindings: Vec::new(),
            sinks: sink_factory::SinkRegistry::new(),
            output_channel,
            events_processed: 0,
            output_events_emitted: 0,
            metrics: None,
            context_map: ContextMap::new(),
            watermark_tracker: None,
            source_clocks: FxHashMap::default(),
            idle_grace: None,
            source_seen: FxHashMap::default(),
            first_read: None,
            unread_clock: None,
            window_close_order: None,
            batch_gate_shape: None,
            closes: Vec::new(),
            pass_times: Vec::new(),
            pass_closes: 0,
            pass_hold: dispatch::PassHold::Off,
            pass_sources: Vec::new(),
            pass_patterns: false,
            pass_clocks: Vec::new(),
            patterns_read: Vec::new(),
            lateness_sources: None,
            made_unclocked: rustc_hash::FxHashSet::default(),
            window_out_of_order: FxHashMap::default(),
            late_data_configs: FxHashMap::default(),
            context_name: None,
            topic_prefix: None,
            transactional_id_prefix: None,
            shared_hamlet_aggregators: Vec::new(),
            checkpoint_manager: None,
            #[cfg(feature = "async-runtime")]
            async_checkpoint_manager: None,
            credentials_store: None,
            delivers: true,
            dlq_path: None,
            dlq_config: crate::dead_letter::DlqConfig::default(),
            dlq: None,
            physical_plan: None,
            udf_registry: UdfRegistry::new(),
            times_unreadable: 0,
            latest_event_time: None,
            latest_event_time_by_type: FxHashMap::default(),
            late_events: 0,
            streams_reset: 0,
            copies_cut: 0,
            trace_collector: trace::TraceCollector::new(),
            collected_outputs: Vec::new(),
            source_offsets: std::sync::Arc::new(std::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
            source_paused: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fenced: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            events_ingested_while_paused: 0,
            last_committed_epoch: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Constructor for sync-only / WASM builds (no tokio, no output channel).
    /// Outputs are collected internally and returned via `process_batch_sync_collect()`.
    ///
    /// The engine sends nothing: the connectors its program names are for the
    /// host to open ([`Engine::sink_bindings`]). A load resolves no
    /// credentials and creates no file, and its verdict is the same with the
    /// `async-runtime` feature and without it.
    pub fn new_sync() -> Self {
        #[cfg(feature = "async-runtime")]
        {
            let mut engine = Self::new_internal(None);
            engine.delivers = false;
            engine.collected_outputs = Vec::new();
            engine
        }
        #[cfg(not(feature = "async-runtime"))]
        {
            Self {
                streams: FxHashMap::default(),
                router: router::EventRouter::new(),
                functions: FxHashMap::default(),
                patterns: FxHashMap::default(),
                configs: FxHashMap::default(),
                variables: FxHashMap::default(),
                mutable_vars: FxHashSet::default(),
                eval_budget: EvalBudget::DEFAULT,
                event_budget: EvalBudget::EVENT_DEFAULT,
                source_bindings: Vec::new(),
                collected_outputs: Vec::new(),
                events_processed: 0,
                output_events_emitted: 0,
                watermark_tracker: None,
                source_clocks: FxHashMap::default(),
                idle_grace: None,
                source_seen: FxHashMap::default(),
                first_read: None,
                unread_clock: None,
                window_close_order: None,
                batch_gate_shape: None,
                closes: Vec::new(),
                pass_times: Vec::new(),
                pass_closes: 0,
                pass_hold: dispatch::PassHold::Off,
                pass_sources: Vec::new(),
                pass_patterns: false,
                pass_clocks: Vec::new(),
                patterns_read: Vec::new(),
                lateness_sources: None,
                made_unclocked: rustc_hash::FxHashSet::default(),
                window_out_of_order: FxHashMap::default(),
                late_data_configs: FxHashMap::default(),
                context_name: None,
                topic_prefix: None,
                transactional_id_prefix: None,
                shared_hamlet_aggregators: Vec::new(),
                checkpoint_manager: None,
                dlq_path: None,
                dlq_config: crate::dead_letter::DlqConfig::default(),
                dlq: None,
                physical_plan: None,
                udf_registry: UdfRegistry::new(),
                times_unreadable: 0,
                latest_event_time: None,
                latest_event_time_by_type: FxHashMap::default(),
                late_events: 0,
                streams_reset: 0,
                copies_cut: 0,
                trace_collector: trace::TraceCollector::new(),
                source_offsets: std::sync::Arc::new(std::sync::Mutex::new(
                    std::collections::HashMap::new(),
                )),
                source_paused: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
                fenced: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
                events_ingested_while_paused: 0,
                last_committed_epoch: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            }
        }
    }

    /// Clone the output channel for use in engine reload (async-runtime only).
    #[cfg(feature = "async-runtime")]
    fn clone_output_channel(&self) -> Option<OutputChannel> {
        match &self.output_channel {
            Some(OutputChannel::Owned(tx)) => Some(OutputChannel::Owned(tx.clone())),
            Some(OutputChannel::Shared(tx)) => Some(OutputChannel::Shared(tx.clone())),
            Some(OutputChannel::Discard) => Some(OutputChannel::Discard),
            None => None,
        }
    }

    /// Send an output event to the output channel (if configured).
    ///
    /// **Backpressure**: When the output channel is full, this function applies
    /// cooperative backpressure via a `try_send` retry loop with `yield_now()`.
    /// Events are NEVER silently dropped — the worker thread blocks until either
    /// the channel has space or the receiver is gone. This is critical for
    /// correctness when the consumer is slower than the producer (e.g., piping
    /// `varpulis simulate` output through `jq` or to a slow file).
    ///
    /// On multi-threaded tokio runtimes, the receiver task on another thread
    /// drains the channel while this loop yields.
    ///
    /// In benchmark mode (no output channel), this is a no-op to avoid cloning.
    /// A SharedEvent channel gets the event in its output form, the same
    /// `Arc` when it already is; the legacy Owned channel and the buffer of
    /// `sync_collect` take it out of its `Arc` when the engine holds it
    /// alone, and a copy otherwise (see [`ToOutput`]). A copy past the
    /// bytes the event's input event has left is not made: the event is
    /// not sent, and counts in `calls_cut`.
    #[cfg(feature = "async-runtime")]
    #[inline]
    pub(super) fn send_output_shared(&mut self, event: impl ToOutput) {
        use tokio::sync::mpsc::error::TrySendError;
        match &self.output_channel {
            Some(OutputChannel::Shared(tx)) => {
                let Some(mut item) = event.shared() else {
                    self.copies_cut += 1;
                    return;
                };
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            // Cooperative backpressure: yield to the scheduler
                            // so the receiver task can drain the channel.
                            std::thread::yield_now();
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Owned(tx)) => {
                let Some(mut item) = event.owned() else {
                    self.copies_cut += 1;
                    return;
                };
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            std::thread::yield_now();
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Discard) => {}
            None => {
                // No channel: collect into buffer for sync_collect
                self.collect_output(event);
            }
        }
    }

    /// Collect `event` into the buffer of `sync_collect`, or count it in
    /// `calls_cut` when the copy it needs is past the bytes its input
    /// event has left (see [`ToOutput`]).
    #[inline]
    fn collect_output(&mut self, event: impl ToOutput) {
        match event.owned() {
            Some(output) => self.collected_outputs.push(output),
            None => self.copies_cut += 1,
        }
    }

    /// Async variant of [`send_output_shared`] that yields to the
    /// **tokio task scheduler** (via `tokio::task::yield_now().await`)
    /// instead of the OS thread scheduler (via `std::thread::yield_now()`)
    /// when the output channel is full. The sync version deadlocks on
    /// tokio when a single `process_batch` call emits more events than
    /// the channel capacity because `std::thread::yield_now()` does not
    /// allow the drain task to be polled.
    #[cfg(feature = "async-runtime")]
    #[inline]
    pub(super) async fn send_output_shared_async(&mut self, event: impl ToOutput) {
        use tokio::sync::mpsc::error::TrySendError;
        match &self.output_channel {
            Some(OutputChannel::Shared(tx)) => {
                let Some(mut item) = event.shared() else {
                    self.copies_cut += 1;
                    return;
                };
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            tokio::task::yield_now().await;
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Owned(tx)) => {
                let Some(mut item) = event.owned() else {
                    self.copies_cut += 1;
                    return;
                };
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            tokio::task::yield_now().await;
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Discard) => {}
            None => self.collect_output(event),
        }
    }

    /// Collect output event into internal buffer (WASM/sync-only mode):
    /// taken out of its `Arc` when the engine holds it alone, and a copy
    /// otherwise (see [`ToOutput`]). A copy past the bytes the event's
    /// input event has left is not made: the event is not collected, and
    /// counts in `calls_cut`.
    #[cfg(not(feature = "async-runtime"))]
    #[inline]
    pub(super) fn send_output_shared(&mut self, event: impl ToOutput) {
        self.collect_output(event);
    }

    /// Send an output event to the output channel (if configured).
    ///
    /// Applies cooperative backpressure when the channel is full — see
    /// [`send_output_shared`] for details. Events are NEVER silently dropped.
    /// When no channel (benchmark/sync mode), collects into internal buffer.
    #[cfg(feature = "async-runtime")]
    #[inline]
    pub(super) fn send_output(&mut self, mut event: Event) {
        varpulis_core::event_time::as_output(&mut event);
        use tokio::sync::mpsc::error::TrySendError;
        match &self.output_channel {
            Some(OutputChannel::Shared(tx)) => {
                let mut item = Arc::new(event);
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            std::thread::yield_now();
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Owned(tx)) => {
                let mut item = event;
                loop {
                    match tx.try_send(item) {
                        Ok(()) => break,
                        Err(TrySendError::Full(returned)) => {
                            item = returned;
                            std::thread::yield_now();
                        }
                        Err(TrySendError::Closed(_)) => {
                            warn!("output channel closed; dropping output event");
                            break;
                        }
                    }
                }
            }
            Some(OutputChannel::Discard) => {}
            None => {
                // No channel: collect into buffer for sync_collect
                self.collected_outputs.push(event);
            }
        }
    }

    /// Collect output event into internal buffer (WASM/sync-only mode).
    #[cfg(not(feature = "async-runtime"))]
    #[inline]
    #[allow(dead_code)]
    pub(super) fn send_output(&mut self, mut event: Event) {
        varpulis_core::event_time::as_output(&mut event);
        self.collected_outputs.push(event);
    }

    /// Process events synchronously and return collected outputs directly.
    /// Used by WASM builds and tests where mpsc channels are not needed.
    pub fn process_batch_sync_collect(
        &mut self,
        events: Vec<Event>,
    ) -> Result<Vec<Event>, error::EngineError> {
        self.collected_outputs.clear();
        self.process_batch_sync(events)?;
        Ok(std::mem::take(&mut self.collected_outputs))
    }

    /// Set the context name for this engine instance.
    pub fn set_context_name(&mut self, name: &str) {
        self.context_name = Some(name.to_string());
    }

    /// Set a topic prefix for multi-tenant isolation (call before `load()`).
    ///
    /// When set, all Kafka and MQTT topic names will be prefixed with
    /// `{prefix}.` to enforce per-tenant topic isolation.
    pub fn set_topic_prefix(&mut self, prefix: &str) {
        self.topic_prefix = Some(prefix.to_string());
    }

    /// Set the transactional-id prefix for replica disambiguation (call before `load()`).
    ///
    /// The cluster worker should pass `"{group_id}-{pipeline_name}-{worker_id}"`
    /// so the auto-generated Kafka `transactional.id` becomes
    /// `"varpulis-{group_id}-{pipeline_name}-{worker_id}-{name}"` — globally
    /// unique across replicas of the same pipeline. Without this, two workers
    /// running the same pipeline would collide on `transactional.id` and the
    /// transaction coordinator would fence one of them mid-commit.
    pub fn set_transactional_id_prefix(&mut self, prefix: &str) {
        self.transactional_id_prefix = Some(prefix.to_string());
    }

    /// Enable or disable pipeline trace collection.
    ///
    /// When enabled, the engine records which streams each event is routed to,
    /// which operators pass or block the event, SASE pattern state, and emitted
    /// output events. Use [`drain_trace`](Self::drain_trace) to retrieve entries.
    pub fn set_trace_enabled(&mut self, enabled: bool) {
        self.trace_collector.set_enabled(enabled);
    }

    /// Whether pipeline trace collection is currently enabled.
    #[inline]
    pub fn is_trace_enabled(&self) -> bool {
        self.trace_collector.is_enabled()
    }

    /// Drain all collected trace entries since the last drain.
    pub fn drain_trace(&mut self) -> Vec<trace::TraceEntry> {
        self.trace_collector.drain()
    }

    /// Set a custom DLQ file path (call before `load()`).
    pub fn set_dlq_path(&mut self, path: std::path::PathBuf) {
        self.dlq_path = Some(path);
    }

    /// Set custom DLQ configuration (call before `load()`).
    pub const fn set_dlq_config(&mut self, config: crate::dead_letter::DlqConfig) {
        self.dlq_config = config;
    }

    /// Access the shared DLQ instance (created during `load()`).
    pub const fn dlq(&self) -> Option<&Arc<crate::dead_letter::DeadLetterQueue>> {
        self.dlq.as_ref()
    }

    /// Get a named pattern by name
    pub fn get_pattern(&self, name: &str) -> Option<&NamedPattern> {
        self.patterns.get(name)
    }

    /// Get all registered patterns
    pub const fn patterns(&self) -> &FxHashMap<String, NamedPattern> {
        &self.patterns
    }

    /// Get a configuration block by name
    pub fn get_config(&self, name: &str) -> Option<&EngineConfig> {
        self.configs.get(name)
    }

    /// Get a declared connector by name (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn get_connector(&self, name: &str) -> Option<&connector::ConnectorConfig> {
        self.connectors.get(name)
    }

    /// Get all declared connector configs (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub const fn connector_configs(&self) -> &FxHashMap<String, connector::ConnectorConfig> {
        &self.connectors
    }

    /// Get source connector bindings from .from() declarations
    pub fn source_bindings(&self) -> &[SourceBinding] {
        &self.source_bindings
    }

    /// Sink connector bindings from every stream's `.to()` declarations.
    ///
    /// Available on every build. The async runtime resolves these into live
    /// sink tasks itself; an embedding host with no async runtime uses this
    /// list to publish [`Self::process_batch_sync_collect`]'s outputs where
    /// the program said they go.
    pub fn sink_bindings(&self) -> Vec<SinkBinding> {
        let mut out = Vec::new();
        for (name, stream) in &self.streams {
            for op in &stream.operations {
                if let RuntimeOp::To(cfg) = op {
                    let (topic, dynamic_topic) = match &cfg.topic {
                        Some(types::TopicSpec::Static(t)) => (Some(t.clone()), false),
                        Some(types::TopicSpec::Dynamic(_)) => (None, true),
                        None => (None, false),
                    };
                    out.push(SinkBinding {
                        stream: name.clone(),
                        connector_name: cfg.connector_name.clone(),
                        topic,
                        dynamic_topic,
                    });
                }
            }
        }
        out.sort_by(|a, b| a.stream.cmp(&b.stream));
        out
    }

    /// Take the outputs collected since the last take, in sync-collect mode.
    ///
    /// [`Self::process_batch_sync_collect`] clears and returns the buffer for
    /// the events it processes; outputs produced by anything else — an
    /// end-of-input flush, a watermark — stay in the buffer until this is
    /// called. Without it those outputs were unreachable to an embedding host.
    pub fn take_collected_outputs(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.collected_outputs)
    }

    /// Get a variable value by name
    pub fn get_variable(&self, name: &str) -> Option<&Value> {
        self.variables.get(name)
    }

    /// Set a variable value (must be mutable or new)
    pub fn set_variable(&mut self, name: &str, value: Value) -> Result<(), error::EngineError> {
        if self.variables.contains_key(name) && !self.mutable_vars.contains(name) {
            return Err(error::EngineError::Compilation(format!(
                "Cannot assign to immutable variable '{name}'. Use 'var' instead of 'let' to declare mutable variables."
            )));
        }
        self.variables.insert(name.to_string(), value);
        Ok(())
    }

    /// Get all variables (for debugging/testing)
    pub const fn variables(&self) -> &FxHashMap<String, Value> {
        &self.variables
    }

    /// Get the context map (for orchestrator setup, async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub const fn context_map(&self) -> &ContextMap {
        &self.context_map
    }

    /// Check if the loaded program declares any contexts (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn has_contexts(&self) -> bool {
        self.context_map.has_contexts()
    }

    /// Enable Prometheus metrics (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn with_metrics(mut self, metrics: Metrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Add a programmatic filter to a stream using a closure, in front of
    /// its operations: the stream runs as with a `.where()` written first.
    pub fn add_filter<F>(&mut self, stream_name: &str, filter: F) -> Result<(), error::EngineError>
    where
        F: Fn(&Event) -> bool + Send + Sync + 'static,
    {
        if let Some(stream) = self.streams.get_mut(stream_name) {
            let wrapped = move |e: &SharedEvent| filter(e.as_ref());
            stream
                .operations
                .insert(0, RuntimeOp::WhereClosure(Box::new(wrapped)));
            stream.place_aggregates();
            Ok(())
        } else {
            Err(error::EngineError::StreamNotFound(stream_name.to_string()))
        }
    }

    /// Load a program into the engine, validated as `varpulis check`
    /// validates it: what the validator refuses is refused here, with the
    /// line and column of each error in `source`.
    pub fn load_with_source(
        &mut self,
        source: &str,
        program: &Program,
    ) -> Result<(), error::EngineError> {
        self.check(Some(source), program)?;
        self.load_program(program)
    }

    /// Load a program into the engine, validated as `varpulis check`
    /// validates it. With no source text, an error names no position:
    /// [`Engine::load_with_source`] gives them.
    pub fn load(&mut self, program: &Program) -> Result<(), error::EngineError> {
        self.check(None, program)?;
        self.load_program(program)
    }

    /// Load without validating: a part of a program the validator passed
    /// whole (the streams of one context, which alone may read what another
    /// part declares); and, in this crate's tests, a program that reaches
    /// the engine's own guards.
    #[cfg(any(test, feature = "async-runtime"))]
    pub(crate) fn load_unchecked(&mut self, program: &Program) -> Result<(), error::EngineError> {
        self.load_program(program)
    }

    /// Refuse `program` when the validator refuses it, as `varpulis check`
    /// does, and log its warnings. Every load and reload runs it: what
    /// `check` refuses loads nowhere.
    pub fn validate(source: Option<&str>, program: &Program) -> Result<(), error::EngineError> {
        Self::validate_hosted(
            source,
            program,
            &varpulis_core::validate::HostFunctions::default(),
        )
    }

    /// [`Self::validate`], with the aggregate functions registered on this
    /// engine from Rust taken as known.
    fn check(&self, source: Option<&str>, program: &Program) -> Result<(), error::EngineError> {
        Self::validate_hosted(source, program, &self.udf_registry.host_functions())
    }

    fn validate_hosted(
        source: Option<&str>,
        program: &Program,
        host: &varpulis_core::validate::HostFunctions,
    ) -> Result<(), error::EngineError> {
        let validation =
            varpulis_core::validate::validate_hosted(source.unwrap_or_default(), program, host);
        if validation.has_errors() {
            let refused = match source {
                Some(source) => validation.format(source),
                None => validation.format_unplaced(),
            };
            return Err(error::EngineError::Compilation(
                refused.trim_end().to_string(),
            ));
        }
        for warning in validation
            .diagnostics
            .iter()
            .filter(|d| d.severity == varpulis_core::validate::Severity::Warning)
        {
            warn!(target: VALIDATOR_LOG_TARGET, "{}", warning.message);
        }
        Ok(())
    }

    /// A named pattern, its `within` read once, here: one the engine cannot
    /// read is refused, where it used to leave the pattern unbounded.
    fn register_pattern(
        &mut self,
        name: &str,
        expr: &varpulis_core::ast::SasePatternExpr,
        within: Option<&varpulis_core::ast::Expr>,
        partition_by: Option<&varpulis_core::ast::Expr>,
    ) -> Result<(), error::EngineError> {
        let within = within
            .map(|w| {
                varpulis_core::validate::args::duration_ns(w)
                    .map(varpulis_core::ast::Expr::Duration)
                    .map_err(|why| {
                        error::EngineError::Compilation(format!(
                            "pattern '{name}': within `{}`: {why}",
                            varpulis_core::validate::args::render(w)
                        ))
                    })
            })
            .transpose()?;
        info!(
            "Registered SASE+ pattern: {} (within: {}, partition: {})",
            name,
            within.is_some(),
            partition_by.is_some()
        );
        self.patterns.insert(
            name.to_string(),
            NamedPattern {
                name: name.to_string(),
                expr: expr.clone(),
                within,
                partition_by: partition_by.cloned(),
            },
        );
        Ok(())
    }

    /// How many streams one event may pass through. A circle among the
    /// streams is refused at load, through the types the functions of a
    /// `.process()` emit included, so a chain passes no stream twice and is
    /// never longer than the number of streams: the bound stops a circle
    /// the load could not see.
    pub(crate) fn max_chain_depth(&self) -> usize {
        self.streams.len() + 1
    }

    fn load_program(&mut self, program: &Program) -> Result<(), error::EngineError> {
        let _budget = budget::enter(self.eval_budget);
        let _outside = budget::begin_input(None);
        // Streams that read each other in a circle would pass an event round
        // it for ever: refused, before anything is registered. With no
        // circle, a chain passes its event on whatever its length
        // (`max_chain_depth`).
        if let Some(circle) = varpulis_core::validate::names::stream_circle(program) {
            return Err(error::EngineError::Compilation(
                varpulis_core::validate::names::circle_message(program, &circle),
            ));
        }
        // A stream that closes on the clock reads no session window and no
        // count window whose events go on: what such a window gives can be
        // any distance behind the clock, so no hold-back bounds it.
        if let Some(read) = varpulis_core::validate::session_reads::unbounded_reads(program)
            .into_iter()
            .next()
        {
            return Err(error::EngineError::Compilation(read.message()));
        }
        // A stream that reads a name declared as a stream and as a pattern
        // would read one of them.
        let streams: std::collections::BTreeSet<&str> = program
            .statements
            .iter()
            .filter_map(|s| match &s.node {
                Stmt::StreamDecl { name, .. } => Some(name.as_str()),
                _ => None,
            })
            .collect();
        if let Some(name) = program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl { name, .. } if streams.contains(name.as_str()) => Some(name),
            _ => None,
        }) {
            return Err(error::EngineError::Compilation(format!(
                "'{name}' is declared as a stream and as a pattern: a stream that reads `{name}` \
                 reads one of them"
            )));
        }

        // Patterns, functions and connectors first: a stream reads a
        // pattern declared above or below it, as it reads a stream
        // (syntax.md). Read in order, a pattern declared below was taken as
        // an event type that never comes. An aggregate's expression takes
        // the functions declared when its stream compiles, so one declared
        // below would have no value there (H38). A connector declared below
        // gave `.enrich()` no provider, and every event went on without its
        // lookup.
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::PatternDecl {
                    name,
                    expr,
                    within,
                    partition_by,
                } => {
                    self.register_pattern(name, expr, within.as_ref(), partition_by.as_ref())?;
                }
                Stmt::FnDecl {
                    name,
                    params,
                    ret,
                    body,
                } => {
                    let user_fn = UserFunction {
                        name: name.clone(),
                        params: params
                            .iter()
                            .map(|p| (p.name.clone(), p.ty.clone()))
                            .collect(),
                        return_type: ret.clone(),
                        body: body.clone(),
                    };
                    info!(
                        "Registered function: {}({} params)",
                        name,
                        user_fn.params.len()
                    );
                    self.functions.insert(name.clone(), user_fn);
                }
                #[cfg(feature = "async-runtime")]
                Stmt::ConnectorDecl {
                    name,
                    connector_type,
                    params,
                } => {
                    let mut config =
                        sink_factory::connector_params_to_config(connector_type, params);

                    // Resolve credentials profile if specified. An engine that
                    // sends nothing leaves its name to the host.
                    let profile = if self.delivers {
                        config.properties.swap_remove("profile")
                    } else {
                        None
                    };
                    if let Some(profile_name) = profile {
                        if let Some(ref store) = self.credentials_store {
                            store
                                .merge_profile(&profile_name, &mut config)
                                .map_err(|e| {
                                    error::EngineError::Compilation(format!(
                                        "Failed to resolve credentials profile '{}' for connector '{}': {}",
                                        profile_name, name, e
                                    ))
                                })?;
                            info!(
                                "Registered connector: {} (type: {}, profile: {})",
                                name, connector_type, profile_name
                            );
                        } else {
                            return Err(error::EngineError::Compilation(format!(
                                "Connector '{}' references profile '{}' but no credentials file was provided. \
                                 Use --credentials or set VARPULIS_CREDENTIALS.",
                                name, profile_name
                            )));
                        }
                    } else {
                        info!("Registered connector: {} (type: {})", name, connector_type);
                    }

                    self.connectors.insert(name.clone(), config);
                }
                // This build delivers nothing: the connector is the host's.
                #[cfg(not(feature = "async-runtime"))]
                Stmt::ConnectorDecl { name, .. } => {
                    info!("Registered connector: {name}");
                }
                _ => {}
            }
        }
        // The types each stream's results carry, as the validator and the
        // hosts read them.
        let results = varpulis_core::validate::results::stream_results(program);
        let named = varpulis_core::validate::results::Results::Name;
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    let given = results.get(name.as_str()).unwrap_or(&named);
                    self.register_stream(name, source, ops, given)?;
                }
                Stmt::EventDecl { name, fields, .. } => {
                    info!(
                        "Registered event type: {} with {} fields",
                        name,
                        fields.len()
                    );
                }
                Stmt::Config { name, items } => {
                    warn!(
                        "DEPRECATED: 'config {}' block syntax is deprecated. \
                         Use 'connector' declarations instead: \
                         connector MyConn = {} (...)",
                        name, name
                    );
                    let mut values = std::collections::HashMap::new();
                    for item in items {
                        if let ConfigItem::Value(key, val) = item {
                            values.insert(key.clone(), val.clone());
                        }
                    }
                    info!(
                        "Registered config block: {} with {} items",
                        name,
                        values.len()
                    );
                    self.configs.insert(
                        name.clone(),
                        EngineConfig {
                            name: name.clone(),
                            values,
                        },
                    );
                }
                // Registered before the streams, above.
                Stmt::PatternDecl { .. } | Stmt::FnDecl { .. } | Stmt::ConnectorDecl { .. } => {}
                Stmt::Import { path, alias } => {
                    warn!(
                        "Unresolved import '{}' (alias: {:?}) — imports must be resolved before engine.load()",
                        path, alias
                    );
                }
                #[cfg(feature = "wasm-udf")]
                Stmt::ImportWasmFn {
                    name,
                    params,
                    ret,
                    wasm_path,
                } => {
                    use crate::udf::{Signature, TypeConstraint};

                    let wasm_bytes = std::fs::read(wasm_path).map_err(|e| {
                        error::EngineError::Compilation(format!(
                            "Failed to read WASM module '{}': {e}",
                            wasm_path
                        ))
                    })?;

                    let input_types: Vec<TypeConstraint> = params
                        .iter()
                        .map(|p| TypeConstraint::Exact(p.ty.clone()))
                        .collect();
                    let return_type = ret.clone().unwrap_or(varpulis_core::Type::Any);
                    let signature = Signature {
                        input_types,
                        return_type,
                        variadic: None,
                    };

                    let udf = crate::wasm_udf::WasmScalarUDF::new(
                        name,
                        &wasm_bytes,
                        signature,
                        Some(1_000_000), // Default fuel limit
                    )
                    .map_err(|e| {
                        error::EngineError::Compilation(format!(
                            "Failed to load WASM UDF '{}': {e}",
                            name
                        ))
                    })?;

                    self.udf_registry.register_scalar(std::sync::Arc::new(udf));
                    info!("Registered WASM UDF '{name}' from {wasm_path}");
                }
                #[cfg(not(feature = "wasm-udf"))]
                Stmt::ImportWasmFn { name, .. } => {
                    return Err(error::EngineError::Compilation(format!(
                        "WASM UDF '{}' requires the 'wasm-udf' feature",
                        name
                    )));
                }
                Stmt::VarDecl {
                    mutable,
                    name,
                    value,
                    ..
                } => {
                    let dummy_event = Event::new("__init__");
                    let empty_ctx = SequenceContext::new();
                    let initial_value = evaluator::eval_expr_with_functions(
                        value,
                        &dummy_event,
                        &empty_ctx,
                        &self.functions,
                        &self.variables,
                    )
                    .ok_or_else(|| {
                        error::EngineError::Compilation(match budget::reason_text() {
                            Some(why) => format!(
                                "Failed to evaluate initial value for variable '{name}': \
                                 its evaluation was cut, {why}"
                            ),
                            None => {
                                format!("Failed to evaluate initial value for variable '{name}'")
                            }
                        })
                    })?;

                    info!(
                        "Registered {} variable: {} = {:?}",
                        if *mutable { "mutable" } else { "immutable" },
                        name,
                        initial_value
                    );

                    self.variables.insert(name.clone(), initial_value);
                    if *mutable {
                        self.mutable_vars.insert(name.clone());
                    }
                }
                Stmt::Assignment { name, value } => {
                    let dummy_event = Event::new("__assign__");
                    let empty_ctx = SequenceContext::new();
                    let new_value = evaluator::eval_expr_with_functions(
                        value,
                        &dummy_event,
                        &empty_ctx,
                        &self.functions,
                        &self.variables,
                    )
                    .ok_or_else(|| {
                        error::EngineError::Compilation(match budget::reason_text() {
                            Some(why) => format!(
                                "Failed to evaluate assignment value for '{name}': \
                                 its evaluation was cut, {why}"
                            ),
                            None => format!("Failed to evaluate assignment value for '{name}'"),
                        })
                    })?;

                    if self.variables.contains_key(name) && !self.mutable_vars.contains(name) {
                        return Err(error::EngineError::Compilation(format!(
                            "Cannot assign to immutable variable '{name}'. Use 'var' instead of 'let'."
                        )));
                    }

                    if !self.variables.contains_key(name) {
                        self.mutable_vars.insert(name.clone());
                    }

                    info!("Assigned variable: {} = {:?}", name, new_value);
                    self.variables.insert(name.clone(), new_value);
                }
                #[cfg(feature = "async-runtime")]
                Stmt::ContextDecl { name, cores } => {
                    use crate::context::ContextConfig;
                    info!("Registered context: {} (cores: {:?})", name, cores);
                    self.context_map.register_context(ContextConfig {
                        name: name.clone(),
                        cores: cores.clone(),
                    });
                }
                // This build runs every stream on one thread. The host of such
                // an engine refuses a context (`check_engine_support`).
                #[cfg(not(feature = "async-runtime"))]
                Stmt::ContextDecl { name, .. } => {
                    info!("Registered context: {name}");
                }
                _ => {
                    tracing::debug!("Skipping statement: {:?}", stmt.node);
                }
            }
        }

        // A pattern compiled before a function was declared calls it too.
        self.install_step_evaluators();

        // Build sinks and connectors (async-runtime only — requires tokio for async I/O)
        #[cfg(feature = "async-runtime")]
        if self.delivers {
            // Collect all sink_keys actually referenced by stream operations
            let mut referenced_sink_keys: FxHashSet<String> = FxHashSet::default();
            let mut topic_overrides: Vec<(String, String, String)> = Vec::new();
            for stream in self.streams.values() {
                for op in &stream.operations {
                    if let RuntimeOp::To(to_config) = op {
                        referenced_sink_keys.insert(to_config.sink_key.clone());
                        match &to_config.topic {
                            Some(types::TopicSpec::Static(topic)) => {
                                topic_overrides.push((
                                    to_config.sink_key.clone(),
                                    to_config.connector_name.clone(),
                                    topic.clone(),
                                ));
                            }
                            Some(types::TopicSpec::Dynamic(_)) => {
                                // Dynamic topics use the base connector — ensure it's registered
                                referenced_sink_keys.insert(to_config.connector_name.clone());
                            }
                            None => {}
                        }
                    }
                }
            }

            // Build sinks using the registry
            self.sinks.build_from_connectors(
                &self.connectors,
                &referenced_sink_keys,
                &topic_overrides,
                self.context_name.as_deref(),
                self.topic_prefix.as_deref(),
                self.transactional_id_prefix.as_deref(),
            );

            // Wrap sinks with circuit breaker + DLQ when sink operations exist
            if !self.sinks.cache().is_empty() {
                let dlq_path = self
                    .dlq_path
                    .clone()
                    .unwrap_or_else(|| std::path::PathBuf::from("varpulis-dlq.jsonl"));
                let dlq = crate::dead_letter::DeadLetterQueue::open_with_config(
                    &dlq_path,
                    self.dlq_config.clone(),
                )
                .map(Arc::new)
                .ok();
                if dlq.is_some() {
                    tracing::info!(
                        "Dead letter queue enabled at {} for {} sink(s)",
                        dlq_path.display(),
                        self.sinks.cache().len()
                    );
                }
                self.dlq = dlq.clone();
                self.sinks.wrap_with_resilience(
                    crate::circuit_breaker::CircuitBreakerConfig::default(),
                    dlq,
                    self.metrics.clone(),
                );
            }
        }

        // Phase 2: Detect multi-query Hamlet sharing opportunities
        self.setup_hamlet_sharing();

        // Build physical plan snapshot for introspection
        let mut plan = physical_plan::PhysicalPlan::new();
        let mut stream_event_types: FxHashMap<String, Vec<String>> = FxHashMap::default();
        for (event_type, targets) in self.router.all_routes() {
            for target in targets.iter() {
                stream_event_types
                    .entry(target.clone())
                    .or_default()
                    .push(event_type.clone());
            }
        }
        for (name, stream_def) in &self.streams {
            let op_summary = stream_def
                .operations
                .iter()
                .map(|op| op.summary_name())
                .collect::<Vec<_>>()
                .join(" → ");
            plan.add_stream(physical_plan::PhysicalStream {
                name: name.clone(),
                operation_count: stream_def.operations.len(),
                operation_summary: op_summary,
                logical_id: plan.stream_count() as u32,
                registered_event_types: stream_event_types
                    .remove(name.as_str())
                    .unwrap_or_default(),
            });
        }
        self.physical_plan = Some(plan);

        Ok(())
    }

    /// Detect overlapping Kleene patterns across streams using `.trend_aggregate()`
    /// and replace per-stream aggregators with shared ones.
    fn setup_hamlet_sharing(&mut self) {
        use crate::hamlet::template::TemplateBuilder;
        use crate::hamlet::{HamletAggregator, HamletConfig, QueryRegistration};

        let hamlet_streams: Vec<String> = self
            .streams
            .iter()
            .filter(|(_, s)| s.hamlet_aggregator.is_some())
            .map(|(name, _)| name.clone())
            .collect();

        if hamlet_streams.len() < 2 {
            return;
        }

        let mut kleene_groups: FxHashMap<Vec<String>, Vec<String>> = FxHashMap::default();

        for stream_name in &hamlet_streams {
            if let Some(stream) = self.streams.get(stream_name) {
                let mut kleene_types = Vec::new();
                for op in &stream.operations {
                    if let RuntimeOp::TrendAggregate(_) = op {
                        if let Some(ref agg) = stream.hamlet_aggregator {
                            let tmpl = agg.merged_template();
                            for query in agg.registered_queries() {
                                for &kt in &query.kleene_types {
                                    let type_name =
                                        tmpl.type_name(kt).unwrap_or("unknown").to_string();
                                    if !kleene_types.contains(&type_name) {
                                        kleene_types.push(type_name);
                                    }
                                }
                            }
                        }
                    }
                }
                kleene_types.sort();
                kleene_groups
                    .entry(kleene_types)
                    .or_default()
                    .push(stream_name.clone());
            }
        }

        for (kleene_key, group_streams) in &kleene_groups {
            if group_streams.len() < 2 || kleene_key.is_empty() {
                continue;
            }

            info!(
                "Hamlet sharing detected: {} streams share Kleene patterns {:?}: {:?}",
                group_streams.len(),
                kleene_key,
                group_streams,
            );

            let mut builder = TemplateBuilder::new();
            type SharingEntry = (
                String,
                QueryRegistration,
                Vec<(String, crate::greta::GretaAggregate)>,
            );
            let mut all_registrations: Vec<SharingEntry> = Vec::new();
            let mut next_query_id: crate::greta::QueryId = 0;

            for stream_name in group_streams {
                if let Some(stream) = self.streams.get(stream_name) {
                    if let Some(ref agg) = stream.hamlet_aggregator {
                        let tmpl = agg.merged_template();
                        for query in agg.registered_queries() {
                            let new_id = next_query_id;
                            next_query_id += 1;

                            // Resolve type indices to actual event type names
                            let event_names: Vec<String> = query
                                .event_types
                                .iter()
                                .map(|&idx| tmpl.type_name(idx).unwrap_or("unknown").to_string())
                                .collect();
                            let name_strs: Vec<&str> =
                                event_names.iter().map(String::as_str).collect();

                            // Record base state before adding states for this query
                            let base_state = builder.num_states() as u16;
                            builder.add_sequence(new_id, &name_strs);

                            for &kt in &query.kleene_types {
                                let type_name = tmpl.type_name(kt).unwrap_or("unknown").to_string();
                                let position = event_names
                                    .iter()
                                    .position(|n| *n == type_name)
                                    .unwrap_or(0);
                                // Self-loop at target state (base + position + 1)
                                // since add_sequence creates states starting at base_state
                                let kleene_state = base_state + position as u16 + 1;
                                builder.add_kleene(new_id, &type_name, kleene_state);
                            }

                            let fields: Vec<(String, crate::greta::GretaAggregate)> = stream
                                .operations
                                .iter()
                                .find_map(|op| {
                                    if let RuntimeOp::TrendAggregate(config) = op {
                                        Some(config.fields.clone())
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or_default();

                            all_registrations.push((
                                stream_name.clone(),
                                QueryRegistration {
                                    id: new_id,
                                    event_types: query.event_types.clone(),
                                    kleene_types: query.kleene_types.clone(),
                                    aggregate: query.aggregate,
                                },
                                fields,
                            ));
                        }
                    }
                }
            }

            let template = builder.build();
            let config = HamletConfig {
                window_ms: 60_000,
                incremental: true,
                ..Default::default()
            };
            let mut shared_agg = HamletAggregator::new(config, template);

            for (_, registration, _) in &all_registrations {
                shared_agg.register_query(registration.clone());
            }

            let shared_ref = std::sync::Arc::new(std::sync::Mutex::new(shared_agg));
            self.shared_hamlet_aggregators.push(shared_ref.clone());

            for (stream_name, registration, fields) in &all_registrations {
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    stream.hamlet_aggregator = None;
                    stream.shared_hamlet_ref = Some(shared_ref.clone());

                    for op in &mut stream.operations {
                        if let RuntimeOp::TrendAggregate(config) = op {
                            config.query_id = registration.id;
                            config.fields = fields.clone();
                        }
                    }
                }
            }

            info!(
                "Created shared Hamlet aggregator with {} queries",
                next_query_id,
            );
        }
    }

    /// Connect all sinks that require explicit connection (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(skip(self))]
    pub async fn connect_sinks(&self) -> Result<(), error::EngineError> {
        self.sinks
            .connect_all()
            .await
            .map_err(error::EngineError::Pipeline)
    }

    /// Call `prepare_commit` on all exactly-once sinks for the given checkpoint epoch.
    ///
    /// Returns `false` if any sink's `prepare_commit` failed, so the barrier can
    /// abort the epoch instead of committing on top of a half-prepared state.
    #[cfg(feature = "async-runtime")]
    pub async fn prepare_commit_sinks(&self, checkpoint_id: u64) -> bool {
        let mut all_ok = true;
        for (key, sink) in self.sinks.cache() {
            if sink.supports_exactly_once() {
                if let Err(e) = sink.prepare_commit(checkpoint_id).await {
                    tracing::error!("Sink '{key}' prepare_commit failed: {e}");
                    all_ok = false;
                }
            }
        }
        all_ok
    }

    /// Call `commit` on all exactly-once sinks, then — only if every commit
    /// succeeded — advance [`last_committed_epoch`](Self::last_committed_epoch)
    /// and open the next epoch via `begin_epoch(id + 1)`.
    ///
    /// Returns `false` if any commit failed. On failure the committed frontier is
    /// NOT advanced and the next epoch is NOT opened, so the caller can abort and
    /// retry rather than silently committing past a failed sink. The bump is
    /// monotonic: out-of-order calls with a smaller `checkpoint_id` leave the
    /// marker unchanged.
    #[cfg(feature = "async-runtime")]
    pub async fn commit_sinks(&self, checkpoint_id: u64) -> bool {
        let mut all_ok = true;
        for (key, sink) in self.sinks.cache() {
            if sink.supports_exactly_once() {
                if let Err(e) = sink.commit(checkpoint_id).await {
                    tracing::error!("Sink '{key}' commit failed: {e}");
                    all_ok = false;
                }
            }
        }
        if !all_ok {
            // A commit failed: do NOT advance the committed frontier or open the
            // next epoch. The caller aborts and retries this epoch.
            return false;
        }
        self.last_committed_epoch
            .fetch_max(checkpoint_id, std::sync::atomic::Ordering::AcqRel);
        for (key, sink) in self.sinks.cache() {
            if sink.supports_exactly_once() {
                if let Err(e) = sink.begin_epoch(checkpoint_id + 1).await {
                    tracing::error!("Sink '{key}' begin_epoch failed: {e}");
                }
            }
        }
        true
    }

    /// Call `abort` on all exactly-once sinks (recovery path).
    #[cfg(feature = "async-runtime")]
    pub async fn abort_sinks(&self, checkpoint_id: u64) {
        for (key, sink) in self.sinks.cache() {
            if sink.supports_exactly_once() {
                if let Err(e) = sink.abort(checkpoint_id).await {
                    tracing::error!("Sink '{key}' abort failed: {e}");
                }
            }
        }
    }

    /// Call `begin_epoch` on all exactly-once sinks to start a transaction epoch.
    ///
    /// Must be called once after sinks are connected but before events start
    /// flowing so that the first events land inside an open transaction.
    /// Subsequent epochs are opened by `commit_sinks(id)` which calls
    /// `begin_epoch(id + 1)` after each `commit(id)`.
    #[cfg(feature = "async-runtime")]
    pub async fn begin_epoch_sinks(&self, checkpoint_id: u64) {
        for (key, sink) in self.sinks.cache() {
            if sink.supports_exactly_once() {
                if let Err(e) = sink.begin_epoch(checkpoint_id).await {
                    tracing::error!("Sink '{key}' begin_epoch failed: {e}");
                }
            }
        }
    }

    /// Inject a pre-built sink into the engine's registry (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn inject_sink(&mut self, key: &str, sink: Arc<dyn crate::sink::Sink>) {
        self.sinks.insert(key.to_string(), sink);
    }

    /// Check whether a given key has a registered sink (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn has_sink(&self, key: &str) -> bool {
        self.sinks.cache().contains_key(key)
    }

    /// Return all sink keys that belong to a given connector name (async-runtime only).
    #[cfg(feature = "async-runtime")]
    pub fn sink_keys_for_connector(&self, connector_name: &str) -> Vec<String> {
        let prefix = format!("{connector_name}::");
        self.sinks
            .cache()
            .keys()
            .filter(|k| *k == connector_name || k.starts_with(&prefix))
            .cloned()
            .collect()
    }

    // =========================================================================
    // Query / Introspection
    // =========================================================================

    /// Check if any registered stream uses `.to()` or `.enrich()` operations.
    ///
    /// This answers "are there sinks to connect", which is what
    /// `varpulis run` asks. It is NOT the right question for choosing between
    /// the synchronous and asynchronous dispatch paths — see
    /// [`Self::requires_async_dispatch`].
    pub fn has_sink_operations(&self) -> bool {
        self.streams.values().any(|s| {
            s.operations
                .iter()
                .any(|op| matches!(op, RuntimeOp::To(_) | RuntimeOp::Enrich(_)))
        })
    }

    /// Whether this program must run on the asynchronous dispatch path.
    ///
    /// The CLI used to decide this with [`Self::has_sink_operations`], which
    /// asks a different question. A join is not a sink, so a program whose only
    /// join had no `.to()` took the synchronous path — where join sources are
    /// not processed at all and every match is silently discarded. That is the
    /// default path for `simulate`, `detect`, `analyze` and `repl`, so the
    /// shipped join example emitted nothing when run with the command in its
    /// own header.
    pub fn requires_async_dispatch(&self) -> bool {
        self.has_sink_operations() || self.has_join_sources()
    }

    /// Whether any registered stream is fed by a join.
    pub fn has_join_sources(&self) -> bool {
        self.streams
            .values()
            .any(|s| matches!(s.source, RuntimeSource::Join(_)))
    }

    /// What the engine has let go of without an error since it was built.
    /// See [`LossCounters`].
    pub fn loss_counters(&self) -> LossCounters {
        let mut c = LossCounters {
            times_unreadable: self.times_unreadable,
            late_events: self.late_events,
            streams_reset: self.streams_reset,
            calls_cut: self.copies_cut,
            ..LossCounters::default()
        };
        for stream in self.streams.values() {
            c.filters_without_value += stream.filters_without_value;
            c.calls_cut += stream.calls_cut;
            c.values_left_out += stream.values_left_out;
            c.statements_without_value += stream.statements_without_value;
            if let Some(join) = &stream.join_buffer {
                c.filters_without_value += join.events_without_key();
                c.late_events += join.late_events();
            }
            if let Some(sase) = &stream.sase_engine {
                c.runs_dropped += sase.total_runs_dropped;
                c.runs_evicted += sase.total_runs_evicted;
                c.filters_without_value += sase.total_events_without_value;
                c.sequence_steps_out_of_order += sase.total_steps_out_of_order;
            }
            for op in &stream.operations {
                c.late_events += match op {
                    RuntimeOp::Window(WindowType::Tumbling(w)) => w.late_events(),
                    RuntimeOp::Window(WindowType::Sliding(w)) => w.late_events(),
                    RuntimeOp::Window(WindowType::Session(w)) => w.late_events(),
                    RuntimeOp::Window(WindowType::PartitionedTumbling(w)) => w.late_events(),
                    RuntimeOp::Window(WindowType::PartitionedSliding(w)) => w.late_events(),
                    RuntimeOp::Window(WindowType::PartitionedSession(w)) => w.late_events(),
                    _ => 0,
                };
                // An event without the key of a partition joins none, as a
                // condition on a field the event lacks has no value.
                c.filters_without_value += match op {
                    RuntimeOp::Window(WindowType::PartitionedTumbling(w)) => w.events_without_key(),
                    RuntimeOp::Window(WindowType::PartitionedSliding(w)) => w.events_without_key(),
                    RuntimeOp::Window(WindowType::PartitionedSession(w)) => w.events_without_key(),
                    RuntimeOp::PartitionedWindow(w) => w.without_key,
                    RuntimeOp::PartitionedSlidingCountWindow(w) => w.without_key,
                    RuntimeOp::PartitionedAggregate(a) => a.without_key,
                    _ => 0,
                };
            }
        }
        c
    }

    /// Give every pattern the evaluator of the program's step conditions,
    /// with the functions the program declares now.
    fn install_step_evaluators(&mut self) {
        let functions = std::sync::Arc::new(self.functions.clone());
        for stream in self.streams.values_mut() {
            if let Some(sase) = &mut stream.sase_engine {
                sase.set_evaluator(std::sync::Arc::new(evaluator::ProgramExprEvaluator::new(
                    std::sync::Arc::clone(&functions),
                )));
            }
        }
    }

    /// What each evaluation of the program's expressions may spend: a
    /// `.where()`, the fields of an `.emit()` or of a `.select()`, a
    /// `.process()` call, a sequence step's condition, a top-level
    /// variable's initial value, the line `.print()` writes for an event,
    /// the text `.log()` writes. [`EvalBudget::DEFAULT`] unless
    /// [`Self::set_eval_budget`] changed it.
    pub const fn eval_budget(&self) -> EvalBudget {
        self.eval_budget
    }

    /// Set what each evaluation of the program's expressions may spend,
    /// from the next one on. An evaluation that goes past its steps or its
    /// bytes is cut: it has no value, and counts in
    /// [`LossCounters::calls_cut`]. Set it before loading a program to
    /// bound the evaluation of its top-level variables too.
    pub fn set_eval_budget(&mut self, budget: EvalBudget) {
        self.eval_budget = budget;
    }

    /// What each input event may spend across the evaluations it causes, in
    /// every stream and every run of a pattern it reaches: their steps, and
    /// the bytes of the events they emit, the values in their fields
    /// included, held until it is done.
    /// [`EvalBudget::EVENT_DEFAULT`] unless [`Self::set_event_budget`]
    /// changed it.
    pub const fn event_budget(&self) -> EvalBudget {
        self.event_budget
    }

    /// Set what each input event may spend, from the next one on. An
    /// evaluation starts with the lesser of its own budget and what its
    /// input event has left; one that goes past what the input event has
    /// left is cut, and counts in [`LossCounters::calls_cut`]. Each event
    /// given to the engine is an input event, as is each result time gives:
    /// a time window or a session it closes, the matches a pattern's
    /// absences complete at once. Each session that
    /// `flush_expired_sessions` finds expired is one input event too.
    pub fn set_event_budget(&mut self, budget: EvalBudget) {
        self.event_budget = budget;
    }

    /// The cap on concurrent runs of the program's patterns: on each
    /// pattern, or on each partition of a partitioned pattern. `None` when
    /// the program has no pattern. 10 000 unless [`Self::set_max_runs`]
    /// changed it.
    pub fn max_runs(&self) -> Option<usize> {
        self.streams
            .values()
            .filter_map(|s| s.sase_engine.as_ref().map(|e| e.max_runs()))
            .max()
    }

    /// Set the cap on concurrent runs of every pattern loaded so far. A run
    /// that would exceed it is not opened and is counted in
    /// [`LossCounters::runs_dropped`]. Runs already open are kept.
    pub fn set_max_runs(&mut self, max: usize) {
        for stream in self.streams.values_mut() {
            if let Some(sase) = &mut stream.sase_engine {
                sase.set_max_runs(max);
            }
        }
    }

    /// Returns (events_in, events_out) counters for this engine.
    pub const fn event_counters(&self) -> (u64, u64) {
        (self.events_processed, self.output_events_emitted)
    }

    /// Check if all streams are stateless (safe for round-robin distribution).
    pub fn is_stateless(&self) -> bool {
        self.streams.values().all(|s| {
            s.sase_engine.is_none()
                && s.join_buffer.is_none()
                && s.hamlet_aggregator.is_none()
                && s.shared_hamlet_ref.is_none()
                && s.operations.iter().all(|op| {
                    matches!(
                        op,
                        RuntimeOp::WhereExpr(_)
                            | RuntimeOp::WhereClosure(_)
                            | RuntimeOp::Select(_)
                            | RuntimeOp::Emit(_)
                            | RuntimeOp::EmitExpr(_)
                            | RuntimeOp::Print(_)
                            | RuntimeOp::Log(_)
                            | RuntimeOp::Having(_)
                            | RuntimeOp::Process(_)
                            | RuntimeOp::Pattern(_)
                            | RuntimeOp::To(_)
                    )
                })
        })
    }

    /// Return the partition key used by partitioned operations, if any.
    pub fn partition_key(&self) -> Option<String> {
        for stream in self.streams.values() {
            if let Some(ref sase) = stream.sase_engine {
                if let Some(key) = sase.partition_by() {
                    return Some(key.to_string());
                }
            }
            for op in &stream.operations {
                match op {
                    RuntimeOp::PartitionedWindow(pw) => return Some(pw.partition_key.clone()),
                    RuntimeOp::PartitionedSlidingCountWindow(pw) => {
                        return Some(pw.partition_key.clone())
                    }
                    RuntimeOp::PartitionedAggregate(pa) => return Some(pa.partition_key.clone()),
                    _ => {}
                }
            }
            if stream.sase_engine.is_some() {
                for op in &stream.operations {
                    if let RuntimeOp::WhereExpr(expr) = op {
                        if let Some(key) = compilation::extract_equality_join_key(expr) {
                            return Some(key);
                        }
                    }
                }
            }
        }
        None
    }

    /// Check if any registered stream has session windows.
    pub fn has_session_windows(&self) -> bool {
        self.streams.values().any(|s| {
            s.operations.iter().any(|op| {
                matches!(
                    op,
                    RuntimeOp::Window(WindowType::Session(_))
                        | RuntimeOp::Window(WindowType::PartitionedSession(_))
                )
            })
        })
    }

    /// Return the smallest session gap across all streams (used as sweep interval).
    pub fn min_session_gap(&self) -> Option<chrono::Duration> {
        let mut min_gap: Option<chrono::Duration> = None;
        for stream in self.streams.values() {
            for op in &stream.operations {
                if let RuntimeOp::Window(window) = op {
                    let gap = match window {
                        WindowType::Session(w) => Some(w.gap()),
                        WindowType::PartitionedSession(w) => Some(w.gap()),
                        _ => None,
                    };
                    if let Some(g) = gap {
                        min_gap = Some(match min_gap {
                            Some(current) if g < current => g,
                            Some(current) => current,
                            None => g,
                        });
                    }
                }
            }
        }
        min_gap
    }

    /// Get metrics
    pub fn metrics(&self) -> EngineMetrics {
        EngineMetrics {
            events_processed: self.events_processed,
            output_events_emitted: self.output_events_emitted,
            streams_count: self.streams.len(),
        }
    }

    /// Get the names of all loaded streams.
    pub fn stream_names(&self) -> Vec<&str> {
        self.streams.keys().map(|s| s.as_str()).collect()
    }

    /// Get the physical plan summary (available after `load()`).
    pub fn physical_plan_summary(&self) -> Option<String> {
        self.physical_plan.as_ref().map(|p| p.summary())
    }

    pub fn explain(&self, program: &Program) -> Result<String, error::EngineError> {
        let logical = planner::logical_plan(program).map_err(error::EngineError::Compilation)?;
        let optimized = varpulis_parser::optimize_plan(logical);
        Ok(optimized.explain())
    }

    /// Build a topology snapshot of the currently loaded streams and routes.
    pub fn topology(&self) -> topology::Topology {
        let mut builder = topology_builder::TopologyBuilder::new();
        for (name, stream_def) in &self.streams {
            builder = builder.add_stream(name, stream_def);
        }
        builder = builder.add_routes(self.router.all_routes());
        builder.build()
    }

    /// Get a user-defined function by name
    pub fn get_function(&self, name: &str) -> Option<&UserFunction> {
        self.functions.get(name)
    }

    /// Get all registered function names
    pub fn function_names(&self) -> Vec<&str> {
        self.functions.keys().map(|s| s.as_str()).collect()
    }

    /// Get all timer configurations for spawning timer tasks
    pub fn get_timers(&self) -> Vec<(u64, Option<u64>, String)> {
        let mut timers = Vec::new();
        for stream in self.streams.values() {
            if let RuntimeSource::Timer(config) = &stream.source {
                timers.push((
                    config.interval_ns,
                    config.initial_delay_ns,
                    config.timer_event_type.clone(),
                ));
            }
        }
        timers
    }

    /// Register a native scalar UDF.
    pub fn register_scalar_udf(&mut self, udf: std::sync::Arc<dyn crate::udf::ScalarUDF>) {
        self.udf_registry.register_scalar(udf);
    }

    /// Register a native aggregate UDF.
    pub fn register_aggregate_udf(&mut self, udf: std::sync::Arc<dyn crate::udf::AggregateUDF>) {
        self.udf_registry.register_aggregate(udf);
    }

    /// Get a reference to the UDF registry.
    pub const fn udf_registry(&self) -> &UdfRegistry {
        &self.udf_registry
    }

    // =========================================================================
    // Hot Reload
    // =========================================================================

    /// Reload program without losing state where possible (async-runtime
    /// only). The program is validated as [`Engine::load`] validates it.
    #[cfg(feature = "async-runtime")]
    pub fn reload(&mut self, program: &Program) -> Result<ReloadReport, error::EngineError> {
        self.reload_checked(None, program)
    }

    /// [`Engine::reload`], with the source text the errors are placed in.
    #[cfg(feature = "async-runtime")]
    pub fn reload_with_source(
        &mut self,
        source: &str,
        program: &Program,
    ) -> Result<ReloadReport, error::EngineError> {
        self.reload_checked(Some(source), program)
    }

    #[cfg(feature = "async-runtime")]
    fn reload_checked(
        &mut self,
        source: Option<&str>,
        program: &Program,
    ) -> Result<ReloadReport, error::EngineError> {
        self.check(source, program)?;
        let mut report = ReloadReport::default();

        let old_streams: FxHashSet<String> = self.streams.keys().cloned().collect();

        let mut new_engine = Self::new_internal(self.clone_output_channel());
        new_engine.delivers = self.delivers;
        new_engine.credentials_store = self.credentials_store.clone();
        new_engine.udf_registry = self.udf_registry.clone();
        new_engine.eval_budget = self.eval_budget;
        new_engine.load_program(program)?;

        let new_streams: FxHashSet<String> = new_engine.streams.keys().cloned().collect();

        for name in new_streams.difference(&old_streams) {
            report.streams_added.push(name.clone());
        }

        for name in old_streams.difference(&new_streams) {
            report.streams_removed.push(name.clone());
        }

        // Streams whose `.emit()` alone changed: each keeps what it holds,
        // and takes the new program's output operators.
        let mut reshaped = Vec::new();
        for name in old_streams.intersection(&new_streams) {
            let old_stream = self.streams.get(name).unwrap();
            let new_stream = new_engine.streams.get(name).unwrap();

            // A stream keeps its state when the new program declares it as
            // before, or changes only the `.emit()` that shapes its output.
            // One whose window, filter or named pattern changed under the
            // same name kept its old operators, and ran as the old program
            // said, when it had as many of them.
            if old_stream.declared == new_stream.declared {
                report.state_preserved.push(name.clone());
            } else if old_stream
                .declared
                .differs_in_output_only(&new_stream.declared)
                && same_operators(&old_stream.operations, &new_stream.operations)
            {
                report.streams_updated.push(name.clone());
                report.state_preserved.push(name.clone());
                reshaped.push(name.clone());
            } else {
                report.streams_updated.push(name.clone());
                report.state_reset.push(name.clone());
                // What it held is dropped: never in silence.
                if holds_state(old_stream) {
                    let warning = format!(
                        "stream '{name}' is declared otherwise than before: it starts over, \
                         and what it held is dropped"
                    );
                    warn!("{warning}");
                    report.warnings.push(warning);
                    self.streams_reset += 1;
                }
            }
        }

        for name in &report.streams_removed {
            self.streams.remove(name);
        }

        for name in &report.streams_added {
            if let Some(stream) = new_engine.streams.remove(name) {
                self.streams.insert(name.clone(), stream);
            }
        }

        for name in &report.state_reset {
            if let Some(stream) = new_engine.streams.remove(name) {
                self.streams.insert(name.clone(), stream);
            }
        }

        // A kept stream gives the types the new program's functions emit.
        for name in &report.state_preserved {
            if let (Some(kept), Some(new)) =
                (self.streams.get_mut(name), new_engine.streams.get(name))
            {
                kept.carries.clone_from(&new.carries);
                kept.keeps_types = new.keeps_types;
            }
        }

        for name in &reshaped {
            let (Some(kept), Some(mut new)) =
                (self.streams.get_mut(name), new_engine.streams.remove(name))
            else {
                continue;
            };
            for (op, new_op) in kept.operations.iter_mut().zip(new.operations.drain(..)) {
                if matches!(
                    new_op,
                    RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_) | RuntimeOp::Sequence(_)
                ) {
                    *op = new_op;
                }
            }
            kept.place_aggregates();
            std::mem::swap(&mut kept.declared, &mut new.declared);
        }

        // Adopt the freshly-compiled router wholesale instead of rebuilding it
        // from each stream's `RuntimeSource`. That rebuild was lossy: the match
        // below registered only ONE event type for a multi-event Sequence (its
        // `RuntimeSource::EventType` first type) and NONE for a `Join`
        // (`Join(_) => {}`), so after any hot reload — interactive edit, tenant
        // update — Sequence and Join streams silently stopped receiving their
        // other inputs and never matched again. `new_engine` fully compiled
        // `program` (via `load`), so its router already holds the correct
        // (every event type → stream) routes for exactly the reloaded set,
        // built by the same pattern/join analysis as the initial compile.
        self.router = std::mem::take(&mut new_engine.router);
        self.window_out_of_order = std::mem::take(&mut new_engine.window_out_of_order);
        // The lateness the new program declares, each stream keeping the
        // side output its host set, as long as it still declares one.
        let mut late_data_configs = std::mem::take(&mut new_engine.late_data_configs);
        for (stream, config) in &mut late_data_configs {
            if let Some(kept) = self.late_data_configs.get(stream) {
                config
                    .side_output_stream
                    .clone_from(&kept.side_output_stream);
            }
        }
        self.late_data_configs = late_data_configs;
        if self.watermark_tracker.is_none() {
            self.watermark_tracker = new_engine.watermark_tracker.take();
        }
        self.forget_what_clocks_wait_for();
        // A type the program no longer reads feeds no time (see `place`).
        let mut by_type = std::mem::take(&mut self.latest_event_time_by_type);
        by_type.retain(|event_type, _| self.reads_time_of(event_type));
        self.latest_event_time_by_type = by_type;

        self.functions = new_engine.functions;
        self.patterns = new_engine.patterns;
        self.configs = new_engine.configs;
        self.context_map = new_engine.context_map;
        self.connectors = new_engine.connectors;
        self.source_bindings = new_engine.source_bindings;
        *self.sinks.cache_mut() = std::mem::take(new_engine.sinks.cache_mut());

        for (name, value) in new_engine.variables {
            if !self.variables.contains_key(&name) {
                self.variables.insert(name.clone(), value);
                self.mutable_vars
                    .extend(new_engine.mutable_vars.iter().cloned());
            }
        }

        // A pattern kept across the reload calls the functions as reloaded.
        self.install_step_evaluators();

        info!(
            "Hot reload complete: +{} -{} ~{} streams",
            report.streams_added.len(),
            report.streams_removed.len(),
            report.streams_updated.len()
        );

        Ok(report)
    }

    // =========================================================================
    // Checkpointing
    // =========================================================================

    /// Return a shared handle to the source-offset registry.
    ///
    /// Source connectors (e.g. Kafka) clone this handle and update the map
    /// under their own connector name as events flow in, so that the next
    /// checkpoint snapshot reflects exactly which input records are already
    /// reflected in engine state. On commit the driver should call the
    /// source's commit API with the snapshotted offsets to close the 2PC loop.
    pub fn source_offsets_handle(
        &self,
    ) -> std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, std::collections::HashMap<i32, i64>>>,
    > {
        self.source_offsets.clone()
    }

    // -------------------------------------------------------------------------
    // Source pause / resume (Flink-style barrier alignment)
    // -------------------------------------------------------------------------

    /// Pause source ingestion ahead of a checkpoint barrier.
    ///
    /// Source connectors that have cloned [`source_pause_handle`](Self::source_pause_handle)
    /// observe the flag in their poll loop and stop pulling new events from
    /// external systems (Kafka, MQTT, NATS, etc.). Events already in-flight
    /// — submitted via `process_batch*` before the pause — continue to drain
    /// so the next checkpoint captures a coherent snapshot.
    ///
    /// Cheap O(1) atomic store; safe to call from any thread.
    #[inline]
    pub fn pause_sources(&self) {
        self.source_paused
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Resume source ingestion after a checkpoint completes (or aborts).
    ///
    /// Counterpart to [`pause_sources`](Self::pause_sources).
    #[inline]
    pub fn resume_sources(&self) {
        self.source_paused
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Whether source ingestion is currently paused.
    #[inline]
    pub fn is_sources_paused(&self) -> bool {
        self.source_paused
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Shared handle to the source pause flag.
    ///
    /// Source connectors should clone this handle once at startup and check it
    /// before each poll batch with a `Relaxed` load — the engine flips the
    /// flag with `Release` ordering, so a single `Relaxed` load on the
    /// connector side observes any flip published by the time the next poll
    /// runs. While the flag is set, the connector should stop polling
    /// upstream (sleep briefly — the pause window targets <50ms — and
    /// re-check) so the engine can drain in-flight events and snapshot.
    pub fn source_pause_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.source_paused.clone()
    }

    /// Handle onto this engine's fence flag, for the cluster layer to set.
    ///
    /// The control plane's lease renewal is a compare-and-set on the worker's
    /// key; when it fails, this worker has been fenced out and must stop. It
    /// sets this flag, and every ingestion entry point then refuses with
    /// [`error::EngineError::Fenced`].
    ///
    /// Without this the fence exists only in the control plane: a returning
    /// zombie is refused a *write to the control plane* while still happily
    /// emitting duplicate alerts to its sinks.
    pub fn fence_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.fenced.clone()
    }

    /// Adopt an externally owned fence flag.
    ///
    /// The cluster's lease guard already owns an `Arc<AtomicBool>` that its
    /// renewal loop clears on a failed compare-and-set. Sharing that exact
    /// allocation, rather than mirroring it, means there is no window in which
    /// the control plane knows this worker is fenced and the data plane does
    /// not.
    pub fn use_fence_handle(&mut self, flag: std::sync::Arc<std::sync::atomic::AtomicBool>) {
        self.fenced = flag;
    }

    /// Whether this engine has been fenced out of its partition.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Fence this engine. Irreversible for the engine's lifetime: a worker that
    /// lost ownership does not get it back without re-registering, which builds
    /// a new engine.
    pub fn fence(&self) {
        self.fenced
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Number of events that arrived via `process_batch*` (or `process` /
    /// `process_shared`) while [`is_sources_paused`](Self::is_sources_paused)
    /// was true.
    ///
    /// Observability hook: a non-zero value is expected and benign — it
    /// represents the in-flight 256-event batch being drained after the
    /// pause flag was raised. A persistently growing value while the flag
    /// is held would mean a connector is ignoring the flag.
    #[inline]
    pub const fn events_ingested_while_paused(&self) -> u64 {
        self.events_ingested_while_paused
    }

    /// Highest checkpoint id this engine has issued `commit_sinks` for.
    ///
    /// Used by recovery helpers (`varpulis_cluster::migration::recovery_commit`,
    /// Task 3.2) to decide whether a restored checkpoint still has a pending
    /// 2PC commit owed to its sinks. Monotonic — `commit_sinks(id)` only ever
    /// raises this value via `fetch_max`. Defaults to `0` for fresh engines
    /// (no commits issued yet).
    #[inline]
    pub fn last_committed_epoch(&self) -> u64 {
        self.last_committed_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Override the last-committed-epoch marker.
    ///
    /// Recovery code uses this to record an externally-observed commit that
    /// was performed by another engine instance (e.g. the predecessor worker
    /// for a migrated pipeline). Like [`commit_sinks`](Self::commit_sinks),
    /// the update is monotonic: a smaller `checkpoint_id` leaves the marker
    /// unchanged.
    #[inline]
    pub fn set_last_committed_epoch(&self, checkpoint_id: u64) {
        self.last_committed_epoch
            .fetch_max(checkpoint_id, std::sync::atomic::Ordering::AcqRel);
    }

    /// Create a checkpoint of the engine state (windows, SASE engines, joins, variables).
    ///
    /// No value the engine builds nests past [`MAX_VALUE_DEPTH`] levels. One
    /// a host brought deeper, in an event or a variable, is copied to one
    /// level past it, with `Null` below, and
    /// [`codec::serialize`](crate::codec::serialize) and
    /// [`Self::restore_checkpoint`] refuse a checkpoint holding one.
    pub fn create_checkpoint(&self) -> crate::persistence::EngineCheckpoint {
        use crate::persistence::{EngineCheckpoint, WindowCheckpoint};

        let mut window_states = std::collections::HashMap::new();
        let mut sase_states = std::collections::HashMap::new();
        let mut join_states = std::collections::HashMap::new();

        for (name, stream) in &self.streams {
            for op in &stream.operations {
                match op {
                    RuntimeOp::Window(wt) => {
                        let cp = match wt {
                            WindowType::Tumbling(w) => w.checkpoint(),
                            WindowType::Sliding(w) => w.checkpoint(),
                            WindowType::Count(w) => w.checkpoint(),
                            WindowType::SlidingCount(w) => w.checkpoint(),
                            WindowType::Session(w) => w.checkpoint(),
                            WindowType::PartitionedSession(w) => w.checkpoint(),
                            WindowType::PartitionedTumbling(w) => w.checkpoint(),
                            WindowType::PartitionedSliding(w) => w.checkpoint(),
                        };
                        window_states.insert(name.clone(), cp);
                    }
                    // A count window keeps no time: its events alone, and
                    // the count since its last result for a sliding one.
                    RuntimeOp::PartitionedWindow(pw) => {
                        let mut partitions = std::collections::HashMap::new();
                        for (key, cw) in &pw.windows {
                            let sub_cp = cw.checkpoint();
                            partitions.insert(
                                key.snapshot_text(),
                                crate::persistence::PartitionedWindowCheckpoint {
                                    events: sub_cp.events,
                                    ..Default::default()
                                }
                                .with_key(key),
                            );
                        }
                        window_states.insert(
                            name.clone(),
                            WindowCheckpoint {
                                partitions,
                                ..WindowCheckpoint::default()
                            },
                        );
                    }
                    RuntimeOp::PartitionedSlidingCountWindow(pw) => {
                        // Per-partition sliding-count buffers hold live events,
                        // with the count since each one's last result.
                        let mut partitions = std::collections::HashMap::new();
                        for (key, scw) in &pw.windows {
                            let sub_cp = scw.checkpoint();
                            partitions.insert(
                                key.snapshot_text(),
                                crate::persistence::PartitionedWindowCheckpoint {
                                    events: sub_cp.events,
                                    since_emit: sub_cp.since_emit,
                                    ..Default::default()
                                }
                                .with_key(key),
                            );
                        }
                        window_states.insert(
                            name.clone(),
                            WindowCheckpoint {
                                partitions,
                                ..WindowCheckpoint::default()
                            },
                        );
                    }
                    // Aggregate/PartitionedAggregate hold only config plus a
                    // rebuildable schema cache; their running state lives in the
                    // upstream Window op (snapshotted above). Explicit no-op so
                    // this stays a deliberate decision — not a silent catch-all
                    // miss that drops fused-vs-classic state on restore (C1).
                    RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_) => {}
                    _ => {}
                }
            }

            if let Some(ref sase) = stream.sase_engine {
                sase_states.insert(name.clone(), sase.checkpoint());
            }

            if let Some(ref jb) = stream.join_buffer {
                join_states.insert(name.clone(), jb.checkpoint());
            }
        }

        let variables = self
            .variables
            .iter()
            .map(|(k, v)| (k.clone(), crate::persistence::value_to_ser(v)))
            .collect();

        let watermark_state = self.watermark_tracker.as_ref().map(|t| t.checkpoint());

        let source_offsets = self
            .source_offsets
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();

        EngineCheckpoint {
            version: crate::persistence::CHECKPOINT_VERSION,
            window_states,
            sase_states,
            join_states,
            variables,
            events_processed: self.events_processed,
            output_events_emitted: self.output_events_emitted,
            watermark_state,
            // No operator keeps either since `.distinct()` and `.limit()`
            // were removed; a binary snapshot is positional, so the fields
            // stay.
            distinct_states: std::collections::HashMap::new(),
            limit_states: std::collections::HashMap::new(),
            source_offsets,
            // Held to what nanoseconds in an `i64` hold, so that no clock is
            // dropped: every time read is inside that range.
            source_clocks: self
                .source_clocks
                .iter()
                .map(|(source, clock)| (source.clone(), time_range::nanos(*clock)))
                .collect(),
            timers: None,
            latest_event_time: self.latest_event_time.map(time_range::nanos),
            latest_event_time_by_type: self
                .latest_event_time_by_type
                .iter()
                .map(|(event_type, at)| (event_type.to_string(), time_range::nanos(*at)))
                .collect(),
        }
    }

    /// Restore engine state from a checkpoint.
    ///
    /// What the checkpoint stands for replaces what the engine holds,
    /// whatever it did since: from there on, an engine that ran gives the
    /// same results, and adds the same to each count, as an engine just
    /// loaded and restored. A stream the checkpoint holds nothing of starts
    /// afresh. The checkpoint's variables replace those of the same name;
    /// the program changes none as it runs. What the host set stays: the
    /// budgets, the functions, the sinks, the outputs not yet taken, the
    /// idle grace, the context name and the side outputs of late events. A
    /// pattern's counts of runs dropped and evicted and of steps out of
    /// order are the checkpoint's; the engine's other counts of what was
    /// lost go on from where they were. An event a pattern's run holds
    /// stamped outside the clocks' range, which a snapshot written before
    /// the engine read times only inside that range can hold, comes back
    /// with no usable time, at the latest time read of its type that the
    /// restored runs hold, else of any type they hold, else at the
    /// restore's time, and `times_unreadable` counts it, once however many
    /// runs hold it. Read live, it goes to the latest time the engine read
    /// of its type, else of any type, else to its arrival. The restore
    /// knows only the times the runs hold: where that time is in no run, or
    /// a run holds a later one read after the event, it places the event
    /// elsewhere.
    ///
    /// A checkpoint that holds a list or a map nested past
    /// [`MAX_VALUE_DEPTH`] levels, or files a partition under a key nested
    /// that deep, is refused before anything changes. A value is refused
    /// with the error [`codec::serialize`](crate::codec::serialize) gives
    /// for it.
    pub fn restore_checkpoint(
        &mut self,
        cp: &crate::persistence::EngineCheckpoint,
    ) -> Result<(), crate::persistence::StoreError> {
        let mut migrated = cp.clone();
        migrated.validate_and_migrate()?;
        cp.check_partition_texts()?;
        cp.check_value_depths()?;

        self.events_processed = cp.events_processed;
        self.output_events_emitted = cp.output_events_emitted;

        if let Ok(mut guard) = self.source_offsets.lock() {
            *guard = cp.source_offsets.clone();
        }

        for (k, sv) in &cp.variables {
            self.variables
                .insert(k.clone(), crate::persistence::ser_to_value(sv.clone()));
        }

        // An event the runs of the patterns restored hold stamped outside
        // the clocks' range, which a snapshot written before the engine read
        // times only inside that range can hold, comes back with no usable
        // time, at the latest time read of its type that those runs hold,
        // else of any type they hold, else at the restore's time; and is
        // counted as reading it counts it, once however many runs hold it.
        let (placement, outside) = {
            let runs = || {
                self.streams
                    .iter()
                    .filter(|(_, stream)| stream.sase_engine.is_some())
                    .filter_map(|(name, _)| cp.sase_states.get(name))
                    .flat_map(|scp| {
                        scp.active_runs
                            .iter()
                            .chain(scp.partitioned_runs.values().flatten())
                    })
            };
            (
                crate::sase_persistence::Placement::of(runs(), |ty| self.reads_time_of(ty)),
                crate::sase_persistence::outside_the_clocks(runs()),
            )
        };
        self.times_unreadable = self.times_unreadable.saturating_add(outside);

        let no_window = crate::persistence::WindowCheckpoint::default();
        let no_join = crate::persistence::JoinCheckpoint::default();
        for (name, stream) in &mut self.streams {
            let wcp = cp.window_states.get(name).unwrap_or(&no_window);
            for op in &mut stream.operations {
                match op {
                    RuntimeOp::Window(wt) => match wt {
                        WindowType::Tumbling(w) => w.restore(wcp),
                        WindowType::Sliding(w) => w.restore(wcp),
                        WindowType::Count(w) => w.restore(wcp),
                        WindowType::SlidingCount(w) => w.restore(wcp),
                        WindowType::Session(w) => w.restore(wcp),
                        WindowType::PartitionedSession(w) => w.restore(wcp),
                        WindowType::PartitionedTumbling(w) => w.restore(wcp),
                        WindowType::PartitionedSliding(w) => w.restore(wcp),
                    },
                    // A partition is filed under its key as `Partitioned`
                    // restores it (`PartitionedWindowCheckpoint::key`). A
                    // count window reads no time: its events alone, and
                    // the count since its last result for a sliding one.
                    RuntimeOp::PartitionedWindow(pw) => {
                        pw.windows.clear();
                        for (text, pcp) in &wcp.partitions {
                            let Some(key) = pcp.key(&pw.partition_key, text) else {
                                pw.without_key += pcp.events.len() as u64;
                                continue;
                            };
                            let mut window = CountWindow::new(pw.window_size);
                            window.restore(&crate::persistence::WindowCheckpoint {
                                events: pcp.events.clone(),
                                ..Default::default()
                            });
                            pw.windows.insert(key, window);
                        }
                    }
                    RuntimeOp::PartitionedSlidingCountWindow(pw) => {
                        pw.windows.clear();
                        for (text, pcp) in &wcp.partitions {
                            let Some(key) = pcp.key(&pw.partition_key, text) else {
                                pw.without_key += pcp.events.len() as u64;
                                continue;
                            };
                            let mut window = SlidingCountWindow::new(pw.window_size, pw.slide_size);
                            window.restore(&crate::persistence::WindowCheckpoint {
                                events: pcp.events.clone(),
                                since_emit: pcp.since_emit,
                                ..Default::default()
                            });
                            pw.windows.insert(key, window);
                        }
                    }
                    _ => {}
                }
            }

            if let Some(ref mut sase) = stream.sase_engine {
                match cp.sase_states.get(name) {
                    Some(scp) => {
                        crate::sase_persistence::restore_placing(sase, scp, &placement);
                        // Written before the pattern kept the clocks of the
                        // types that hold its deadlines back: the latest
                        // time the program read of each stands in for it.
                        if scp.type_clocks_ms.is_none() {
                            sase.seed_type_clocks(|ty| {
                                cp.source_clocks
                                    .get(ty)
                                    .map(|ns| DateTime::from_timestamp_nanos(*ns))
                            });
                        }
                    }
                    None => sase.restore(&crate::persistence::SaseCheckpoint::default()),
                }
            }

            if let Some(ref mut jb) = stream.join_buffer {
                jb.restore(cp.join_states.get(name).unwrap_or(&no_join));
            }
        }

        match (&cp.watermark_state, &mut self.watermark_tracker) {
            (Some(wcp), tracker) => tracker
                .get_or_insert_with(PerSourceWatermarkTracker::new)
                .restore(wcp),
            (None, Some(tracker)) => {
                tracker.restore(&crate::persistence::WatermarkCheckpoint::default());
            }
            (None, None) => {}
        }

        self.source_clocks = cp
            .source_clocks
            .iter()
            .map(|(source, ns)| (source.clone(), DateTime::from_timestamp_nanos(*ns)))
            .collect();
        // The readers of a type that streams make wait on the clock the
        // snapshot holds of it, or on none.
        self.forget_what_clocks_wait_for();
        // With an idle grace, silence counts from the restore.
        self.source_seen.clear();
        self.first_read = None;
        self.unread_clock = None;
        self.seed_quiet_sources();

        // Where an event with no usable time goes: the times the snapshot
        // had read, of the types this program reads. A snapshot written
        // before it kept them has neither; its source clocks stand in for
        // them: the latest time of each type on the sync path, of the
        // events the watermark let through.
        let written_before =
            cp.latest_event_time.is_none() && cp.latest_event_time_by_type.is_empty();
        let times = if written_before {
            &cp.source_clocks
        } else {
            &cp.latest_event_time_by_type
        };
        let mut latest_of_any = cp.latest_event_time.map(DateTime::from_timestamp_nanos);
        self.latest_event_time_by_type.clear();
        for (event_type, ns) in times {
            if !self.reads_time_of(event_type) {
                continue;
            }
            let at = DateTime::from_timestamp_nanos(*ns);
            if written_before {
                latest_of_any = latest_of_any.max(Some(at));
            }
            self.latest_event_time_by_type
                .insert(Arc::from(event_type.as_str()), at);
        }
        self.latest_event_time = latest_of_any;

        info!(
            "Engine restored: {} events processed, {} streams with state (schema v{})",
            cp.events_processed,
            cp.window_states.len() + cp.sase_states.len() + cp.join_states.len(),
            cp.version
        );

        Ok(())
    }

    /// Enable auto-checkpointing with the given store and config.
    pub fn enable_checkpointing(
        &mut self,
        store: std::sync::Arc<dyn crate::persistence::StateStore>,
        config: crate::persistence::CheckpointConfig,
    ) -> Result<(), crate::persistence::StoreError> {
        let manager = crate::persistence::CheckpointManager::new(store, config)?;

        if let Some(cp) = manager.recover()? {
            if let Some(engine_cp) = cp.context_states.get("main") {
                self.restore_checkpoint(engine_cp)?;
                info!(
                    "Auto-restored from checkpoint {} ({} events)",
                    cp.id, cp.events_processed
                );
            }
        }

        self.checkpoint_manager = Some(manager);
        Ok(())
    }

    /// Check if a checkpoint is due and create one if needed.
    pub fn checkpoint_tick(&mut self) -> Result<(), crate::persistence::StoreError> {
        let should = self
            .checkpoint_manager
            .as_ref()
            .is_some_and(|m| m.should_checkpoint());

        if should {
            self.force_checkpoint()?;
        }
        Ok(())
    }

    /// Force an immediate checkpoint regardless of the interval.
    pub fn force_checkpoint(&mut self) -> Result<(), crate::persistence::StoreError> {
        if self.checkpoint_manager.is_none() {
            return Ok(());
        }

        let engine_cp = self.create_checkpoint();
        let events_processed = self.events_processed;

        let mut context_states = std::collections::HashMap::new();
        context_states.insert("main".to_string(), engine_cp);

        let cp = crate::persistence::Checkpoint {
            id: 0,
            timestamp_ms: 0,
            events_processed,
            window_states: std::collections::HashMap::new(),
            pattern_states: std::collections::HashMap::new(),
            metadata: std::collections::HashMap::new(),
            context_states,
        };

        self.checkpoint_manager.as_mut().unwrap().checkpoint(cp)?;
        Ok(())
    }

    /// Returns true if auto-checkpointing is enabled.
    pub const fn has_checkpointing(&self) -> bool {
        self.checkpoint_manager.is_some()
    }

    /// Enable async checkpoint persistence for single-engine mode.
    ///
    /// After calling this, `force_checkpoint_async()` will offload serialization
    /// and persistence to a background task, allowing the event loop to continue
    /// processing events immediately after state capture.
    #[cfg(feature = "async-runtime")]
    pub fn enable_async_checkpoints(&mut self) {
        if let Some(ref manager) = self.checkpoint_manager {
            let async_mgr = crate::persistence::AsyncCheckpointManager::new(
                crate::persistence::CheckpointManager::new(
                    std::sync::Arc::clone(manager.store()),
                    crate::persistence::CheckpointConfig::default(),
                )
                .expect("Failed to create async checkpoint manager"),
            );
            self.async_checkpoint_manager = Some(async_mgr);
        }
    }

    /// Force a non-blocking checkpoint: capture state synchronously (fast),
    /// then persist asynchronously in a background task.
    ///
    /// Returns a `oneshot::Receiver` that resolves when persistence is complete.
    /// The caller can continue processing events immediately.
    #[cfg(feature = "async-runtime")]
    pub fn force_checkpoint_async(
        &mut self,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::StoreError>>> {
        let async_mgr = self.async_checkpoint_manager.as_ref()?;

        // Fast synchronous state capture
        let engine_cp = self.create_checkpoint();
        let events_processed = self.events_processed;

        let mut context_states = std::collections::HashMap::new();
        context_states.insert("main".to_string(), engine_cp);

        let cp = crate::persistence::Checkpoint {
            id: 0,
            timestamp_ms: 0,
            events_processed,
            window_states: std::collections::HashMap::new(),
            pattern_states: std::collections::HashMap::new(),
            metadata: std::collections::HashMap::new(),
            context_states,
        };

        // Offload persistence to background
        Some(async_mgr.checkpoint_async(cp))
    }

    // =========================================================================
    // Watermark Management
    // =========================================================================

    /// Enable per-source watermark tracking for this engine.
    pub fn enable_watermark_tracking(&mut self) {
        if self.watermark_tracker.is_none() {
            self.watermark_tracker = Some(PerSourceWatermarkTracker::new());
        }
    }

    /// Register a source for watermark tracking with its max out-of-orderness.
    pub fn register_watermark_source(&mut self, source: &str, max_ooo: Duration) {
        if let Some(ref mut tracker) = self.watermark_tracker {
            tracker.register_source(source, max_ooo);
        }
    }

    /// Advance the watermark from an external source (async-runtime only):
    /// no event of `source_context` earlier than `watermark_ms` is to come.
    /// When `source_context` is an event type the program reads, its clock
    /// moves there too, as an event of that type at that time would move
    /// it: the windows it has passed close, and the streams it feeds
    /// measure their `.allowed_lateness()` from there.
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(skip(self))]
    pub async fn advance_external_watermark(
        &mut self,
        source_context: &str,
        watermark_ms: i64,
    ) -> Result<(), error::EngineError> {
        // One outside the clocks' range moves no clock, as an event stamped
        // there.
        if let Some(wm) =
            DateTime::from_timestamp_millis(watermark_ms).filter(|wm| time_range::holds(*wm))
        {
            if let Some(ref mut tracker) = self.watermark_tracker {
                tracker.advance_source_watermark(source_context, wm);
            }
            if self.reads_time_of(source_context) {
                match self.source_clocks.get_mut(source_context) {
                    Some(clock) => {
                        if wm > *clock {
                            *clock = wm;
                        }
                    }
                    None => self.start_clock(source_context, wm),
                }
            }
        }
        self.flush_watermark().await
    }

    /// Close every window and absence the clocks of the event types feeding
    /// it have passed (async-runtime only), as the sync path does after each
    /// event: with an idle grace set, a quiet type's clock has moved on too.
    /// Every async dispatch path calls it after an event, a batch leaving it
    /// out after an event where it can close nothing.
    #[cfg(feature = "async-runtime")]
    pub async fn flush_watermark(&mut self) -> Result<(), error::EngineError> {
        if self.idle_grace.is_some() {
            self.advance_quiet_sources(std::time::Instant::now());
        }
        let budget = self.eval_budget;
        let inner = std::pin::pin!(self.close_windows_async(dispatch::CloseAt::Clock));
        budget::scoped(budget, budget::Meter::NONE, inner).await
    }

    /// Sync sibling of [`Self::flush_watermark`].
    pub fn flush_watermark_sync(&mut self) -> Result<(), error::EngineError> {
        let _budget = budget::enter(self.eval_budget);
        let _outside = budget::begin_input(None);
        if self.idle_grace.is_some() {
            self.advance_quiet_sources(std::time::Instant::now());
        }
        self.close_windows_sync(dispatch::CloseAt::Clock)
    }

    /// The same as [`Self::flush_end_of_input`], kept for hosts that call
    /// it at the end of their input or at shutdown.
    #[cfg(feature = "async-runtime")]
    pub async fn flush_final_watermark(&mut self) -> Result<(), error::EngineError> {
        self.flush_end_of_input().await
    }

    /// Drain every still-open window at the end of a bounded input.
    ///
    /// For a bounded source — an event file under `simulate`, a log under
    /// `detect` — there is by definition no more data, so a window that has
    /// not reached its end never will. Dropping its contents means the final
    /// burst in a log produces no alert, which for a detection product is
    /// precisely the burst that matters.
    ///
    /// Every time window closes, and every absence, and every closure that ends
    /// its pattern under `.longest()` or `.subsets()`, whose deadline the
    /// clocks have passed completes, a wait that an event behind the pattern's
    /// own clock started included: the end of the input takes the clocks of the
    /// types feeding a stream to the latest time read of them, or of the events
    /// and results its pattern reads, the results the end gives included. No
    /// `.watermark()` holds that back: nothing comes after the end of the
    /// input. A wait whose deadline is later stays open, and holds nothing
    /// back.
    ///
    /// The streams take the end one after another, upstream first: each reads
    /// what the streams above it give at the end in time order, closing before
    /// each result what it has due before that result's time, then closes what
    /// the end of the input closes in it. So each stream reads its inputs in
    /// time order: it reads a result only once every stream it reads, directly
    /// or through others, has given everything it will give before that
    /// result's time, whatever path the result takes. The streams below a
    /// pattern read its matches before any result dated after them, as on the
    /// event clock. What the end gives goes out in time order too, and at one
    /// instant, the streams read it and the output takes it in the order the
    /// clock gives it: one close after another, the one due first before the
    /// others, upstream first among those due together, and what each gives
    /// breadth first through the streams below; but below a time window whose
    /// events go on, two closes of one instant can come the other way round.
    /// What a stream sends through `.to()`, or does through `.process()`, with
    /// what it reads at the end happens as it reads, stream by stream, each in
    /// time order.
    /// Unbounded runs (`varpulis run`) must NOT call this: there, a window
    /// that has not closed is simply still filling. It is the last call of an
    /// input: the windows it closes may forget what they gave, and take an
    /// event fed after it that would have come late.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe: what the end gives goes out once every
    /// stream has had its turn, so a call dropped before it is done loses what
    /// the streams had given.
    #[cfg(feature = "async-runtime")]
    pub async fn flush_end_of_input(&mut self) -> Result<(), error::EngineError> {
        let budget = self.eval_budget;
        let inner = std::pin::pin!(self.close_windows_async(dispatch::CloseAt::EndOfInput));
        budget::scoped(budget, budget::Meter::NONE, inner).await
    }

    /// Sync sibling of [`Self::flush_final_watermark`].
    pub fn flush_final_watermark_sync(&mut self) -> Result<(), error::EngineError> {
        self.flush_end_of_input_sync()
    }

    /// Sync sibling of [`Self::flush_end_of_input`], for the synchronous
    /// dispatch path that `simulate`, `detect` and `analyze` take by default.
    pub fn flush_end_of_input_sync(&mut self) -> Result<(), error::EngineError> {
        let _budget = budget::enter(self.eval_budget);
        let _outside = budget::begin_input(None);
        self.close_windows_sync(dispatch::CloseAt::EndOfInput)
    }

    /// Set the side-output stream for a stream's late-data config.
    ///
    /// Beyond-lateness events routed there instead of being dropped. VPL
    /// cannot populate this yet (a `.side_output()` clause is a tracked
    /// follow-up); exposed so embedding hosts and tests can configure it.
    pub fn set_late_data_side_output(&mut self, stream: &str, side_output: &str) {
        if let Some(cfg) = self.late_data_configs.get_mut(stream) {
            cfg.side_output_stream = Some(side_output.to_string());
        }
    }
}

/// Whether a stream holds anything across events: a window, a pattern, a
/// join, a trend aggregate or a forecast.
#[cfg(feature = "async-runtime")]
fn holds_state(stream: &StreamDefinition) -> bool {
    stream.sase_engine.is_some()
        || stream.join_buffer.is_some()
        || stream.hamlet_aggregator.is_some()
        || stream.shared_hamlet_ref.is_some()
        || stream.pst_forecaster.is_some()
        || stream.operations.iter().any(|op| {
            matches!(
                op,
                RuntimeOp::Window(_)
                    | RuntimeOp::PartitionedWindow(_)
                    | RuntimeOp::PartitionedSlidingCountWindow(_)
            )
        })
}

/// Whether two streams' operators are the same ones in the same places,
/// an `.emit()` of either form for an `.emit()`: a stream whose `.emit()`
/// alone changed keeps its own and takes the new `.emit()`.
#[cfg(feature = "async-runtime")]
fn same_operators(old: &[RuntimeOp], new: &[RuntimeOp]) -> bool {
    let emits = |op: &RuntimeOp| matches!(op, RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_));
    old.len() == new.len()
        && old.iter().zip(new).all(|(old, new)| {
            std::mem::discriminant(old) == std::mem::discriminant(new) || (emits(old) && emits(new))
        })
}

/// A program the validator refuses (E020: `.not()` on a stream with no
/// sequence) and the engine's own load would take: each load path's test
/// shows it refused.
#[cfg(test)]
pub(crate) const REFUSED_BY_CHECK: &str = "stream S = A\n    .not(B)\n    .emit(x: x)\n";
