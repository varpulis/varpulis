//! Main execution engine for Varpulis
//!
//! This module provides the core engine that processes events and executes
//! stream definitions written in VPL.

mod at_load;
mod budget;
mod compilation;
pub mod compiler;
mod dispatch;
pub mod error;
pub mod evaluator;
mod fits;
#[cfg(test)]
mod given_names_tests;
pub mod graph;
#[cfg(test)]
mod idle_writings_tests;
#[cfg(test)]
mod live_order_tests;
mod output;
mod pattern_analyzer;
mod pipeline;
pub mod planner;
mod router;
mod sequence_analysis;
#[cfg(test)]
mod session_reads_agreement_tests;
pub mod topology;
pub mod topology_builder;
pub mod trace;
#[cfg(test)]
mod trend_aggregate_tests;
mod types;

// Re-export public types
use std::borrow::Cow;
use std::sync::Arc;

pub use budget::{EvalBudget, MAX_VALUE_DEPTH};
use chrono::{DateTime, Duration, Utc};
// Re-export evaluator for use by other modules (e.g., SASE+)
pub use evaluator::eval_filter_expr;
#[doc(hidden)]
pub use output::Output;
use rustc_hash::{FxHashMap, FxHashSet};
use tracing::{info, warn};
// Re-export NamedPattern from types
pub use types::NamedPattern;
pub use types::{
    AggregatorState, EngineConfig, EngineMetrics, LossCounters, PartitionedAggregatorState,
    SinkBinding, SourceBinding, UserFunction, Waiting,
};
// Re-export internal types for use within the engine module
use types::{RuntimeOp, RuntimeSource, StreamDefinition, WindowType};
use varpulis_core::ast::{ConfigItem, Program, Stmt};
use varpulis_core::floats::Floats;
use varpulis_core::validate::support::{check_engine_support, EngineSupport};
use varpulis_core::validate::ValidationResult;
use varpulis_core::{time_range, Value};

use crate::event::{Event, SharedEvent};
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

/// How many events at most wait for a stream to read them
/// ([`Engine::set_max_waiting`]).
const DEFAULT_MAX_WAITING: usize = 10_000;

/// The main Varpulis engine
pub struct Engine {
    /// Whether it has begun to register a program: it runs one.
    loaded: bool,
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
    /// The streams that only filter, which a step reads its source through.
    through: Arc<evaluator::through::Through>,
    /// The types the program names that hold a `float`: what comes in, and
    /// what the program makes, is held to them.
    pub(super) floats: Arc<Floats>,
    /// The patterns the program writes for `regex_match`.
    written: Arc<evaluator::regex::Written>,
    /// What each evaluation of the program's expressions may spend.
    pub(super) eval_budget: EvalBudget,
    /// What each input event may spend across the evaluations it causes.
    pub(super) event_budget: EvalBudget,
    /// Source connector bindings from .from() declarations
    pub(super) source_bindings: Vec<SourceBinding>,
    /// Each `.to()` of the program, in the order written.
    pub(super) sinks: Vec<Arc<output::Route>>,
    /// The output events not taken yet (`take_collected_outputs`), each with
    /// the way it goes.
    pub(super) collected_outputs: Vec<Output>,
    /// Metrics
    pub(super) events_processed: u64,
    /// Events whose time fields gave no usable time
    /// ([`LossCounters::times_unreadable`]).
    pub(super) times_unreadable: u64,
    /// Events stamped more than a minute after they came
    /// ([`LossCounters::times_ahead`]).
    pub(super) times_ahead: u64,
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
    /// Events that go no further ([`LossCounters::calls_cut`]): those the
    /// output, or a side output, did not take because the copy they needed
    /// was past the bytes their input event had left, and those stopped on
    /// their way round a circle of streams ([`Self::max_chain_depth`]). The
    /// streams count their own.
    pub(super) events_cut: u64,
    pub(super) output_events_emitted: u64,
    /// Per-source watermark tracker for event-time processing
    pub(super) watermark_tracker: Option<PerSourceWatermarkTracker>,
    /// The clock of each input event type that a stream reads: the latest
    /// timestamp read of that type. Its first input event with a usable time
    /// starts it, even one that every stream of the type drops for coming
    /// too late.
    /// A time window closes once the clocks of the types feeding it have
    /// passed its end (plus the out-of-orderness its stream declares), on any
    /// event of those types, not only one that reaches the window.
    pub(super) source_clocks: FxHashMap<String, DateTime<Utc>>,
    /// For a live host: how long a source may send nothing before its event
    /// time moves on with the time that goes by (see [`Self::set_idle_grace`]).
    pub(super) idle_grace: Option<std::time::Duration>,
    /// The host's own clock, once something went by it: what says when an event
    /// came, under an idle grace, where the host does not.
    pub(super) host_clock: Option<dispatch::HostClock>,
    /// Per input event type, the latest event time read and the arrival of its
    /// last input event, one that every stream of the type drops included; kept
    /// only while an idle grace is set.
    pub(super) source_seen: FxHashMap<String, dispatch::Heard>,
    /// The same of the first input event read, whatever its type (after the
    /// restore of a snapshot that has no arrival, the latest time it had read,
    /// at the restore); kept only while an idle grace is set. A type that can
    /// cancel an absence, or match an event that an outer join keeps, and has
    /// not been read is quiet from then.
    pub(super) first_read: Option<dispatch::Heard>,
    /// The silence of a snapshot restored before an idle grace was set.
    pub(super) silence_kept: Option<Box<dispatch::SilenceKept>>,
    /// The types of the timers that the events fire
    /// ([`Self::timers_go_by_events`]).
    pub(super) never_silent: FxHashSet<String>,
    /// The clock of a type not read yet, once it has been quiet past the
    /// idle grace since [`Self::first_read`]: it releases the absences and the
    /// events of outer joins that type would hold back. None while it holds
    /// them.
    pub(super) unread_clock: Option<DateTime<Utc>>,
    /// The types whose first event came behind [`Self::unread_clock`], as what
    /// happened in a silence does at its end, each with that clock, until its
    /// own has passed it: their events are late by it ([`Self::late_by`]).
    pub(super) first_behind: FxHashMap<String, DateTime<Utc>>,
    /// The streams holding a time window or an absence, and the outer joins,
    /// that a pass closes, upstream first, with the types feeding them
    /// (`dispatch::WindowCloser`); `None` once the streams have changed,
    /// after a restore, and once a type that streams make gets a clock
    /// (`made_unclocked`). An input type is in it before it has a clock, and
    /// holds nothing back until then.
    pub(super) window_close_order: Option<Arc<[dispatch::WindowCloser]>>,
    /// The same of the streams that take turns, which no pass closes.
    pub(super) turns_close_order: Option<Arc<[dispatch::WindowCloser]>>,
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
    /// The types feeding the streams of the close order, each once, where
    /// a pass reads their clocks (`dispatch::WindowCloser`): worked out with
    /// the close order.
    pub(super) pass_sources: Vec<String>,
    /// The clock of each of `pass_sources`, read as a pass of several
    /// streams starts: no clock moves in a pass. Kept from one pass to the
    /// next so that a pass takes no allocation for them.
    pub(super) pass_clocks: Vec<Option<DateTime<Utc>>>,
    /// What reaches each stream that declares `.allowed_lateness()`, which
    /// its clock waits for (`dispatch::Upstream`); `None` once the streams
    /// have changed, after a restore, and once a type that streams make gets
    /// a clock (`made_unclocked`). An input type is in it before it has a
    /// clock, and holds nothing back until then.
    pub(super) lateness_sources: Option<Arc<FxHashMap<String, dispatch::Upstream>>>,
    /// What the runs of each pattern wait for at a step
    /// (`dispatch::StepInputs`); `None` once the streams have changed, after a
    /// restore, and once a type that streams make gets a clock
    /// (`made_unclocked`).
    pub(super) step_inputs: Option<dispatch::StepInputs>,
    /// The latest time of an event of each type that a step takes and that
    /// streams make with nothing to bound how far back they date it: its
    /// clock for that step (`dispatch::StepClock`).
    pub(super) made_type_clocks: FxHashMap<String, DateTime<Utc>>,
    /// The clock of the last input event's type before that event moved it:
    /// the first time there is when it had none.
    pub(super) clock_was: DateTime<Utc>,
    /// Whether a pattern can have a wait that is over later than its deadline
    /// says (`Engine::end_lateness`): one had one as it read an event, or a
    /// restore brought its runs back, since a pass found none.
    pub(super) late_waits: bool,
    /// The clocks that the pass or the turns in progress follow, as they
    /// stood before (`dispatch::StepTimes`). Empty between two of them.
    pub(super) moved: dispatch::Moved,
    /// The streams that take turns while events come, with what waits to be
    /// read (`dispatch::Turns`), when a stream of the program can have
    /// something to wait for: set at load.
    pub(super) turns: Option<Box<dispatch::Turns>>,
    /// How many items at most wait for a stream ([`Self::set_max_waiting`]).
    pub(super) max_waiting: usize,
    /// The types that an `event` declares: one that is the name of a stream
    /// comes from outside too.
    pub(super) declared: rustc_hash::FxHashSet<String>,
    /// What an event can make due itself, and which passes a batch may leave
    /// out (`dispatch::GateShape`): worked out with `window_close_order`, and
    /// forgotten with it and once a type is first read.
    pub(super) batch_gate_shape: Option<dispatch::GateShape>,
    /// The types that streams make, that a stream reads, and that
    /// `window_close_order`, `lateness_sources` or `step_inputs` left out for
    /// having no clock yet: the first event of one from outside with a usable
    /// time starts its clock, whether a stream reads that event or every
    /// stream of the type drops it for coming too late, and all three are
    /// worked out again with it.
    pub(super) made_unclocked: rustc_hash::FxHashSet<String>,
    /// What a stream declared with `.watermark(out_of_order: X)`: its windows
    /// close that much later on the clock.
    pub(super) window_out_of_order: FxHashMap<String, Duration>,
    /// Late data configurations per stream
    pub(super) late_data_configs: FxHashMap<String, types::LateDataConfig>,
    /// Shared Hamlet aggregators for multi-query optimization
    pub(super) shared_hamlet_aggregators:
        Vec<std::sync::Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    /// Registry for native Rust UDFs (scalar + aggregate)
    pub(super) udf_registry: UdfRegistry,
    /// Pipeline trace collector (zero-cost when disabled)
    pub(super) trace_collector: trace::TraceCollector,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("Engine");
        s.field("streams", &self.streams.keys().collect::<Vec<_>>())
            .field("functions", &self.functions.keys().collect::<Vec<_>>())
            .field("patterns", &self.patterns.keys().collect::<Vec<_>>())
            .field("configs", &self.configs.keys().collect::<Vec<_>>());
        s.field("events_processed", &self.events_processed)
            .field("output_events_emitted", &self.output_events_emitted)
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// An engine with no program loaded. It collects what the program
    /// outputs: [`Self::process_batch_sync_collect`] returns what its events
    /// give, and [`Self::take_collected_outputs`] what any other call gave.
    pub fn new_sync() -> Self {
        Self {
            loaded: false,
            streams: FxHashMap::default(),
            router: router::EventRouter::new(),
            functions: FxHashMap::default(),
            patterns: FxHashMap::default(),
            configs: FxHashMap::default(),
            variables: FxHashMap::default(),
            mutable_vars: FxHashSet::default(),
            through: Arc::default(),
            floats: Arc::default(),
            written: Arc::default(),
            eval_budget: EvalBudget::DEFAULT,
            event_budget: EvalBudget::EVENT_DEFAULT,
            source_bindings: Vec::new(),
            sinks: Vec::new(),
            collected_outputs: Vec::new(),
            events_processed: 0,
            output_events_emitted: 0,
            watermark_tracker: None,
            source_clocks: FxHashMap::default(),
            idle_grace: None,
            host_clock: None,
            source_seen: FxHashMap::default(),
            first_read: None,
            silence_kept: None,
            never_silent: FxHashSet::default(),
            unread_clock: None,
            first_behind: FxHashMap::default(),
            window_close_order: None,
            turns_close_order: None,
            batch_gate_shape: None,
            closes: Vec::new(),
            pass_times: Vec::new(),
            pass_closes: 0,
            pass_sources: Vec::new(),
            pass_clocks: Vec::new(),
            lateness_sources: None,
            step_inputs: None,
            made_type_clocks: FxHashMap::default(),
            clock_was: DateTime::<Utc>::MIN_UTC,
            late_waits: false,
            moved: dispatch::Moved::default(),
            turns: None,
            max_waiting: DEFAULT_MAX_WAITING,
            declared: rustc_hash::FxHashSet::default(),
            made_unclocked: rustc_hash::FxHashSet::default(),
            window_out_of_order: FxHashMap::default(),
            late_data_configs: FxHashMap::default(),
            shared_hamlet_aggregators: Vec::new(),
            udf_registry: UdfRegistry::new(),
            times_unreadable: 0,
            times_ahead: 0,
            latest_event_time: None,
            latest_event_time_by_type: FxHashMap::default(),
            late_events: 0,
            events_cut: 0,
            trace_collector: trace::TraceCollector::new(),
        }
    }

    /// [`Self::process_batch_sync`], returning what the events give: each
    /// event a `.to()` takes, once for each `.to()`, and the results that go
    /// by none.
    pub fn process_batch_sync_collect(
        &mut self,
        events: Vec<Event>,
    ) -> Result<Vec<Event>, error::EngineError> {
        let outputs = self.process_batch_sync_outputs(events)?;
        Ok(outputs.into_iter().map(Output::into_event).collect())
    }

    /// [`Self::process_batch_sync_collect`], each event with the stream that
    /// gives it and the `.to()` it goes by.
    #[doc(hidden)]
    pub fn process_batch_sync_outputs(
        &mut self,
        events: Vec<Event>,
    ) -> Result<Vec<Output>, error::EngineError> {
        self.collected_outputs.clear();
        self.process_batch_sync(events)?;
        Ok(self.take_outputs())
    }

    /// Enable or disable pipeline trace collection.
    ///
    /// When enabled, the engine records which streams each event is routed to,
    /// which operators pass or block the event, SASE pattern state, and emitted
    /// output events. Use [`drain_trace`](Self::drain_trace) to retrieve entries.
    pub fn set_trace_enabled(&mut self, enabled: bool) {
        self.trace_collector.set_enabled(enabled);
    }

    /// Drain all collected trace entries since the last drain.
    pub fn drain_trace(&mut self) -> Vec<trace::TraceEntry> {
        self.trace_collector.drain()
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

    /// Get source connector bindings from .from() declarations
    pub fn source_bindings(&self) -> &[SourceBinding] {
        &self.source_bindings
    }

    /// Sink connector bindings from every stream's `.to()` declarations, in
    /// the order the program writes them.
    ///
    /// The engine sends nothing itself: this list is for its host to prepare
    /// the connections. An event of [`Self::process_batch_sync_collect`]
    /// does not say which `.to()` took it; `varpulis-engine`'s `Program`
    /// gives each with its own.
    pub fn sink_bindings(&self) -> Vec<SinkBinding> {
        let sinks = self.sinks.iter().filter_map(|route| route.sink());
        sinks.cloned().collect()
    }

    /// Take the outputs collected since the last take, in sync-collect mode.
    ///
    /// [`Self::process_batch_sync_collect`] clears and returns the buffer for
    /// the events it processes; outputs produced by anything else — an
    /// end-of-input flush, a watermark — stay in the buffer until this is
    /// called. Without it those outputs were unreachable to an embedding host.
    pub fn take_collected_outputs(&mut self) -> Vec<Event> {
        let outputs = self.take_outputs().into_iter();
        outputs.map(Output::into_event).collect()
    }

    /// [`Self::take_collected_outputs`], each event with the stream that
    /// gives it and the `.to()` it goes by.
    #[doc(hidden)]
    pub fn take_outputs(&mut self) -> Vec<Output> {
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

    /// Add a programmatic filter to a stream using a closure, in front of
    /// its operations: the stream runs as with a `.where()` written first.
    ///
    /// Refused on a stream that a step of a pattern reads its events through
    /// (one that only filters): the pattern has its conditions from the load.
    /// Write the filter in the program there.
    pub fn add_filter<F>(&mut self, stream_name: &str, filter: F) -> Result<(), error::EngineError>
    where
        F: Fn(&Event) -> bool + Send + Sync + 'static,
    {
        let goes_through = |way: &types::Way| {
            let mut streams = self.through.way(way.through);
            streams.any(|stream| *stream.name == *stream_name)
        };
        let mut streams = self.streams.values();
        if let Some(reader) = streams.find(|stream| stream.ways.iter().any(goes_through)) {
            return Err(error::EngineError::Compilation(format!(
                "a step of stream '{}' reads its events through '{stream_name}', with the \
                 conditions the program gives it: write this one there, as a `.where()` of \
                 '{stream_name}'",
                reader.name
            )));
        }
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
    /// line and column of each error in `source`, and so is what the engine
    /// does not run: an `import` (E100), a `context` (E101), a `timer()` it
    /// cannot fire as written (E102), an `.enrich()` (E103) and an
    /// `.alert(webhook: ...)` (E104).
    ///
    /// An engine runs one program: once it has begun to register one, it
    /// refuses any other, which takes an engine of its own. A program that
    /// these checks refuse registers nothing, and another may be loaded after
    /// it.
    pub fn load_with_source(
        &mut self,
        source: &str,
        program: &Program,
    ) -> Result<(), error::EngineError> {
        let written = self.check(Some(source), program)?;
        Self::check_support(Some(source), program)?;
        self.load_program(&written)
    }

    /// [`Engine::load_with_source`] with no source text: an error names no
    /// position. It refuses a second program too.
    pub fn load(&mut self, program: &Program) -> Result<(), error::EngineError> {
        let written = self.check(None, program)?;
        Self::check_support(None, program)?;
        self.load_program(&written)
    }

    /// The error a load of `program` gives beside the constructs the engine
    /// does not run, for a host that has refused those in its own words
    /// ([`check_engine_support`]) and says what else is wrong. It takes the
    /// engine, so nothing runs a program that a load refuses.
    pub fn error_beside(mut self, program: &Program) -> Option<error::EngineError> {
        self.check(None, program)
            .and_then(|written| self.load_program(&written))
            .err()
    }

    /// Load without validating, in this crate's tests: a program that
    /// reaches the engine's own guards.
    #[cfg(test)]
    pub(crate) fn load_unchecked(&mut self, program: &Program) -> Result<(), error::EngineError> {
        self.load_program(program)
    }

    /// Refuse `program` when the validator refuses it, as `varpulis check`
    /// does, and log its warnings. Every load runs it.
    pub fn validate(source: Option<&str>, program: &Program) -> Result<(), error::EngineError> {
        Self::validate_hosted(
            source,
            program,
            &varpulis_core::validate::HostFunctions::default(),
        )
        .map(drop)
    }

    /// [`Self::validate`], with the aggregate functions registered on this
    /// engine from Rust taken as known. A second program is refused. Gives the
    /// program as it is loaded.
    fn check(
        &self,
        source: Option<&str>,
        program: &Program,
    ) -> Result<Program, error::EngineError> {
        if self.loaded {
            return Err(error::EngineError::Compilation(
                "an engine runs one program: make another engine for this one".to_string(),
            ));
        }
        Self::validate_hosted(source, program, &self.udf_registry.host_functions())
    }

    /// Refuse what the engine does not run, by the check its hosts run.
    fn check_support(source: Option<&str>, program: &Program) -> Result<(), error::EngineError> {
        let found = check_engine_support(program, EngineSupport::WITH_TIMERS);
        Self::refuse_errors(source, &found)
    }

    /// The errors of `found` as the error of a load, placed when there is a
    /// source.
    fn refuse_errors(
        source: Option<&str>,
        found: &ValidationResult,
    ) -> Result<(), error::EngineError> {
        if !found.has_errors() {
            return Ok(());
        }
        let refused = match source {
            Some(source) => found.format(source),
            None => found.format_unplaced(),
        };
        Err(error::EngineError::Compilation(
            refused.trim_end().to_string(),
        ))
    }

    fn validate_hosted(
        source: Option<&str>,
        program: &Program,
        host: &varpulis_core::validate::HostFunctions,
    ) -> Result<Program, error::EngineError> {
        let source_text = source.unwrap_or_default();
        let (validation, written) =
            varpulis_core::validate::validate_to_load(source_text, program, host);
        Self::refuse_errors(source, &validation)?;
        for warning in validation
            .diagnostics
            .iter()
            .filter(|d| d.severity == varpulis_core::validate::Severity::Warning)
        {
            warn!(target: VALIDATOR_LOG_TARGET, "{}", warning.message);
        }
        Ok(written)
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

    /// Makes the evaluations of an entry point, while the guards live, run
    /// under this engine's budget, with the types that hold a `float` and the
    /// patterns of its program.
    fn enter(
        &self,
    ) -> (
        budget::Entered,
        evaluator::EnteredTypes,
        evaluator::regex::Entered,
    ) {
        (
            budget::enter(self.eval_budget),
            evaluator::enter_types(&self.floats),
            evaluator::regex::enter(&self.written),
        )
    }

    fn load_program(&mut self, program: &Program) -> Result<(), error::EngineError> {
        Arc::make_mut(&mut self.written)
            .add(program)
            .map_err(error::EngineError::Compilation)?;
        let _running = self.enter();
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

        self.loaded = true;
        // Patterns and functions first: a stream reads a pattern declared
        // above or below it, as it reads a stream (syntax.md). Read in order,
        // a pattern declared below was taken as an event type that never
        // comes. An aggregate's expression takes the functions declared when
        // its stream compiles, so one declared below would have no value
        // there (H38).
        let mut declared = output::DeclaredTopics::default();
        let mut floats = Floats::clone(&self.floats);
        floats.add(program);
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
                    let mut user_fn = UserFunction {
                        name: name.clone(),
                        params: params
                            .iter()
                            .map(|p| (p.name.clone(), p.ty.clone()))
                            .collect(),
                        return_type: ret.clone(),
                        body: body.clone(),
                    };
                    let f = &mut user_fn;
                    floats.name_function(&mut f.params, &mut f.return_type, &mut f.body);
                    info!(
                        "Registered function: {}({} params)",
                        name,
                        user_fn.params.len()
                    );
                    self.functions.insert(name.clone(), user_fn);
                }
                // The connector is the host's: the engine opens none, and
                // reads the topic it declares, for the `.from()`s and the
                // `.to()`s that name none, above it or below.
                Stmt::ConnectorDecl { name, params, .. } => {
                    let topic = output::topic_of(params, None).map_err(|why| {
                        error::EngineError::Compilation(format!("connector '{name}': {why}"))
                    })?;
                    if let Some(topic) = topic {
                        declared.insert(name, topic);
                    }
                    info!("Registered connector: {name}");
                }
                _ => {}
            }
        }
        self.floats = Arc::new(floats);
        // The types each stream's results carry, as the validator reads
        // them.
        let results = varpulis_core::validate::results::stream_results(program);
        let named = varpulis_core::validate::results::Results::Name;
        let carried_names = varpulis_core::validate::join::carried_names(program);
        let around = compilation::Around {
            program,
            filters: varpulis_core::validate::filters::Filters::of(program, &self.floats),
            bodies: varpulis_core::validate::match_conditions::Bodies::of(program),
            carried_names: &carried_names,
            reads: varpulis_core::validate::join::Reads::of(program),
            topics: declared,
            read_whole: sequence_analysis::read_whole(program),
        };
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::StreamDecl {
                    name, source, ops, ..
                } => {
                    let given = results.get(name.as_str()).unwrap_or(&named);
                    self.register_stream(name, source, ops, given, &around)?;
                }
                Stmt::EventDecl { name, fields, .. } => {
                    info!(
                        "Registered event type: {} with {} fields",
                        name,
                        fields.len()
                    );
                    self.declared.insert(name.clone());
                }
                Stmt::Config { name, items } => {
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
                _ => {
                    tracing::debug!("Skipping statement: {:?}", stmt.node);
                }
            }
        }

        // A pattern compiled before a function was declared calls it too, and
        // asks a stream declared below it.
        self.install_step_evaluators(&around.filters);

        // Phase 2: Detect multi-query Hamlet sharing opportunities
        self.setup_hamlet_sharing();

        self.give_turns();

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

    // =========================================================================
    // Query / Introspection
    // =========================================================================

    /// What the engine has let go of without an error since it was built.
    /// See [`LossCounters`].
    pub fn loss_counters(&self) -> LossCounters {
        let mut c = LossCounters {
            times_unreadable: self.times_unreadable,
            times_ahead: self.times_ahead,
            late_events: self.late_events,
            calls_cut: self.events_cut,
            events_read_early: self.turns.as_ref().map_or(0, |turns| turns.read_early),
            ..LossCounters::default()
        };
        for stream in self.streams.values() {
            c.filters_without_value += stream.filters_without_value;
            c.calls_cut += stream.calls_cut;
            c.values_left_out += stream.values_left_out;
            c.outputs_without_topic += stream.outputs_without_topic;
            c.statements_without_value += stream.statements_without_value;
            if let Some(join) = &stream.join_buffer {
                c.filters_without_value += join.events_without_key();
                c.calls_cut += join.keys_cut();
                c.late_events += join.late_events();
                c.join_events_evicted += join.events_evicted();
            }
            if let Some(sase) = &stream.sase_engine {
                c.runs_dropped += sase.total_runs_dropped;
                c.runs_evicted += sase.total_runs_evicted;
                c.and_events_evicted += sase.total_and_events_evicted;
                c.filters_without_value += sase.total_events_without_value;
                c.closure_events_unasked += sase.total_closure_events_unasked;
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
    /// with the functions the program declares now, and its streams that only
    /// filter.
    fn install_step_evaluators(&mut self, filters: &varpulis_core::validate::filters::Filters<'_>) {
        let functions = std::sync::Arc::new(self.functions.clone());
        let through =
            evaluator::through::Through::new(filters, &self.streams, Arc::clone(&functions));
        self.through = Arc::new(through);
        for stream in self.streams.values_mut() {
            if let Some(sase) = &mut stream.sase_engine {
                sase.set_evaluator(std::sync::Arc::new(evaluator::ProgramExprEvaluator::new(
                    std::sync::Arc::clone(&functions),
                    std::sync::Arc::clone(&stream.step_aliases),
                    Arc::clone(&self.through),
                )));
            }
        }
    }

    /// What each evaluation of the program's expressions may spend: a
    /// `.where()`, the fields of an `.emit()` or of a `.select()`, a
    /// `.process()` call, a sequence step's condition, a top-level
    /// variable's initial value, the line `.print()` writes for an event,
    /// the text `.log()` writes, the topic a `.to()` computes for an event.
    /// [`EvalBudget::DEFAULT`] unless [`Self::set_eval_budget`] changed it.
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
    /// included, held until it is done. The matches it completes spend from it
    /// too, steps for good and bytes for as long as something holds them.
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
    /// absences complete at one deadline.
    pub fn set_event_budget(&mut self, budget: EvalBudget) {
        self.event_budget = budget;
    }

    /// The streams that have events to read, in the order they read: an
    /// event waits while a stream above can still give something before it.
    /// Empty when nothing waits.
    pub fn waiting(&self) -> Vec<Waiting> {
        let turns = self.turns.iter();
        turns.flat_map(|turns| self.waiting_in(turns)).collect()
    }

    /// How many events at most wait for a stream to read them
    /// ([`Self::set_max_waiting`]).
    pub const fn max_waiting(&self) -> usize {
        self.max_waiting
    }

    /// Set how many events at most wait for a stream to read them: 10 000
    /// unless changed. A stream reads what it is given in time order, so an
    /// event waits for what the streams above still have to give before it.
    /// Past `max`, the stream stops waiting: it reads what it has, then each
    /// event as it comes, until the clock of the type it waited for moves, or
    /// the outer join it waited for has let go of the event it held first. What
    /// it reads so counts in [`LossCounters::events_read_early`]. With 0, no
    /// event ever waits.
    pub fn set_max_waiting(&mut self, max: usize) {
        self.max_waiting = max;
        if let Some(turns) = &mut self.turns {
            turns.anew = true;
        }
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

    /// The interval, the initial delay and the event type of each `timer()`
    /// stream, in the order the program declares them: those due at one
    /// instant fire in it.
    pub fn get_timers(&self) -> Vec<(u64, Option<u64>, String)> {
        let mut timers = Vec::new();
        for stream in self.streams.values() {
            if let RuntimeSource::Timer(config) = &stream.source {
                let timer = (
                    config.interval_ns,
                    config.initial_delay_ns,
                    config.timer_event_type.clone(),
                );
                timers.push((stream.declared, timer));
            }
        }
        timers.sort_by_key(|(declared, _)| *declared);
        timers.into_iter().map(|(_, timer)| timer).collect()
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
    // Checkpointing
    // =========================================================================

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

            if let Some(window) = window_states.get_mut(name) {
                window.shape = self.window_written(stream);
            }

            if let Some(ref sase) = stream.sase_engine {
                sase_states.insert(name.clone(), sase.checkpoint());
            }

            if let Some(ref jb) = stream.join_buffer {
                let mut join = jb.checkpoint();
                join.shape = Some(self.join_written(jb));
                join_states.insert(name.clone(), join);
            }
        }

        let variables = self
            .variables
            .iter()
            .map(|(k, v)| (k.clone(), crate::persistence::value_to_ser(v)))
            .collect();

        let watermark_state = self.watermark_tracker.as_ref().map(|t| t.checkpoint());
        let waiting = self.turns.as_ref();
        let mut waiting = waiting.and_then(|turns| turns.checkpoint(&self.streams, &self.through));
        if !self.first_behind.is_empty() {
            let clocks = self.first_behind.iter();
            let clocks = clocks.map(|(ty, at)| (ty.clone(), time_range::nanos(*at)));
            waiting.get_or_insert_default().first_behind_ns = clocks.collect();
        }
        if let Some(silence) = self.silence_checkpoint() {
            waiting.get_or_insert_default().silence = Some(silence);
        }

        let mut cp = EngineCheckpoint {
            version: crate::persistence::CHECKPOINT_VERSION,
            window_states,
            sase_states,
            join_states,
            variables,
            events_processed: self.events_processed,
            output_events_emitted: self.output_events_emitted,
            watermark_state,
            // No operator keeps the first two since `.distinct()` and
            // `.limit()` were removed, and the engine reads no source; a
            // binary snapshot is positional, so the fields stay.
            distinct_states: std::collections::HashMap::new(),
            limit_states: std::collections::HashMap::new(),
            source_offsets: std::collections::HashMap::new(),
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
            made_type_clocks: self
                .made_type_clocks
                .iter()
                .map(|(event_type, at)| (event_type.clone(), time_range::nanos(*at)))
                .collect(),
            waiting,
        };
        // An engine that has no place for what waits, for what a run holds or
        // for what an outer join has still to give alone refuses to go on
        // without it, and reads the rest.
        cp.version = cp.version_needed();
        cp
    }

    /// Give each event that a pattern's run of `cp` holds as one of a stream
    /// that only filters the type it has at the source of that stream, where a
    /// step that names the stream takes it.
    fn read_at_the_source(&self, cp: &mut crate::persistence::EngineCheckpoint) {
        self.through.none_at_hand();
        let patterns = cp.sase_states.values_mut();
        for event in patterns.flat_map(crate::sase_persistence::held_events_mut) {
            if let Some(source) = self.type_behind(&event.event_type) {
                event.event_type = source.to_string();
            }
        }
    }

    /// The type of the events of the stream `name` at their source, if it
    /// only filters. A step that names it is compiled with that type.
    fn type_behind(&self, name: &str) -> Option<&str> {
        self.through.source(self.streams.get(name)?.declared)
    }

    /// Restore engine state from a checkpoint.
    ///
    /// What the checkpoint stands for replaces what the engine holds,
    /// whatever it did since: from there on, an engine that ran gives the
    /// same results, and adds the same to each count, as an engine just
    /// loaded and restored. A stream the checkpoint holds nothing of starts
    /// afresh. The checkpoint's variables replace those of the same name;
    /// the program changes none as it runs. What the host set stays: the
    /// budgets, the functions, the outputs not yet taken, the idle grace
    /// and the side outputs of late events. A pattern's counts of runs dropped
    /// and evicted and of steps out of order are the checkpoint's; the
    /// engine's other counts of what was lost go on from where they were. An
    /// event a pattern's run holds stamped outside the clocks' range, which a
    /// snapshot written before the engine read times only inside that range
    /// can hold, comes back with no usable time, at the latest time read of
    /// its type that the restored runs hold, else of any type they hold, else
    /// at the restore's time, and `times_unreadable` counts it, once however
    /// many runs hold it. Read live, it goes to the latest time the engine
    /// read of its type, else of any type, else to its arrival. The restore
    /// knows only the times the runs hold: where that time is in no run, or a
    /// run holds a later one read after the event, it places the event
    /// elsewhere.
    ///
    /// A checkpoint is put back whole, or refused before anything changes.
    /// One of a later version is refused; one that holds a list or a map
    /// nested past [`MAX_VALUE_DEPTH`] levels, with the error
    /// [`codec::serialize`](crate::codec::serialize) gives for it; one that
    /// files a partition under a key nested that deep; one that holds a match
    /// without an event that a step of it took; and one that holds what this
    /// program has no place for, as the events of a stream, of a window, of a
    /// join or of a step that it does not have ([`StoreError::Unfit`]). The
    /// part of a stream that holds nothing is put back where it fits, and left
    /// out elsewhere: the stream starts as one that is added does.
    ///
    /// [`StoreError::Unfit`]: crate::persistence::StoreError::Unfit
    pub fn restore_checkpoint(
        &mut self,
        cp: &crate::persistence::EngineCheckpoint,
    ) -> Result<(), crate::persistence::StoreError> {
        let mut migrated = cp.clone();
        migrated.validate_and_migrate()?;
        cp.check_partition_texts()?;
        cp.check_contents()?;
        // The runs it brings back answer to conditions of their steps.
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        self.read_at_the_source(&mut migrated);
        self.fit(&mut migrated, cp.version)?;
        // Nothing refuses from here on.
        let cp = &migrated;

        self.events_processed = cp.events_processed;
        self.output_events_emitted = cp.output_events_emitted;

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
                    // Filed by key as `Partitioned` restores its windows. A
                    // count window reads no time: its events alone, and the
                    // count since its last result for a sliding one.
                    RuntimeOp::PartitionedWindow(pw) => {
                        let (windows, without_key) = wcp.by_key(&pw.partition_key);
                        pw.without_key += without_key;
                        let windows = windows.into_iter().map(|(key, held)| {
                            let mut window = CountWindow::new(pw.window_size);
                            window.restore(&crate::persistence::WindowCheckpoint {
                                events: held.into_owned().events,
                                ..Default::default()
                            });
                            (key, window)
                        });
                        pw.windows = windows.filter(|(_, w)| w.current_count() > 0).collect();
                    }
                    RuntimeOp::PartitionedSlidingCountWindow(pw) => {
                        let (windows, without_key) = wcp.by_key(&pw.partition_key);
                        pw.without_key += without_key;
                        let mut in_no_result = 0;
                        let windows = windows.into_iter().map(|(key, held)| {
                            // The next result holds the next event too: it has no
                            // place for all that two windows can hold together.
                            if let Cow::Owned(both) = &held {
                                let more = (both.events.len() + 1).saturating_sub(pw.window_size);
                                in_no_result += more.min(both.since_emit.unwrap_or(0));
                            }
                            let mut window = SlidingCountWindow::new(pw.window_size, pw.slide_size);
                            window.restore(&crate::persistence::WindowCheckpoint {
                                since_emit: held.since_emit,
                                events: held.into_owned().events,
                                ..Default::default()
                            });
                            (key, window)
                        });
                        pw.windows = windows.collect();
                        if in_no_result > 0 {
                            warn!(
                                "stream '{name}': the snapshot holds two windows of one key, written \
                                 in two ways, with enough events for a result between them: at most \
                                 {in_no_result} of the events are in no result"
                            );
                        }
                    }
                    _ => {}
                }
            }

            if let Some(ref mut sase) = stream.sase_engine {
                match cp.sase_states.get(name) {
                    Some(scp) => {
                        crate::sase_persistence::restore_placing(sase, scp, &placement);
                    }
                    None => sase.restore(&crate::persistence::SaseCheckpoint::default()),
                }
            }

            if let Some(ref mut jb) = stream.join_buffer {
                jb.restore(cp.join_states.get(name).unwrap_or(&no_join));
            }
        }

        self.late_waits = true;

        match (&cp.watermark_state, &mut self.watermark_tracker) {
            (Some(wcp), tracker) => tracker
                .get_or_insert_with(PerSourceWatermarkTracker::new)
                .restore(wcp),
            (None, Some(tracker)) => {
                tracker.restore(&crate::persistence::WatermarkCheckpoint::default());
            }
            (None, None) => {}
        }

        // The types this program reads: a snapshot can hold the clock of
        // another.
        self.source_clocks = cp
            .source_clocks
            .iter()
            .filter(|(source, _)| self.router.get_routes(source).is_some())
            .map(|(source, ns)| (source.clone(), DateTime::from_timestamp_nanos(*ns)))
            .collect();
        // The readers of a type that streams make wait on the clock the
        // snapshot holds of it, or on none.
        self.forget_what_clocks_wait_for();
        // Silence goes on from the arrivals that the snapshot keeps, and
        // counts from the restore without them.
        self.restore_silence(cp.waiting.as_ref().and_then(|saved| saved.silence.as_ref()));
        let behind = cp.waiting.iter().flat_map(|saved| &saved.first_behind_ns);
        self.first_behind = behind
            .filter(|(source, _)| self.router.get_routes(source).is_some())
            .map(|(source, ns)| (source.clone(), DateTime::from_timestamp_nanos(*ns)))
            .collect();

        // Where an event with no usable time goes: the times the snapshot
        // had read, of the types this program reads. A snapshot written
        // before it kept them has neither; its source clocks stand in for
        // them: the latest time of each type.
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

        // Of the types this program reads too.
        self.made_type_clocks = cp
            .made_type_clocks
            .iter()
            .filter(|(event_type, _)| self.router.get_routes(event_type).is_some())
            .map(|(event_type, ns)| (event_type.clone(), DateTime::from_timestamp_nanos(*ns)))
            .collect();

        if let Some(turns) = &mut self.turns {
            turns.restore(cp.waiting.as_ref(), &self.streams, self.event_budget);
        }

        info!(
            "Engine restored: {} events processed, {} streams with state (schema v{})",
            cp.events_processed,
            cp.window_states.len() + cp.sase_states.len() + cp.join_states.len(),
            cp.version
        );

        Ok(())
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

    /// Close every window and absence the clocks of the event types feeding
    /// it have passed, and give alone each event of an outer join that they
    /// have passed, as [`Self::process_batch_sync`] does before each event:
    /// with an idle grace set, a quiet type's clock has moved on too, with the
    /// clock of the host: a reading of the wall clock, then the time that has
    /// gone by since, so that a wall clock that is set closes nothing.
    /// [`Self::tick_sync_at`] is the same at a time that the host tells. What is
    /// emitted is collected like the output of a batch.
    pub fn flush_watermark_sync(&mut self) -> Result<(), error::EngineError> {
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        if self.idle_grace.is_some() {
            let now = self.host_now();
            self.advance_quiet_sources(now);
        }
        self.close_windows_sync()
    }

    /// The same as [`Self::flush_end_of_input_sync`], kept for hosts that call
    /// it at the end of their input or at shutdown.
    pub fn flush_final_watermark_sync(&mut self) -> Result<(), error::EngineError> {
        self.flush_end_of_input_sync()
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
    /// clocks have passed completes: the end of the input takes the clocks of
    /// the types feeding a stream to the latest time read of them, or of the
    /// events and results its pattern reads, the results the end gives
    /// included. No `.watermark()` holds that back: nothing comes after the end
    /// of the input. A wait whose deadline is later stays open, and holds
    /// nothing back. An outer join gives alone each event left in no pair.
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
    /// others, among those due together upstream first, then as the program
    /// declares the streams, and what each gives breadth first through the
    /// streams below; but below a time window whose events go on, two closes
    /// of one instant can come the other way round.
    /// What a stream does through `.process()` with what it reads at the end
    /// happens as it reads, stream by stream, each in time order.
    ///
    /// A host whose input has no end does not call it: there, a window that
    /// has not closed is still filling. It is the last call of an input: the
    /// windows it closes may forget what they gave, and take an event fed
    /// after it that would have come late.
    pub fn flush_end_of_input_sync(&mut self) -> Result<(), error::EngineError> {
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        self.end_in_turns()
    }

    /// Set the side-output stream for a stream's late-data config.
    ///
    /// Beyond-lateness events routed there instead of being dropped. VPL
    /// cannot populate this yet (a `.side_output()` clause is a tracked
    /// follow-up); exposed so embedding hosts and tests can configure it.
    /// A stream with no `.allowed_lateness()` has no such config, nor has a
    /// join, which drops by itself what comes too late for it.
    pub fn set_late_data_side_output(&mut self, stream: &str, side_output: &str) {
        if let Some(cfg) = self.late_data_configs.get_mut(stream) {
            cfg.side_output_stream = Some(side_output.to_string());
        }
    }
}

/// A program the validator refuses (E020: `.not()` on a stream with no
/// sequence) and the engine's own load would take: each load path's test
/// shows it refused.
#[cfg(test)]
pub(crate) const REFUSED_BY_CHECK: &str = "stream S = A\n    .not(B)\n    .emit(x: x)\n";
