//! Unified pipeline execution for the Varpulis engine
//!
//! `execute_pipeline` runs a stream's operations from a given one: an
//! event from the first, a join's result, and what a window closes from
//! the operation after the window.

use std::io::Write as _;
use std::sync::Arc;

use indexmap::IndexMap;
use rustc_hash::{FxBuildHasher, FxHashMap};
use tracing::warn;
use varpulis_core::Value;

use super::budget::{InputId, Inputs};
use super::types::*;
use super::{evaluator, PROGRAM_LOG_TARGET};
use crate::event::{Event, SharedEvent};
use crate::sequence::SequenceContext;

/// PERF: Static empty variables map for read-only operations (avoids allocation per call)
static EMPTY_VARS: std::sync::LazyLock<FxHashMap<String, Value>> =
    std::sync::LazyLock::new(FxHashMap::default);

/// Reusable `Arc<str>` for the `_partition` field injected by the
/// partitioned aggregate dispatch arms. `Arc::from("_partition")` was
/// showing up in the flamegraph as a per-event allocation; interning
/// the Arc once saves an allocation per emitted aggregation result.
static PARTITION_FIELD_KEY: std::sync::LazyLock<Arc<str>> =
    std::sync::LazyLock::new(|| Arc::from("_partition"));

/// Reusable `Arc<str>` for the `AggregationResult` event-type name.
/// Every fused-op fire creates a fresh `Event` typed
/// `"AggregationResult"`; interning avoids the per-event `Arc::from`.
pub(super) static AGGREGATION_RESULT_TYPE: std::sync::LazyLock<Arc<str>> =
    std::sync::LazyLock::new(|| Arc::from("AggregationResult"));

/// Returns a reference to a shared empty variables map for read-only operations.
/// PERF: Avoids allocating a new HashMap for each expression evaluation.
#[inline]
fn empty_vars() -> &'static FxHashMap<String, Value> {
    &EMPTY_VARS
}

/// The levels of lists and maps a field may nest in the map a match builds
/// of an event for `first(alias)` and `last(alias)`: the map takes one, so
/// that no value the engine builds nests past
/// [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH).
const FIRST_LAST_ROOM: usize = crate::MAX_VALUE_DEPTH - 1;

/// The same for a map in `_events_{alias}`: the list and the map take two.
const EVENTS_ROOM: usize = crate::MAX_VALUE_DEPTH - 2;

/// Build the capped `_events_{alias}` array for a Kleene alias: one
/// `Value::Map` per captured event, truncated to at most `cap` elements, and
/// the fields its maps left out ([`event_map`], with [`EVENTS_ROOM`]).
///
/// Extracted from the `Sequence` arm so the cap is unit-testable: a Kleene
/// closure is bounded by SASE's `MAX_KLEENE_EVENTS` (20), which is far below
/// `crate::limits::MAX_ARRAY_ELEMENTS`, so the truncation cannot be exercised
/// end-to-end through the normal VPL path. The cap is a defensive backstop for
/// any code path that groups more entries under one alias.
fn build_events_array(events: &[&Event], cap: usize, wants_type: bool) -> (Vec<Value>, u64) {
    let mut left_out = 0;
    let maps = events
        .iter()
        .take(cap)
        .map(|ev| {
            let (map, left) = event_map(ev, true, wants_type, EVENTS_ROOM);
            left_out += left.fields;
            Value::Map(Box::new(map))
        })
        .collect();
    (maps, left_out)
}

/// The fields a map [`event_map`] built left out.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct LeftOut {
    /// How many.
    fields: u64,
    /// One of them is `timestamp`. A map built with `time` holds the
    /// event's time under that name, and leaves no such field out.
    timestamp: bool,
}

impl LeftOut {
    /// The fields to count for a map of `first(alias)` or `last(alias)`.
    /// `listed`: the event has a map in `_events_{alias}` too, which
    /// counted the fields it left out. That map leaves less room, so it
    /// leaves out every field this one does but `timestamp`, which it
    /// holds as the event's time.
    fn not_listed(self, listed: bool) -> u64 {
        if listed {
            u64::from(self.timestamp)
        } else {
            self.fields
        }
    }
}

// [`LeftOut::not_listed`] counts on it.
const _: () = assert!(EVENTS_ROOM < FIRST_LAST_ROOM);

/// A captured event's fields as a map, for `first(alias)`, `last(alias)` and
/// `alias[i]`; with `time`, its `timestamp` is the event's time (one clock),
/// whatever field of that name it carries, and with `ty` its `event_type`
/// the event's type.
///
/// A field nests at most `room` levels of lists and maps in the map, so that
/// the map, and a list that holds it, nest no deeper than a value the engine
/// holds. A field that would nest deeper is left out, as reading a field the
/// event lacks has no value, and counted in the [`LeftOut`] returned. Each
/// field is checked as it is copied: a scalar costs its clone.
fn event_map(
    ev: &Event,
    time: bool,
    ty: bool,
    room: usize,
) -> (IndexMap<Arc<str>, Value, FxBuildHasher>, LeftOut) {
    let mut map = IndexMap::with_capacity_and_hasher(ev.data.len() + 2, FxBuildHasher);
    let mut left = LeftOut::default();
    // The reserved field stays out (a map can reach an output): with
    // `time`, an absent `timestamp` says the time is unreadable.
    for (k, v) in &ev.data {
        if varpulis_core::event_time::is_reserved(k) {
            continue;
        }
        match cloned_within(v, room) {
            Some(value) => {
                map.insert(k.clone(), value);
            }
            // The event's time or type takes its place below.
            None if (time && &**k == "timestamp") || (ty && &**k == "event_type") => {
                map.insert(k.clone(), Value::Null);
            }
            None => {
                left.fields += 1;
                left.timestamp |= &**k == "timestamp";
            }
        }
    }
    if time {
        match ev.time_millis() {
            Some(ms) => {
                map.insert("timestamp".into(), Value::Int(ms));
            }
            None => {
                map.shift_remove("timestamp");
            }
        }
    }
    if ty {
        map.insert("event_type".into(), Value::str(&ev.event_type));
    }
    (map, left)
}

/// `value` cloned, in the same walk that checks it nests at most `room`
/// levels of lists and maps (a list of numbers is one). `None` when it nests
/// deeper: no level past `room + 1` is visited.
fn cloned_within(value: &Value, room: usize) -> Option<Value> {
    match value {
        Value::Array(items) => {
            let room = room.checked_sub(1)?;
            let mut copied = Vec::with_capacity(items.len());
            for item in items.iter() {
                copied.push(cloned_within(item, room)?);
            }
            Some(Value::array(copied))
        }
        Value::Map(entries) => {
            let room = room.checked_sub(1)?;
            let mut copied = IndexMap::with_capacity_and_hasher(entries.len(), FxBuildHasher);
            for (name, item) in entries.iter() {
                copied.insert(Arc::clone(name), cloned_within(item, room)?);
            }
            Some(Value::map(copied))
        }
        scalar => Some(scalar.clone()),
    }
}

/// `sum`, `avg`, `min` and `max` of a field over the events an alias took,
/// as the match event carries them for `sum(alias.field)` and the others.
/// One past the floats is not stored: the match carries finite floats
/// only. A read of one it does not carry, when it carries another of the
/// four, has no value.
fn insert_number_aggregates(seq_event: &mut Event, alias: &str, field: &str, vals: &[f64]) {
    if vals.is_empty() {
        return;
    }
    let sum: f64 = vals.iter().sum();
    let avg = sum / vals.len() as f64;
    let min = vals.iter().copied().fold(f64::INFINITY, f64::min);
    let max = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    for (name, value) in [("sum", sum), ("avg", avg), ("min", min), ("max", max)] {
        if let Some(value) = varpulis_core::arith::finite(value) {
            seq_event
                .data
                .insert(format!("_agg_{name}_{alias}_{field}").into(), value);
        }
    }
}

/// Flags indicating which operation types to skip during pipeline execution.
/// Different entry points (normal stream, join result, post-window) skip different ops.
#[derive(Default, Clone, Copy)]
pub struct SkipFlags {
    /// Skip non-partitioned Window ops (used by join processing - JoinBuffer handles windowing)
    pub window: bool,
    /// Skip Print/Log ops
    pub print_log: bool,
    /// Skip the ops of a sequence: Sequence, TrendAggregate and Forecast
    pub sequence: bool,
    /// Skip `.pattern()` ops
    pub matcher: bool,
    /// Skip WhereClosure ops (used by post-window processing)
    pub where_closure: bool,
    /// Skip all window-type ops (Window, PartitionedWindow, PartitionedSlidingCountWindow)
    pub all_windows: bool,
}

impl SkipFlags {
    /// No skipping - used for normal stream processing
    pub fn none() -> Self {
        Self::default()
    }

    /// For join result processing - skip non-partitioned windows and sequence/pattern ops
    #[allow(dead_code)]
    pub fn for_join() -> Self {
        Self {
            window: true,
            print_log: true,
            sequence: true,
            matcher: true,
            ..Default::default()
        }
    }

    /// For post-window processing - skip all windows, where closures and the
    /// ops of a sequence. A `.pattern()` runs on the window's events.
    #[allow(dead_code)]
    pub fn for_post_window() -> Self {
        Self {
            all_windows: true,
            where_closure: true,
            print_log: false, // print is allowed in post-window
            sequence: true,
            ..Default::default()
        }
    }
}

/// Execute operations `stream.operations[start_idx..]` on the given events (async version).
///
/// The one pipeline its callers share:
/// - `process_stream_with_functions` (start_idx = 0, SkipFlags::none())
/// - `process_join_result` (start_idx = 0, SkipFlags::for_join())
/// - `run_closed_async`, for what a window closes, on the clock or by a
///   sweep (start_idx = window_idx + 1, SkipFlags::for_post_window())
///
/// Requires async-runtime for `.to()` and `.enrich()` operations.
#[cfg(feature = "async-runtime")]
pub async fn execute_pipeline(
    stream: &mut StreamDefinition,
    initial_events: Vec<SharedEvent>,
    start_idx: usize,
    skip_flags: SkipFlags,
    functions: &FxHashMap<String, UserFunction>,
    sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
) -> Result<StreamProcessResult, super::error::EngineError> {
    execute_pipeline_by(
        stream,
        initial_events,
        None,
        start_idx,
        skip_flags,
        functions,
        sinks,
    )
    .await
}

/// [`execute_pipeline`] over a run of events of a batch-safe stream that
/// several input events caused: `owners` holds the input event of each
/// event, an index in `inputs`. Each op runs once on the run, and handles
/// each event under the meter of its input event (see
/// [`treats_events_one_by_one`]). A `.to()` sends the run as one batch. On
/// return, `owners` holds the input event of each output event, and
/// `emitted` that of each emitted event.
#[cfg(feature = "async-runtime")]
pub async fn execute_run(
    stream: &mut StreamDefinition,
    events: Vec<SharedEvent>,
    owners: &mut Vec<InputId>,
    emitted: &mut Vec<InputId>,
    inputs: &mut Inputs,
    functions: &FxHashMap<String, UserFunction>,
    sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
) -> Result<StreamProcessResult, super::error::EngineError> {
    execute_pipeline_by(
        stream,
        events,
        Some(RunOwners {
            owners,
            emitted,
            inputs,
        }),
        0,
        SkipFlags::none(),
        functions,
        sinks,
    )
    .await
}

/// The input events of a run's events (see [`execute_run`]).
#[cfg(feature = "async-runtime")]
struct RunOwners<'a> {
    owners: &'a mut Vec<InputId>,
    emitted: &'a mut Vec<InputId>,
    inputs: &'a mut Inputs,
}

#[cfg(feature = "async-runtime")]
impl RunOwners<'_> {
    /// The meters of the run's events, for one op.
    fn meters(&mut self) -> Meters<'_> {
        Meters::ByEvent {
            owners: self.owners,
            emitted: self.emitted,
            inputs: self.inputs,
        }
    }
}

/// [`execute_pipeline`], with the input event of each event when they are
/// several (see [`execute_run`]).
#[cfg(feature = "async-runtime")]
async fn execute_pipeline_by(
    stream: &mut StreamDefinition,
    initial_events: Vec<SharedEvent>,
    mut by_input: Option<RunOwners<'_>>,
    start_idx: usize,
    skip_flags: SkipFlags,
    functions: &FxHashMap<String, UserFunction>,
    sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
) -> Result<StreamProcessResult, super::error::EngineError> {
    // Store the raw event for the Forecast op (it needs to learn from every
    // event, even when the Sequence op clears current_events on non-match).
    if stream.pst_forecaster.is_some() {
        stream.last_raw_event = initial_events.first().cloned();
    }

    let mut current_events = initial_events;
    let mut emitted_events: Vec<SharedEvent> = Vec::new();
    let mut sink_events_sent: u64 = 0;
    let has_forecast = stream.pst_forecaster.is_some();
    // The time of the event that filled the count window `current_events`
    // came from, which the `.aggregate()` after it gives its result.
    let mut filled_at = None;

    // Iterate operations starting from start_idx
    for (idx, op) in (start_idx..).zip(&mut stream.operations[start_idx..]) {
        // Check skip flags
        if should_skip_op(op, skip_flags) {
            continue;
        }

        if current_events.len() > 1 && op.takes_one_at_a_time() {
            debug_assert!(by_input.is_none(), "a run reaches no such op");
            let mut all = StreamProcessResult {
                emitted_events,
                output_events: vec![],
                sink_events_sent,
            };
            for event in current_events {
                let one = execute_pipeline(stream, vec![event], idx, skip_flags, functions, sinks);
                all.take(Box::pin(one).await?);
            }
            return Ok(all);
        }

        // Every op but `.to()` and `.enrich()` runs without suspending, so
        // on this thread: count the evaluations it had cut, the values it
        // left out and the statements without a value it ran, whatever it
        // evaluated. Those two count their own, around each evaluation,
        // never across an `.await`: a topic runs no statement, a key may.
        let on_this_thread = !matches!(op, RuntimeOp::To(_) | RuntimeOp::Enrich(_));
        let cuts = evaluator::calls_cut();
        let left_out = evaluator::values_left_out();
        let statements = evaluator::statements_without_value();
        let mut meters = match &mut by_input {
            None => Meters::InForce,
            Some(run) => {
                debug_assert!(
                    treats_events_one_by_one(op),
                    "a run reaches only ops that treat its events one by one"
                );
                run.meters()
            }
        };
        execute_op(
            op,
            &stream.name_arc,
            &mut stream.sase_engine,
            &mut stream.hamlet_aggregator,
            &stream.shared_hamlet_ref,
            &mut stream.pst_forecaster,
            &stream.last_raw_event,
            &stream.enrichment,
            &mut current_events,
            &mut emitted_events,
            functions,
            sinks,
            &mut sink_events_sent,
            &mut stream.filters_without_value,
            &mut stream.values_left_out,
            &mut stream.statements_without_value,
            &mut stream.calls_cut,
            &mut meters,
            &mut filled_at,
        )
        .await?;
        if on_this_thread {
            stream.calls_cut += evaluator::calls_cut().saturating_sub(cuts);
            stream.values_left_out += evaluator::values_left_out().saturating_sub(left_out);
            stream.statements_without_value +=
                evaluator::statements_without_value().saturating_sub(statements);
        }

        // Don't exit early if the Forecast op hasn't run yet — it needs to
        // learn from every event even when Sequence produces no match.
        if current_events.is_empty() && !(has_forecast && matches!(op, RuntimeOp::Sequence(_))) {
            return Ok(StreamProcessResult {
                emitted_events,
                output_events: vec![],
                sink_events_sent,
            });
        }
    }

    // Rename event_type to stream name for downstream routing. The events
    // a `.process()` made keep the types their `emit` names.
    //
    // PERF: When emitted_events is non-empty, the dispatch loop
    // ignores output_events entirely (only emitted_events go to the
    // output channel, and output_events are NOT re-routed). The
    // rename does Arc::try_unwrap which deep-clones when refcount > 1
    // (always true after EmitExpr's `emitted_events.extend(Arc::clone)`).
    // Skipping it avoids one full Event clone per emitted event.
    let output_events = if !emitted_events.is_empty() || stream.keeps_types {
        // Caller ignores these — pass through without cloning.
        current_events
    } else {
        // Each copy comes off the bytes of its event's input event.
        let cuts = evaluator::calls_cut();
        let mut meters = by_input.as_mut().map_or(Meters::InForce, RunOwners::meters);
        let renamed = meters.filter_map_into(current_events, |e| renamed(e, &stream.name_arc));
        stream.calls_cut += evaluator::calls_cut() - cuts;
        renamed
    };

    Ok(StreamProcessResult {
        emitted_events,
        output_events,
        sink_events_sent,
    })
}

/// `event` passed on under the name of the stream, `name`: taken out of its
/// `Arc` when nothing else holds it, and copied otherwise, the copy held
/// until its input event is done (see [`evaluator::hold_copy`]). `None`
/// past the bytes that input event has left: the event goes no further,
/// and counts in `calls_cut`.
fn renamed(event: SharedEvent, name: &Arc<str>) -> Option<SharedEvent> {
    let mut owned = match Arc::try_unwrap(event) {
        Ok(owned) => owned,
        Err(shared) => copied(&shared)?,
    };
    owned.event_type = Arc::clone(name);
    Some(Arc::new(owned))
}

/// A copy of `event`, held until its input event is done (see
/// [`evaluator::hold_copy`]): `None`, counted in `calls_cut`, past the
/// bytes that input event has left.
pub(super) fn copied(event: &Event) -> Option<Event> {
    evaluator::hold_copy(event).then(|| event.clone())
}

/// A copy of `event` with the fields of `added`, as an `.enrich()` or a
/// `.score()` passes it on, held until its input event is done (see
/// [`evaluator::hold_copy_with`]): `None`, counted in `calls_cut`, past the
/// bytes that input event has left.
#[cfg_attr(
    not(any(feature = "async-runtime", feature = "onnx")),
    allow(dead_code)
)]
fn copied_with(event: &Event, added: Vec<(Arc<str>, Value)>) -> Option<Event> {
    if !evaluator::hold_copy_with(event, &added) {
        return None;
    }
    let mut copy = event.clone();
    for (name, value) in added {
        copy.data.insert(name, value);
    }
    Some(copy)
}

/// The fields a `.score()` adds to its event: each output of its model.
#[cfg(feature = "onnx")]
fn scores(predictions: Vec<(String, f64)>) -> Vec<(Arc<str>, Value)> {
    predictions
        .into_iter()
        .map(|(field, value)| (Arc::from(field), Value::Float(value)))
        .collect()
}

/// The fields an `.enrich()` adds to its event: those it looked up (or
/// its fallback for each), then its status and how long the lookup took.
#[cfg(feature = "async-runtime")]
fn enriched_fields<'n>(
    fields: impl Iterator<Item = (&'n String, Value)>,
    status: &str,
    latency_ms: i64,
) -> Vec<(Arc<str>, Value)> {
    let mut added: Vec<(Arc<str>, Value)> = fields
        .map(|(name, value)| (Arc::<str>::from(name.as_str()), value))
        .collect();
    added.push((Arc::from("enrich_status"), Value::str(status)));
    added.push((Arc::from("enrich_latency_ms"), Value::Int(latency_ms)));
    added
}

/// Whether `op` treats a batch exactly as a sequence of single events, each
/// under the meter of its input event: filters, projections, sinks and
/// logging. A stream whose ops all do takes a run of events that several
/// input events caused in one pass (see [`execute_run`]).
#[cfg(feature = "async-runtime")]
pub(crate) const fn treats_events_one_by_one(op: &RuntimeOp) -> bool {
    matches!(
        op,
        RuntimeOp::WhereExpr(_)
            | RuntimeOp::WhereClosure(_)
            | RuntimeOp::Emit(_)
            | RuntimeOp::EmitExpr(_)
            | RuntimeOp::Select(_)
            | RuntimeOp::To(_)
            | RuntimeOp::Print(_)
            | RuntimeOp::Log(_)
            | RuntimeOp::Alert(_)
    )
}

/// The meter each event an op handles is handled under: the one in force,
/// for the events of one input event, or, in a run that several input
/// events caused, the meter of each event's input event. `owners` holds the
/// input event of each event, an index in `inputs`, and follows the events
/// the op passes on; `emitted` holds that of each event emitted.
enum Meters<'a> {
    InForce,
    #[cfg_attr(not(feature = "async-runtime"), allow(dead_code))]
    ByEvent {
        owners: &'a mut Vec<InputId>,
        emitted: &'a mut Vec<InputId>,
        inputs: &'a mut Inputs,
    },
}

impl Meters<'_> {
    /// Handle the event at `index` under its input event's meter while the
    /// guard returned lives.
    fn lend(&mut self, index: usize) -> Option<super::budget::Lent<'_>> {
        match self {
            Self::InForce => None,
            Self::ByEvent { owners, inputs, .. } => inputs.lend(owners[index]),
        }
    }

    /// The events an op passes on are emitted too: their input events are
    /// those of the emitted events after the ones before.
    fn emit(&mut self) {
        if let Self::ByEvent {
            owners, emitted, ..
        } = self
        {
            emitted.extend_from_slice(owners);
        }
    }

    /// Keep the events that `keep` holds for, each judged under its meter.
    fn retain(
        &mut self,
        events: &mut Vec<SharedEvent>,
        mut keep: impl FnMut(&SharedEvent) -> bool,
    ) {
        match self {
            Self::InForce => events.retain(|event| keep(event)),
            Self::ByEvent { owners, inputs, .. } => {
                let mut kept = Vec::with_capacity(owners.len());
                let mut ids = owners.iter();
                events.retain(|event| {
                    let id = *ids.next().expect("an input event for each event");
                    let _input = inputs.lend(id);
                    let keeps = keep(event);
                    if keeps {
                        kept.push(id);
                    }
                    keeps
                });
                **owners = kept;
            }
        }
    }

    /// What `make` makes of each event, under its meter. An event it makes
    /// nothing of goes no further.
    fn filter_map(
        &mut self,
        events: &[SharedEvent],
        mut make: impl FnMut(&SharedEvent) -> Option<SharedEvent>,
    ) -> Vec<SharedEvent> {
        let mut made = Vec::with_capacity(events.len());
        match self {
            Self::InForce => made.extend(events.iter().filter_map(make)),
            Self::ByEvent { owners, inputs, .. } => {
                let mut kept = Vec::with_capacity(owners.len());
                for (event, &id) in events.iter().zip(owners.iter()) {
                    let _input = inputs.lend(id);
                    if let Some(event) = make(event) {
                        made.push(event);
                        kept.push(id);
                    }
                }
                **owners = kept;
            }
        }
        made
    }

    /// [`Self::filter_map`], taking each event.
    #[cfg(feature = "async-runtime")]
    fn filter_map_into(
        &mut self,
        events: Vec<SharedEvent>,
        mut make: impl FnMut(SharedEvent) -> Option<SharedEvent>,
    ) -> Vec<SharedEvent> {
        match self {
            Self::InForce => events.into_iter().filter_map(make).collect(),
            Self::ByEvent { owners, inputs, .. } => {
                let mut made = Vec::with_capacity(events.len());
                let mut kept = Vec::with_capacity(owners.len());
                for (event, &id) in events.into_iter().zip(owners.iter()) {
                    let _input = inputs.lend(id);
                    if let Some(event) = make(event) {
                        made.push(event);
                        kept.push(id);
                    }
                }
                **owners = kept;
                made
            }
        }
    }
}

/// Check if an operation should be skipped based on flags
const fn should_skip_op(op: &RuntimeOp, flags: SkipFlags) -> bool {
    match op {
        // Window skipping
        RuntimeOp::Window(_) => flags.window || flags.all_windows,
        RuntimeOp::PartitionedWindow(_) | RuntimeOp::PartitionedSlidingCountWindow(_) => {
            flags.all_windows
        }

        // Print/Log skipping
        RuntimeOp::Print(_) | RuntimeOp::Log(_) => flags.print_log,

        // Sequence/TrendAggregate/Forecast and .pattern() skipping
        RuntimeOp::Sequence(_) | RuntimeOp::TrendAggregate(_) | RuntimeOp::Forecast(_) => {
            flags.sequence
        }
        RuntimeOp::Pattern(_) => flags.matcher,

        // WhereClosure skipping
        RuntimeOp::WhereClosure(_) => flags.where_closure,

        // Other ops are never skipped by flags
        _ => false,
    }
}

/// Execute a single RuntimeOp on the current event batch (async version).
///
/// Handles `RuntimeOp::To` and `RuntimeOp::Enrich` (which require `.await`),
/// then delegates all other ops to [`execute_op_common`].
#[cfg(feature = "async-runtime")]
#[allow(clippy::too_many_arguments)]
async fn execute_op(
    op: &mut RuntimeOp,
    stream_name: &Arc<str>,
    sase_engine: &mut Option<crate::sase::SaseEngine>,
    hamlet_aggregator: &mut Option<crate::hamlet::HamletAggregator>,
    shared_hamlet_ref: &Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    pst_forecaster: &mut Option<crate::pst::PatternMarkovChain>,
    last_raw_event: &Option<SharedEvent>,
    enrichment: &Option<(
        Arc<dyn crate::enrichment::EnrichmentProvider>,
        Arc<crate::enrichment::EnrichmentCache>,
    )>,
    current_events: &mut Vec<SharedEvent>,
    emitted_events: &mut Vec<SharedEvent>,
    functions: &FxHashMap<String, UserFunction>,
    sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    sink_sent: &mut u64,
    filters_without_value: &mut u64,
    values_left_out: &mut u64,
    statements_without_value: &mut u64,
    calls_cut: &mut u64,
    meters: &mut Meters<'_>,
    filled_at: &mut Option<chrono::DateTime<chrono::Utc>>,
) -> Result<(), super::error::EngineError> {
    // Handle async-requiring ops here; everything else is sync.
    if let RuntimeOp::To(config) = op {
        if let Some(sink) = sinks.get(&config.sink_key) {
            match &config.topic {
                None | Some(super::types::TopicSpec::Static(_)) => {
                    // Static topic or no topic override — use send_batch (current path)
                    let batch_size = current_events.len() as u64;
                    let output = varpulis_core::event_time::output_batch(current_events);
                    let batch = output.as_deref().unwrap_or(current_events.as_slice());
                    if let Err(e) = sink.send_batch(batch).await {
                        warn!(
                            "Failed to send batch to connector '{}': {}",
                            config.connector_name, e
                        );
                    } else {
                        *sink_sent += batch_size;
                    }
                }
                Some(super::types::TopicSpec::Dynamic(expr)) => {
                    // Dynamic topic — evaluate expr per event, group by topic, send per-group
                    let mut groups: rustc_hash::FxHashMap<String, Vec<SharedEvent>> =
                        rustc_hash::FxHashMap::default();
                    let mut sent = 0u64;
                    for (i, event) in current_events.iter().enumerate() {
                        // Each topic is computed under its event's input
                        // event's meter.
                        let _input = meters.lend(i);
                        // A topic cut short, or without a value, is no
                        // topic: the event is not sent to this connector,
                        // and goes on down the stream. A topic is text: a
                        // string, or a number or a boolean as `to_string`
                        // writes it. Null, a list, a map, a timestamp and a
                        // duration give none, and are a topic without a
                        // value. The values the evaluation left out are
                        // counted here, on the thread that evaluated it,
                        // and so is a topic without a value, in
                        // `values_left_out`; a cut counts in `calls_cut`. A
                        // topic is a field or a concatenation of strings and
                        // fields: it calls no function, and runs no
                        // statement.
                        let left_out = evaluator::values_left_out();
                        let topic = evaluator::eval_unless_cut(
                            expr,
                            event.as_ref(),
                            SequenceContext::empty(),
                            functions,
                            empty_vars(),
                        );
                        *values_left_out += evaluator::values_left_out() - left_out;
                        let Ok(topic_val) = topic else {
                            *calls_cut += 1;
                            continue;
                        };
                        let Some(topic) = topic_val.as_ref().and_then(Value::key_text) else {
                            *values_left_out += 1;
                            continue;
                        };
                        sent += 1;
                        groups.entry(topic.into_owned()).or_default().push(
                            varpulis_core::event_time::output_copy(event)
                                .unwrap_or_else(|| Arc::clone(event)),
                        );
                    }
                    let total = sent;
                    let mut all_ok = true;
                    for (topic, events) in &groups {
                        if let Err(e) = sink.send_batch_to_topic(events, topic).await {
                            warn!(
                                "Failed to send batch to connector '{}' topic '{}': {}",
                                config.connector_name, topic, e
                            );
                            all_ok = false;
                        }
                    }
                    if all_ok {
                        *sink_sent += total;
                    }
                }
            }
        } else {
            warn!("Connector '{}' not found for .to()", config.connector_name);
        }
        return Ok(());
    }

    if let RuntimeOp::Enrich(config) = op {
        if let Some((provider, cache)) = enrichment {
            let timeout_duration = std::time::Duration::from_nanos(config.timeout_ns);
            let mut enriched = Vec::new();

            for event in current_events.drain(..) {
                let start = std::time::Instant::now();

                // Evaluate key expression. A key cut short is no key: the
                // event is dropped. The values the evaluation left out and
                // the statements without a value it ran are counted here,
                // on the thread that evaluated it.
                let left_out = evaluator::values_left_out();
                let statements = evaluator::statements_without_value();
                let key = evaluator::eval_unless_cut(
                    &config.key_expr,
                    event.as_ref(),
                    SequenceContext::empty(),
                    functions,
                    empty_vars(),
                );
                *values_left_out += evaluator::values_left_out() - left_out;
                *statements_without_value += evaluator::statements_without_value() - statements;
                let Ok(key_value) = key else {
                    *calls_cut += 1;
                    continue;
                };

                // Each event an `.enrich()` passes on is a copy of its own,
                // held until its input event is done: past the bytes that
                // input event has left, it goes no further, counted in
                // `calls_cut`.
                let mut pass_on = |added: Vec<(Arc<str>, Value)>| match copied_with(&event, added) {
                    Some(enriched_event) => enriched.push(Arc::new(enriched_event)),
                    None => *calls_cut += 1,
                };

                // A key without a value is no key either: nothing is looked
                // up or cached, and the event goes on as after a failed
                // lookup, with the fallback or not at all. A key is text, as
                // a topic is: null, a list, a map, a timestamp and a
                // duration give none, and are a key without a value. The
                // key counts in `values_left_out`.
                let key = key_value
                    .as_ref()
                    .and_then(|value| Some((value, value.key_text()?)));
                let Some((key_value, key_text)) = key else {
                    *values_left_out += 1;
                    if let Some(ref fallback) = config.fallback {
                        pass_on(enriched_fields(
                            config.fields.iter().map(|name| (name, fallback.clone())),
                            "error",
                            0,
                        ));
                    }
                    continue;
                };

                // The key is its text: two values that give the same text
                // are one key, looked up and cached once.
                let cache_key = format!("{}:{key_text}", config.connector_name);

                // Check cache first
                if let Some(cached_fields) = cache.get(&cache_key) {
                    pass_on(enriched_fields(
                        cached_fields
                            .iter()
                            .map(|(name, value)| (name, value.clone())),
                        "cached",
                        0,
                    ));
                    continue;
                }

                // Perform async lookup with timeout
                let lookup_result = tokio::time::timeout(
                    timeout_duration,
                    provider.lookup(key_value, &config.fields),
                )
                .await;

                let elapsed_ms = start.elapsed().as_millis() as i64;

                match lookup_result {
                    Ok(Ok(result)) => {
                        // Cache the result
                        cache.insert(cache_key, result.fields.clone());

                        pass_on(enriched_fields(
                            result
                                .fields
                                .iter()
                                .map(|(name, value)| (name, value.clone())),
                            "ok",
                            elapsed_ms,
                        ));
                    }
                    Ok(Err(e)) => {
                        // Lookup failed — apply fallback or skip
                        if let Some(ref fallback) = config.fallback {
                            pass_on(enriched_fields(
                                config.fields.iter().map(|name| (name, fallback.clone())),
                                "error",
                                elapsed_ms,
                            ));
                        } else {
                            warn!(
                                "Enrichment failed for stream '{}': {} (event skipped)",
                                stream_name, e
                            );
                        }
                    }
                    Err(_timeout) => {
                        // Timeout — apply fallback or skip
                        if let Some(ref fallback) = config.fallback {
                            pass_on(enriched_fields(
                                config.fields.iter().map(|name| (name, fallback.clone())),
                                "timeout",
                                elapsed_ms,
                            ));
                        } else {
                            warn!(
                                "Enrichment timeout for stream '{}' after {}ms (event skipped)",
                                stream_name, elapsed_ms
                            );
                        }
                    }
                }
            }
            *current_events = enriched;
        } else {
            warn!(
                "No enrichment provider configured for stream '{}'",
                stream_name
            );
        }
        return Ok(());
    }

    // Handle alert webhook (async fire-and-forget)
    if let RuntimeOp::Alert(config) = op {
        for (i, event) in current_events.iter().enumerate() {
            let _input = meters.lend(i);
            // A message cut is not sent, and counts in `calls_cut`.
            let Some(message) = evaluator::alert_message(config.message_template.as_deref(), event)
            else {
                continue;
            };

            if let Some(ref url) = config.webhook_url {
                let url = url.clone();
                let msg = message.clone();
                let stream = stream_name.to_string();
                tokio::spawn(async move {
                    let client = reqwest::Client::new();
                    let payload = serde_json::json!({
                        "text": msg,
                        "event_type": "alert",
                        "stream": stream,
                    });
                    if let Err(e) = client.post(&url).json(&payload).send().await {
                        tracing::warn!("Alert webhook failed: {e}");
                    }
                });
            } else {
                let message = evaluator::OneLine(message);
                tracing::info!(target: PROGRAM_LOG_TARGET, stream = %stream_name, "Alert: {message}");
            }
        }
        // Events continue downstream (not consumed)
        return Ok(());
    }

    execute_op_common(
        op,
        stream_name,
        sase_engine,
        hamlet_aggregator,
        shared_hamlet_ref,
        pst_forecaster,
        last_raw_event,
        current_events,
        emitted_events,
        functions,
        filters_without_value,
        values_left_out,
        meters,
        filled_at,
    )
}

/// The event a completed match becomes. `timestamp` is the time of the
/// event that completed it. A match that time completed (an absence whose
/// deadline passed, a closure whose `within` ended it) is dated at that
/// deadline instead, whichever clock passed it and however late. The match
/// is at the latest of that time and its events' times, so it is never
/// dated before an event it holds, which an event that arrives late can be.
/// `time_unreadable`: the event that completed it had no usable time. The
/// match event has none either then, nor when one of its events has none:
/// the `within` judged that event on the time it was given, a guess.
///
/// `left_out` counts the fields the maps of the match's events left out
/// ([`event_map`]): a field once for each event the match took, when a map
/// the match builds of that event leaves it out.
pub(super) fn sequence_match_event(
    stream_name: &Arc<str>,
    seq_cfg: &SequenceMatchConfig,
    match_result: &crate::sase::MatchResult,
    timestamp: chrono::DateTime<chrono::Utc>,
    time_unreadable: bool,
    left_out: &mut u64,
) -> SharedEvent {
    let mut seq_event = Event::new("SequenceMatch");
    let (timestamp, time_unreadable) = match match_result.completed_at {
        Some(deadline) => (deadline, false),
        None => (timestamp, time_unreadable),
    };
    seq_event.timestamp = match_result
        .stack
        .iter()
        .map(|entry| entry.event.timestamp)
        .fold(timestamp, std::cmp::max);
    let time_unreadable = time_unreadable
        || match_result
            .stack
            .iter()
            .any(|entry| entry.event.time_unreadable());
    if time_unreadable {
        varpulis_core::event_time::stamp(
            &mut seq_event,
            varpulis_core::event_time::EventTime::Unreadable,
        );
    }
    seq_event
        .data
        .insert("stream".into(), Value::str(stream_name.as_ref()));
    let match_count = match_result.stack.len() as i64;

    // Compute duration from event timestamps (not wall-clock): none when
    // either end has no usable time.
    let event_duration_ms = match (match_result.stack.first(), match_result.stack.last()) {
        (Some(first), Some(last)) => {
            (!first.event.time_unreadable() && !last.event.time_unreadable()).then(|| {
                (last.event.timestamp - first.event.timestamp)
                    .num_milliseconds()
                    .max(0)
            })
        }
        _ => Some(0),
    };

    if let Some(ms) = event_duration_ms {
        seq_event
            .data
            .insert("match_duration_ms".into(), Value::Int(ms));
    }
    seq_event
        .data
        .insert("match_count".into(), Value::Int(match_count));

    // A Kleene closure that hit its event cap dropped
    // matching events on the floor. Say so on the match
    // itself: `count(alias)` and `_count_{alias}` below are
    // then visibly a floor, not the truth. Absent — as it is
    // for every match that was not truncated — nothing
    // changes.
    if match_result.kleene_truncated > 0 {
        seq_event.data.insert(
            "_kleene_truncated".into(),
            Value::Int(i64::from(match_result.kleene_truncated)),
        );
    }

    // A different truncation, and one that used to happen
    // in silence: the enumeration stopped at its result cap
    // with combinations still unexplored, so these matches
    // are the first N of an unknown number rather than all
    // of them. Absent when the enumeration completed.
    if match_result.enumeration_truncated {
        seq_event
            .data
            .insert("_enumeration_truncated".into(), Value::Bool(true));
    }

    // match_rate: events per second (based on event timestamps), none
    // without a duration
    let duration_secs = event_duration_ms.map_or(0.0, |ms| ms as f64 / 1000.0);
    if duration_secs > 0.0 {
        seq_event.data.insert(
            "match_rate".into(),
            Value::Float(match_count as f64 / duration_secs),
        );
    }

    // Group stack entries by alias for Kleene aggregates. A closure written
    // without an alias has one only inside the engine, which no program reads.
    let mut alias_events: FxHashMap<&str, Vec<&Event>> = FxHashMap::default();
    for entry in &match_result.stack {
        if let Some(alias) = entry
            .alias
            .as_deref()
            .filter(|a| !crate::sase::is_unnamed_closure(a))
        {
            alias_events
                .entry(alias)
                .or_default()
                .push(entry.event.as_ref());
        }
    }

    // For each alias group, inject first/last maps and aggregates
    for (alias, events) in &alias_events {
        let count = events.len();
        // `alias.timestamp` and its kin read the event's time (one clock).
        let wants_time = seq_cfg.all_timestamps || seq_cfg.timestamp_aliases.contains(*alias);
        // `alias.event_type` and its kin read the event's type.
        let wants_type = seq_cfg.all_timestamps || seq_cfg.event_type_aliases.contains(*alias);
        seq_event
            .data
            .insert(format!("_count_{alias}").into(), Value::Int(count as i64));

        // How many of the events have a map in `_events_{alias}`.
        let mut listed = 0;
        // _events_alias: Value::Array of Value::Map (one map
        // per captured event). The evaluator reads it only for
        // positional access (`alias[i]`) and `collect(alias…)`,
        // so build it only when the compile-time analysis found
        // this alias referenced that way. Building it for every
        // match is O(events) memory per match and O(events²)
        // over a Kleene run — the OOM this gate prevents.
        if seq_cfg.aliases_needing_events.contains(*alias) {
            // Cap the materialized array so a runaway Kleene
            // closure cannot allocate without bound. The true
            // count is still reported via `_count_{alias}`;
            // only positional access / collect is truncated.
            let cap = crate::limits::MAX_ARRAY_ELEMENTS;
            if count > cap {
                tracing::warn!(
                    alias = %alias,
                    count,
                    cap,
                    "Kleene alias captured more events than the per-match \
                     array cap; positional access / collect(...) is truncated \
                     to the cap (the _count_ field still reports the true count)"
                );
            }
            let (maps, left) = build_events_array(events, cap, wants_type);
            listed = maps.len();
            *left_out += left;
            seq_event
                .data
                .insert(format!("_events_{alias}").into(), Value::array(maps));
        }

        // first(alias) and last(alias) as Value::Map (cheap:
        // one map each) — always built.
        // A field they leave out counts once for its event: not again
        // when the event's map in `_events_{alias}` counted it.
        if let Some(first_ev) = events.first() {
            let (map, left) = event_map(first_ev, wants_time, wants_type, FIRST_LAST_ROOM);
            *left_out += left.not_listed(listed > 0);
            seq_event
                .data
                .insert(format!("_first_{alias}").into(), Value::Map(Box::new(map)));
        }
        if let Some(last_ev) = events.last() {
            let (map, left) = event_map(last_ev, wants_time, wants_type, FIRST_LAST_ROOM);
            // One event is the first and the last: its fields count once.
            if count > 1 {
                *left_out += left.not_listed(listed == count);
            }
            seq_event
                .data
                .insert(format!("_last_{alias}").into(), Value::Map(Box::new(map)));
        }

        // Numeric aggregates (sum/avg/min/max) and the distinct
        // count are read only by
        // `sum|avg|min|max|distinct_count(alias.field)`, so
        // build them only when the compile-time analysis found
        // this alias referenced that way. The all_fields +
        // per-field loop is itself O(events) per match, so
        // skipping it removes a big part of the O(events²).
        if seq_cfg.aliases_needing_aggs.contains(*alias) {
            // Collect all unique field names across events
            let mut all_fields: Vec<Arc<str>> = Vec::new();
            for ev in events {
                for (k, _) in &ev.data {
                    if varpulis_core::event_time::is_reserved(k) {
                        continue;
                    }
                    if !all_fields.iter().any(|f| f == k) {
                        all_fields.push(k.clone());
                    }
                }
            }

            // Pre-compute aggregates for each field. `timestamp` is the
            // event's time (one clock), computed below.
            for field in &all_fields {
                if &**field == "timestamp" {
                    continue;
                }
                // Numeric aggregates (sum, avg, min, max), over the
                // numbers of the field, as a window reads them: an event
                // without it, or with null, is passed over, and one where
                // it holds something else (a string, NaN) is skipped, and
                // counted when an aggregate is read (M22). A NaN made the
                // sum NaN.
                let mut skipped = 0i64;
                let numeric_vals: Vec<f64> = events
                    .iter()
                    .filter_map(|ev| match ev.get(field.as_ref())? {
                        Value::Null => None,
                        value => {
                            let number = value.as_float().filter(|f| !f.is_nan());
                            skipped += i64::from(number.is_none());
                            number
                        }
                    })
                    .collect();

                insert_number_aggregates(&mut seq_event, alias, field, &numeric_vals);
                if skipped > 0 {
                    seq_event.data.insert(
                        format!("_agg_skipped_{alias}_{field}").into(),
                        Value::Int(skipped),
                    );
                }

                // Distinct count (works for all value types).
                // `Value` implements a consistent `Hash + Eq`
                // (NaN==NaN, -0.0==0.0), so borrow each value
                // into a `HashSet<&Value>` rather than
                // allocating a `format!("{v:?}")` String per
                // value.
                let mut distinct: std::collections::HashSet<&Value> =
                    std::collections::HashSet::new();
                for ev in events {
                    if let Some(v) = ev.get(field.as_ref()) {
                        distinct.insert(v);
                    }
                }
                seq_event.data.insert(
                    format!("_agg_distinct_{alias}_{field}").into(),
                    Value::Int(distinct.len() as i64),
                );
            }
            // One event without a usable time leaves them without a value.
            let times = wants_time
                .then(|| {
                    events
                        .iter()
                        .map(|ev| ev.time_millis())
                        .collect::<Option<Vec<i64>>>()
                })
                .flatten();
            if let Some(times) = times {
                let as_floats: Vec<f64> = times.iter().map(|t| *t as f64).collect();
                insert_number_aggregates(&mut seq_event, alias, "timestamp", &as_floats);
                let distinct: rustc_hash::FxHashSet<i64> = times.into_iter().collect();
                seq_event.data.insert(
                    format!("_agg_distinct_{alias}_timestamp").into(),
                    Value::Int(distinct.len() as i64),
                );
            }
        }
    }

    // Flatten captured events (backward-compatible alias_field access)
    for (alias, captured) in &match_result.captured {
        if crate::sase::is_unnamed_closure(alias) {
            continue;
        }
        for (k, v) in &captured.data {
            if varpulis_core::event_time::is_reserved(k) {
                continue;
            }
            seq_event
                .data
                .insert(format!("{alias}_{k}").into(), v.clone());
        }
        // `alias.timestamp` is the event's time (one clock), whatever field
        // of that name the event carries. Built for the aliases the stream
        // reads that way, and for every alias when the match event goes on
        // as it is: a string key per alias per match is not free.
        if seq_cfg.all_timestamps || seq_cfg.timestamp_aliases.contains(alias.as_str()) {
            let key: Arc<str> = format!("{alias}_timestamp").into();
            match captured.time_millis() {
                Some(ms) => {
                    seq_event.data.insert(key, Value::Int(ms));
                }
                None => {
                    seq_event.data.shift_remove(&key);
                }
            }
        }
        // `alias.event_type` is the event's type, whatever field of that
        // name it carries.
        if seq_cfg.all_timestamps || seq_cfg.event_type_aliases.contains(alias.as_str()) {
            seq_event.data.insert(
                format!("{alias}_event_type").into(),
                Value::str(&captured.event_type),
            );
        }
    }
    Arc::new(seq_event)
}

/// Shared implementation of all RuntimeOps except `To` (which requires async).
///
/// Used by both the async [`execute_op`] and the sync [`execute_op_sync`].
#[allow(clippy::too_many_arguments)]
fn execute_op_common(
    op: &mut RuntimeOp,
    stream_name: &Arc<str>,
    sase_engine: &mut Option<crate::sase::SaseEngine>,
    hamlet_aggregator: &mut Option<crate::hamlet::HamletAggregator>,
    shared_hamlet_ref: &Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    pst_forecaster: &mut Option<crate::pst::PatternMarkovChain>,
    last_raw_event: &Option<SharedEvent>,
    current_events: &mut Vec<SharedEvent>,
    emitted_events: &mut Vec<SharedEvent>,
    functions: &FxHashMap<String, UserFunction>,
    filters_without_value: &mut u64,
    values_left_out: &mut u64,
    meters: &mut Meters<'_>,
    filled_at: &mut Option<chrono::DateTime<chrono::Utc>>,
) -> Result<(), super::error::EngineError> {
    match op {
        RuntimeOp::WhereClosure(predicate) => {
            meters.retain(current_events, |e| predicate(e));
        }

        // A `.having()` filters the aggregate's results as a `.where()` does,
        // and counts a condition without a value the same way.
        RuntimeOp::WhereExpr(expr) | RuntimeOp::Having(expr) => {
            let mut without_value = 0u64;
            meters.retain(current_events, |e| {
                let (keep, no_value) = evaluator::filter_verdict(
                    expr,
                    e.as_ref(),
                    SequenceContext::empty(),
                    functions,
                    empty_vars(),
                );
                if no_value {
                    without_value += 1;
                }
                keep
            });
            *filters_without_value += without_value;
        }

        RuntimeOp::Window(window) => {
            // A time window only takes its events: the clock closes it (see
            // `Engine::close_windows_sync`), and a late event is counted
            // there. A count window gives its result on its last event, the
            // one that filled it, whose time its `.aggregate()` gives.
            let mut window_results = Vec::new();
            for event in current_events.drain(..) {
                match window {
                    WindowType::Tumbling(w) => {
                        w.add_shared(event);
                    }
                    WindowType::Sliding(w) => {
                        w.add_shared(event);
                    }
                    WindowType::Session(w) => {
                        w.add_shared(event);
                    }
                    WindowType::PartitionedTumbling(w) => {
                        w.add_shared(event);
                    }
                    WindowType::PartitionedSliding(w) => {
                        w.add_shared(event);
                    }
                    WindowType::PartitionedSession(w) => {
                        w.add_shared(event);
                    }
                    WindowType::Count(w) => {
                        let at = event.timestamp;
                        if let Some(completed) = w.add_shared(event) {
                            window_results.extend(completed);
                            *filled_at = Some(at);
                        }
                    }
                    WindowType::SlidingCount(w) => {
                        let at = event.timestamp;
                        if let Some(window_events) = w.add_shared(event) {
                            window_results.extend(window_events);
                            *filled_at = Some(at);
                        }
                    }
                }
            }
            *current_events = window_results;
        }

        RuntimeOp::PartitionedWindow(state) => {
            let mut window_results = Vec::new();
            for event in current_events.drain(..) {
                let at = event.timestamp;
                if let Some(completed) = state.add(event) {
                    window_results.extend(completed);
                    *filled_at = Some(at);
                }
            }
            *current_events = window_results;
        }

        RuntimeOp::PartitionedSlidingCountWindow(state) => {
            let mut window_results = Vec::new();
            for event in current_events.drain(..) {
                let at = event.timestamp;
                if let Some(completed) = state.add(event) {
                    window_results.extend(completed);
                    *filled_at = Some(at);
                }
            }
            *current_events = window_results;
        }

        RuntimeOp::Aggregate(state) => {
            // The result of a time window carries the window's last instant,
            // which its close leaves on the state while it runs, and that of
            // a count window the time of the event that filled it, whatever
            // events reach the aggregate; any other, the time of its last
            // event.
            let ts = state
                .last_instant
                .or(*filled_at)
                .or_else(|| current_events.last().map(|e| e.timestamp));

            // Phase 3a: `AggregatorState` owns a persistent `SchemaCache`
            // and dispatches between the row path and a single-group
            // columnar path driven by `NonPartitionedColumnarAggregator`.
            let result = state.apply(current_events);

            // Pre-size the IndexMap to the exact alias count so insert_full
            // doesn't rehash/grow, and use with_capacity_at to skip the
            // wasted Utc::now() syscall that `Event::new()` performs.
            let mut agg_event = match ts {
                Some(ts) => {
                    Event::with_capacity_at(AGGREGATION_RESULT_TYPE.clone(), result.len(), ts)
                }
                None => Event::with_capacity(AGGREGATION_RESULT_TYPE.clone(), result.len()),
            };
            for (key, value) in result {
                agg_event.data.insert(key.into(), value);
            }
            *current_events = vec![Arc::new(agg_event)];
        }

        RuntimeOp::PartitionedAggregate(state) => {
            // As for `.aggregate()`: a time window's last instant, a count
            // window's last event, else the time of the last event.
            let ts = state
                .last_instant
                .or(*filled_at)
                .or_else(|| current_events.last().map(|e| e.timestamp));
            let results = state.apply(current_events);
            // Each result carries its key under the key field's own name, as
            // `.emit(<field>: <field>)` reads it, and under `_partition`. An
            // aggregate of the same name wins.
            let key_field = Arc::clone(&state.key_field);
            *current_events = results
                .into_iter()
                .map(|(partition_key, result)| {
                    // `+ 2` for the key fields injected below.
                    let cap = result.len() + 2;
                    let mut agg_event = match ts {
                        Some(ts) => {
                            Event::with_capacity_at(AGGREGATION_RESULT_TYPE.clone(), cap, ts)
                        }
                        None => Event::with_capacity(AGGREGATION_RESULT_TYPE.clone(), cap),
                    };
                    let key = partition_key.into_value();
                    agg_event
                        .data
                        .insert(PARTITION_FIELD_KEY.clone(), key.clone());
                    agg_event.data.insert(Arc::clone(&key_field), key);
                    for (key, value) in result {
                        agg_event.data.insert(key.into(), value);
                    }
                    Arc::new(agg_event)
                })
                .collect();
        }

        RuntimeOp::Select(config) => {
            *current_events = meters.filter_map(current_events, |event| {
                let mut new_event = Event::with_capacity_at(
                    event.event_type.clone(),
                    config.fields.len(),
                    event.timestamp,
                );
                varpulis_core::event_time::inherit(&mut new_event, event);
                // The fields are one evaluation. Cut short, the select
                // fails: the event goes no further, counted once in
                // `calls_cut`.
                evaluator::eval_fields(
                    &config.fields,
                    event.as_ref(),
                    functions,
                    empty_vars(),
                    &mut new_event,
                )?;
                Some(Arc::new(new_event))
            });
        }

        RuntimeOp::Emit(config) => {
            let event_type = config
                .event_type
                .as_ref()
                .map_or_else(|| Arc::clone(stream_name), Arc::clone);
            // Each event is held until the input event that caused it is
            // done, its values included; past the bytes that input event has
            // left, it is not emitted, and counts in `calls_cut`. Its size as
            // an emitted event and its literals' are the same for each event.
            let (names, literals) = config.fields.iter().fold(
                (event_type.len(), 0u64),
                |(names, literals), (name, source)| {
                    let literal = match source {
                        crate::engine::types::EmitSource::Literal(v) => evaluator::literal_bytes(v),
                        crate::engine::types::EmitSource::Field(_) => 0,
                    };
                    (
                        names.saturating_add(name.len()),
                        literals.saturating_add(literal),
                    )
                },
            );
            let shell =
                evaluator::emitted_size(config.fields.len(), names).saturating_add(literals);
            let emitted = meters.filter_map(current_events, |event| {
                let mut held = evaluator::Held::start(shell)?;
                let mut new_event = Event::with_capacity_at(
                    Arc::clone(&event_type),
                    config.fields.len(),
                    event.timestamp,
                );
                varpulis_core::event_time::inherit(&mut new_event, event);
                let mut left_out = 0;
                for (out_name, source) in &config.fields {
                    let value = match source {
                        // A literal is a literal. It is never looked up as a
                        // field, so `.emit(severity: "critical")` cannot be
                        // replaced by the value of a field named `critical`.
                        crate::engine::types::EmitSource::Literal(v) => Some(v.clone()),
                        crate::engine::types::EmitSource::Field(name) => {
                            match evaluator::event_time_field(event, name) {
                                Some(time) => time,
                                // Held before it is copied.
                                None => match event.get(name) {
                                    Some(value) if !held.add(value) => return None,
                                    found => found.cloned(),
                                },
                            }
                        }
                    };
                    // A field reference that finds nothing emits nothing, as
                    // a field `EmitExpr` cannot evaluate does: on an event
                    // without `k`, `.emit(k: k)` emits no `k`.
                    match value {
                        Some(value) => {
                            new_event.data.insert(Arc::clone(out_name), value);
                        }
                        None => left_out += 1,
                    }
                }
                evaluator::count_left_out(left_out);
                Some(Arc::new(new_event))
            });
            emitted_events.extend(emitted.iter().map(Arc::clone));
            meters.emit();
            *current_events = emitted;
        }

        RuntimeOp::EmitExpr(config) => {
            // An `.emit()` of field names and literals alone compiles to
            // `RuntimeOp::Emit`, so this op always has a field to compute.
            let emitted = meters.filter_map(current_events, |event| {
                let mut new_event = Event::with_capacity_at(
                    config
                        .event_type
                        .as_ref()
                        .map_or_else(|| Arc::clone(stream_name), Arc::clone),
                    config.fields.len(),
                    event.timestamp,
                );
                varpulis_core::event_time::inherit(&mut new_event, event);
                // The fields are one evaluation. Cut short, the emit fails:
                // nothing is emitted, counted once in `calls_cut`.
                evaluator::eval_fields(
                    &config.fields,
                    event.as_ref(),
                    functions,
                    empty_vars(),
                    &mut new_event,
                )?;
                Some(Arc::new(new_event))
            });
            emitted_events.extend(emitted.iter().map(Arc::clone));
            meters.emit();
            *current_events = emitted;
        }

        RuntimeOp::Print(config) => {
            for (i, event) in current_events.iter().enumerate() {
                let _input = meters.lend(i);
                let line = evaluator::print_line(&config.exprs, stream_name, event);
                // On stderr: stdout is the host's, for its results. A line
                // that cannot be written is lost, and the run goes on.
                let _ = writeln!(std::io::stderr(), "[PRINT] {line}");
            }
        }

        RuntimeOp::Log(config) => {
            for (i, event) in current_events.iter().enumerate() {
                let _input = meters.lend(i);
                let fallback;
                let msg = if let Some(ref m) = config.message {
                    m.as_str()
                } else {
                    fallback = event.event_type.to_string();
                    &fallback
                };
                // Written under an evaluation's budget: a text cut short
                // reads `null`, as a value cut short does.
                let data = evaluator::log_text(event, config.data_field.as_deref())
                    .unwrap_or_else(|| evaluator::CUT_TEXT.to_string());
                let msg = evaluator::OneLine(msg);

                match config.level.as_str() {
                    "error" => {
                        tracing::error!(target: PROGRAM_LOG_TARGET, stream = %stream_name, data = %data, "{msg}");
                    }
                    "warn" | "warning" => {
                        tracing::warn!(target: PROGRAM_LOG_TARGET, stream = %stream_name, data = %data, "{msg}");
                    }
                    "debug" => {
                        tracing::debug!(target: PROGRAM_LOG_TARGET, stream = %stream_name, data = %data, "{msg}");
                    }
                    "trace" => {
                        tracing::trace!(target: PROGRAM_LOG_TARGET, stream = %stream_name, data = %data, "{msg}");
                    }
                    _ => {
                        tracing::info!(target: PROGRAM_LOG_TARGET, stream = %stream_name, data = %data, "{msg}");
                    }
                }
            }
        }

        RuntimeOp::Sequence(seq_cfg) => {
            let mut sequence_results = Vec::with_capacity(8);

            if let Some(ref mut sase) = sase_engine {
                for event in current_events.iter() {
                    // However many runs the event is offered to, a cut
                    // counts it once, as a condition without a value does.
                    let cuts = evaluator::calls_cut();
                    let matches = sase.process_shared(Arc::clone(event));
                    evaluator::count_cuts_as(cuts, 1);
                    for match_result in matches {
                        // Stamped with the event that completed the match.
                        sequence_results.push(sequence_match_event(
                            stream_name,
                            seq_cfg,
                            &match_result,
                            event.timestamp,
                            event.time_unreadable(),
                            values_left_out,
                        ));
                    }
                }
            }

            if sequence_results.is_empty() {
                current_events.clear();
            } else {
                *current_events = sequence_results;
            }
        }

        RuntimeOp::TrendAggregate(config) => {
            let mut trend_results = Vec::new();

            let mut shared_guard;
            let effective_hamlet: Option<&mut crate::hamlet::HamletAggregator> =
                if let Some(ref mut h) = hamlet_aggregator {
                    Some(h)
                } else if let Some(ref shared) = shared_hamlet_ref {
                    shared_guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                    Some(&mut *shared_guard)
                } else {
                    None
                };

            // Hard backstop against a pathological high-rate stream filling the
            // window with more events than fit in memory. Well above any real
            // WITHIN window's worth; only trips in abuse/runaway cases.
            const MAX_TREND_ACCUMULATED: usize = 1_000_000;

            if let Some(hamlet) = effective_hamlet {
                for event in current_events.iter() {
                    config.accumulated.push(Arc::clone(event));

                    // Bound `accumulated` so it cannot grow without limit (audit:
                    // unbounded growth → O(n²) re-scan + OOM). The trend aggregate
                    // is windowed, so the correct bound is the WITHIN window: drop
                    // events that have aged out of it in event-time, measured from
                    // the event now being processed. Mirrors Hamlet's own windowing
                    // (both share `window_ms`), so the count/sum below stay scoped
                    // to exactly the window Hamlet reports trends over.
                    if config.window_ms > 0 {
                        let window = i64::try_from(config.window_ms)
                            .ok()
                            .and_then(chrono::TimeDelta::try_milliseconds)
                            .unwrap_or(chrono::TimeDelta::MAX);
                        let cutoff = varpulis_core::time_range::sub(event.timestamp, window);
                        config.accumulated.retain(|e| e.timestamp >= cutoff);
                    }
                    if config.accumulated.len() > MAX_TREND_ACCUMULATED {
                        let overflow = config.accumulated.len() - MAX_TREND_ACCUMULATED;
                        config.accumulated.drain(0..overflow);
                        warn!(
                            "TrendAggregate: accumulated events hit the {} cap; \
                             dropped {} oldest (window_ms={}). Narrow the WITHIN \
                             window or reduce the event rate.",
                            MAX_TREND_ACCUMULATED, overflow, config.window_ms
                        );
                    }

                    let results = hamlet.process(Arc::clone(event));
                    for agg_result in results {
                        // Only handle results for THIS stream's query
                        if agg_result.query_id != config.query_id {
                            continue;
                        }
                        let mut trend_event = Event::new("TrendAggregateResult");
                        trend_event.timestamp = event.timestamp;
                        varpulis_core::event_time::inherit(&mut trend_event, event);
                        trend_event
                            .data
                            .insert("stream".into(), Value::str(stream_name.as_ref()));
                        trend_event
                            .data
                            .insert("query_id".into(), Value::Int(agg_result.query_id as i64));

                        // Populate count-based fields
                        for (alias, agg_type) in &config.fields {
                            let value = match agg_type {
                                crate::greta::GretaAggregate::CountTrends => {
                                    Some(Value::Int(agg_result.trend_count as i64))
                                }
                                crate::greta::GretaAggregate::CountEvents(type_idx) => {
                                    // Count from accumulated events using type index → name map
                                    let count = if let Some(type_name) =
                                        config.type_index_to_name.get(*type_idx as usize)
                                    {
                                        config
                                            .accumulated
                                            .iter()
                                            .filter(|e| *e.event_type == *type_name)
                                            .count()
                                    } else {
                                        config.accumulated.len()
                                    };
                                    Some(Value::Int(count as i64))
                                }
                                // Field-based aggregates handled below
                                _ => None,
                            };
                            if let Some(v) = value {
                                trend_event.data.insert(alias.clone().into(), v);
                            }
                        }

                        // Compute field-based aggregates from accumulated events
                        for info in &config.field_aggregates {
                            let values: Vec<f64> = config
                                .accumulated
                                .iter()
                                .filter(|e| *e.event_type == info.event_type)
                                .filter_map(|e| e.get(&info.field_name))
                                .filter_map(|v| match v {
                                    Value::Float(f) => Some(*f),
                                    Value::Int(i) => Some(*i as f64),
                                    _ => None,
                                })
                                .collect();

                            if !values.is_empty() {
                                let result = match info.func.as_str() {
                                    "sum" => values.iter().sum::<f64>(),
                                    "avg" => values.iter().sum::<f64>() / values.len() as f64,
                                    "min" => values.iter().copied().fold(f64::INFINITY, f64::min),
                                    "max" => {
                                        values.iter().copied().fold(f64::NEG_INFINITY, f64::max)
                                    }
                                    _ => 0.0,
                                };
                                // A result past the floats has no value: left
                                // out, and counted, as a window's aggregate.
                                match varpulis_core::arith::finite(result) {
                                    Some(value) => {
                                        trend_event
                                            .data
                                            .insert(info.output_alias.clone().into(), value);
                                    }
                                    None => super::evaluator::count_left_out(1),
                                }
                            }
                        }

                        trend_event
                            .data
                            .insert("is_final".into(), Value::Bool(agg_result.is_final));
                        trend_results.push(Arc::new(trend_event));
                    }
                }
            }

            if trend_results.is_empty() {
                current_events.clear();
            } else {
                *current_events = trend_results;
            }
        }

        RuntimeOp::Score(config) => {
            #[cfg(feature = "onnx")]
            {
                if config.batch_size > 1 && current_events.len() > 1 {
                    // Batch inference: process events in chunks
                    let mut enriched = Vec::with_capacity(current_events.len());
                    for chunk in current_events.chunks(config.batch_size) {
                        let event_refs: Vec<&crate::event::Event> =
                            chunk.iter().map(|e| e.as_ref()).collect();
                        match config.model.infer_batch(&event_refs) {
                            Ok(batch_results) => {
                                // Each a copy held until its input event is
                                // done (see `copied_with`).
                                for (event, predictions) in chunk.iter().zip(batch_results) {
                                    if let Some(new_event) = copied_with(event, scores(predictions))
                                    {
                                        enriched.push(Arc::new(new_event));
                                    }
                                }
                            }
                            Err(e) => {
                                warn!(".score() batch inference error: {}", e);
                                enriched.extend_from_slice(chunk);
                            }
                        }
                    }
                    *current_events = enriched;
                } else {
                    // Single-event inference
                    let mut enriched = Vec::with_capacity(current_events.len());
                    for event in current_events.drain(..) {
                        match config.model.infer(event.as_ref()) {
                            Ok(predictions) => {
                                if let Some(new_event) = copied_with(&event, scores(predictions)) {
                                    enriched.push(Arc::new(new_event));
                                }
                            }
                            Err(e) => {
                                warn!(".score() inference error: {}", e);
                                enriched.push(event);
                            }
                        }
                    }
                    *current_events = enriched;
                }
            }
            #[cfg(not(feature = "onnx"))]
            {
                let _ = config;
                warn!(".score() requires 'onnx' feature");
            }
        }

        RuntimeOp::Forecast(config) => {
            if let Some(ref mut pmc) = pst_forecaster {
                let run_snapshots: Vec<varpulis_pst::RunSnapshot> =
                    if let Some(ref sase) = sase_engine {
                        sase.active_run_snapshots()
                            .into_iter()
                            .map(|r| varpulis_pst::RunSnapshot {
                                current_state: r.current_state,
                                started_at_ns: r.started_at_ns,
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };

                let mut forecast_results = Vec::new();
                let mut refused = false;
                if let Some(ref raw) = last_raw_event {
                    let event_type = raw.event_type.to_string();
                    let event_ts = varpulis_core::time_range::nanos(raw.timestamp);

                    if let Some(forecast) = pmc.process(&event_type, event_ts, &run_snapshots) {
                        if forecast.probability >= config.confidence_threshold {
                            let mut forecast_event = Event::new("ForecastResult");
                            forecast_event
                                .data
                                .insert("stream".into(), Value::str(stream_name.as_ref()));
                            forecast_event.data.insert(
                                "forecast_probability".into(),
                                Value::Float(forecast.probability),
                            );
                            // A wait past the 64-bit integers has no value:
                            // `forecast_time` is left out, and not taken
                            // from the event either.
                            let time = varpulis_core::arith::whole(forecast.expected_time_ns);
                            if let Some(ns) = time {
                                forecast_event
                                    .data
                                    .insert("forecast_time".into(), Value::Int(ns));
                            }
                            forecast_event.data.insert(
                                "forecast_state".into(),
                                Value::Str(forecast.state_label.into()),
                            );
                            forecast_event.data.insert(
                                "forecast_context_depth".into(),
                                Value::Int(forecast.context_depth as i64),
                            );
                            forecast_event.data.insert(
                                "active_runs".into(),
                                Value::Int(forecast.active_runs as i64),
                            );
                            forecast_event.data.insert(
                                "forecast_lower".into(),
                                Value::Float(forecast.forecast_lower),
                            );
                            forecast_event.data.insert(
                                "forecast_upper".into(),
                                Value::Float(forecast.forecast_upper),
                            );
                            forecast_event.data.insert(
                                "forecast_confidence".into(),
                                Value::Float(forecast.forecast_confidence),
                            );
                            // Held until the input event is done, with the
                            // fields it copies from the event it forecasts
                            // on: past the bytes that input event has left,
                            // it is not made, nothing goes on from here, and
                            // it counts in `calls_cut`.
                            if evaluator::hold_copy_into(&forecast_event, raw) {
                                for (k, v) in &raw.data {
                                    if !forecast_event.data.contains_key(k)
                                        && (time.is_some() || &**k != "forecast_time")
                                    {
                                        forecast_event.data.insert(k.clone(), v.clone());
                                    }
                                }
                                forecast_event.timestamp = raw.timestamp;
                                forecast_results.push(Arc::new(forecast_event));
                                // Counted in `values_left_out`, as an
                                // `.emit()` field without a value.
                                if time.is_none() {
                                    evaluator::count_left_out(1);
                                }
                            } else {
                                refused = true;
                            }
                        }
                    }
                }

                if refused {
                    current_events.clear();
                } else if !forecast_results.is_empty() {
                    *current_events = forecast_results;
                }
            }
        }

        RuntimeOp::Pattern(config) => {
            // As a `.where()` decides: only `true` lets the events through.
            // A matcher with no true/false value (a name it does not bind, a
            // type mismatch) drops them and counts each; one whose call was
            // cut drops them, each counted in `calls_cut`.
            let cuts = evaluator::calls_cut();
            let (keep, without_value) =
                evaluator::pattern_verdict(&config.matcher, current_events, functions);
            if !keep {
                let dropped = current_events.len() as u64;
                if without_value {
                    *filters_without_value += dropped;
                }
                evaluator::count_cuts_as(cuts, dropped);
                current_events.clear();
            }
        }

        RuntimeOp::Process(expr) => {
            let mut all_emitted = Vec::with_capacity(current_events.len());
            for event in current_events.iter() {
                let ((), emitted) = evaluator::with_emit_collector(|| {
                    evaluator::eval_expr_with_functions(
                        expr,
                        event.as_ref(),
                        SequenceContext::empty(),
                        functions,
                        empty_vars(),
                    );
                });
                all_emitted.extend(emitted);
            }
            *current_events = all_emitted.into_iter().map(Arc::new).collect();
        }

        RuntimeOp::Alert(config) => {
            // Side-effect operator: log the alert message, don't consume events.
            // Webhook HTTP POST is handled by the async execute_op path only.
            if config.webhook_url.is_none() {
                for (i, event) in current_events.iter().enumerate() {
                    let _input = meters.lend(i);
                    // A message cut is not logged, and counts in `calls_cut`.
                    if let Some(message) =
                        evaluator::alert_message(config.message_template.as_deref(), event)
                    {
                        let message = evaluator::OneLine(message);
                        tracing::info!(target: PROGRAM_LOG_TARGET, stream = %stream_name, "Alert: {message}");
                    }
                }
            }
            // Events continue downstream (not consumed)
        }

        RuntimeOp::To(_) => {
            // No-op in common path; handled by async execute_op only.
        }

        RuntimeOp::Enrich(_) => {
            // No-op in common path; handled by async execute_op only.
        }
    }

    Ok(())
}

/// Synchronous pipeline execution - for maximum throughput when no .to() sinks are used.
/// Skips all async operations (.to() sink sends).
///
/// `unread`: no stream reads the stream's results. They then pass through
/// without the copy that gives them the stream's name, unless the stream
/// forwards them to the output ([`StreamDefinition::forwards_outputs`]),
/// where they carry its name as they do on every path. The events a
/// `.process()` made keep the types their `emit` names.
pub fn execute_pipeline_sync(
    stream: &mut StreamDefinition,
    initial_events: Vec<SharedEvent>,
    start_idx: usize,
    skip_flags: SkipFlags,
    functions: &FxHashMap<String, UserFunction>,
    unread: bool,
) -> Result<StreamProcessResult, super::error::EngineError> {
    // Store the raw event for the Forecast op
    if stream.pst_forecaster.is_some() {
        stream.last_raw_event = initial_events.first().cloned();
    }

    let mut current_events = initial_events;
    let mut emitted_events: Vec<SharedEvent> = Vec::new();
    let has_forecast = stream.pst_forecaster.is_some();
    // As in `execute_pipeline_by`.
    let mut filled_at = None;

    // Iterate operations starting from start_idx
    for (idx, op) in (start_idx..).zip(&mut stream.operations[start_idx..]) {
        // Check skip flags
        if should_skip_op(op, skip_flags) {
            continue;
        }

        // As in `execute_pipeline_by`.
        if current_events.len() > 1 && op.takes_one_at_a_time() {
            let mut all = StreamProcessResult {
                emitted_events,
                output_events: vec![],
                sink_events_sent: 0,
            };
            for event in current_events {
                all.take(execute_pipeline_sync(
                    stream,
                    vec![event],
                    idx,
                    skip_flags,
                    functions,
                    unread,
                )?);
            }
            return Ok(all);
        }

        // Skip .to() and .enrich() operations in sync mode (they require async)
        if matches!(op, RuntimeOp::To(_) | RuntimeOp::Enrich(_)) {
            continue;
        }

        // The evaluations it had cut, the values it left out and the
        // statements without a value it ran, whatever it evaluated.
        let cuts = evaluator::calls_cut();
        let left_out = evaluator::values_left_out();
        let statements = evaluator::statements_without_value();
        execute_op_sync(
            op,
            &stream.name_arc,
            &mut stream.sase_engine,
            &mut stream.hamlet_aggregator,
            &stream.shared_hamlet_ref,
            &mut stream.pst_forecaster,
            &stream.last_raw_event,
            &mut current_events,
            &mut emitted_events,
            functions,
            &mut stream.filters_without_value,
            &mut stream.values_left_out,
            &mut filled_at,
        )?;
        stream.calls_cut += evaluator::calls_cut() - cuts;
        stream.values_left_out += evaluator::values_left_out() - left_out;
        stream.statements_without_value += evaluator::statements_without_value() - statements;

        // Don't exit early if the Forecast op hasn't run yet
        if current_events.is_empty() && !(has_forecast && matches!(op, RuntimeOp::Sequence(_))) {
            return Ok(StreamProcessResult {
                emitted_events,
                output_events: vec![],
                sink_events_sent: 0,
            });
        }
    }

    // Skip rename + clone for the events a `.process()` made; when
    // emitted_events is non-empty, as the caller ignores output_events
    // then, and the deep clone would cost an Arc::try_unwrap and an
    // Event::clone per emitted event; and when no one sees the type: no
    // stream reads the results and the stream does not forward them.
    let output_events =
        if stream.keeps_types || !emitted_events.is_empty() || (unread && !stream.forwards_outputs)
        {
            current_events
        } else {
            // Each copy comes off the bytes of the input event in force.
            let cuts = evaluator::calls_cut();
            let name = &stream.name_arc;
            let renamed = current_events
                .into_iter()
                .filter_map(|e| renamed(e, name))
                .collect();
            stream.calls_cut += evaluator::calls_cut() - cuts;
            renamed
        };

    Ok(StreamProcessResult {
        emitted_events,
        output_events,
        sink_events_sent: 0,
    })
}

/// Synchronous operation execution — delegates to [`execute_op_common`].
#[allow(clippy::too_many_arguments)]
fn execute_op_sync(
    op: &mut RuntimeOp,
    stream_name: &Arc<str>,
    sase_engine: &mut Option<crate::sase::SaseEngine>,
    hamlet_aggregator: &mut Option<crate::hamlet::HamletAggregator>,
    shared_hamlet_ref: &Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    pst_forecaster: &mut Option<crate::pst::PatternMarkovChain>,
    last_raw_event: &Option<SharedEvent>,
    current_events: &mut Vec<SharedEvent>,
    emitted_events: &mut Vec<SharedEvent>,
    functions: &FxHashMap<String, UserFunction>,
    filters_without_value: &mut u64,
    values_left_out: &mut u64,
    filled_at: &mut Option<chrono::DateTime<chrono::Utc>>,
) -> Result<(), super::error::EngineError> {
    execute_op_common(
        op,
        stream_name,
        sase_engine,
        hamlet_aggregator,
        shared_hamlet_ref,
        pst_forecaster,
        last_raw_event,
        current_events,
        emitted_events,
        functions,
        filters_without_value,
        values_left_out,
        &mut Meters::InForce,
        filled_at,
    )
}

#[cfg(test)]
mod tests {
    use varpulis_core::ast::Expr;
    use varpulis_core::Value;

    use super::evaluator::{self, print_line};
    use super::{
        build_events_array, cloned_within, event_map, LeftOut, EVENTS_ROOM, FIRST_LAST_ROOM,
    };
    use crate::event::Event;
    use crate::EvalBudget;

    #[test]
    fn a_print_whose_text_passes_the_byte_budget_writes_null_and_is_counted() {
        // A hundred floats of 309 digits: the copy of the list takes about
        // 2.5 KB, its text 31 KB, measured and paid at its length. Its
        // fields as `{:?}` writes them take about 1.5 KB.
        let xs = Value::array((0..100).map(|_| Value::Float(1e308)).collect());
        let event = Event::new("T").with_field("xs", xs);
        let exprs = [Expr::Ident("xs".to_string())];
        let cuts = evaluator::calls_cut();
        {
            let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, 32 << 10));
            assert_eq!(print_line(&exprs, "S", &event), "null");
            assert_eq!(evaluator::calls_cut(), cuts + 1);
        }
        {
            let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, 1 << 10));
            assert_eq!(print_line(&[], "S", &event), "[S] T: null");
            assert_eq!(evaluator::calls_cut(), cuts + 2);
        }
        let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, 256 << 10));
        let line = print_line(&exprs, "S", &event);
        assert_eq!(line.len(), 31_100);
        assert!(line.starts_with("[1000"), "{}", &line[..20]);
        let line = print_line(&[], "S", &event);
        assert!(
            line.starts_with("[S] T: {\"xs\": Array([Float(1e308), "),
            "{}",
            &line[..40]
        );
        assert_eq!(evaluator::calls_cut(), cuts + 2);
    }

    #[test]
    fn a_print_of_several_values_writes_its_line_in_one_evaluation() {
        // Each value copies a string of 2 000 bytes, then writes its text
        // into the line, which grows to twice its room as it fills. One
        // value takes about 4 KB of an evaluation's 16 KiB: it fits alone,
        // and eight do not.
        let event = Event::new("T").with_field("s", "x".repeat(2000));
        let text = format!("\"{}\"", "x".repeat(2000));
        let eight = vec![Expr::Ident("s".to_string()); 8];
        let budget = EvalBudget::new(1_000_000, 16 << 10);
        let _budget = super::super::budget::enter(budget);
        let cuts = evaluator::calls_cut();
        assert_eq!(print_line(&eight[..1], "S", &event), text);
        assert_eq!(evaluator::calls_cut(), cuts);
        // Two values are written. The third is cut, where the line would
        // grow to 8 KB: it reads `null`, as does each after it, and the cut
        // counts once.
        let line = print_line(&eight, "S", &event);
        let nulls = ["null"; 6].join(" ");
        assert_eq!(line, format!("{text} {text} {nulls}"));
        assert_eq!(evaluator::calls_cut(), cuts + 1);
        assert!(line.len() as u64 <= budget.bytes());
        // Under 2 KiB, the first value is cut: each reads `null`.
        let _small = super::super::budget::enter(EvalBudget::new(1_000_000, 2 << 10));
        assert_eq!(print_line(&eight, "S", &event), ["null"; 8].join(" "));
        assert_eq!(evaluator::calls_cut(), cuts + 2);
    }

    #[test]
    fn the_nulls_after_a_cut_are_written_in_the_room_the_line_kept_for_them() {
        // Two lists of 100 floats of 309 digits, each written as 31 100
        // bytes, under 40 KiB. The first is written, with room kept for a
        // `null` after it. The second would grow the line past the budget:
        // it is cut, and its `null` is written in that room. The line does
        // not grow again, and its allocation stays within the evaluation's
        // bytes.
        let xs = Value::array((0..100).map(|_| Value::Float(1e308)).collect());
        let event = Event::new("T").with_field("xs", xs);
        let two = vec![Expr::Ident("xs".to_string()); 2];
        let budget = EvalBudget::new(1_000_000, 40 << 10);
        let _budget = super::super::budget::enter(budget);
        let cuts = evaluator::calls_cut();
        let line = print_line(&two, "S", &event);
        assert_eq!(line.len(), 31_105);
        assert!(line.ends_with("] null"));
        assert_eq!(evaluator::calls_cut(), cuts + 1);
        assert!(
            line.capacity() as u64 <= budget.bytes(),
            "{} bytes allocated for the line, for an evaluation's {}",
            line.capacity(),
            budget.bytes()
        );
    }

    /// A line break, or another control character, in a text is written as
    /// its escape, and paid for at the length it is written.
    #[test]
    fn a_text_is_printed_and_logged_on_one_line() {
        let text = "a\nb\r\u{1b}[2K\t\u{7f}\u{85}\u{2028}\u{e9} \\n";
        let written = "\"a\\nb\\r\\u{1b}[2K\\t\\u{7f}\\u{85}\\u{2028}\u{e9} \\n\"";
        let event = Event::new("T")
            .with_field("s", text)
            .with_field("l", Value::array(vec![Value::Str(text.into())]));
        for (field, line) in [("s", written.to_string()), ("l", format!("[{written}]"))] {
            let exprs = [Expr::Ident(field.to_string())];
            assert_eq!(print_line(&exprs, "S", &event), line);
            assert_eq!(evaluator::log_text(&event, Some(field)), Some(line));
        }
        // A thousand line breaks take 2 002 bytes, the quotes among them.
        let event = Event::new("T").with_field("s", "\n".repeat(1000));
        for (bytes, len) in [(1500, None), (2500, Some(2002))] {
            let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, bytes));
            let logged = evaluator::log_text(&event, Some("s"));
            assert_eq!(logged.map(|text| text.len()), len);
        }
    }

    fn tick(price: f64) -> Event {
        Event::new("Tick").with_field("price", price)
    }

    /// The `_events_{alias}` array is truncated to the cap. This is the
    /// resource-safety backstop: a Kleene closure is bounded by SASE's
    /// `MAX_KLEENE_EVENTS` (20), far below `MAX_ARRAY_ELEMENTS`, so the cap
    /// cannot be reached end-to-end and is verified here instead.
    ///
    /// Fail-before: removing `.take(cap)` in `build_events_array` returns all
    /// `cap + 5` elements and this assertion fails. Pass-after: it is capped.
    #[test]
    fn build_events_array_truncates_at_cap() {
        let cap = crate::limits::MAX_ARRAY_ELEMENTS;
        let evs: Vec<Event> = (0..(cap + 5)).map(|i| tick(i as f64)).collect();
        let refs: Vec<&Event> = evs.iter().collect();
        let (arr, _) = build_events_array(&refs, cap, false);
        assert_eq!(arr.len(), cap, "array must be capped at MAX_ARRAY_ELEMENTS");
        // Truncation keeps the FIRST `cap` events so positional access (alias[i]
        // for small i) stays valid.
        match &arr[0] {
            Value::Map(m) => assert_eq!(m.get("price"), Some(&Value::Float(0.0))),
            other => panic!("expected Map element, got {other:?}"),
        }
    }

    /// Below the cap, every captured event is materialized (no truncation).
    #[test]
    fn build_events_array_keeps_all_under_cap() {
        let evs: Vec<Event> = (0..5).map(|i| tick(i as f64)).collect();
        let refs: Vec<&Event> = evs.iter().collect();
        let (arr, _) = build_events_array(&refs, crate::limits::MAX_ARRAY_ELEMENTS, false);
        assert_eq!(arr.len(), 5);
    }

    fn nested(levels: usize) -> Value {
        (0..levels).fold(Value::Int(7), |inner, _| Value::array(vec![inner]))
    }

    /// A field nests in a match's map of an event at most the room the map
    /// leaves it, 63 levels for `first(alias)` and `last(alias)`, 62 for
    /// `_events_{alias}`: one level more is left out, and counted.
    #[test]
    fn a_match_map_keeps_a_field_as_deep_as_its_room_and_leaves_out_one_deeper() {
        assert_eq!((FIRST_LAST_ROOM, EVENTS_ROOM), (63, 62));
        for room in [FIRST_LAST_ROOM, EVENTS_ROOM] {
            let ev = Event::new("D")
                .with_field("k", "x")
                .with_field("fits", nested(room))
                .with_field("past", nested(room + 1));
            let (map, left) = event_map(&ev, false, false, room);
            assert_eq!(map.get("k"), Some(&Value::str("x")));
            assert_eq!(map.get("fits"), Some(&nested(room)));
            assert!(map.get("past").is_none(), "{room}");
            assert_eq!(
                left,
                LeftOut {
                    fields: 1,
                    timestamp: false
                }
            );
        }
        let (maps, left_out) = build_events_array(
            &[
                &Event::new("D").with_field("past", nested(EVENTS_ROOM + 1)),
                &Event::new("D").with_field("fits", nested(EVENTS_ROOM)),
            ],
            8,
            false,
        );
        assert_eq!((maps.len(), left_out), (2, 1));
        assert_eq!(cloned_within(&nested(3), 3), Some(nested(3)));
        assert_eq!(cloned_within(&nested(4), 3), None);
    }

    /// A `timestamp` field too deep for a map built without the event's time
    /// is left out, and said to be. A map built with it, as each map in
    /// `_events_{alias}` is, holds the event's time instead: it leaves no
    /// such field out, and the map of `first(alias)` or `last(alias)` counts
    /// it for the event when the event has a map in `_events_{alias}`.
    #[test]
    fn a_timestamp_field_too_deep_gives_way_to_the_events_time() {
        let ev = Event::new("D").with_field("timestamp", nested(FIRST_LAST_ROOM + 1));
        let (map, left) = event_map(&ev, false, false, FIRST_LAST_ROOM);
        assert!(map.get("timestamp").is_none());
        let first = LeftOut {
            fields: 1,
            timestamp: true,
        };
        assert_eq!(left, first);
        let (map, left) = event_map(&ev, true, false, EVENTS_ROOM);
        assert_eq!(
            map.get("timestamp").cloned(),
            ev.time_millis().map(Value::Int)
        );
        assert_eq!(left, LeftOut::default());
        assert_eq!(first.not_listed(true), 1);
        assert_eq!(first.not_listed(false), 1);
        let other = LeftOut {
            fields: 2,
            timestamp: false,
        };
        assert_eq!(other.not_listed(true), 0);
        assert_eq!(other.not_listed(false), 2);
    }
}
