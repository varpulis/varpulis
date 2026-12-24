//! Unified pipeline execution for the Varpulis engine
//!
//! [`execute_pipeline_sync`] runs a stream's operations from a given one: an
//! event from the first, a join's result, and what a window closes from
//! the operation after the window.

use std::borrow::Cow;
use std::io::Write as _;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use tracing::warn;
use varpulis_core::event::TYPE_KEY;
use varpulis_core::parts::Part;
use varpulis_core::Value;

use super::budget::{self, Cut};
use super::dispatch::StepTimes;
use super::evaluator::matches;
use super::output::OutgoingEvents;
use super::types::*;
use super::{evaluator, PROGRAM_LOG_TARGET};
use crate::event::{Event, SharedEvent};
use crate::sase::{MatchResult, Matches, StepClocks};
use crate::sequence::SequenceContext;
use crate::window::Filled;

/// PERF: Static empty variables map for read-only operations (avoids allocation per call)
static EMPTY_VARS: std::sync::LazyLock<FxHashMap<String, Value>> =
    std::sync::LazyLock::new(FxHashMap::default);

/// Reusable `Arc<str>` for the `_partition` field injected by the
/// partitioned aggregate dispatch arms. `Arc::from("_partition")` was
/// showing up in the flamegraph as a per-event allocation; interning
/// the Arc once saves an allocation per emitted aggregation result.
static PARTITION_FIELD_KEY: std::sync::LazyLock<Arc<str>> =
    std::sync::LazyLock::new(|| Arc::from("_partition"));

/// Returns a reference to a shared empty variables map for read-only operations.
/// PERF: Avoids allocating a new HashMap for each expression evaluation.
#[inline]
fn empty_vars() -> &'static FxHashMap<String, Value> {
    &EMPTY_VARS
}

/// Flags indicating which operation types to skip during pipeline execution.
/// Different entry points (normal stream, join result, post-window) skip different ops.
#[derive(Default, Clone, Copy)]
pub struct SkipFlags {
    /// Skip non-partitioned Window ops (used by join processing - JoinBuffer handles windowing)
    pub window: bool,
    /// Skip the ops of a sequence: Sequence and TrendAggregate
    pub sequence: bool,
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

    /// For join result processing - skip the join's own window: the load
    /// refuses the other operators a join does not run (E016)
    pub fn for_join() -> Self {
        Self {
            window: true,
            ..Default::default()
        }
    }

    /// For post-window processing - skip all windows, where closures and the
    /// ops of a sequence. A `.pattern()` runs on the window's events.
    pub fn for_post_window() -> Self {
        Self {
            all_windows: true,
            where_closure: true,
            sequence: true,
            ..Default::default()
        }
    }
}

/// `event`, which its stream has just made, held to its type from here on: a
/// field that the `event` of its name declares `float` is a float for the
/// operators after this one too.
pub(super) fn made(mut event: Event) -> SharedEvent {
    evaluator::as_its_type(&mut event);
    Arc::new(event)
}

/// `event` passed on under the name of the stream, `name`: itself when the
/// stream made it ([`made`]), as it has that name; taken out of its `Arc`
/// when nothing else holds it, with what it pays when it is a match, and
/// copied otherwise, the copy held until its input event is done (see
/// [`evaluator::hold_event`]). `None` past the bytes that input event has left:
/// the event goes no further, and counts in `calls_cut`.
fn renamed(event: SharedEvent, name: &Arc<str>) -> Option<SharedEvent> {
    if Arc::ptr_eq(&event.event_type, name) {
        return Some(event);
    }
    let mut owned = match Arc::try_unwrap(event) {
        Ok(owned) => owned,
        Err(shared) => copied(&shared)?,
    };
    owned.event_type = Arc::clone(name);
    Some(made(owned))
}

/// A copy of `event`, which shares its values, held until its input event is
/// done (see [`evaluator::hold_event`]): `None`, counted in `calls_cut`, past
/// the bytes that input event has left.
pub(super) fn copied(event: &Event) -> Option<Event> {
    evaluator::hold_event(event).then(|| event.copy())
}

/// A copy of `event` with the fields of `added`, as a `.score()` passes it
/// on, held as [`copied`] holds one.
#[cfg(feature = "onnx")]
fn copied_with(event: &Event, added: Vec<(Arc<str>, Value)>) -> Option<Event> {
    let fields = added.iter().map(|(name, value)| (name, value));
    if !evaluator::hold_fields(&event.event_type, event.data.iter().chain(fields)) {
        return None;
    }
    let mut copy = event.copy();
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

/// Check if an operation should be skipped based on flags
const fn should_skip_op(op: &RuntimeOp, flags: SkipFlags) -> bool {
    match op {
        // Window skipping
        RuntimeOp::Window(_) => flags.window || flags.all_windows,
        RuntimeOp::PartitionedWindow(_) | RuntimeOp::PartitionedSlidingCountWindow(_) => {
            flags.all_windows
        }

        // Sequence/TrendAggregate skipping
        RuntimeOp::Sequence(_) | RuntimeOp::TrendAggregate(_) => flags.sequence,

        // WhereClosure skipping
        RuntimeOp::WhereClosure(_) => flags.where_closure,

        // Other ops are never skipped by flags
        _ => false,
    }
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
/// Its fields are the same whatever the program reads: those of the match,
/// then, for each step that has a name, `a_x` for each field of the last
/// event it took, `a_timestamp` and `a_event_type`, then the pattern's key.
/// Beside them it is made of the events themselves
/// ([`varpulis_core::parts`]), which the expressions read. It shares their
/// values with them, and its names with the matches of its input event.
///
/// Its input event pays for it first, and has the bytes back when nothing
/// holds it any more ([`matches::hold_match`]), but for those of the names that
/// it is the first to have ([`matches::keep_name`]). `Err` when it has too
/// little left, and why: there is no match then.
pub(super) fn sequence_match_event(
    stream_name: &Arc<str>,
    seq_cfg: &mut SequenceMatchConfig,
    match_result: &MatchResult,
    (timestamp, time_unreadable): (DateTime<Utc>, bool),
) -> Result<SharedEvent, Cut> {
    let stack = &match_result.stack;
    let (timestamp, time_unreadable) = match match_result.completed_at {
        Some(deadline) => (deadline, false),
        None => (timestamp, time_unreadable),
    };
    // The last event each step took, where a closure took more than it lists:
    // its last is not in the stack then.
    let last_of = (match_result.kleene_truncated > 0).then_some(&match_result.captured);
    let events = || {
        let past = last_of.into_iter().flat_map(|last_of| last_of.values());
        stack.iter().map(|entry| &entry.event).chain(past)
    };
    let timestamp = events()
        .map(|event| event.timestamp)
        .fold(timestamp, std::cmp::max);
    // The matches of one deadline are one input event (`of_next_deadline`).
    debug_assert!(match_result.completed_at.is_none_or(|at| at == timestamp));

    // What each step took, in their order. A step without a name, a closure
    // among them, is no part of the match that a program reads.
    let mut parts: Vec<Part> = seq_cfg
        .steps
        .iter()
        .map(|step| Part::step(Arc::clone(&step.alias)))
        .collect();
    for entry in stack {
        let named = |step: &NamedStep| entry.alias.as_deref() == Some(&*step.alias);
        if let Some(at) = seq_cfg.steps.iter().position(named) {
            parts[at].take(Arc::clone(&entry.event), seq_cfg.steps[at].whole);
        }
    }
    for part in &mut parts {
        if let Some(last) = last_of.and_then(|last_of| last_of.get(&**part.name())) {
            part.ends_at(last);
        }
    }

    // Room for the match's own fields and its key, and for those of each
    // step: the last event's, its time and its type.
    let of_the_steps = parts.iter().filter_map(Part::last);
    let room = of_the_steps.map(|last| last.data.len() + 2).sum::<usize>() + 5;
    let held = matches::hold_match(room, stack.len(), &parts)?;
    let mut seq_event = Event::with_capacity_at(Arc::clone(stream_name), room, timestamp);
    if time_unreadable || events().any(|event| event.time_unreadable()) {
        varpulis_core::event_time::stamp(
            &mut seq_event,
            varpulis_core::event_time::EventTime::Unreadable,
        );
    }
    let names = &seq_cfg.names;
    let fields = &mut seq_event.data;
    fields.insert(Arc::clone(&names.stream), Arc::clone(stream_name).into());

    // The duration is that of the events, not of the wall clock: none when
    // either end, the first event the run took or the last, has no usable
    // time. It goes from the earliest event with one to the latest: those of
    // an `and` come in any order.
    let readable = |event: &&SharedEvent| !event.time_unreadable();
    let first = stack.first().map(|entry| &entry.event);
    let last = stack.last().map(|entry| {
        let past = last_of.zip(entry.alias.as_deref());
        past.and_then(|(last_of, alias)| last_of.get(alias))
            .unwrap_or(&entry.event)
    });
    let duration_ms = first.iter().chain(&last).all(readable).then(|| {
        let times = events().filter(readable).map(|event| event.timestamp);
        let span = times.clone().max().zip(times.min());
        span.map_or(0, |(last, first)| (last - first).num_milliseconds())
    });
    if let Some(ms) = duration_ms {
        fields.insert(Arc::clone(&names.duration), Value::Int(ms));
    }
    // Every event of the match, those that its closures took past their lists
    // among them.
    let count = stack.len() as i64 + i64::from(match_result.unlisted);
    fields.insert(Arc::clone(&names.count), Value::Int(count));

    // A closure took more events than it lists: the match says how many
    // more, and `count(alias)` is then visibly a floor.
    if match_result.kleene_truncated > 0 {
        fields.insert(
            Arc::clone(&names.kleene_truncated),
            Value::Int(i64::from(match_result.kleene_truncated)),
        );
    }
    // The enumeration stopped at its result cap with combinations still
    // unexplored: these matches are the first of an unknown number.
    if match_result.enumeration_truncated {
        fields.insert(Arc::clone(&names.enumeration_truncated), Value::Bool(true));
    }
    // Events per second, none without a duration.
    if let Some(ms) = duration_ms.filter(|ms| *ms > 0) {
        let rate = count as f64 / (ms as f64 / 1000.0);
        fields.insert(Arc::clone(&names.rate), Value::Float(rate));
    }

    let input = budget::number();
    for (part, step) in parts.iter().zip(&mut seq_cfg.steps) {
        let Some(last) = part.last() else {
            continue;
        };
        let mut name_of = step.fields.of(last, input, matches::keep_name);
        for (at, (field, value)) in last.data.iter().enumerate() {
            let name = name_of(at, field).ok_or(Cut::Bytes)?;
            if !varpulis_core::event_time::is_reserved(field) {
                fields.insert(name, value.clone());
            }
        }
        // As `a.timestamp` and `a.event_type` read: the event's time, not a
        // field of that name, and its type unless a field has the name.
        match last.time_millis() {
            Some(ms) => fields.insert(Arc::clone(&step.time), Value::Int(ms)),
            None => fields.shift_remove(&step.time),
        };
        if last.get(TYPE_KEY).is_none() {
            fields.insert(Arc::clone(&step.ty), Arc::clone(&last.event_type).into());
        }
    }

    // The key of the pattern, which every event of the match has, as the
    // first one holds it, under its field's name: as each result of an
    // `.aggregate()` by key carries it.
    if let Some((key, first)) = seq_cfg.key.as_ref().zip(first) {
        if let Some(value) = first.read(key) {
            fields.insert(Arc::clone(key), value.into_owned());
        }
    }
    Ok(made(seq_event.made_of(parts).paying(held)))
}

/// Put what `make` makes of each event in its place, and let go of the event:
/// what it paid while it was held pays for the next one. An event it makes
/// nothing of goes no further.
fn made_of(
    events: &mut Vec<SharedEvent>,
    mut make: impl FnMut(&SharedEvent) -> Option<SharedEvent>,
) {
    events.retain_mut(|event| match make(event) {
        Some(made) => {
            *event = made;
            true
        }
        None => false,
    });
}

/// What an `.aggregate()` knows of the events that reach it, beside them.
struct Gathered {
    /// The time of the event that filled the count window that gave them.
    filled_at: Option<DateTime<Utc>>,
    /// The cuts for the input event's budget before the first of them was
    /// read ([`evaluator::ran_out`]).
    ran_out: u64,
}

impl Gathered {
    /// The events a pipeline starts on: those of a time window, or others.
    fn new() -> Self {
        Self {
            filled_at: None,
            ran_out: evaluator::ran_out(),
        }
    }

    /// The events a count window gives on the event that filled it, which was
    /// at `at`.
    fn fill(&mut self, at: DateTime<Utc>, filled: Filled) -> Vec<SharedEvent> {
        *self = Self {
            filled_at: Some(at),
            ..Self::new()
        };
        budget::fill_window(filled.of_others, filled.anew);
        filled.events
    }

    /// Whether every event was read: none was dropped since, by an operator
    /// in between, for want of the input event's budget. An aggregate of
    /// those left would be a number of some of them.
    fn whole(&self) -> bool {
        evaluator::ran_out() == self.ran_out
    }
}

/// Run one operation on the events that reach it.
#[allow(clippy::too_many_arguments)]
fn execute_op_sync(
    op: &mut RuntimeOp,
    stream_name: &Arc<str>,
    context: &SequenceContext,
    hamlet_aggregator: &mut Option<crate::hamlet::HamletAggregator>,
    shared_hamlet_ref: &Option<Arc<std::sync::Mutex<crate::hamlet::HamletAggregator>>>,
    current_events: &mut Vec<SharedEvent>,
    functions: &FxHashMap<String, UserFunction>,
    filters_without_value: &mut u64,
    gathered: &mut Gathered,
) -> Result<(), super::error::EngineError> {
    match op {
        RuntimeOp::WhereClosure(predicate) => {
            current_events.retain(|e| predicate(e));
        }

        // A `.having()` filters the aggregate's results as a `.where()` does,
        // and counts a condition without a value the same way.
        RuntimeOp::WhereExpr(expr) | RuntimeOp::Having(expr) => {
            let mut without_value = 0u64;
            current_events.retain(|e| {
                let (keep, no_value) =
                    evaluator::filter_verdict(expr, e.as_ref(), context, functions, empty_vars());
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
                        if let Some(filled) = w.put(event, budget::number()) {
                            window_results.extend(gathered.fill(at, filled));
                        }
                    }
                    WindowType::SlidingCount(w) => {
                        let at = event.timestamp;
                        if let Some(filled) = w.put(event, budget::number()) {
                            window_results.extend(gathered.fill(at, filled));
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
                if let Some(filled) = state.put(event, budget::number()) {
                    window_results.extend(gathered.fill(at, filled));
                }
            }
            *current_events = window_results;
        }

        RuntimeOp::PartitionedSlidingCountWindow(state) => {
            let mut window_results = Vec::new();
            for event in current_events.drain(..) {
                let at = event.timestamp;
                if let Some(filled) = state.put(event, budget::number()) {
                    window_results.extend(gathered.fill(at, filled));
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
                .or(gathered.filled_at)
                .or_else(|| current_events.last().map(|e| e.timestamp));

            let result = if gathered.whole() {
                state.apply(current_events)
            } else {
                state.aggregator_template.without_value()
            };

            // Pre-size the IndexMap to the exact alias count so insert_full
            // doesn't rehash/grow, and use with_capacity_at to skip the
            // wasted Utc::now() syscall that `Event::new()` performs.
            let mut agg_event = match ts {
                Some(ts) => Event::with_capacity_at(Arc::clone(stream_name), result.len(), ts),
                None => Event::with_capacity(Arc::clone(stream_name), result.len()),
            };
            for (key, value) in result {
                agg_event.data.insert(key.into(), value);
            }
            // It pays for its bytes: past what its input event has left, it goes
            // no further.
            *current_events = matches::hold_aggregated(agg_event)
                .map(made)
                .into_iter()
                .collect();
        }

        RuntimeOp::PartitionedAggregate(state) => {
            // As for `.aggregate()`: a time window's last instant, a count
            // window's last event, else the time of the last event.
            let ts = state
                .last_instant
                .or(gathered.filled_at)
                .or_else(|| current_events.last().map(|e| e.timestamp));
            let results = if gathered.whole() {
                state.apply(current_events)
            } else {
                state.without_value(current_events)
            };
            // Each result carries its key under the key field's own name, as
            // `.emit(<field>: <field>)` reads it, and under `_partition`. An
            // aggregate of the same name wins.
            let key_field = state.key_field.clone();
            *current_events = results
                .into_iter()
                .filter_map(|(key, result)| {
                    // `+ 2` for the key fields injected below.
                    let cap = result.len() + 2;
                    let mut agg_event = match ts {
                        Some(ts) => Event::with_capacity_at(Arc::clone(stream_name), cap, ts),
                        None => Event::with_capacity(Arc::clone(stream_name), cap),
                    };
                    agg_event
                        .data
                        .insert(PARTITION_FIELD_KEY.clone(), key.clone());
                    if let Some(key_field) = &key_field {
                        agg_event.data.insert(Arc::clone(key_field), key);
                    }
                    for (key, value) in result {
                        agg_event.data.insert(key.into(), value);
                    }
                    matches::hold_aggregated(agg_event).map(made)
                })
                .collect();
        }

        RuntimeOp::Select(config) => {
            made_of(current_events, |event| {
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
                    context,
                    functions,
                    empty_vars(),
                    &mut new_event,
                )?;
                // It keeps the type of `event`, the stream's own or not.
                Some(if Arc::ptr_eq(&new_event.event_type, stream_name) {
                    made(new_event)
                } else {
                    Arc::new(new_event)
                })
            });
        }

        // An `.emit()` with no field outputs each event as it is, under the
        // output's type: its fields, its time and what it says of its time.
        RuntimeOp::Emit(config) if config.fields.is_empty() => {
            let event_type = config.event_type.as_ref().unwrap_or(stream_name);
            *current_events = std::mem::take(current_events)
                .into_iter()
                .filter_map(|event| renamed(event, event_type))
                .collect();
        }

        RuntimeOp::Emit(config) => {
            let event_type = config
                .event_type
                .as_ref()
                .map_or_else(|| Arc::clone(stream_name), Arc::clone);
            // Each event is held until the input event that caused it is
            // done, its values included, which it shares with the event it
            // reads and with the program; past the bytes that input event has
            // left, it is not emitted, and counts in `calls_cut`.
            made_of(current_events, |event| {
                let mut new_event = Event::with_capacity_at(
                    Arc::clone(&event_type),
                    config.fields.len(),
                    event.timestamp,
                );
                varpulis_core::event_time::inherit(&mut new_event, event);
                let inherited = new_event.data.len();
                let mut left_out = 0;
                for (out_name, source) in &config.fields {
                    let value = match source {
                        // A literal is a literal. It is never looked up as a
                        // field, so `.emit(severity: "critical")` cannot be
                        // replaced by the value of a field named `critical`.
                        crate::engine::types::EmitSource::Literal(v) => Some(v.clone()),
                        crate::engine::types::EmitSource::Field(name) => {
                            event.read(name).map(Cow::into_owned)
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
                let emitted = new_event.data.iter().skip(inherited);
                if !evaluator::hold_fields(&event_type, emitted) {
                    return None;
                }
                evaluator::count_left_out(left_out);
                Some(made(new_event))
            });
        }

        RuntimeOp::EmitExpr(config) => {
            // An `.emit()` of field names and literals alone compiles to
            // `RuntimeOp::Emit`, so this op always has a field to compute.
            made_of(current_events, |event| {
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
                    context,
                    functions,
                    empty_vars(),
                    &mut new_event,
                )?;
                Some(made(new_event))
            });
        }

        RuntimeOp::Print(config) => {
            for event in current_events.iter() {
                let line =
                    evaluator::print_line(&config.exprs, stream_name, event, context, functions);
                // On stderr: stdout is the host's, for its results. A line
                // that cannot be written is lost, and the run goes on.
                let _ = writeln!(std::io::stderr(), "[PRINT] {line}");
            }
        }

        RuntimeOp::Log(config) => {
            for event in current_events.iter() {
                let fallback;
                let msg = if let Some(ref m) = config.message {
                    m.as_str()
                } else {
                    fallback = event.event_type.to_string();
                    &fallback
                };
                // Written under an evaluation's budget: a text cut short
                // reads `null`, as a value cut short does.
                let data = evaluator::log_text(event, config.data.as_ref(), context, functions)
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
                        let mut trend_event =
                            Event::new_at(Arc::clone(stream_name), event.timestamp);
                        varpulis_core::event_time::inherit(&mut trend_event, event);
                        trend_event
                            .data
                            .insert("stream".into(), Arc::clone(stream_name).into());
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
                                    "sum" => Some(values.iter().sum::<f64>()),
                                    "avg" => Some(values.iter().sum::<f64>() / values.len() as f64),
                                    "min" => crate::simd::min_f64(&values),
                                    "max" => crate::simd::max_f64(&values),
                                    _ => Some(0.0),
                                };
                                // A result past the floats has no value: left
                                // out, and counted, as a window's aggregate.
                                match result.and_then(varpulis_core::arith::finite) {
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
                        trend_results.push(made(trend_event));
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

        RuntimeOp::Pattern(config) => {
            // As a `.where()` decides: only `true` lets the events through.
            // A matcher with no true/false value (a name it does not bind, a
            // type mismatch) drops them and counts each; one whose call was
            // cut drops them, each counted in `calls_cut`.
            let cuts = evaluator::calls_cut();
            // One evaluation reads all the events the window gives.
            let _with = config
                .windowed
                .then(|| super::budget::enter_with(current_events.len()));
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
                        context,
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
            for event in current_events.iter() {
                // A message cut is not logged, and counts in `calls_cut`.
                let template = config.message_template.as_deref();
                if let Some(message) = evaluator::alert_message(template, event, context) {
                    let message = evaluator::OneLine(message);
                    tracing::info!(target: PROGRAM_LOG_TARGET, stream = %stream_name, "Alert: {message}");
                }
            }
            // Events continue downstream (not consumed)
        }

        // `run_pattern` runs the first, and `execute_pipeline_sync` the other.
        RuntimeOp::Sequence(_) | RuntimeOp::To(_) => {}
    }

    Ok(())
}

/// Run the operations of `stream` from the one at `start_idx` on
/// `initial_events`, leaving out those `skip_flags` names. A `.to()` gives
/// the host the events that reach it, and passes them on; the stream's
/// results come after what its `.to()`s took.
///
/// `unread`: no stream reads the stream's results. They then pass through
/// without the copy that gives them the stream's name, unless they go out
/// ([`StreamDefinition::gives`]), where they carry its name. The events a
/// `.process()` made keep the types their `emit` names.
///
/// A pattern is the first operator of its stream: [`run_pattern`] offers it an
/// event, and runs those after it on each match.
pub(super) fn execute_pipeline_sync(
    stream: &mut StreamDefinition,
    initial_events: Vec<SharedEvent>,
    start_idx: usize,
    skip_flags: SkipFlags,
    functions: &FxHashMap<String, UserFunction>,
    unread: bool,
) -> Result<StreamProcessResult, super::error::EngineError> {
    let mut current_events = initial_events;
    let mut given = OutgoingEvents::new();
    let mut gathered = Gathered::new();

    // Iterate operations starting from start_idx
    for (idx, op) in (start_idx..).zip(&mut stream.operations[start_idx..]) {
        // Check skip flags
        if should_skip_op(op, skip_flags) {
            continue;
        }

        // They go on one at a time, each through what follows before the
        // next.
        if current_events.len() > 1 && op.takes_one_at_a_time() {
            let mut all = StreamProcessResult {
                given,
                ..Default::default()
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

        // It gives the host the events that reach it, which go on. The
        // results go by the last one, below.
        if let RuntimeOp::To(to) = op {
            if !to.last {
                let (cut, lost) = (&mut stream.calls_cut, &mut stream.outputs_without_topic);
                to.route.give(&current_events, &mut given, cut, lost);
            }
            continue;
        }

        // The evaluations it had cut, the values it left out and the
        // statements without a value it ran, whatever it evaluated.
        let cuts = evaluator::calls_cut();
        let left_out = evaluator::values_left_out();
        let statements = evaluator::statements_without_value();
        if op.keeps() {
            // Another turn of the stream may let go of it, after a snapshot.
            let for_good = stream.in_turns;
            current_events.retain(|event| {
                if for_good {
                    matches::keep_whole(event)
                } else {
                    matches::hold_whole(event)
                }
            });
        }
        execute_op_sync(
            op,
            &stream.name_arc,
            &stream.context,
            &mut stream.hamlet_aggregator,
            &stream.shared_hamlet_ref,
            &mut current_events,
            functions,
            &mut stream.filters_without_value,
            &mut gathered,
        )?;
        stream.calls_cut += evaluator::calls_cut() - cuts;
        stream.values_left_out += evaluator::values_left_out() - left_out;
        stream.statements_without_value += evaluator::statements_without_value() - statements;

        if current_events.is_empty() {
            return Ok(StreamProcessResult {
                given,
                ..Default::default()
            });
        }
    }

    // No stream reads the results and they do not go out: they end here, and
    // take no name.
    if unread && stream.gives.is_none() {
        return Ok(StreamProcessResult {
            given,
            unread: current_events.len(),
            ..Default::default()
        });
    }
    // Skip rename + clone for the events an `.emit()` or a `.process()`
    // made, which have their type.
    let mut output_events = if stream.keeps_types {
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
    if let Some(route) = &stream.gives {
        let (cut, lost) = (&mut stream.calls_cut, &mut stream.outputs_without_topic);
        route.give(&output_events, &mut given, cut, lost);
    }
    // What waits for the turn of a stream below can be in a snapshot.
    if stream.in_turns && !unread {
        let cuts = evaluator::calls_cut();
        output_events.retain(|event| matches::keep_whole(event));
        stream.calls_cut += evaluator::calls_cut() - cuts;
    }

    Ok(StreamProcessResult {
        given,
        output_events,
        unread: 0,
    })
}

/// Offer `event` to the pattern of `stream`, its first operator, whose steps go
/// by the clocks `times`, and run each match that it completes through the
/// operators after it ([`run_matches`]). `unread`: as [`execute_pipeline_sync`]
/// has it.
pub(super) fn run_pattern(
    stream: &mut StreamDefinition,
    event: SharedEvent,
    functions: &FxHashMap<String, UserFunction>,
    unread: bool,
    times: Option<&StepTimes<'_>>,
) -> Result<StreamProcessResult, super::error::EngineError> {
    let by = (event.timestamp, event.time_unreadable());
    let matches = matches_by(stream, event, times);
    run_matches(stream, 0, matches, by, functions, unread)
}

/// The matches that `event` completes in the pattern of `stream`, whose steps
/// go by the clocks `times`. None when it is a match of a stream above that its
/// input event cannot pay for whole ([`matches::offer`]).
fn matches_by(
    stream: &mut StreamDefinition,
    event: SharedEvent,
    times: Option<&StepTimes<'_>>,
) -> Matches {
    let Some(sase) = &mut stream.sase_engine else {
        return Matches::default();
    };
    let cuts = evaluator::calls_cut();
    let left_out = evaluator::values_left_out();
    let statements = evaluator::statements_without_value();
    let clock_of = |step| times?.of(&stream.name_arc, step);
    let late = times.map(|times| times.late_for(&stream.name_arc));
    let clocks = StepClocks::new(&clock_of).late_by(late.unwrap_or_default());
    let completed = matches::offer(event, |event| sase.process_shared_by(event, &clocks));
    // However many runs the event is offered to, a cut counts it once, as a
    // condition without a value does.
    evaluator::count_cuts_as(cuts, 1);
    stream.calls_cut += evaluator::calls_cut() - cuts;
    stream.values_left_out += evaluator::values_left_out() - left_out;
    stream.statements_without_value += evaluator::statements_without_value() - statements;
    completed.unwrap_or_default()
}

/// Run each of `matches`, of the pattern of `stream`, its operator at `idx`,
/// through the operators after it: a match is made once the one before it is
/// through, and nothing but what the stream gave of that one is still held.
/// `by`: the time of the event that completed them, and whether that is no
/// time it gave ([`sequence_match_event`]). `unread`: as
/// [`execute_pipeline_sync`] has it.
///
/// One that the input event has too few bytes for is not made, and counts in
/// `calls_cut`: a smaller one after it may be. Once it has too few steps, no
/// other is looked at, and each of those left counts.
pub(super) fn run_matches(
    stream: &mut StreamDefinition,
    idx: usize,
    mut matches: Matches,
    by: (DateTime<Utc>, bool),
    functions: &FxHashMap<String, UserFunction>,
    unread: bool,
) -> Result<StreamProcessResult, super::error::EngineError> {
    let mut all: Option<StreamProcessResult> = None;
    let mut any = false;
    while let Some(next) = matches.first() {
        let RuntimeOp::Sequence(config) = &mut stream.operations[idx] else {
            debug_assert!(false, "'{}' has no pattern at {idx}", stream.name);
            break;
        };
        any = true;
        let event = match sequence_match_event(&stream.name_arc, config, next, by) {
            Ok(event) => event,
            Err(reason) => {
                let over = reason == Cut::Steps;
                let not_made = if over { matches.len() as u64 } else { 1 };
                evaluator::cut_for_input(not_made);
                stream.calls_cut += not_made;
                if over {
                    break;
                }
                matches.advance();
                continue;
            }
        };
        matches.advance();
        let after = idx + 1;
        let none = SkipFlags::none();
        let result = execute_pipeline_sync(stream, vec![event], after, none, functions, unread)?;
        match &mut all {
            Some(all) => all.take(result),
            None => all = Some(result),
        }
    }
    if let Some(RuntimeOp::Sequence(config)) = stream.operations.get_mut(idx).filter(|_| any) {
        config.keep_few_names();
    }
    let mut all = all.unwrap_or_default();
    super::output::by_route(&mut all.given);
    Ok(all)
}

#[cfg(test)]
mod tests {
    use varpulis_core::ast::Expr;
    use varpulis_core::Value;

    use super::evaluator;
    use crate::event::Event;
    use crate::sequence::SequenceContext;
    use crate::EvalBudget;

    fn print_line(exprs: &[Expr], stream: &str, event: &Event) -> String {
        let none = rustc_hash::FxHashMap::default();
        evaluator::print_line(exprs, stream, event, SequenceContext::empty(), &none)
    }

    fn log_text(event: &Event, field: &str) -> Option<String> {
        let data = Expr::Ident(field.to_string());
        let none = rustc_hash::FxHashMap::default();
        evaluator::log_text(event, Some(&data), SequenceContext::empty(), &none)
    }

    #[test]
    fn a_print_whose_text_passes_the_byte_budget_writes_null_and_is_counted() {
        // A hundred floats of 309 digits: the text of the list takes 31 KB,
        // measured and paid at its length. Its fields as `{:?}` writes them
        // take about 1.5 KB.
        let xs = Value::array((0..100).map(|_| Value::Float(1e308)).collect());
        let event = Event::new("T").with_field("xs", xs);
        let exprs = [Expr::Ident("xs".to_string())];
        let cuts = evaluator::calls_cut();
        {
            let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, 30 << 10));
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
        // The text of each value, 2 002 bytes, is written into the line, which
        // grows to twice its room as it fills. One value takes about 2 KB of
        // an evaluation's 16 KiB: it fits alone, and eight do not.
        let event = Event::new("T").with_field("s", "x".repeat(2000));
        let text = format!("\"{}\"", "x".repeat(2000));
        let eight = vec![Expr::Ident("s".to_string()); 8];
        let budget = EvalBudget::new(1_000_000, 16 << 10);
        let _budget = super::super::budget::enter(budget);
        let cuts = evaluator::calls_cut();
        assert_eq!(print_line(&eight[..1], "S", &event), text);
        assert_eq!(evaluator::calls_cut(), cuts);
        // Four values are written. The fifth is cut, where the line would
        // grow to 16 KB: it reads `null`, as does each after it, and the cut
        // counts once.
        let line = print_line(&eight, "S", &event);
        let nulls = ["null"; 4].join(" ");
        assert_eq!(line, format!("{text} {text} {text} {text} {nulls}"));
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
            assert_eq!(log_text(&event, field), Some(line));
        }
        // A thousand line breaks take 2 002 bytes, the quotes among them.
        let event = Event::new("T").with_field("s", "\n".repeat(1000));
        for (bytes, len) in [(1500, None), (2500, Some(2002))] {
            let _budget = super::super::budget::enter(EvalBudget::new(1_000_000, bytes));
            let logged = log_text(&event, "s");
            assert_eq!(logged.map(|text| text.len()), len);
        }
    }
}
