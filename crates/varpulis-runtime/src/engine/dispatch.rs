//! Event dispatch: processing incoming events through stream pipelines.
//!
//! This module contains the `impl Engine` methods for event processing:
//! `process()`, `process_shared()`, `process_inner()`, `process_batch()`,
//! `process_batch_shared()`, `process_batch_sync()`, and their helpers.

use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use tracing::{debug, warn};

use super::trace::TraceEntry;
use super::types::{
    RuntimeOp, RuntimeSource, StreamDefinition, StreamProcessResult, UserFunction, WindowType,
};
use super::{evaluator, pipeline, Engine};
use crate::event::{Event, SharedEvent};
use crate::sequence::SequenceContext;

/// When windows close on the event clock. A time window used to close only
/// when a later event reached it; now it closes once the clock of the event
/// types feeding it has passed its end, on any event of those types. An
/// absence (`-> NOT B within X`) completes the same way, once that clock has
/// passed its deadline; the pattern's own engine completes it sooner when
/// the clocks of the types that can cancel it have passed it (see
/// `SaseEngine::holding_types`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CloseAt {
    /// After a batch of input: every window the clocks of its sources have
    /// passed, with the stream's declared out-of-orderness, and every absence
    /// whose deadline they have passed.
    Clock,
    /// The end of a bounded input: every window, as far as it goes. The
    /// quiet types are released to the latest time read of the types
    /// feeding the stream: every absence, and every closure that ends its
    /// pattern under `.longest()` or `.subsets()`, whose deadline that time
    /// has passed completes, dated at its deadline. One whose deadline is
    /// later stays open: where a log stops says nothing about the time
    /// after it.
    EndOfInput,
}

/// What [`Engine::place`] made of an input event's time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placed {
    /// Its time was usable, and it keeps it.
    AtItsTime,
    /// It had no usable time, and goes at this time; at its arrival time
    /// when `None`.
    Unreadable(Option<DateTime<Utc>>),
}

/// A stream holding a time window or an absence, and the input event types
/// that feed it (through any chain of streams): it closes on their clocks.
pub(crate) struct WindowCloser {
    stream: String,
    sources: Box<[String]>,
    /// Time alone completes some of its pattern's matches: a negated step,
    /// or a closure that ends the pattern under `.longest()` or `.subsets()`.
    absences: bool,
}

impl Engine {
    /// An input event's time, before anything reads it. An event with no
    /// usable time is counted ([`super::LossCounters::times_unreadable`])
    /// and placed at the latest time read of its own type, else at the
    /// latest time read of any type, else left at its arrival time. It
    /// feeds neither time, and it starts or moves no type's clock or
    /// watermark (see [`Self::process_batch_sync`] and
    /// [`Self::pre_dispatch_watermark`]): windows and the watermark go by
    /// type, and at a time its type has not reached, it would make the next
    /// events of that type late.
    ///
    /// Only the types the program reads feed these times, so what is kept
    /// is bounded by the program, not by its input. A `timer()` fire, which
    /// the host makes, feeds neither.
    #[inline]
    fn place(&mut self, event: &Event) -> Placed {
        if event.time_unreadable() {
            self.times_unreadable += 1;
            let at = self
                .latest_event_time_by_type
                .get(&*event.event_type)
                .copied()
                .or(self.latest_event_time);
            return Placed::Unreadable(at.filter(|at| *at != event.timestamp));
        }
        match self.latest_event_time_by_type.get_mut(&*event.event_type) {
            Some(latest) => {
                if event.timestamp > *latest {
                    *latest = event.timestamp;
                }
            }
            None => {
                if !self.reads_time_of(&event.event_type) {
                    return Placed::AtItsTime;
                }
                self.latest_event_time_by_type
                    .insert(Arc::clone(&event.event_type), event.timestamp);
            }
        }
        if self.latest_event_time.is_none_or(|t| event.timestamp > t) {
            self.latest_event_time = Some(event.timestamp);
        }
        Placed::AtItsTime
    }

    /// Whether the events of a type feed the times [`Self::place`] keeps:
    /// the program reads the type, and it is not a `timer()` fire.
    pub(super) fn reads_time_of(&self, event_type: &str) -> bool {
        self.router.get_routes(event_type).is_some() && !self.is_timer_event(event_type)
    }

    /// [`Self::place`] an owned input event. Returns whether its time was
    /// usable.
    #[inline]
    fn note_time(&mut self, event: &mut Event) -> bool {
        match self.place(event) {
            Placed::AtItsTime => true,
            Placed::Unreadable(at) => {
                if let Some(at) = at {
                    event.timestamp = at;
                }
                false
            }
        }
    }

    /// [`Self::place`] a shared input event, copied only when it moves.
    #[cfg(feature = "async-runtime")]
    #[inline]
    fn note_time_shared(&mut self, event: &mut SharedEvent) {
        if let Placed::Unreadable(Some(at)) = self.place(event) {
            Arc::make_mut(event).timestamp = at;
        }
    }

    /// Process an incoming event (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process(&mut self, mut event: Event) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        self.events_processed += 1;
        self.note_time(&mut event);
        self.observe_pause_on_ingest(1);
        self.process_inner(Arc::new(event)).await
    }

    /// Process a pre-wrapped SharedEvent (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_shared(
        &mut self,
        mut event: SharedEvent,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        self.events_processed += 1;
        self.note_time_shared(&mut event);
        self.observe_pause_on_ingest(1);
        self.process_inner(event).await
    }

    /// Hot-path check for the source pause flag.
    ///
    /// Single relaxed atomic load on the not-paused fast path (compiles to a
    /// plain load on x86/aarch64). When the flag is set, increments
    /// `events_ingested_while_paused` so operators and tests can verify the
    /// pause signal reached the connectors. Does NOT refuse the batch — the
    /// in-flight events must drain so the next checkpoint snapshot is
    /// coherent; refusing connector input mid-flight is the connector's job
    /// (it cooperates by checking [`source_pause_handle`] before polling
    /// upstream).
    #[inline]
    pub(super) fn observe_pause_on_ingest(&mut self, batch_size: usize) {
        if self
            .source_paused
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            self.events_ingested_while_paused = self
                .events_ingested_while_paused
                .saturating_add(batch_size as u64);
        }
    }

    /// Internal processing logic shared by process() and process_shared() (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    async fn process_inner(&mut self, event: SharedEvent) -> Result<(), super::error::EngineError> {
        // Record incoming event in Prometheus
        if let Some(ref m) = self.metrics {
            m.record_event(&event.event_type);
        }

        // Watermark: late-data check + per-source observe, shared with the
        // batch dispatch paths. Returns true when the event was consumed as
        // late (dropped or routed to a side-output) and must not be dispatched.
        if self.pre_dispatch_watermark(&event) {
            return Ok(());
        }

        // Each event carries how many streams it has passed through. A chain
        // with no circle passes its event on whatever its length; see
        // `max_chain_depth`. SharedEvent avoids cloning.
        let mut pending_events: VecDeque<(SharedEvent, usize)> =
            VecDeque::from([(event.clone(), 0)]);
        let max_chain_depth = self.max_chain_depth();

        // Process events iteratively, feeding output to dependent streams
        while let Some((current_event, depth)) = pending_events.pop_front() {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see \
                     (a function's `emit`); stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }

            // Collect stream names to avoid borrowing issues
            // PERF: Arc<[String]> clone is O(1) - just atomic increment, not deep copy
            let stream_names: Arc<[String]> = self
                .router
                .get_routes(&current_event.event_type)
                .cloned()
                .unwrap_or_else(|| Arc::from([]));

            for stream_name in stream_names.iter() {
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    // Record trace: event routed to stream
                    if self.trace_collector.is_enabled() {
                        self.trace_collector.record(TraceEntry::StreamMatched {
                            stream_name: stream_name.clone(),
                            event_type: current_event.event_type.to_string(),
                        });
                    }

                    let start = std::time::Instant::now();
                    let result = Self::process_stream_with_functions(
                        stream,
                        Arc::clone(&current_event),
                        &self.functions,
                        self.sinks.cache(),
                    )
                    .await?;

                    // Record trace: pipeline result
                    if self.trace_collector.is_enabled() {
                        Self::record_trace_for_result(
                            &mut self.trace_collector,
                            stream_name,
                            stream,
                            &result,
                        );
                    }

                    // Record per-stream processing metrics
                    if let Some(ref m) = self.metrics {
                        m.record_processing(stream_name, start.elapsed().as_secs_f64());
                    }

                    // Check if we need to send output_events to the output channel.
                    // This is true when there are no .emit() events AND the stream has
                    // a .process() UDF or a .to() sink (so sink events appear in the
                    // live event stream / WebSocket relay).
                    let send_outputs = result.emitted_events.is_empty()
                        && stream
                            .operations
                            .iter()
                            .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)));

                    // Send emitted events to output channel (non-blocking)
                    // PERF: Use send_output_shared for zero-copy when using SharedEvent channel
                    if self.output_channel.is_some() {
                        for emitted in &result.emitted_events {
                            self.output_events_emitted += 1;
                            if let Some(ref m) = self.metrics {
                                m.record_output_event("pipeline", &emitted.event_type);
                            }
                            self.send_output_shared_async(emitted).await;
                        }
                        if send_outputs {
                            for output in &result.output_events {
                                self.output_events_emitted += 1;
                                if let Some(ref m) = self.metrics {
                                    m.record_output_event("pipeline", &output.event_type);
                                }
                                self.send_output_shared_async(output).await;
                            }
                        }
                    } else {
                        // Benchmark mode: just count, don't send
                        self.output_events_emitted += result.emitted_events.len() as u64;
                        if send_outputs {
                            self.output_events_emitted += result.output_events.len() as u64;
                        }
                    }

                    // Count events sent to connector sinks via .to() operations.
                    // Skip if already counted via output_events above (avoids double-counting).
                    if !send_outputs {
                        self.output_events_emitted += result.sink_events_sent;
                    }

                    // Queue output events for processing by dependent streams
                    for output_event in result.output_events {
                        pending_events.push_back((output_event, depth + 1));
                    }
                }
            }
        }

        // C2b: graduate any event-time windows the watermark passed while
        // observing this event. No-op unless watermark tracking is enabled.
        self.flush_watermark().await?;

        // Update active streams gauge
        if let Some(ref m) = self.metrics {
            m.set_stream_count(self.streams.len());
        }

        Ok(())
    }

    /// Pre-dispatch watermark bookkeeping shared by every dispatch path.
    ///
    /// Returns `true` when the event is late and was consumed here — dropped, or
    /// routed to a configured side-output — and therefore must NOT be dispatched
    /// to streams. Fully synchronous so the sync `process_batch_sync` hot path
    /// can call it too. Before this existed the late-data check + per-source
    /// observe lived only in `process_inner`, so batch ingestion (the default
    /// `run`/`simulate` paths) silently processed late events as on-time and
    /// never advanced the watermark. In benchmark mode (no tracker) this is a
    /// single `Option` branch per event.
    fn pre_dispatch_watermark(&mut self, event: &SharedEvent) -> bool {
        // 0. A `timer()` fire is made by the engine's host, not read from a
        //    source: it is never late, and it is no source of the watermark.
        //    Judged against the data's watermark, a timer driven by a clock
        //    behind the data was dropped on every fire, and counted nowhere.
        if self.watermark_tracker.is_some() && self.is_timer_event(&event.event_type) {
            return false;
        }
        // 1. Late-data check against the CURRENT effective watermark.
        if let Some(ref tracker) = self.watermark_tracker {
            if let Some(effective_wm) = tracker.effective_watermark() {
                if event.timestamp < effective_wm {
                    // Event is behind the watermark — allowed only if some target
                    // stream's configured lateness still covers it.
                    let mut allowed = false;
                    if let Some(stream_names) = self.router.get_routes(&event.event_type) {
                        for sn in stream_names.iter() {
                            if let Some(cfg) = self.late_data_configs.get(sn) {
                                if event.timestamp >= effective_wm - cfg.allowed_lateness {
                                    allowed = true;
                                    break;
                                }
                            }
                        }
                    }
                    if !allowed && !self.late_data_configs.is_empty() {
                        // Route to side-output if configured, otherwise drop.
                        let mut routed = false;
                        if let Some(stream_names) = self.router.get_routes(&event.event_type) {
                            for sn in stream_names.iter() {
                                if let Some(cfg) = self.late_data_configs.get(sn) {
                                    if let Some(ref side_stream) = cfg.side_output_stream {
                                        debug!(
                                            "Routing late event to side-output '{}' type={} ts={}",
                                            side_stream, event.event_type, event.timestamp
                                        );
                                        let mut late_event = (**event).clone();
                                        late_event.event_type = side_stream.clone().into();
                                        self.send_output(late_event);
                                        routed = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if !routed {
                            debug!(
                                "Dropping late event type={} ts={} (watermark={})",
                                event.event_type, event.timestamp, effective_wm
                            );
                            self.late_events += 1;
                        }
                        return true;
                    }
                }
            }
        }
        // 2. Observe the event to advance per-source watermarks. The window
        //    flush itself is a separate concern (event-time close is tracked in
        //    a follow-up); here we only keep the watermark advancing correctly
        //    across all ingestion paths. An event with no usable time is not
        //    observed: at a time its type has not reached (another type's, or
        //    its arrival), it would start or move its type's watermark (see
        //    `place`).
        if let Some(ref mut tracker) = self.watermark_tracker {
            if !event.time_unreadable() {
                tracker.observe_event(&event.event_type, event.timestamp);
            }
        }
        false
    }

    /// Whether `event_type` is what a `timer()` source fires: a
    /// `Timer_<stream>` routed only to timer streams.
    fn is_timer_event(&self, event_type: &str) -> bool {
        if !event_type.starts_with("Timer_") {
            return false;
        }
        self.router.get_routes(event_type).is_some_and(|names| {
            !names.is_empty()
                && names.iter().all(|sn| {
                    self.streams
                        .get(sn.as_str())
                        .is_some_and(|s| matches!(s.source, RuntimeSource::Timer(_)))
                })
        })
    }

    /// Effective event-time watermark across all sources, if watermark tracking
    /// is enabled. Exposed for CLI/host loops and tests that need to observe
    /// event-time progress. (Fully-qualified return type: this method is also
    /// part of the sync path, available without `async-runtime`.)
    pub fn effective_watermark(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.watermark_tracker
            .as_ref()
            .and_then(|t| t.effective_watermark())
    }

    /// Process a batch of events for improved throughput (async-runtime only).
    ///
    /// Consecutive events with the same type (at the same chain depth) are
    /// grouped into a **run** and pushed through the pipeline in a single
    /// `execute_pipeline` call when the target stream is batch-safe (see
    /// `stream_is_batch_safe`). This amortizes the
    /// per-event dispatch cost and — critically — lets `.to()` hand whole
    /// batches to sink connectors instead of one event at a time. Because
    /// runs are consecutive, global FIFO order is preserved exactly.
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_batch(
        &mut self,
        mut events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        for event in &mut events {
            self.note_time(event);
        }
        self.observe_pause_on_ingest(batch_size);

        // Update Prometheus metrics
        if let Some(ref m) = self.metrics {
            for event in &events {
                m.record_event(&event.event_type);
            }
        }

        // Pre-allocate pending events with capacity for batch + some derived events
        // Use VecDeque so we can process in FIFO order (push_back + pop_front)
        let mut pending_events: VecDeque<(SharedEvent, usize)> =
            VecDeque::with_capacity(batch_size + batch_size / 4);

        // Convert to SharedEvents; drop / side-output late events via the shared
        // watermark pre-pass (previously only process_inner ran this, so batch
        // ingestion ignored allowed_lateness / side-outputs entirely).
        for event in events {
            let shared = Arc::new(event);
            if self.pre_dispatch_watermark(&shared) {
                continue;
            }
            pending_events.push_back((shared, 0));
        }

        let max_chain_depth = self.max_chain_depth();

        // Collect emitted events to send in batch
        let mut emitted_batch: Vec<SharedEvent> = Vec::with_capacity(batch_size / 10);

        // Process all events in FIFO order (critical for sequence patterns!)
        while let Some((current_event, depth)) = pending_events.pop_front() {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see \
                     (a function's `emit`); stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }

            // Get stream names for this event type (Arc clone is O(1)).
            let stream_names: Arc<[String]> = self
                .router
                .get_routes(&current_event.event_type)
                .cloned()
                .unwrap_or_else(|| Arc::from([]));

            // Gather a run of consecutive pending events of the same type and
            // depth — but ONLY when the type routes to a single stream. With
            // multiple target streams, batching a whole run and processing it
            // per-stream would emit [S,S,T,T], whereas the per-event dispatch
            // paths (process_inner / process_batch_shared) emit the interleaved
            // [S,T,S,T]; a downstream merge/sequence consuming both S and T
            // would then observe a different event order depending on batch
            // boundaries. Single-target runs have no cross-stream interleave,
            // so batching stays safe (and beneficial) there.
            let mut run: Vec<SharedEvent> = vec![current_event];
            if stream_names.len() == 1 {
                while let Some((next, next_depth)) = pending_events.front() {
                    if *next_depth == depth && next.event_type == run[0].event_type {
                        let (event, _) = pending_events
                            .pop_front()
                            .expect("front() just returned Some");
                        run.push(event);
                    } else {
                        break;
                    }
                }
            }

            for stream_name in stream_names.iter() {
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    // Record trace: event routed to stream
                    if self.trace_collector.is_enabled() {
                        self.trace_collector.record(TraceEntry::StreamMatched {
                            stream_name: stream_name.clone(),
                            event_type: run[0].event_type.to_string(),
                        });
                    }

                    let start = std::time::Instant::now();

                    if run.len() > 1 && Self::stream_is_batch_safe(stream) {
                        // Stateless run: one pipeline pass over the whole run.
                        let result = Self::process_stream_run(
                            stream,
                            run.clone(),
                            &self.functions,
                            self.sinks.cache(),
                        )
                        .await?;
                        Self::fold_stream_result(
                            stream,
                            stream_name,
                            result,
                            &mut self.trace_collector,
                            &mut self.output_events_emitted,
                            &mut emitted_batch,
                            &mut pending_events,
                            depth,
                        );
                    } else {
                        // Stateful/order-sensitive stream: per-event, exactly
                        // as before.
                        for event in &run {
                            let result = Self::process_stream_with_functions(
                                stream,
                                Arc::clone(event),
                                &self.functions,
                                self.sinks.cache(),
                            )
                            .await?;
                            Self::fold_stream_result(
                                stream,
                                stream_name,
                                result,
                                &mut self.trace_collector,
                                &mut self.output_events_emitted,
                                &mut emitted_batch,
                                &mut pending_events,
                                depth,
                            );
                        }
                    }

                    // Record per-stream processing in Prometheus
                    if let Some(ref m) = self.metrics {
                        m.record_processing(stream_name, start.elapsed().as_secs_f64());
                    }
                }
            }
        }

        // Send all emitted events in batch (non-blocking to avoid async overhead)
        // PERF: Use send_output_shared to avoid cloning in benchmark mode
        for emitted in &emitted_batch {
            self.send_output_shared_async(emitted).await;
        }

        // Update Prometheus output metrics
        if let Some(ref m) = self.metrics {
            for emitted in &emitted_batch {
                m.record_output_event("pipeline", &emitted.event_type);
            }
            m.set_stream_count(self.streams.len());
        }

        // C2b: graduate any event-time windows the watermark passed during
        // this batch. Once per batch — the watermark only advances from the
        // observe calls made above. No-op unless watermark tracking is on.
        self.flush_watermark().await?;

        Ok(())
    }

    /// Synchronous batch processing for maximum throughput.
    /// Use this when no .to() sink operations are in the pipeline (e.g., benchmark mode).
    /// Avoids async runtime overhead completely.
    pub fn process_batch_sync(
        &mut self,
        events: Vec<Event>,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        self.observe_pause_on_ingest(batch_size);

        // Pre-allocate pending events with capacity for batch + some derived events
        // Use VecDeque so we can process in FIFO order (push_back + pop_front)
        let mut pending_events: VecDeque<(SharedEvent, usize)> =
            VecDeque::with_capacity(batch_size + batch_size / 4);

        // Place each event, then convert it to a SharedEvent; drop /
        // side-output late events via the shared watermark pre-pass
        // (previously only process_inner ran this, so batch ingestion
        // ignored allowed_lateness / side-outputs entirely). An event with
        // no usable time moves no type's clock (see `place`).
        for mut event in events {
            let readable = self.note_time(&mut event);
            let shared = Arc::new(event);
            if self.pre_dispatch_watermark(&shared) {
                continue;
            }
            if readable {
                self.observe_source_clock(&shared);
            }
            pending_events.push_back((shared, 0));
        }

        let max_chain_depth = self.max_chain_depth();

        // Collect emitted events to send in batch
        let mut emitted_batch: Vec<SharedEvent> = Vec::with_capacity(batch_size / 10);

        // Process all events in FIFO order (critical for sequence patterns!)
        while let Some((current_event, depth)) = pending_events.pop_front() {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see \
                     (a function's `emit`); stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }
            self.dispatch_sync_event(
                current_event,
                depth,
                &mut pending_events,
                &mut emitted_batch,
            )?;
        }

        // Then every window the batch moved the clocks past closes, upstream
        // first, whichever stream or partition its last event belonged to;
        // with an idle grace, a type gone quiet has moved on too.
        if self.idle_grace.is_some() {
            self.advance_quiet_sources(std::time::Instant::now());
        }
        self.close_windows_into(CloseAt::Clock, &mut emitted_batch)?;

        // Send all emitted events in batch (non-blocking to avoid async overhead)
        // PERF: Use send_output_shared to avoid cloning in benchmark mode
        for emitted in &emitted_batch {
            self.send_output_shared(emitted);
        }

        Ok(())
    }

    /// Move the clock of an input event's type to its timestamp when later.
    fn observe_source_clock(&mut self, event: &SharedEvent) {
        match self.source_clocks.get_mut(&*event.event_type) {
            Some(clock) => {
                if event.timestamp > *clock {
                    *clock = event.timestamp;
                }
            }
            None => {
                self.source_clocks
                    .insert(event.event_type.to_string(), event.timestamp);
            }
        }
        if self.idle_grace.is_some() {
            let now = std::time::Instant::now();
            self.first_read.get_or_insert((event.timestamp, now));
            match self.source_seen.get_mut(&*event.event_type) {
                Some((latest, seen_at)) => {
                    if event.timestamp > *latest {
                        *latest = event.timestamp;
                    }
                    *seen_at = now;
                }
                None => {
                    self.source_seen
                        .insert(event.event_type.to_string(), (event.timestamp, now));
                }
            }
        }
    }

    /// For a live host: once an input event type has sent nothing for
    /// `grace` of wall-clock time, its event time moves on with the wall
    /// clock, less the grace (events still in flight may be that late), so
    /// the windows it feeds close even when it has nothing more to say. A
    /// brute force on a sparse source is then raised about a grace after its
    /// window ends, instead of whenever that source speaks again.
    ///
    /// `None`, the default, judges a program in event time alone, which a
    /// replay needs: the same events give the same alerts however fast they
    /// are fed. [`Self::tick_sync_at`] applies it while nothing arrives.
    pub fn set_idle_grace(&mut self, grace: Option<std::time::Duration>) {
        self.idle_grace = grace;
        if grace.is_none() {
            self.source_seen.clear();
            self.first_read = None;
            self.unread_clock = None;
        }
        self.seed_quiet_sources();
    }

    /// Start counting silence from now for every type whose clock is known
    /// but that has not been read since (a restored snapshot, a grace just
    /// set), and for the types not read yet, from the latest time read.
    pub(super) fn seed_quiet_sources(&mut self) {
        if self.idle_grace.is_none() {
            return;
        }
        let now = std::time::Instant::now();
        for (source, clock) in &self.source_clocks {
            self.source_seen
                .entry(source.clone())
                .or_insert((*clock, now));
        }
        if self.first_read.is_none() {
            if let Some(latest) = self.source_clocks.values().max() {
                self.first_read = Some((*latest, now));
            }
        }
    }

    /// Move the clock of every type that has been quiet past the grace to
    /// its latest event time plus the silence beyond the grace, as of `now`.
    fn advance_quiet_sources(&mut self, now: std::time::Instant) {
        let Some(grace) = self.idle_grace else {
            return;
        };
        for (source, (latest, seen_at)) in &self.source_seen {
            let silent = now.saturating_duration_since(*seen_at);
            let Some(beyond) = silent.checked_sub(grace) else {
                continue;
            };
            let Ok(beyond) = chrono::Duration::from_std(beyond) else {
                continue;
            };
            let moved = *latest + beyond;
            match self.source_clocks.get_mut(source) {
                Some(clock) => {
                    if moved > *clock {
                        *clock = moved;
                    }
                }
                None => {
                    self.source_clocks.insert(source.clone(), moved);
                }
            }
        }
        // A type not read yet has been quiet since the first event read.
        self.unread_clock = self.first_read.and_then(|(first, read_at)| {
            let beyond = now.saturating_duration_since(read_at).checked_sub(grace)?;
            Some(first + chrono::Duration::from_std(beyond).ok()?)
        });
    }

    /// Close, as of `now`, the windows that time has closed while nothing
    /// arrived: with an idle grace set, a quiet type's event time has moved
    /// on (see [`Self::set_idle_grace`]). A live host calls it when it has
    /// had nothing to feed for a while; without a grace it only closes what
    /// the clocks already passed. What is emitted is collected like the
    /// output of a batch.
    pub fn tick_sync_at(
        &mut self,
        now: std::time::Instant,
    ) -> Result<(), super::error::EngineError> {
        self.advance_quiet_sources(now);
        self.close_windows_sync(CloseAt::Clock)
    }

    /// The streams holding a time window or an absence, upstream first, so
    /// that what one emits reaches the streams below it before they close,
    /// each with the input event types that feed it. Worked out once per set
    /// of streams: a stream's output is routed under the stream's name, so
    /// the routes are the edges.
    fn window_close_order(&mut self) -> Arc<[WindowCloser]> {
        if let Some(order) = &self.window_close_order {
            return Arc::clone(order);
        }
        let routes = self.router.all_routes();
        let mut inputs: FxHashMap<&str, Vec<&str>> = FxHashMap::default();
        for (key, streams) in routes {
            for stream in streams.iter() {
                inputs
                    .entry(stream.as_str())
                    .or_default()
                    .push(key.as_str());
            }
        }

        fn downstream_first<'a>(
            name: &'a str,
            routes: &'a FxHashMap<String, Arc<[String]>>,
            seen: &mut rustc_hash::FxHashSet<&'a str>,
            post: &mut Vec<&'a str>,
        ) {
            if !seen.insert(name) {
                return;
            }
            if let Some(children) = routes.get(name) {
                for child in children.iter() {
                    downstream_first(child, routes, seen, post);
                }
            }
            post.push(name);
        }

        fn sources<'a>(
            name: &'a str,
            inputs: &FxHashMap<&'a str, Vec<&'a str>>,
            streams: &FxHashMap<String, StreamDefinition>,
            seen: &mut rustc_hash::FxHashSet<&'a str>,
            out: &mut Vec<String>,
        ) {
            for &input in inputs.get(name).into_iter().flatten() {
                if streams.contains_key(input) {
                    if seen.insert(input) {
                        sources(input, inputs, streams, seen, out);
                    }
                } else if !out.iter().any(|known| known == input) {
                    out.push(input.to_string());
                }
            }
        }

        let mut names: Vec<&str> = self.streams.keys().map(String::as_str).collect();
        names.sort_unstable();
        let mut seen = rustc_hash::FxHashSet::default();
        let mut post = Vec::with_capacity(names.len());
        for name in names {
            downstream_first(name, routes, &mut seen, &mut post);
        }
        let order: Arc<[WindowCloser]> = post
            .into_iter()
            .rev()
            .filter_map(|name| {
                let stream = self.streams.get(name)?;
                // An absence, or a closure that ends its pattern under
                // `.longest()` or `.subsets()`: time completes their matches.
                let absences = stream.sase_engine.as_ref().is_some_and(|sase| {
                    sase.time_semantics() == crate::sase::TimeSemantics::EventTime
                        && sase.completes_on_time()
                });
                (absences || stream.operations.iter().any(Self::is_time_window))
                    .then_some((name, absences))
            })
            .map(|(name, absences)| {
                let mut found = Vec::new();
                let mut seen = rustc_hash::FxHashSet::default();
                sources(name, &inputs, &self.streams, &mut seen, &mut found);
                WindowCloser {
                    stream: name.to_string(),
                    sources: found.into_boxed_slice(),
                    absences,
                }
            })
            .collect();
        self.window_close_order = Some(Arc::clone(&order));
        order
    }

    /// Whether an op holds events for a span of event time.
    fn is_time_window(op: &RuntimeOp) -> bool {
        match op {
            RuntimeOp::Window(w) => {
                !matches!(w, WindowType::Count(_) | WindowType::SlidingCount(_))
            }
            #[cfg(feature = "arrow")]
            RuntimeOp::WindowedColumnarAggregate(_)
            | RuntimeOp::PartitionedWindowedColumnarAggregate(_) => true,
            _ => false,
        }
    }

    /// Close the windows `at` calls for, send what they emit, and pass what
    /// they output to the streams below. See [`CloseAt`].
    pub(super) fn close_windows_sync(
        &mut self,
        at: CloseAt,
    ) -> Result<(), super::error::EngineError> {
        let mut emitted_batch = Vec::new();
        self.close_windows_into(at, &mut emitted_batch)?;
        for emitted in &emitted_batch {
            self.send_output_shared(emitted);
        }
        Ok(())
    }

    /// [`Self::close_windows_sync`], collecting what is emitted into
    /// `emitted_batch` so it goes out in order with the batch's own output.
    fn close_windows_into(
        &mut self,
        at: CloseAt,
        emitted_batch: &mut Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        let order = self.window_close_order();
        for closer in order.iter() {
            // The clocks of the sources feeding it; one never seen does not
            // hold it back.
            let clocks = || {
                closer
                    .sources
                    .iter()
                    .filter_map(|source| self.source_clocks.get(source.as_str()).copied())
            };
            // The end of the input releases the quiet ones to the latest.
            let latest = clocks().max();
            let out_of_order = self.window_out_of_order.get(&closer.stream).copied();
            let tolerated = |clock: DateTime<Utc>| match out_of_order {
                Some(out_of_order) => clock - out_of_order,
                None => clock,
            };
            let wm = match at {
                CloseAt::EndOfInput => DateTime::<Utc>::MAX_UTC,
                CloseAt::Clock => {
                    // The slowest of them.
                    let Some(clock) = clocks().min() else {
                        continue;
                    };
                    tolerated(clock)
                }
            };
            let unread_clock = self.unread_clock;
            let stream_name = &closer.stream;
            let Some(stream) = self.streams.get_mut(stream_name) else {
                continue;
            };
            // Only event time confirms an absence: the clocks, or the end of
            // the input, which releases the quiet types to the latest time
            // read of the types feeding the stream. A type that can cancel
            // or extend a run and has not been read holds them all: live,
            // until it has been quiet past the idle grace since the first
            // event read; in a replay, until the end of the input.
            let absences_at = match at {
                CloseAt::Clock
                    if closer.absences
                        && stream
                            .sase_engine
                            .as_mut()
                            .is_some_and(|sase| sase.awaits_an_unread_type()) =>
                {
                    unread_clock.map(|clock| tolerated(clock).min(wm))
                }
                CloseAt::Clock => Some(wm),
                CloseAt::EndOfInput => latest,
            };
            if let Some(absences_at) = absences_at.filter(|_| closer.absences) {
                if let Some((sequence_idx, matches)) = Self::collect_absences(stream, absences_at) {
                    self.run_closed(
                        stream_name,
                        matches,
                        sequence_idx + 1,
                        pipeline::SkipFlags::none(),
                        at,
                        emitted_batch,
                    )?;
                }
            }
            let Some(stream) = self.streams.get_mut(stream_name) else {
                continue;
            };
            let Some((window_idx, emissions)) = Self::collect_clock_closes(stream, wm) else {
                continue;
            };
            for expired in emissions {
                self.run_closed(
                    stream_name,
                    expired,
                    window_idx + 1,
                    pipeline::SkipFlags::for_post_window(),
                    at,
                    emitted_batch,
                )?;
            }
        }
        Ok(())
    }

    /// Run what a close took from a stream through the rest of its pipeline,
    /// from `start_idx`: send what it emits, and pass what it outputs to the
    /// streams below.
    fn run_closed(
        &mut self,
        stream_name: &str,
        events: Vec<SharedEvent>,
        start_idx: usize,
        skip_flags: pipeline::SkipFlags,
        at: CloseAt,
        emitted_batch: &mut Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        let max_chain_depth = self.max_chain_depth();
        let Some(stream) = self.streams.get_mut(stream_name) else {
            return Ok(());
        };
        let routed = output_routed(&self.router, stream_name, stream);
        let forwards = stream
            .operations
            .iter()
            .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)));
        let result = pipeline::execute_pipeline_sync(
            stream,
            events,
            start_idx,
            skip_flags,
            &self.functions,
            false,
        )?;
        self.output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        emitted_batch.extend(result.emitted_events);
        // Outputs reach the output channel as on the dispatch path
        // (`.process()` / `.to()` streams without an `.emit()`), and, at
        // the end of the input, from any stream that emits nothing, as
        // the end-of-input drain always sent them.
        let forward_outputs = !has_emitted
            && match at {
                CloseAt::EndOfInput => !forwards,
                CloseAt::Clock => forwards,
            };
        if forward_outputs {
            self.output_events_emitted += result.output_events.len() as u64;
            emitted_batch.extend(result.output_events.iter().map(Arc::clone));
        } else {
            self.output_events_emitted += result.sink_events_sent;
        }
        if routed {
            let mut downstream: VecDeque<(SharedEvent, usize)> =
                result.output_events.into_iter().map(|e| (e, 1)).collect();
            while let Some((event, depth)) = downstream.pop_front() {
                if depth >= max_chain_depth {
                    continue;
                }
                self.dispatch_sync_event(event, depth, &mut downstream, emitted_batch)?;
            }
        }
        Ok(())
    }

    /// What event time `wm` has completed in a stream's pattern: each run
    /// whose negated step saw no forbidden event before its deadline, and
    /// each closure that ends the pattern whose `within` has passed (under
    /// `.longest()` or `.subsets()`), as the event the pattern emits for it,
    /// and the index of the pattern's op.
    fn collect_absences(
        stream: &mut StreamDefinition,
        wm: DateTime<Utc>,
    ) -> Option<(usize, Vec<SharedEvent>)> {
        let sase = stream.sase_engine.as_mut()?;
        // Where the pattern's own events have already taken it there is
        // nothing new to confirm, and its watermark does not move back.
        if sase.watermark().is_some_and(|own| own >= wm) {
            return None;
        }
        let completed = sase.advance_watermark(wm);
        if completed.is_empty() {
            return None;
        }
        let (sequence_idx, seq_cfg) =
            stream
                .operations
                .iter()
                .enumerate()
                .find_map(|(idx, op)| match op {
                    RuntimeOp::Sequence(seq_cfg) => Some((idx, seq_cfg)),
                    _ => None,
                })?;
        let matches = completed
            .iter()
            .map(|m| pipeline::sequence_match_event(&stream.name_arc, seq_cfg, m, wm, false))
            .collect();
        Some((sequence_idx, matches))
    }

    /// Take from a stream's first time window what event time `wm` has closed:
    /// one emission per window and partition, and the index of the window op.
    /// A window closes as an event of its own arriving at `wm` would close it;
    /// a sliding window emits at each slide `wm` reaches.
    fn collect_clock_closes(
        stream: &mut StreamDefinition,
        wm: DateTime<Utc>,
    ) -> Option<(usize, Vec<Vec<SharedEvent>>)> {
        let wm_ms = wm.timestamp_millis();
        let unkeyed = |closed: Vec<(String, Vec<SharedEvent>)>| -> Vec<Vec<SharedEvent>> {
            closed.into_iter().map(|(_, events)| events).collect()
        };
        for (idx, op) in stream.operations.iter_mut().enumerate() {
            let emissions: Vec<Vec<SharedEvent>> = match op {
                RuntimeOp::Window(window) => match window {
                    WindowType::Tumbling(w) => w.close_through(wm).into_iter().collect(),
                    WindowType::PartitionedTumbling(w) => unkeyed(w.close_through(wm)),
                    WindowType::Session(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm)
                        .into_iter()
                        .map(|(_, events)| events)
                        .collect(),
                    WindowType::Session(w) => w.close_past(wm).into_iter().collect(),
                    WindowType::PartitionedSession(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm)
                        .into_iter()
                        .map(|(_, _, events)| events)
                        .collect(),
                    WindowType::PartitionedSession(w) => unkeyed(w.close_past(wm)),
                    WindowType::BinnedSliding(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm_ms)
                        .into_iter()
                        .map(|(_, events)| events)
                        .collect(),
                    WindowType::BinnedSliding(w) if w.slide_due(wm) => {
                        w.advance_watermark(wm).into_iter().collect()
                    }
                    WindowType::PartitionedBinnedSliding(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm_ms)
                        .into_iter()
                        .map(|(_, _, events)| events)
                        .collect(),
                    WindowType::PartitionedBinnedSliding(w) => unkeyed(w.advance_due(wm)),
                    WindowType::Sliding(w) if w.slide_due(wm) => {
                        w.advance_watermark(wm).into_iter().collect()
                    }
                    WindowType::PartitionedSliding(w) => unkeyed(w.advance_due(wm)),
                    _ => Vec::new(),
                },
                #[cfg(feature = "arrow")]
                RuntimeOp::WindowedColumnarAggregate(state) => {
                    let bin_ms = state.bin_duration_ms;
                    state
                        .flush_through(wm_ms)
                        .into_iter()
                        .map(|(bin_start_ms, result)| {
                            vec![Self::aggregation_result_event(
                                bin_start_ms + bin_ms,
                                result,
                            )]
                        })
                        .collect()
                }
                #[cfg(feature = "arrow")]
                RuntimeOp::PartitionedWindowedColumnarAggregate(state) => {
                    let bin_ms = state.bin_duration_ms;
                    let partition_key = state.partition_key.clone();
                    state
                        .flush_through(wm_ms)
                        .into_iter()
                        .map(|(bin_start_ms, key, mut result)| {
                            result.insert(
                                partition_key.clone(),
                                varpulis_core::Value::Str(key.into()),
                            );
                            vec![Self::aggregation_result_event(
                                bin_start_ms + bin_ms,
                                result,
                            )]
                        })
                        .collect()
                }
                _ => continue,
            };
            return (!emissions.is_empty()).then_some((idx, emissions));
        }
        None
    }

    /// Route one event to the streams that read its type, run each of them,
    /// and queue what they output for the streams below.
    fn dispatch_sync_event(
        &mut self,
        current_event: SharedEvent,
        depth: usize,
        pending_events: &mut VecDeque<(SharedEvent, usize)>,
        emitted_batch: &mut Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        // Get stream names (Arc clone is O(1))
        let stream_names: Arc<[String]> = self
            .router
            .get_routes(&current_event.event_type)
            .cloned()
            .unwrap_or_else(|| Arc::from([]));

        for stream_name in stream_names.iter() {
            if let Some(stream) = self.streams.get_mut(stream_name) {
                // Record trace: event routed to stream
                if self.trace_collector.is_enabled() {
                    self.trace_collector.record(TraceEntry::StreamMatched {
                        stream_name: stream_name.clone(),
                        event_type: current_event.event_type.to_string(),
                    });
                }

                // Skip output clone+rename when stream has no downstream routes.
                // When skipped, output_events keep their original event_type, so
                // they MUST NOT be queued for downstream routing (they would
                // loop back to the same streams that just processed them).
                let skip_rename = !output_routed(&self.router, stream_name, stream);
                let result = Self::process_stream_sync(
                    stream,
                    Arc::clone(&current_event),
                    &self.functions,
                    skip_rename,
                )?;

                // Record trace: pipeline result
                if self.trace_collector.is_enabled() {
                    Self::record_trace_for_result(
                        &mut self.trace_collector,
                        stream_name,
                        stream,
                        &result,
                    );
                }

                // Collect emitted events for batch sending
                self.output_events_emitted += result.emitted_events.len() as u64;
                let has_emitted = !result.emitted_events.is_empty();
                emitted_batch.extend(result.emitted_events);

                // If .process() or .to() was used but no .emit(), send output_events
                // to the output channel so they appear in the live event stream.
                let forward_outputs = !has_emitted
                    && stream
                        .operations
                        .iter()
                        .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)));
                if forward_outputs {
                    self.output_events_emitted += result.output_events.len() as u64;
                    emitted_batch.extend(result.output_events.iter().map(Arc::clone));
                }

                // Count sink events only when not already counted via forwarded outputs
                if !forward_outputs {
                    self.output_events_emitted += result.sink_events_sent;
                }

                // Queue output events for downstream routing.
                // Skip when skip_rename is true: those events still carry the
                // original event_type and would re-enter the same streams,
                // causing a loop until the chain bound.
                if !skip_rename {
                    for output_event in result.output_events {
                        pending_events.push_back((output_event, depth + 1));
                    }
                }
            }
        }
        Ok(())
    }

    /// Synchronous stream processing - no async operations.
    /// Skips .to() sink operations (which are the only async parts).
    /// When `skip_output_rename` is true, output events skip the clone+rename step.
    fn process_stream_sync(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        skip_output_rename: bool,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // For merge sources, check if the event passes the appropriate filter
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut passes_filter = false;
            let mut dropped_without_value = false;
            let cuts = evaluator::calls_cut();
            for ms in sources {
                if ms.event_type == *event.event_type {
                    if let Some(ref filter) = ms.filter {
                        let ctx = SequenceContext::new();
                        let (keep, no_value) = evaluator::filter_verdict(
                            filter,
                            &event,
                            &ctx,
                            functions,
                            &FxHashMap::default(),
                        );
                        if keep {
                            passes_filter = true;
                            break;
                        }
                        dropped_without_value |= no_value;
                    } else {
                        passes_filter = true;
                        break;
                    }
                }
            }
            stream.calls_cut += evaluator::calls_cut() - cuts;
            if !passes_filter {
                if dropped_without_value {
                    stream.filters_without_value += 1;
                }
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
        }

        // Join sources are not implemented on the synchronous path.
        //
        // This used to return an empty result, so every match was silently
        // discarded and the caller saw a successful run that emitted nothing.
        // Callers that can choose now consult `Engine::requires_async_dispatch`
        // and take the async path; anything genuinely confined to this path
        // (the WASM build) gets a loud error instead of wrong results.
        if matches!(stream.source, RuntimeSource::Join(_)) {
            return Err(super::error::EngineError::Compilation(format!(
                "stream '{}' is a join, which the synchronous execution path \
                 does not implement; run it on the asynchronous path",
                stream.name
            )));
        }

        // Use synchronous pipeline execution
        pipeline::execute_pipeline_sync(
            stream,
            vec![event],
            0,
            pipeline::SkipFlags::none(),
            functions,
            skip_output_rename,
        )
    }

    /// Process a batch of pre-wrapped SharedEvents (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn process_batch_shared(
        &mut self,
        mut events: Vec<SharedEvent>,
    ) -> Result<(), super::error::EngineError> {
        // A fenced engine has lost ownership of its partition: refuse before
        // anything is emitted, mutated or acknowledged. See `Engine::fence`.
        if self.is_fenced() {
            return Err(super::error::EngineError::Fenced);
        }
        if events.is_empty() {
            return Ok(());
        }

        let batch_size = events.len();
        self.events_processed += batch_size as u64;
        for event in &mut events {
            self.note_time_shared(event);
        }
        self.observe_pause_on_ingest(batch_size);

        // Update Prometheus metrics
        if let Some(ref m) = self.metrics {
            for event in &events {
                m.record_event(&event.event_type);
            }
        }

        // Use VecDeque so we can process in FIFO order (critical for sequence patterns!)
        let mut pending_events: VecDeque<(SharedEvent, usize)> =
            VecDeque::with_capacity(batch_size + batch_size / 4);

        for event in events {
            if self.pre_dispatch_watermark(&event) {
                continue;
            }
            pending_events.push_back((event, 0));
        }

        let max_chain_depth = self.max_chain_depth();

        let mut emitted_batch: Vec<SharedEvent> = Vec::with_capacity(batch_size / 10);

        // Process all events in FIFO order
        while let Some((current_event, depth)) = pending_events.pop_front() {
            if depth >= max_chain_depth {
                warn!(
                    "an event of type {} went round a circle of streams the load could not see \
                     (a function's `emit`); stopped after {max_chain_depth} streams",
                    current_event.event_type
                );
                continue;
            }

            let stream_names: Arc<[String]> = self
                .router
                .get_routes(&current_event.event_type)
                .cloned()
                .unwrap_or_else(|| Arc::from([]));

            for stream_name in stream_names.iter() {
                if let Some(stream) = self.streams.get_mut(stream_name) {
                    let start = std::time::Instant::now();
                    let result = Self::process_stream_with_functions(
                        stream,
                        Arc::clone(&current_event),
                        &self.functions,
                        self.sinks.cache(),
                    )
                    .await?;

                    if let Some(ref m) = self.metrics {
                        m.record_processing(stream_name, start.elapsed().as_secs_f64());
                    }

                    self.output_events_emitted += result.emitted_events.len() as u64;
                    let has_emitted = !result.emitted_events.is_empty();
                    emitted_batch.extend(result.emitted_events);

                    // If .process() or .to() was used but no .emit(), send output_events
                    // to the output channel so they appear in the live event stream.
                    let forward_outputs = !has_emitted
                        && stream
                            .operations
                            .iter()
                            .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)));
                    if forward_outputs {
                        self.output_events_emitted += result.output_events.len() as u64;
                        emitted_batch.extend(result.output_events.iter().map(Arc::clone));
                    }

                    // Count sink events only when not already counted via forwarded outputs
                    if !forward_outputs {
                        self.output_events_emitted += result.sink_events_sent;
                    }

                    for output_event in result.output_events {
                        pending_events.push_back((output_event, depth + 1));
                    }
                }
            }
        }

        // PERF: Use send_output_shared to avoid cloning in benchmark mode
        for emitted in &emitted_batch {
            self.send_output_shared_async(emitted).await;
        }

        // Update Prometheus output metrics
        if let Some(ref m) = self.metrics {
            for emitted in &emitted_batch {
                m.record_output_event("pipeline", &emitted.event_type);
            }
            m.set_stream_count(self.streams.len());
        }

        // C2b: graduate any event-time windows the watermark passed during
        // this batch.
        self.flush_watermark().await?;

        Ok(())
    }

    /// Whether a whole same-type run of events can be pushed through this
    /// stream's pipeline in one `execute_pipeline` call without changing
    /// semantics.
    ///
    /// True only when every operator treats a batch exactly like a sequence
    /// of single events: filters (`retain`), projections (per-event map),
    /// sinks and logging. Stateful operators whose
    /// output depends on call granularity (aggregations fire once per call,
    /// `Pattern` matches over the current set, `Forecast` samples the first
    /// event of the call, windows/sequences interleave with derived events)
    /// keep the per-event path.
    #[cfg(feature = "async-runtime")]
    fn stream_is_batch_safe(stream: &StreamDefinition) -> bool {
        if matches!(
            stream.source,
            RuntimeSource::Join(_) | RuntimeSource::Timer(_)
        ) {
            return false;
        }
        stream.operations.iter().all(|op| {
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
        })
    }

    /// Run a whole same-type event run through a batch-safe stream.
    ///
    /// Mirrors [`Self::process_stream_with_functions`] minus the join
    /// handling (join streams are never batch-safe).
    #[cfg(feature = "async-runtime")]
    async fn process_stream_run(
        stream: &mut StreamDefinition,
        mut events: Vec<SharedEvent>,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut without_value = 0u64;
            let cuts = evaluator::calls_cut();
            events.retain(|event| {
                let mut dropped_without_value = false;
                let keep = sources.iter().any(|ms| {
                    ms.event_type == *event.event_type
                        && ms.filter.as_ref().is_none_or(|filter| {
                            let ctx = SequenceContext::new();
                            let (keep, no_value) = evaluator::filter_verdict(
                                filter,
                                event,
                                &ctx,
                                functions,
                                &FxHashMap::default(),
                            );
                            dropped_without_value |= no_value;
                            keep
                        })
                });
                if !keep && dropped_without_value {
                    without_value += 1;
                }
                keep
            });
            stream.filters_without_value += without_value;
            stream.calls_cut += evaluator::calls_cut() - cuts;
            if events.is_empty() {
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
        }

        pipeline::execute_pipeline(
            stream,
            events,
            0,
            pipeline::SkipFlags::none(),
            functions,
            sinks,
        )
        .await
    }

    /// Fold one pipeline result into the batch accumulator state: trace
    /// entries, emitted/output counters, the emitted batch, and the pending
    /// queue for downstream streams. Shared by the batched and per-event
    /// dispatch paths so their bookkeeping cannot drift.
    #[cfg(feature = "async-runtime")]
    #[allow(clippy::too_many_arguments)]
    fn fold_stream_result(
        stream: &StreamDefinition,
        stream_name: &str,
        result: StreamProcessResult,
        trace_collector: &mut super::trace::TraceCollector,
        output_events_emitted: &mut u64,
        emitted_batch: &mut Vec<SharedEvent>,
        pending_events: &mut VecDeque<(SharedEvent, usize)>,
        depth: usize,
    ) {
        // Record trace: pipeline result
        if trace_collector.is_enabled() {
            Self::record_trace_for_result(trace_collector, stream_name, stream, &result);
        }

        // Collect emitted events for batch sending
        *output_events_emitted += result.emitted_events.len() as u64;
        let has_emitted = !result.emitted_events.is_empty();
        emitted_batch.extend(result.emitted_events);

        // If .process() or .to() was used but no .emit(), send output_events
        // to the output channel so they appear in the live event stream.
        let forward_outputs = !has_emitted
            && stream
                .operations
                .iter()
                .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)));
        if forward_outputs {
            *output_events_emitted += result.output_events.len() as u64;
            emitted_batch.extend(result.output_events.iter().map(Arc::clone));
        }

        // Count sink events only when not already counted via forwarded outputs
        if !forward_outputs {
            *output_events_emitted += result.sink_events_sent;
        }

        // Queue output events (push_back to maintain order)
        for output_event in result.output_events {
            pending_events.push_back((output_event, depth + 1));
        }
    }

    #[cfg(feature = "async-runtime")]
    async fn process_stream_with_functions(
        stream: &mut StreamDefinition,
        event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // For merge sources, check if the event passes the appropriate filter
        if let RuntimeSource::Merge(ref sources) = stream.source {
            let mut passes_filter = false;
            let mut dropped_without_value = false;
            let mut matched_source_name = None;
            let cuts = evaluator::calls_cut();
            for ms in sources {
                if ms.event_type == *event.event_type {
                    if let Some(ref filter) = ms.filter {
                        let ctx = SequenceContext::new();
                        let (keep, no_value) = evaluator::filter_verdict(
                            filter,
                            &event,
                            &ctx,
                            functions,
                            &FxHashMap::default(),
                        );
                        if keep {
                            passes_filter = true;
                            matched_source_name = Some(&ms.name);
                            break;
                        }
                        dropped_without_value |= no_value;
                    } else {
                        // No filter means it passes
                        passes_filter = true;
                        matched_source_name = Some(&ms.name);
                        break;
                    }
                }
            }
            stream.calls_cut += evaluator::calls_cut() - cuts;
            if !passes_filter {
                if dropped_without_value {
                    stream.filters_without_value += 1;
                }
                return Ok(StreamProcessResult {
                    emitted_events: vec![],
                    output_events: vec![],
                    sink_events_sent: 0,
                });
            }
            // Log which merge source matched (uses ms.name)
            if let Some(source_name) = matched_source_name {
                tracing::trace!("Event matched merge source: {}", source_name);
            }
        }

        // For join sources, route through the JoinBuffer for correlation
        if let RuntimeSource::Join(ref _sources) = stream.source {
            if let Some(ref mut join_buffer) = stream.join_buffer {
                // Determine which source this event came from using the event_type_to_source mapping
                // This maps event types (e.g., "MarketATick") to source names (e.g., "MarketA")
                let source_name = stream
                    .event_type_to_source
                    .get(&*event.event_type)
                    .cloned()
                    .unwrap_or_else(|| event.event_type.to_string());

                tracing::debug!(
                    "Join stream {}: Adding event from source '{}' (event_type: {})",
                    stream.name,
                    source_name,
                    event.event_type
                );

                // Add event to join buffer and try to correlate (join still needs owned Event)
                match join_buffer.add_event(&source_name, (*event).clone()) {
                    Some(correlated_event) => {
                        tracing::debug!(
                            "Join stream {}: Correlated event with {} fields",
                            stream.name,
                            correlated_event.data.len()
                        );
                        // Continue processing with the correlated event
                        return Self::process_join_result(
                            stream,
                            Arc::new(correlated_event),
                            functions,
                            sinks,
                        )
                        .await;
                    }
                    None => {
                        // No correlation yet - need events from all sources
                        tracing::debug!(
                            "Join stream {}: No correlation yet, waiting for more events (buffer stats: {:?})",
                            stream.name,
                            join_buffer.stats()
                        );
                        return Ok(StreamProcessResult {
                            emitted_events: vec![],
                            output_events: vec![],
                            sink_events_sent: 0,
                        });
                    }
                }
            }
            tracing::warn!("Join stream {} has no JoinBuffer configured", stream.name);
            return Ok(StreamProcessResult {
                emitted_events: vec![],
                output_events: vec![],
                sink_events_sent: 0,
            });
        }

        // Delegate to unified pipeline execution
        pipeline::execute_pipeline(
            stream,
            vec![event],
            0,
            pipeline::SkipFlags::none(),
            functions,
            sinks,
        )
        .await
    }

    /// Process a join result (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn process_join_result(
        stream: &mut StreamDefinition,
        correlated_event: SharedEvent,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // Delegate to unified pipeline with join-specific skip flags
        pipeline::execute_pipeline(
            stream,
            vec![correlated_event],
            0,
            pipeline::SkipFlags::for_join(),
            functions,
            sinks,
        )
        .await
    }

    // =========================================================================
    // Session Window Sweep
    // =========================================================================

    /// Flush all expired session windows (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(skip(self))]
    pub async fn flush_expired_sessions(&mut self) -> Result<(), super::error::EngineError> {
        let now = chrono::Utc::now();
        let stream_names: Vec<String> = self.streams.keys().cloned().collect();

        for stream_name in stream_names {
            // Step 1: Find the window op index and collect expired events
            let (window_idx, expired) = {
                let stream = self.streams.get_mut(&stream_name).unwrap();
                let mut result = Vec::new();
                let mut found_idx = None;

                for (idx, op) in stream.operations.iter_mut().enumerate() {
                    if let RuntimeOp::Window(window) = op {
                        match window {
                            WindowType::Session(w) => {
                                if let Some(events) = w.check_expired(now) {
                                    result = events;
                                }
                                found_idx = Some(idx);
                            }
                            WindowType::PartitionedSession(w) => {
                                for (_key, events) in w.check_expired(now) {
                                    result.extend(events);
                                }
                                found_idx = Some(idx);
                            }
                            _ => {}
                        }
                        // Only process the first session window op per stream
                        if found_idx.is_some() {
                            break;
                        }
                    }
                }
                (found_idx, result)
            };

            if expired.is_empty() {
                continue;
            }

            let window_idx = match window_idx {
                Some(idx) => idx,
                None => continue,
            };

            // Step 2: Process expired events through the post-window pipeline
            let result = Self::process_post_window(
                self.streams.get_mut(&stream_name).unwrap(),
                expired,
                window_idx,
                &self.functions,
                self.sinks.cache(),
            )
            .await?;

            // Step 3: Send emitted events to output channel
            for emitted in &result.emitted_events {
                self.output_events_emitted += 1;
                let owned = (**emitted).clone();
                self.send_output_async(owned).await;
            }
        }

        Ok(())
    }

    /// Process events through the pipeline operations after the window (async-runtime only).
    #[cfg(feature = "async-runtime")]
    async fn process_post_window(
        stream: &mut StreamDefinition,
        events: Vec<SharedEvent>,
        window_idx: usize,
        functions: &FxHashMap<String, UserFunction>,
        sinks: &FxHashMap<String, Arc<dyn crate::sink::Sink>>,
    ) -> Result<StreamProcessResult, super::error::EngineError> {
        // Delegate to unified pipeline starting after the window with post-window skip flags
        pipeline::execute_pipeline(
            stream,
            events,
            window_idx + 1,
            pipeline::SkipFlags::for_post_window(),
            functions,
            sinks,
        )
        .await
    }

    /// Collect graduated-window emissions for the first `Window` op of a
    /// stream at watermark `wm`.
    ///
    /// Each inner `Vec` is ONE window emission and runs through the
    /// post-window pipeline separately, so a multi-window graduation (e.g.
    /// the end-of-input drain) produces one aggregate per window instead of
    /// merging them. Arrival-driven windows keep the pre-C2b single-shot
    /// `advance_watermark` behavior verbatim (0 or 1 emission, partitioned
    /// variants flattened into one).
    ///
    /// `only_watermark_driven` restricts the pass to C2b watermark-driven
    /// windows — used by the final end-of-input drain, which must not close
    /// arrival-driven windows (their partial buffers are dropped at EOF
    /// today, and the drain must not change no-watermark behavior).
    fn collect_watermark_emissions(
        stream: &mut StreamDefinition,
        wm: chrono::DateTime<chrono::Utc>,
        only_watermark_driven: bool,
    ) -> Option<(usize, Vec<Vec<SharedEvent>>)> {
        let wm_ms = wm.timestamp_millis();
        for (idx, op) in stream.operations.iter_mut().enumerate() {
            if let RuntimeOp::Window(window) = op {
                let emissions: Vec<Vec<SharedEvent>> = match window {
                    // C2b event-time windows: drain every graduated window,
                    // one emission per (window, partition).
                    WindowType::BinnedSliding(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm_ms)
                        .into_iter()
                        .map(|(_, events)| events)
                        .collect(),
                    WindowType::PartitionedBinnedSliding(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm_ms)
                        .into_iter()
                        .map(|(_, _, events)| events)
                        .collect(),
                    WindowType::Session(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm)
                        .into_iter()
                        .map(|(_, events)| events)
                        .collect(),
                    WindowType::PartitionedSession(w) if w.is_watermark_driven() => w
                        .drain_watermark(wm)
                        .into_iter()
                        .map(|(_, _, events)| events)
                        .collect(),
                    _ if only_watermark_driven => Vec::new(),
                    // Arrival-driven windows: pre-C2b behavior, one flattened
                    // emission (external-heartbeat path).
                    WindowType::Tumbling(w) => w.advance_watermark(wm).into_iter().collect(),
                    WindowType::Sliding(w) => w.advance_watermark(wm).into_iter().collect(),
                    WindowType::Session(w) => w.advance_watermark(wm).into_iter().collect(),
                    WindowType::PartitionedTumbling(w) => {
                        let all: Vec<_> = w
                            .advance_watermark(wm)
                            .into_iter()
                            .flat_map(|(_, e)| e)
                            .collect();
                        if all.is_empty() {
                            Vec::new()
                        } else {
                            vec![all]
                        }
                    }
                    WindowType::PartitionedSliding(w) => {
                        let all: Vec<_> = w
                            .advance_watermark(wm)
                            .into_iter()
                            .flat_map(|(_, e)| e)
                            .collect();
                        if all.is_empty() {
                            Vec::new()
                        } else {
                            vec![all]
                        }
                    }
                    WindowType::PartitionedSession(w) => {
                        let all: Vec<_> = w
                            .advance_watermark(wm)
                            .into_iter()
                            .flat_map(|(_, e)| e)
                            .collect();
                        if all.is_empty() {
                            Vec::new()
                        } else {
                            vec![all]
                        }
                    }
                    WindowType::BinnedSliding(w) => w.advance_watermark(wm).into_iter().collect(),
                    WindowType::PartitionedBinnedSliding(w) => {
                        let all: Vec<_> = w
                            .advance_watermark(wm)
                            .into_iter()
                            .flat_map(|(_, e)| e)
                            .collect();
                        if all.is_empty() {
                            Vec::new()
                        } else {
                            vec![all]
                        }
                    }
                    _ => Vec::new(), // Count-based windows don't use watermarks
                };

                return (!emissions.is_empty()).then_some((idx, emissions));
            }

            // Fused columnar aggregates hold their own bins, so they are not
            // `RuntimeOp::Window` and the loop above never sees them. Their
            // `flush_all` has carried a comment claiming it is "wired into the
            // engine teardown path" since it was written; it was not, so a
            // `.window(...).aggregate(...)` — the most ordinary shape there is
            // — silently lost its last window at end of input. Only drain them
            // at a genuine end of input, never on a routine watermark advance.
            #[cfg(feature = "arrow")]
            if !only_watermark_driven {
                match op {
                    RuntimeOp::WindowedColumnarAggregate(state) => {
                        let bin_ms = state.bin_duration_ms;
                        let emissions: Vec<Vec<SharedEvent>> = state
                            .flush_all()
                            .into_iter()
                            .map(|(bin_start_ms, result)| {
                                vec![Self::aggregation_result_event(
                                    bin_start_ms + bin_ms,
                                    result,
                                )]
                            })
                            .collect();
                        return (!emissions.is_empty()).then_some((idx, emissions));
                    }
                    RuntimeOp::PartitionedWindowedColumnarAggregate(state) => {
                        let bin_ms = state.bin_duration_ms;
                        let partition_key = state.partition_key.clone();
                        let emissions: Vec<Vec<SharedEvent>> = state
                            .flush_all()
                            .into_iter()
                            .map(|(bin_start_ms, key, mut result)| {
                                result.insert(
                                    partition_key.clone(),
                                    varpulis_core::Value::Str(key.into()),
                                );
                                vec![Self::aggregation_result_event(
                                    bin_start_ms + bin_ms,
                                    result,
                                )]
                            })
                            .collect();
                        return (!emissions.is_empty()).then_some((idx, emissions));
                    }
                    _ => {}
                }
            }
        }
        None
    }

    /// Whether a stream's `output_events` should also reach the output channel.
    ///
    /// A terminal stream — one with no `.to()` sink and no `.process()` — has
    /// nothing downstream to consume it, so its pipeline result IS the output.
    /// The steady-state dispatch loop has always done this; the watermark and
    /// end-of-input paths did not, so a stream whose last operator is a fused
    /// columnar aggregate produced its final bin and then dropped it on the
    /// floor.
    fn stream_emits_its_own_output(stream: &StreamDefinition) -> bool {
        !stream
            .operations
            .iter()
            .any(|op| matches!(op, RuntimeOp::Process(_) | RuntimeOp::To(_)))
    }

    /// Build the `AggregationResult` event a fused columnar bin flushes to,
    /// timestamped at the bin end — the same shape `ingest_and_flush` produces
    /// on the steady-state path in `pipeline.rs`.
    #[cfg(feature = "arrow")]
    fn aggregation_result_event(
        bin_end_ms: i64,
        result: indexmap::IndexMap<String, varpulis_core::Value>,
    ) -> SharedEvent {
        let ts = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(bin_end_ms)
            .unwrap_or_else(chrono::Utc::now);
        let mut agg_event = crate::event::Event::with_capacity_at(
            super::pipeline::AGGREGATION_RESULT_TYPE.clone(),
            result.len(),
            ts,
        );
        for (key, value) in result {
            agg_event.data.insert(key.into(), value);
        }
        std::sync::Arc::new(agg_event)
    }

    /// Apply a watermark advance to all windows (async-runtime only).
    #[cfg(feature = "async-runtime")]
    #[tracing::instrument(skip(self))]
    pub(super) async fn apply_watermark_to_windows(
        &mut self,
        wm: DateTime<Utc>,
    ) -> Result<(), super::error::EngineError> {
        self.apply_watermark_to_windows_inner(wm, false, false)
            .await
    }

    /// Watermark advance across all streams; each graduated window's events
    /// run through the post-window pipeline as their own pass (async-runtime
    /// only). See [`Self::collect_watermark_emissions`] for
    /// `only_watermark_driven`.
    #[cfg(feature = "async-runtime")]
    pub(super) async fn apply_watermark_to_windows_inner(
        &mut self,
        wm: DateTime<Utc>,
        only_watermark_driven: bool,
        end_of_input: bool,
    ) -> Result<(), super::error::EngineError> {
        let stream_names: Vec<String> = self.streams.keys().cloned().collect();

        for stream_name in stream_names {
            let (collected, send_outputs) = {
                let stream = self.streams.get_mut(&stream_name).unwrap();
                // Only on a genuine end-of-input drain. A routine watermark
                // advance must keep its existing behaviour, which the
                // event-time golden tests pin. `only_watermark_driven` does
                // NOT distinguish the two — the routine path passes false too.
                let send_outputs = end_of_input && Self::stream_emits_its_own_output(stream);
                (
                    Self::collect_watermark_emissions(stream, wm, only_watermark_driven),
                    send_outputs,
                )
            };
            let Some((window_idx, emissions)) = collected else {
                continue;
            };

            for expired in emissions {
                let result = Self::process_post_window(
                    self.streams.get_mut(&stream_name).unwrap(),
                    expired,
                    window_idx,
                    &self.functions,
                    self.sinks.cache(),
                )
                .await?;

                // `execute_pipeline` documents that `output_events` is a
                // pass-through duplicate whenever `emitted_events` is non-empty,
                // and the steady-state dispatch loop ignores it in that case.
                // Sending both here double-emitted every window that has an
                // `.emit()` after its aggregate.
                if send_outputs && result.emitted_events.is_empty() {
                    for output in &result.output_events {
                        self.output_events_emitted += 1;
                        let owned = (**output).clone();
                        self.send_output_async(owned).await;
                    }
                }
                for emitted in &result.emitted_events {
                    self.output_events_emitted += 1;
                    let owned = (**emitted).clone();
                    self.send_output_async(owned).await;
                }
            }
        }

        Ok(())
    }

    /// Sync sibling of [`Self::apply_watermark_to_windows_inner`] for the
    /// sync dispatch path (`process_batch_sync` and sync hosts). Runs the
    /// post-window pipeline through `execute_pipeline_sync`, which skips
    /// async-only ops (`.to()` / `.enrich()`) exactly like the rest of the
    /// sync path.
    pub(super) fn apply_watermark_to_windows_sync_inner(
        &mut self,
        wm: chrono::DateTime<chrono::Utc>,
        only_watermark_driven: bool,
        end_of_input: bool,
    ) -> Result<(), super::error::EngineError> {
        let stream_names: Vec<String> = self.streams.keys().cloned().collect();

        for stream_name in stream_names {
            let (collected, send_outputs) = {
                let stream = self.streams.get_mut(&stream_name).unwrap();
                // Only on a genuine end-of-input drain. A routine watermark
                // advance must keep its existing behaviour, which the
                // event-time golden tests pin. `only_watermark_driven` does
                // NOT distinguish the two — the routine path passes false too.
                let send_outputs = end_of_input && Self::stream_emits_its_own_output(stream);
                (
                    Self::collect_watermark_emissions(stream, wm, only_watermark_driven),
                    send_outputs,
                )
            };
            let Some((window_idx, emissions)) = collected else {
                continue;
            };

            for expired in emissions {
                let result = pipeline::execute_pipeline_sync(
                    self.streams.get_mut(&stream_name).unwrap(),
                    expired,
                    window_idx + 1,
                    pipeline::SkipFlags::for_post_window(),
                    &self.functions,
                    false,
                )?;

                // `execute_pipeline` documents that `output_events` is a
                // pass-through duplicate whenever `emitted_events` is non-empty,
                // and the steady-state dispatch loop ignores it in that case.
                // Sending both here double-emitted every window that has an
                // `.emit()` after its aggregate.
                if send_outputs && result.emitted_events.is_empty() {
                    for output in &result.output_events {
                        self.output_events_emitted += 1;
                        let owned = (**output).clone();
                        self.send_output(owned);
                    }
                }
                for emitted in &result.emitted_events {
                    self.output_events_emitted += 1;
                    let owned = (**emitted).clone();
                    self.send_output(owned);
                }
            }
        }

        Ok(())
    }

    /// Record trace entries for a pipeline result.
    ///
    /// Inspects the stream's operations and the result to produce per-operator
    /// trace entries and, for SASE streams, pattern-state entries.
    fn record_trace_for_result(
        trace: &mut super::trace::TraceCollector,
        stream_name: &str,
        stream: &StreamDefinition,
        result: &StreamProcessResult,
    ) {
        // Record per-operator summary based on the stream's operations
        for op in &stream.operations {
            let op_name = op.summary_name();
            match op {
                RuntimeOp::WhereExpr(_) | RuntimeOp::WhereClosure(_) | RuntimeOp::Having(_) => {
                    // For filter-type ops, report whether events survived
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: None,
                    });
                }
                RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_) => {
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: None,
                    });
                }
                RuntimeOp::Window(_)
                | RuntimeOp::PartitionedWindow(_)
                | RuntimeOp::PartitionedSlidingCountWindow(_) => {
                    let passed =
                        !result.output_events.is_empty() || !result.emitted_events.is_empty();
                    trace.record(TraceEntry::OperatorResult {
                        stream_name: stream_name.to_string(),
                        op_name: op_name.to_string(),
                        passed,
                        detail: if passed {
                            None
                        } else {
                            Some("window not yet full".to_string())
                        },
                    });
                }
                _ => {}
            }
        }

        // Record SASE pattern state
        if let Some(ref sase) = stream.sase_engine {
            let active_runs = sase.runs.len()
                + sase.parked_run_count()
                + sase
                    .partitioned_runs
                    .values()
                    .map(|partition| partition.runs.len())
                    .sum::<usize>();
            let completed = result.emitted_events.len().max(result.output_events.len());
            trace.record(TraceEntry::PatternState {
                stream_name: stream_name.to_string(),
                active_runs,
                completed,
            });
        }

        // Record emitted output events
        for emitted in &result.emitted_events {
            let fields: Vec<(String, String)> = emitted
                .data
                .iter()
                .map(|(k, v)| (k.to_string(), format!("{v}")))
                .collect();
            trace.record(TraceEntry::EventEmitted {
                stream_name: stream_name.to_string(),
                fields,
            });
        }
    }
}

/// Whether a stream's output has readers: the streams that read its name,
/// or, for `.emit as Alert(...)`, those that read `Alert`.
fn output_routed(
    router: &super::router::EventRouter,
    stream_name: &str,
    stream: &StreamDefinition,
) -> bool {
    let emit_type = stream.operations.iter().find_map(|op| match op {
        RuntimeOp::Emit(config) => config.event_type.as_deref(),
        RuntimeOp::EmitExpr(config) => config.event_type.as_deref(),
        _ => None,
    });
    router.get_routes(stream_name).is_some()
        || emit_type.is_some_and(|t| router.get_routes(t).is_some())
}
