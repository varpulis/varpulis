//! Context-based multi-threaded execution architecture.
//!
//! **Status: Production-ready, opt-in.**  Contexts are activated by declaring
//! `context` blocks in VPL.  When no contexts are declared, the engine runs in
//! single-threaded mode with zero overhead.
//!
//! Named contexts provide isolated execution domains. Each context runs on its own
//! OS thread with a single-threaded Tokio runtime, enabling true parallelism without
//! locks within a context. Cross-context communication uses bounded `mpsc` channels.
//! CPU affinity pinning is supported via `core_affinity`.
//!
//! Key types:
//! - [`ContextRuntime`] — runs a single context on a dedicated OS thread
//! - [`ContextOrchestrator`] — manages all contexts and routes events between them
//! - [`CheckpointCoordinator`] — coordinates consistent snapshots across contexts

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use rustc_hash::FxHashMap;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};
use varpulis_core::ast::{Program, Stmt, StreamSource};

use crate::engine::Engine;
use crate::event::{Event, SharedEvent};
use crate::persistence::{
    AsyncCheckpointManager, CheckpointConfig, CheckpointManager, EngineCheckpoint, StoreError,
};

/// Messages sent through context channels.
///
/// Wraps either a regular event or a checkpoint barrier for exactly-once semantics.
#[derive(Debug, Clone)]
pub enum ContextMessage {
    /// A regular event to process
    Event(SharedEvent),
    /// A checkpoint barrier — triggers state snapshot
    CheckpointBarrier(CheckpointBarrier),
    /// Notification that a checkpoint has been durably persisted.
    /// Contexts use this to commit exactly-once sinks (Enhancement #5).
    CheckpointBarrierComplete(u64),
    /// Watermark update from an upstream context
    WatermarkUpdate {
        source_context: String,
        watermark_ms: i64,
    },
}

/// A checkpoint barrier flowing through the context DAG.
#[derive(Debug, Clone)]
pub struct CheckpointBarrier {
    pub checkpoint_id: u64,
    pub timestamp_ms: i64,
}

/// Acknowledgment from a context after completing a checkpoint.
#[derive(Debug)]
pub struct CheckpointAck {
    pub context_name: String,
    pub checkpoint_id: u64,
    pub engine_checkpoint: EngineCheckpoint,
}

/// Tracks a pending coordinated checkpoint across all contexts.
struct PendingCheckpoint {
    checkpoint_id: u64,
    timestamp_ms: i64,
    acks: HashMap<String, EngineCheckpoint>,
    started_at: Instant,
}

/// Coordinates checkpoints across multiple contexts.
///
/// Sends `CheckpointBarrier` to all contexts, collects `CheckpointAck` responses,
/// and persists the assembled `Checkpoint`. Supports both synchronous and async
/// persistence modes:
///
/// - **Sync mode** (default): `try_complete()` blocks on persistence, then returns.
/// - **Async mode** (Chandy-Lamport): `try_complete()` hands the checkpoint to
///   `AsyncCheckpointManager` for background persistence, then `try_finalize()`
///   checks if persistence completed and broadcasts `CheckpointBarrierComplete`.
pub struct CheckpointCoordinator {
    manager: CheckpointManager,
    async_manager: Option<AsyncCheckpointManager>,
    ack_tx: mpsc::Sender<CheckpointAck>,
    ack_rx: mpsc::Receiver<CheckpointAck>,
    context_names: Vec<String>,
    pending: Option<PendingCheckpoint>,
    next_checkpoint_id: u64,
    /// Receiver for async persistence completion (populated when async mode is used).
    pending_persist: Option<(u64, tokio::sync::oneshot::Receiver<Result<(), StoreError>>)>,
}

impl std::fmt::Debug for CheckpointCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointCoordinator")
            .field("context_names", &self.context_names)
            .field("next_checkpoint_id", &self.next_checkpoint_id)
            .field("has_pending", &self.pending.is_some())
            .field("has_pending_persist", &self.pending_persist.is_some())
            .field("async_mode", &self.async_manager.is_some())
            .finish_non_exhaustive()
    }
}

impl CheckpointCoordinator {
    /// Create a new coordinator for the given contexts (synchronous mode).
    pub fn new(manager: CheckpointManager, context_names: Vec<String>) -> Self {
        let (ack_tx, ack_rx) = mpsc::channel(context_names.len() * 2);
        Self {
            manager,
            async_manager: None,
            ack_tx,
            ack_rx,
            context_names,
            pending: None,
            next_checkpoint_id: 1,
            pending_persist: None,
        }
    }

    /// Enable async persistence mode (Chandy-Lamport barriers).
    ///
    /// When enabled, `try_complete()` offloads persistence to a background task
    /// instead of blocking. Call `try_finalize()` to check for completion and
    /// broadcast `CheckpointBarrierComplete` to contexts.
    pub fn enable_async(&mut self) {
        let manager_clone = CheckpointManager::new(
            Arc::clone(self.manager.store()),
            crate::persistence::CheckpointConfig::default(),
        )
        .expect("Failed to create async checkpoint manager");
        self.async_manager = Some(AsyncCheckpointManager::new(manager_clone));
    }

    /// Get a sender for checkpoint acknowledgments (cloned into each context).
    pub fn ack_sender(&self) -> mpsc::Sender<CheckpointAck> {
        self.ack_tx.clone()
    }

    /// Initiate a new checkpoint by sending barriers to all contexts.
    pub fn initiate(&mut self, context_txs: &FxHashMap<String, mpsc::Sender<ContextMessage>>) {
        if self.pending.is_some() {
            warn!("Checkpoint already in progress, skipping initiation");
            return;
        }

        if self.pending_persist.is_some() {
            warn!("Previous checkpoint still persisting, skipping initiation");
            return;
        }

        let checkpoint_id = self.next_checkpoint_id;
        self.next_checkpoint_id += 1;
        let timestamp_ms = chrono::Utc::now().timestamp_millis();

        let barrier = CheckpointBarrier {
            checkpoint_id,
            timestamp_ms,
        };

        for (ctx_name, tx) in context_txs {
            if let Err(e) = tx.try_send(ContextMessage::CheckpointBarrier(barrier.clone())) {
                error!(
                    "Failed to send checkpoint barrier to context '{}': {}",
                    ctx_name, e
                );
            }
        }

        self.pending = Some(PendingCheckpoint {
            checkpoint_id,
            timestamp_ms,
            acks: HashMap::new(),
            started_at: Instant::now(),
        });

        info!("Initiated checkpoint {}", checkpoint_id);
    }

    /// Receive an acknowledgment. Returns a complete `Checkpoint` when all contexts have acked.
    pub fn receive_ack(&mut self, ack: CheckpointAck) -> Option<crate::persistence::Checkpoint> {
        let pending = self.pending.as_mut()?;

        if ack.checkpoint_id != pending.checkpoint_id {
            warn!(
                "Received ack for checkpoint {} but expecting {}",
                ack.checkpoint_id, pending.checkpoint_id
            );
            return None;
        }

        pending.acks.insert(ack.context_name, ack.engine_checkpoint);

        if pending.acks.len() == self.context_names.len() {
            let pending = self.pending.take().unwrap();
            let mut context_states = HashMap::new();
            for (name, cp) in pending.acks {
                context_states.insert(name, cp);
            }

            Some(crate::persistence::Checkpoint {
                id: pending.checkpoint_id,
                timestamp_ms: pending.timestamp_ms,
                events_processed: 0, // Filled from context states
                window_states: HashMap::new(),
                pattern_states: HashMap::new(),
                metadata: HashMap::new(),
                context_states,
            })
        } else {
            None
        }
    }

    /// Try to drain pending acks and complete the checkpoint.
    ///
    /// In sync mode, persistence blocks here. In async mode, persistence is
    /// offloaded and `try_finalize()` must be called to detect completion.
    pub fn try_complete(&mut self) -> Result<(), StoreError> {
        while let Ok(ack) = self.ack_rx.try_recv() {
            if let Some(checkpoint) = self.receive_ack(ack) {
                if let Some(ref async_mgr) = self.async_manager {
                    // Async mode: offload persistence to background task
                    let checkpoint_id = checkpoint.id;
                    let rx = async_mgr.checkpoint_async(checkpoint);
                    self.pending_persist = Some((checkpoint_id, rx));
                    info!("Checkpoint {checkpoint_id} acks complete, persisting async");
                } else {
                    // Sync mode: persist immediately (blocking)
                    self.manager.checkpoint(checkpoint)?;
                }
                return Ok(());
            }
        }

        // Warn if a checkpoint has been pending for too long (> 30s)
        if let Some(ref pending) = self.pending {
            if pending.started_at.elapsed() > std::time::Duration::from_secs(30) {
                warn!(
                    "Checkpoint {} has been pending for {:.1}s — contexts may be blocked",
                    pending.checkpoint_id,
                    pending.started_at.elapsed().as_secs_f64()
                );
            }
        }

        Ok(())
    }

    /// Check if async persistence completed and broadcast `CheckpointBarrierComplete`.
    ///
    /// Returns `Some(checkpoint_id)` when a checkpoint was just durably persisted,
    /// allowing the caller to broadcast `CheckpointBarrierComplete` to all contexts.
    /// Returns `None` if no async persistence is pending or not yet complete.
    pub fn try_finalize(&mut self) -> Result<Option<u64>, StoreError> {
        let Some((checkpoint_id, ref mut rx)) = self.pending_persist else {
            return Ok(None);
        };

        // Non-blocking check: has the background task completed?
        match rx.try_recv() {
            Ok(result) => {
                // Persistence completed — propagate any error
                result?;
                let id = checkpoint_id;
                self.pending_persist = None;
                info!("Checkpoint {id} async persistence finalized");
                Ok(Some(id))
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                // Still persisting — that's fine
                Ok(None)
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                // Background task panicked or was cancelled
                self.pending_persist = None;
                Err(StoreError::IoError(
                    "Async checkpoint persist task was cancelled".to_string(),
                ))
            }
        }
    }

    /// Check if a checkpoint should be initiated based on interval.
    pub fn should_checkpoint(&self) -> bool {
        self.pending.is_none() && self.pending_persist.is_none() && self.manager.should_checkpoint()
    }

    /// Whether a checkpoint is currently in progress (waiting for acks).
    pub const fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Whether async persistence is in progress.
    pub fn has_pending_persist(&self) -> bool {
        self.pending_persist.is_some()
    }
}

/// Configuration for a named context
#[derive(Debug, Clone)]
pub struct ContextConfig {
    pub name: String,
    pub cores: Option<Vec<usize>>,
}

/// Maps streams/connectors to their assigned context.
///
/// Built during `Engine::load()` by processing `ContextDecl` statements
/// and `StreamOp::Context` / `Emit { target_context }` operations.
#[derive(Debug, Clone, Default)]
pub struct ContextMap {
    /// context_name -> config
    contexts: HashMap<String, ContextConfig>,
    /// stream_name -> context_name
    stream_assignments: HashMap<String, String>,
    /// (stream_name, emit_index) -> target_context for cross-context emits
    cross_context_emits: HashMap<(String, usize), String>,
}

impl ContextMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a context declaration
    pub fn register_context(&mut self, config: ContextConfig) {
        self.contexts.insert(config.name.clone(), config);
    }

    /// Assign a stream to a context
    pub fn assign_stream(&mut self, stream_name: String, context_name: String) {
        self.stream_assignments.insert(stream_name, context_name);
    }

    /// Record a cross-context emit
    pub fn add_cross_context_emit(
        &mut self,
        stream_name: String,
        emit_index: usize,
        target_context: String,
    ) {
        self.cross_context_emits
            .insert((stream_name, emit_index), target_context);
    }

    /// Check if any contexts have been declared
    pub fn has_contexts(&self) -> bool {
        !self.contexts.is_empty()
    }

    /// Get all declared contexts
    pub const fn contexts(&self) -> &HashMap<String, ContextConfig> {
        &self.contexts
    }

    /// Get the context assignment for a stream
    pub fn stream_context(&self, stream_name: &str) -> Option<&str> {
        self.stream_assignments.get(stream_name).map(|s| s.as_str())
    }

    /// Get all stream assignments
    pub const fn stream_assignments(&self) -> &HashMap<String, String> {
        &self.stream_assignments
    }

    /// Get all cross-context emits
    pub const fn cross_context_emits(&self) -> &HashMap<(String, usize), String> {
        &self.cross_context_emits
    }
}

/// Filter a program to keep only the streams assigned to a specific context.
///
/// Retains all non-stream statements (ContextDecl, ConnectorDecl, VarDecl,
/// Assignment, FnDecl, EventDecl, PatternDecl, Config) since they may be
/// needed by any context. Only `StreamDecl` statements are filtered based
/// on context assignment.
pub fn filter_program_for_context(
    program: &Program,
    context_name: &str,
    context_map: &ContextMap,
) -> Program {
    let filtered_statements = program
        .statements
        .iter()
        .filter(|stmt| {
            if let Stmt::StreamDecl { name, .. } = &stmt.node {
                // Keep the stream only if it's assigned to this context
                match context_map.stream_context(name) {
                    Some(ctx) => ctx == context_name,
                    // Unassigned streams are kept in all contexts for backward compat
                    None => true,
                }
            } else {
                // Keep all non-stream statements
                true
            }
        })
        .cloned()
        .collect();

    Program {
        statements: filtered_statements,
    }
}

/// Verify the CPU affinity of the current thread by reading /proc/self/status.
///
/// Returns the list of CPU cores the current thread is allowed to run on,
/// or `None` if the information cannot be read.
#[cfg(target_os = "linux")]
pub fn verify_cpu_affinity() -> Option<Vec<usize>> {
    use std::fs;

    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if line.starts_with("Cpus_allowed_list:") {
            let list_str = line.split(':').nth(1)?.trim();
            let mut cores = Vec::new();
            for part in list_str.split(',') {
                let part = part.trim();
                if let Some((start, end)) = part.split_once('-') {
                    if let (Ok(s), Ok(e)) = (start.parse::<usize>(), end.parse::<usize>()) {
                        cores.extend(s..=e);
                    }
                } else if let Ok(core) = part.parse::<usize>() {
                    cores.push(core);
                }
            }
            return Some(cores);
        }
    }
    None
}

/// A self-contained single-threaded runtime for one context.
///
/// Owns its streams, processes events without locks. Receives events from
/// its inbound channel and forwards cross-context events via outbound channels.
pub struct ContextRuntime {
    name: String,
    engine: Engine,
    /// Main output channel (tenant/CLI)
    output_tx: mpsc::Sender<Event>,
    /// Inbound messages from orchestrator (events + barriers)
    event_rx: mpsc::Receiver<ContextMessage>,
    /// Engine's emitted events receiver
    engine_output_rx: mpsc::Receiver<Event>,
    /// Senders to all contexts, by name
    all_context_txs: FxHashMap<String, mpsc::Sender<ContextMessage>>,
    /// event_type → the context that this context's output of that type
    /// goes to, besides `output_tx`.
    output_routing: FxHashMap<String, String>,
    /// Shutdown signal receiver
    shutdown_rx: watch::Receiver<bool>,
    /// Checkpoint ack sender (if coordinated checkpointing is enabled)
    ack_tx: Option<mpsc::Sender<CheckpointAck>>,
    events_processed: u64,
    output_events_emitted: u64,
}

impl std::fmt::Debug for ContextRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextRuntime")
            .field("name", &self.name)
            .field("output_routing", &self.output_routing)
            .field("events_processed", &self.events_processed)
            .field("output_events_emitted", &self.output_events_emitted)
            .finish_non_exhaustive()
    }
}

impl ContextRuntime {
    /// Create a new context runtime.
    ///
    /// The runtime sends each event its engine gives to `output_tx`, and to
    /// the context that `output_routing` names for the event's type, if
    /// any.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        name: String,
        engine: Engine,
        output_tx: mpsc::Sender<Event>,
        event_rx: mpsc::Receiver<ContextMessage>,
        engine_output_rx: mpsc::Receiver<Event>,
        all_context_txs: FxHashMap<String, mpsc::Sender<ContextMessage>>,
        output_routing: FxHashMap<String, String>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            name,
            engine,
            output_tx,
            event_rx,
            engine_output_rx,
            all_context_txs,
            output_routing,
            shutdown_rx,
            ack_tx: None,
            events_processed: 0,
            output_events_emitted: 0,
        }
    }

    /// Set the checkpoint acknowledgment sender for coordinated checkpointing.
    pub fn with_ack_sender(mut self, ack_tx: mpsc::Sender<CheckpointAck>) -> Self {
        self.ack_tx = Some(ack_tx);
        self
    }

    /// Drain the engine's output events: each goes to the main output
    /// channel, and to the context that `output_routing` names for its
    /// type, if any.
    fn drain_and_route_output(&mut self) {
        while let Ok(output_event) = self.engine_output_rx.try_recv() {
            self.output_events_emitted += 1;

            // Route to consuming context if any
            if let Some(target_ctx) = self.output_routing.get(&*output_event.event_type) {
                if let Some(tx) = self.all_context_txs.get(target_ctx) {
                    let shared = Arc::new(output_event);
                    let _ = tx.try_send(ContextMessage::Event(Arc::clone(&shared)));
                    // Unwrap the Arc for the output channel (we hold the only other ref)
                    let owned = Arc::try_unwrap(shared).unwrap_or_else(|arc| (*arc).clone());
                    let _ = self.output_tx.try_send(owned);
                    continue;
                }
            }

            // Always forward to main output channel
            let _ = self.output_tx.try_send(output_event);
        }
    }

    /// Handle a checkpoint barrier by snapshotting engine state and sending ack.
    ///
    /// For exactly-once sinks, calls `prepare_commit` after the snapshot so that
    /// sink data is finalized (but not yet visible) when the ack is sent.
    async fn handle_checkpoint_barrier(&self, barrier: CheckpointBarrier) {
        if let Some(ref ack_tx) = self.ack_tx {
            // Phase 1: fast in-memory state capture
            let checkpoint = self.engine.create_checkpoint();

            // Phase 2: pre-commit exactly-once sinks (data finalized but not visible)
            self.engine
                .prepare_commit_sinks(barrier.checkpoint_id)
                .await;

            // Phase 3: send ack to coordinator
            let _ = ack_tx
                .send(CheckpointAck {
                    context_name: self.name.clone(),
                    checkpoint_id: barrier.checkpoint_id,
                    engine_checkpoint: checkpoint,
                })
                .await;
        }
    }

    /// Run the event loop. Blocks the current thread.
    ///
    /// Receives events from the inbound channel, processes them through
    /// the engine, and forwards cross-context events as needed.
    ///
    /// If the engine has session windows, a periodic sweep timer runs
    /// every `gap` duration to close stale sessions. This ensures sessions
    /// are emitted even when no new events arrive.
    pub async fn run(&mut self) {
        info!("Context '{}' runtime started", self.name);

        #[cfg(target_os = "linux")]
        if let Some(cores) = verify_cpu_affinity() {
            info!("Context '{}' running on cores {:?}", self.name, cores);
        }

        // Compute sweep interval from engine's session window gaps
        let has_sessions = self.engine.has_session_windows();
        let sweep_interval = self
            .engine
            .min_session_gap()
            .and_then(|d| d.to_std().ok())
            .unwrap_or(std::time::Duration::from_mins(1));

        let mut sweep_timer = tokio::time::interval(sweep_interval);
        sweep_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Skip the first immediate tick
        sweep_timer.tick().await;

        loop {
            tokio::select! {
                biased;

                changed = self.shutdown_rx.changed() => {
                    // `changed()` returns Err the moment the sender is dropped,
                    // and keeps returning it. Matching that with `_` turned a
                    // dropped orchestrator into an infinite hot loop that also
                    // starved the event branch: one pinned core per context,
                    // for the life of the process. A dropped sender means
                    // nobody can ever signal us again, so treat it as shutdown.
                    if changed.is_err() {
                        info!(
                            "Context '{}' shutdown channel closed; stopping",
                            self.name
                        );
                        break;
                    }
                    if *self.shutdown_rx.borrow() {
                        info!("Context '{}' received shutdown signal", self.name);
                        // On shutdown: flush all remaining sessions
                        if has_sessions {
                            if let Err(e) = self.engine.flush_expired_sessions().await {
                                error!("Context '{}' shutdown session flush error: {}", self.name, e);
                            }
                            self.drain_and_route_output();
                        }
                        break;
                    }
                }

                _ = sweep_timer.tick(), if has_sessions => {
                    match self.engine.flush_expired_sessions().await {
                        Ok(()) => {}
                        Err(e) => {
                            error!("Context '{}' session sweep error: {}", self.name, e);
                        }
                    }
                    self.drain_and_route_output();
                }

                msg = self.event_rx.recv() => {
                    match msg {
                        Some(ContextMessage::Event(event)) => {
                            self.events_processed += 1;

                            // Process the event through the engine (zero-copy via SharedEvent)
                            match self.engine.process_shared(Arc::clone(&event)).await {
                                Ok(()) => {}
                                Err(e) => {
                                    error!("Context '{}' processing error: {}", self.name, e);
                                }
                            }

                            self.drain_and_route_output();
                        }
                        Some(ContextMessage::CheckpointBarrier(barrier)) => {
                            self.handle_checkpoint_barrier(barrier).await;
                        }
                        Some(ContextMessage::CheckpointBarrierComplete(checkpoint_id)) => {
                            // Checkpoint durably persisted — commit exactly-once sinks
                            // and begin the next epoch.
                            self.engine.commit_sinks(checkpoint_id).await;
                        }
                        Some(ContextMessage::WatermarkUpdate { source_context, watermark_ms }) => {
                            // Feed watermark into engine's tracker (Phase 2E)
                            let _ = self.engine.advance_external_watermark(&source_context, watermark_ms).await;
                        }
                        None => {
                            // Channel closed
                            break;
                        }
                    }
                }
            }
        }

        // Drop cross-context senders so other contexts can shut down too
        self.all_context_txs.clear();

        info!(
            "Context '{}' runtime stopped (processed {} events, emitted {} output events)",
            self.name, self.events_processed, self.output_events_emitted
        );
    }
}

/// Direct event-type-to-channel router for non-blocking dispatch.
///
/// Maps `event_type → Sender<ContextMessage>` directly (single HashMap lookup),
/// uses `try_send()` for non-blocking dispatch, and is cheaply cloneable
/// via `Arc<HashMap>` for multi-producer scenarios.
#[derive(Clone)]
pub struct EventTypeRouter {
    routes: Arc<FxHashMap<String, mpsc::Sender<ContextMessage>>>,
    default_tx: mpsc::Sender<ContextMessage>,
}

impl std::fmt::Debug for EventTypeRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventTypeRouter")
            .field("route_count", &self.routes.len())
            .field("route_keys", &self.routes.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// Errors returned by non-blocking dispatch methods.
#[derive(Debug)]
pub enum DispatchError {
    /// Channel is full — caller should retry or use async dispatch
    ChannelFull(ContextMessage),
    /// Channel is closed — context has shut down
    ChannelClosed(ContextMessage),
}

impl EventTypeRouter {
    /// Non-blocking dispatch via `try_send()`.
    ///
    /// Routes the event to the correct context channel based on event type.
    /// Returns immediately without waiting for channel capacity.
    pub fn dispatch(&self, event: SharedEvent) -> Result<(), DispatchError> {
        let tx = self
            .routes
            .get(&*event.event_type)
            .unwrap_or(&self.default_tx);
        let msg = ContextMessage::Event(event);
        match tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(msg)) => Err(DispatchError::ChannelFull(msg)),
            Err(mpsc::error::TrySendError::Closed(msg)) => Err(DispatchError::ChannelClosed(msg)),
        }
    }

    /// Blocking dispatch via `send().await`.
    ///
    /// Waits for channel capacity if the channel is full.
    pub async fn dispatch_await(&self, event: SharedEvent) -> Result<(), String> {
        let event_type = event.event_type.clone();
        let tx = self.routes.get(&*event_type).unwrap_or(&self.default_tx);
        tx.send(ContextMessage::Event(event))
            .await
            .map_err(|e| format!("Failed to send event type '{event_type}': {e}"))
    }

    /// Batch dispatch — non-blocking, returns errors for any events that could not be sent.
    pub fn dispatch_batch(&self, events: Vec<SharedEvent>) -> Vec<DispatchError> {
        let mut errors = Vec::new();
        for event in events {
            if let Err(e) = self.dispatch(event) {
                errors.push(e);
            }
        }
        errors
    }
}

/// Orchestrates multiple ContextRuntimes across OS threads.
///
/// Routes incoming events to the correct context based on event type
/// and stream assignments.
pub struct ContextOrchestrator {
    /// Senders to each context's event channel
    context_txs: FxHashMap<String, mpsc::Sender<ContextMessage>>,
    /// Thread handles for each context
    handles: Vec<std::thread::JoinHandle<()>>,
    /// event_type -> context_name routing table
    ingress_routing: FxHashMap<String, String>,
    /// Shutdown signal sender
    shutdown_tx: watch::Sender<bool>,
    /// Direct event-type-to-channel router
    router: EventTypeRouter,
    /// Optional checkpoint coordinator for exactly-once semantics
    checkpoint_coordinator: Option<CheckpointCoordinator>,
}

impl std::fmt::Debug for ContextOrchestrator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContextOrchestrator")
            .field("context_count", &self.context_txs.len())
            .field("ingress_routing", &self.ingress_routing)
            .field("handle_count", &self.handles.len())
            .finish_non_exhaustive()
    }
}

impl ContextOrchestrator {
    /// Build the orchestrator from engine state.
    ///
    /// For each declared context:
    /// 1. Creates a bounded mpsc channel
    /// 2. Creates an Engine with only the streams assigned to that context
    /// 3. Spawns an OS thread with optional CPU affinity
    /// 4. Inside the thread: creates a single-threaded Tokio runtime
    ///    and runs the ContextRuntime event loop
    pub fn build(
        context_map: &ContextMap,
        program: &Program,
        output_tx: mpsc::Sender<Event>,
        channel_capacity: usize,
    ) -> Result<Self, String> {
        Self::build_with_checkpoint(
            context_map,
            program,
            output_tx,
            channel_capacity,
            None,
            None,
        )
    }

    /// Build the orchestrator with optional checkpoint configuration and recovery state.
    pub fn build_with_checkpoint(
        context_map: &ContextMap,
        program: &Program,
        output_tx: mpsc::Sender<Event>,
        channel_capacity: usize,
        checkpoint_config: Option<(CheckpointConfig, Arc<dyn crate::persistence::StateStore>)>,
        recovery_checkpoint: Option<&crate::persistence::Checkpoint>,
    ) -> Result<Self, String> {
        // Each context loads its part of the program, which alone may read
        // what another part declares: the program is validated whole, here.
        Engine::validate(None, program).map_err(|e| e.to_string())?;
        let mut context_txs: FxHashMap<String, mpsc::Sender<ContextMessage>> = FxHashMap::default();
        let mut handles: Vec<std::thread::JoinHandle<()>> = Vec::new();

        // Create shutdown signal
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);

        // Determine default context
        let default_context = context_map
            .contexts()
            .keys()
            .next()
            .cloned()
            .unwrap_or_else(|| "default".to_string());

        // Create cross-context senders: first pass to create all channels
        let mut context_rxs: FxHashMap<String, mpsc::Receiver<ContextMessage>> =
            FxHashMap::default();
        for ctx_name in context_map.contexts().keys() {
            let (tx, rx) = mpsc::channel(channel_capacity);
            context_txs.insert(ctx_name.clone(), tx);
            context_rxs.insert(ctx_name.clone(), rx);
        }

        // Set up checkpoint coordinator if configured
        let context_names: Vec<String> = context_map.contexts().keys().cloned().collect();
        let checkpoint_coordinator = checkpoint_config.map(|(config, store)| {
            let manager = CheckpointManager::new(store, config)
                .map_err(|e| format!("Failed to create checkpoint manager: {e}"))
                .unwrap();
            CheckpointCoordinator::new(manager, context_names.clone())
        });
        let ack_tx = checkpoint_coordinator.as_ref().map(|c| c.ack_sender());

        // Build ingress routing: event_type -> context_name
        let ingress_routing = Self::routing(program, context_map, None);

        // Third pass: validate cross-context emit targets
        for ((_stream_name, _emit_idx), target_ctx) in context_map.cross_context_emits() {
            if !context_txs.contains_key(target_ctx) {
                warn!(
                    "Cross-context emit targets unknown context '{}'",
                    target_ctx
                );
            }
        }

        // Build EventTypeRouter: event_type → Sender directly (single lookup)
        let mut event_type_txs: FxHashMap<String, mpsc::Sender<ContextMessage>> =
            FxHashMap::default();
        for (event_type, ctx_name) in &ingress_routing {
            if let Some(tx) = context_txs.get(ctx_name) {
                event_type_txs.insert(event_type.clone(), tx.clone());
            }
        }
        let default_tx = context_txs
            .get(&default_context)
            .cloned()
            .ok_or_else(|| format!("No channel for default context '{default_context}'"))?;
        let router = EventTypeRouter {
            routes: Arc::new(event_type_txs),
            default_tx,
        };

        // Clone context_map for use inside thread spawning
        let context_map_clone = context_map.clone();

        // Clone recovery state per context
        let recovery_states: HashMap<String, EngineCheckpoint> = recovery_checkpoint
            .map(|cp| cp.context_states.clone())
            .unwrap_or_default();

        // Spawn a thread for each context
        for (ctx_name, config) in context_map.contexts() {
            let rx = context_rxs
                .remove(ctx_name)
                .ok_or_else(|| format!("No receiver for context {ctx_name}"))?;

            let ctx_output_tx = output_tx.clone();
            let ctx_name_clone = ctx_name.clone();
            let cores = config.cores.clone();

            // Clone all context senders for cross-context forwarding
            let all_txs: FxHashMap<String, mpsc::Sender<ContextMessage>> = context_txs
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();

            // Filter the program to only include this context's streams
            let filtered_program =
                filter_program_for_context(program, ctx_name, &context_map_clone);
            // Where this context's output goes besides its output channel:
            // a table without this context's streams, which never names it.
            // Its engine gives that output to its own streams.
            let output_routing = Self::routing(program, &context_map_clone, Some(ctx_name));
            let shutdown_rx = shutdown_tx.subscribe();
            let ctx_ack_tx = ack_tx.clone();
            let ctx_recovery = recovery_states.get(ctx_name).cloned();

            let handle = std::thread::Builder::new()
                .name(format!("varpulis-ctx-{ctx_name}"))
                .spawn(move || {
                    // Set CPU affinity if specified
                    if let Some(ref core_ids) = cores {
                        Self::set_cpu_affinity(&ctx_name_clone, core_ids);
                    }

                    // Create a single-threaded Tokio runtime for this context
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("Failed to create Tokio runtime for context");

                    rt.block_on(async move {
                        // Create engine for this context with filtered program
                        let (engine_output_tx, engine_output_rx) = mpsc::channel(1000);
                        let mut engine = Engine::new(engine_output_tx);
                        engine.set_context_name(&ctx_name_clone);
                        if let Err(e) = engine.load_unchecked(&filtered_program) {
                            error!(
                                "Failed to load program for context '{}': {}",
                                ctx_name_clone, e
                            );
                            return;
                        }

                        // Connect sinks (MQTT, Kafka, etc.) after load
                        if let Err(e) = engine.connect_sinks().await {
                            error!(
                                "Failed to connect sinks for context '{}': {}",
                                ctx_name_clone, e
                            );
                            return;
                        }

                        // Restore from checkpoint if available
                        if let Some(cp) = ctx_recovery {
                            if let Err(e) = engine.restore_checkpoint(&cp) {
                                tracing::error!(
                                    "Context {} failed to restore checkpoint: {}",
                                    ctx_name_clone,
                                    e
                                );
                                return;
                            }
                        }

                        let mut ctx_runtime = ContextRuntime::new(
                            ctx_name_clone,
                            engine,
                            ctx_output_tx,
                            rx,
                            engine_output_rx,
                            all_txs,
                            output_routing,
                            shutdown_rx,
                        );

                        if let Some(ack_tx) = ctx_ack_tx {
                            ctx_runtime = ctx_runtime.with_ack_sender(ack_tx);
                        }

                        ctx_runtime.run().await;
                    });
                })
                .map_err(|e| format!("Failed to spawn context thread: {e}"))?;

            handles.push(handle);
        }

        Ok(Self {
            context_txs,
            handles,
            ingress_routing,
            shutdown_tx,
            router,
            checkpoint_coordinator,
        })
    }

    /// Route an incoming event to the correct context (async, waits on backpressure).
    pub async fn process(&self, event: SharedEvent) -> Result<(), String> {
        self.router.dispatch_await(event).await
    }

    /// Non-blocking dispatch — returns `ChannelFull` instead of waiting.
    pub fn try_process(&self, event: SharedEvent) -> Result<(), DispatchError> {
        self.router.dispatch(event)
    }

    /// Batch dispatch — non-blocking, returns errors for events that could not be sent.
    pub fn process_batch(&self, events: Vec<SharedEvent>) -> Vec<DispatchError> {
        self.router.dispatch_batch(events)
    }

    /// Get a cloneable router handle for direct multi-producer dispatch.
    pub fn router(&self) -> EventTypeRouter {
        self.router.clone()
    }

    /// Shut down all context threads.
    ///
    /// Sends shutdown signal, drops senders, and waits for threads to finish.
    pub fn shutdown(self) {
        // Signal all contexts to shut down
        let _ = self.shutdown_tx.send(true);

        // Drop all senders to unblock any recv() calls
        drop(self.context_txs);

        // Wait for all threads to finish
        for handle in self.handles {
            if let Err(e) = handle.join() {
                error!("Context thread panicked: {:?}", e);
            }
        }

        info!("All context runtimes shut down");
    }

    /// Trigger a checkpoint across all contexts.
    ///
    /// Sends a `CheckpointBarrier` to every context. Each context will snapshot
    /// its engine state and send a `CheckpointAck` back. Call `try_complete_checkpoint()`
    /// afterwards to drain acks and persist.
    pub fn trigger_checkpoint(&mut self) {
        if let Some(ref mut coordinator) = self.checkpoint_coordinator {
            coordinator.initiate(&self.context_txs);
        }
    }

    /// Try to complete a pending checkpoint by draining acknowledgments.
    ///
    /// Returns `true` if a checkpoint was fully completed and persisted.
    pub fn try_complete_checkpoint(&mut self) -> Result<bool, StoreError> {
        if let Some(ref mut coordinator) = self.checkpoint_coordinator {
            let had_pending = coordinator.has_pending();
            coordinator.try_complete()?;
            // If we had a pending checkpoint and now it's gone, we completed it
            Ok(had_pending && !coordinator.has_pending())
        } else {
            Ok(false)
        }
    }

    /// Check if a periodic checkpoint should be triggered (based on configured interval).
    pub fn should_checkpoint(&self) -> bool {
        self.checkpoint_coordinator
            .as_ref()
            .is_some_and(|c| c.should_checkpoint())
    }

    /// Run one checkpoint cycle: trigger if due, then try to complete.
    ///
    /// Call this periodically from the main event loop (e.g., every second or on a timer).
    pub fn checkpoint_tick(&mut self) -> Result<bool, StoreError> {
        if self.should_checkpoint() {
            self.trigger_checkpoint();
        }
        let completed = self.try_complete_checkpoint()?;

        // In async mode, check if persistence completed and broadcast
        self.try_finalize_checkpoint()?;

        Ok(completed)
    }

    /// Check if async persistence completed and broadcast `CheckpointBarrierComplete`.
    ///
    /// In sync mode this is a no-op. In async mode, it polls the background
    /// persist task and sends `CheckpointBarrierComplete` to all contexts when done.
    pub fn try_finalize_checkpoint(&mut self) -> Result<(), StoreError> {
        if let Some(ref mut coordinator) = self.checkpoint_coordinator {
            if let Some(checkpoint_id) = coordinator.try_finalize()? {
                // Broadcast completion to all contexts
                for (ctx_name, tx) in &self.context_txs {
                    if let Err(e) =
                        tx.try_send(ContextMessage::CheckpointBarrierComplete(checkpoint_id))
                    {
                        warn!(
                            "Failed to send CheckpointBarrierComplete to context '{}': {}",
                            ctx_name, e
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Enable async checkpoint persistence (Chandy-Lamport barriers).
    pub fn enable_async_checkpoints(&mut self) {
        if let Some(ref mut coordinator) = self.checkpoint_coordinator {
            coordinator.enable_async();
            info!("Async checkpoint persistence enabled (Chandy-Lamport mode)");
        }
    }

    /// Get the names of all running contexts
    pub fn context_names(&self) -> Vec<&str> {
        self.context_txs.keys().map(|s| s.as_str()).collect()
    }

    /// Get the ingress routing table (for testing/debugging)
    pub const fn ingress_routing(&self) -> &FxHashMap<String, String> {
        &self.ingress_routing
    }

    /// Where events go by type: to the context of a stream that reads
    /// them. Two passes run over the streams of the contexts, in program
    /// order, and in each a later stream replaces what an earlier one gave
    /// a type, so the table names one context per type. The first pass
    /// gives each type a stream's source reads to that stream's context.
    /// The second gives a stream that has a context to the context of each
    /// stream whose source is that stream's name alone (`stream T = S`).
    /// It runs last, so such a reader decides over a join, a merge or a
    /// pattern that reads the stream, whatever their order in the program.
    ///
    /// With `outside`, the streams of that context are left out, so the
    /// table never names it: this is where that context sends its output.
    /// A type that the whole table gives to another context goes there
    /// still; one it gives to that context itself goes to the context of
    /// another stream that reads it, chosen as above, or nowhere.
    fn routing(
        program: &Program,
        context_map: &ContextMap,
        outside: Option<&str>,
    ) -> FxHashMap<String, String> {
        let readers: Vec<(&str, &StreamSource)> = program
            .statements
            .iter()
            .filter_map(|stmt| match &stmt.node {
                Stmt::StreamDecl { name, source, .. } => context_map
                    .stream_context(name)
                    .filter(|ctx| Some(*ctx) != outside)
                    .map(|ctx| (ctx, source)),
                _ => None,
            })
            .collect();
        let mut routing: FxHashMap<String, String> = FxHashMap::default();

        // First pass: route raw event types from stream sources to contexts
        for (ctx_name, source) in &readers {
            for et in Self::event_types_from_source(source) {
                routing.insert(et, ctx_name.to_string());
            }
        }

        // Second pass: route derived stream output types to consuming contexts
        for (ctx_name, source) in &readers {
            if let StreamSource::Ident(source_stream) = source {
                if context_map.stream_context(source_stream).is_some() {
                    routing.insert(source_stream.clone(), ctx_name.to_string());
                }
            }
        }
        routing
    }

    /// Extract event types consumed by a stream source
    fn event_types_from_source(source: &StreamSource) -> Vec<String> {
        match source {
            StreamSource::Ident(name) => vec![name.clone()],
            StreamSource::IdentWithAlias { name, .. } => vec![name.clone()],
            StreamSource::IdentWithFilterAndAlias { name, .. } => vec![name.clone()],
            StreamSource::AllWithAlias { name, .. } => vec![name.clone()],
            StreamSource::FromConnector { event_type, .. } => vec![event_type.clone()],
            StreamSource::Merge(decls) => decls.iter().map(|d| d.source.clone()).collect(),
            StreamSource::Join(clauses) => clauses.iter().map(|c| c.source.clone()).collect(),
            StreamSource::Sequence(decl) => {
                decl.steps.iter().map(|s| s.event_type.clone()).collect()
            }
            StreamSource::Timer(_) => vec![],
        }
    }

    /// Set CPU affinity for the current thread
    fn set_cpu_affinity(ctx_name: &str, core_ids: &[usize]) {
        #[cfg(target_os = "linux")]
        {
            use core_affinity::CoreId;
            if let Some(&first_core) = core_ids.first() {
                let core_id = CoreId { id: first_core };
                if core_affinity::set_for_current(core_id) {
                    info!("Context '{}' pinned to core {}", ctx_name, first_core);
                } else {
                    warn!(
                        "Failed to pin context '{}' to core {}",
                        ctx_name, first_core
                    );
                }
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            tracing::debug!(
                "CPU affinity not supported on this platform for context '{}' (cores: {:?})",
                ctx_name,
                core_ids
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_map_new() {
        let map = ContextMap::new();
        assert!(!map.has_contexts());
        assert!(map.contexts().is_empty());
    }

    #[test]
    fn test_context_map_register() {
        let mut map = ContextMap::new();
        map.register_context(ContextConfig {
            name: "ingestion".to_string(),
            cores: Some(vec![0, 1]),
        });
        assert!(map.has_contexts());
        assert_eq!(map.contexts().len(), 1);
        let config = map.contexts().get("ingestion").unwrap();
        assert_eq!(config.cores, Some(vec![0, 1]));
    }

    #[test]
    fn test_context_map_stream_assignment() {
        let mut map = ContextMap::new();
        map.register_context(ContextConfig {
            name: "fast".to_string(),
            cores: None,
        });
        map.assign_stream("RawEvents".to_string(), "fast".to_string());
        assert_eq!(map.stream_context("RawEvents"), Some("fast"));
        assert_eq!(map.stream_context("Unknown"), None);
    }

    #[test]
    fn test_context_map_cross_context_emit() {
        let mut map = ContextMap::new();
        map.register_context(ContextConfig {
            name: "analytics".to_string(),
            cores: None,
        });
        map.add_cross_context_emit("Alerts".to_string(), 0, "analytics".to_string());
        let emits = map.cross_context_emits();
        assert_eq!(
            emits.get(&("Alerts".to_string(), 0)),
            Some(&"analytics".to_string())
        );
    }

    #[test]
    fn test_no_context_backward_compat() {
        let map = ContextMap::new();
        assert!(!map.has_contexts());
    }

    #[test]
    fn test_context_config_no_cores() {
        let config = ContextConfig {
            name: "test".to_string(),
            cores: None,
        };
        assert_eq!(config.name, "test");
        assert!(config.cores.is_none());
    }

    #[test]
    fn test_context_map_multiple_contexts() {
        let mut map = ContextMap::new();
        map.register_context(ContextConfig {
            name: "ingestion".to_string(),
            cores: Some(vec![0, 1]),
        });
        map.register_context(ContextConfig {
            name: "analytics".to_string(),
            cores: Some(vec![2, 3]),
        });
        map.register_context(ContextConfig {
            name: "alerts".to_string(),
            cores: Some(vec![4]),
        });

        assert_eq!(map.contexts().len(), 3);

        map.assign_stream("RawEvents".to_string(), "ingestion".to_string());
        map.assign_stream("Analysis".to_string(), "analytics".to_string());
        map.assign_stream("Notifications".to_string(), "alerts".to_string());

        assert_eq!(map.stream_context("RawEvents"), Some("ingestion"));
        assert_eq!(map.stream_context("Analysis"), Some("analytics"));
        assert_eq!(map.stream_context("Notifications"), Some("alerts"));
    }

    #[test]
    fn test_context_orchestrator_event_types_from_source() {
        let types = ContextOrchestrator::event_types_from_source(&StreamSource::Ident(
            "SensorReading".to_string(),
        ));
        assert_eq!(types, vec!["SensorReading"]);

        let types = ContextOrchestrator::event_types_from_source(&StreamSource::Ident(
            "ProcessedEvents".to_string(),
        ));
        assert_eq!(types, vec!["ProcessedEvents"]);
    }

    #[test]
    fn test_filter_program_for_context() {
        use varpulis_core::span::Spanned;

        let program = Program {
            statements: vec![
                Spanned {
                    node: Stmt::ContextDecl {
                        name: "ctx1".to_string(),
                        cores: None,
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::ContextDecl {
                        name: "ctx2".to_string(),
                        cores: None,
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::StreamDecl {
                        name: "StreamA".to_string(),
                        type_annotation: None,
                        source: StreamSource::Ident("EventA".to_string()),
                        ops: vec![],
                        op_spans: vec![],
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::StreamDecl {
                        name: "StreamB".to_string(),
                        type_annotation: None,
                        source: StreamSource::Ident("EventB".to_string()),
                        ops: vec![],
                        op_spans: vec![],
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
            ],
        };

        let mut context_map = ContextMap::new();
        context_map.register_context(ContextConfig {
            name: "ctx1".to_string(),
            cores: None,
        });
        context_map.register_context(ContextConfig {
            name: "ctx2".to_string(),
            cores: None,
        });
        context_map.assign_stream("StreamA".to_string(), "ctx1".to_string());
        context_map.assign_stream("StreamB".to_string(), "ctx2".to_string());

        let filtered = filter_program_for_context(&program, "ctx1", &context_map);

        let stream_count = filtered
            .statements
            .iter()
            .filter(|s| matches!(s.node, Stmt::StreamDecl { .. }))
            .count();
        assert_eq!(stream_count, 1, "ctx1 should have exactly 1 stream");

        let has_stream_a = filtered
            .statements
            .iter()
            .any(|s| matches!(&s.node, Stmt::StreamDecl { name, .. } if name == "StreamA"));
        assert!(has_stream_a, "ctx1 should contain StreamA");

        let has_stream_b = filtered
            .statements
            .iter()
            .any(|s| matches!(&s.node, Stmt::StreamDecl { name, .. } if name == "StreamB"));
        assert!(!has_stream_b, "ctx1 should NOT contain StreamB");

        let context_decl_count = filtered
            .statements
            .iter()
            .filter(|s| matches!(s.node, Stmt::ContextDecl { .. }))
            .count();
        assert_eq!(
            context_decl_count, 2,
            "All ContextDecls should be preserved"
        );
    }

    #[test]
    fn test_ingress_routing_includes_derived_types() {
        use varpulis_core::span::Spanned;

        let program = Program {
            statements: vec![
                Spanned {
                    node: Stmt::ContextDecl {
                        name: "ingest".to_string(),
                        cores: None,
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::ContextDecl {
                        name: "analytics".to_string(),
                        cores: None,
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::StreamDecl {
                        name: "RawData".to_string(),
                        type_annotation: None,
                        source: StreamSource::Ident("SensorReading".to_string()),
                        ops: vec![],
                        op_spans: vec![],
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
                Spanned {
                    node: Stmt::StreamDecl {
                        name: "Analysis".to_string(),
                        type_annotation: None,
                        source: StreamSource::Ident("RawData".to_string()),
                        ops: vec![],
                        op_spans: vec![],
                    },
                    span: varpulis_core::span::Span::dummy(),
                },
            ],
        };

        let mut context_map = ContextMap::new();
        context_map.register_context(ContextConfig {
            name: "ingest".to_string(),
            cores: None,
        });
        context_map.register_context(ContextConfig {
            name: "analytics".to_string(),
            cores: None,
        });
        context_map.assign_stream("RawData".to_string(), "ingest".to_string());
        context_map.assign_stream("Analysis".to_string(), "analytics".to_string());

        let (output_tx, _output_rx) = mpsc::channel(10);
        let orchestrator =
            ContextOrchestrator::build(&context_map, &program, output_tx, 100).unwrap();

        let routing = orchestrator.ingress_routing();

        assert_eq!(routing.get("SensorReading"), Some(&"ingest".to_string()));
        assert_eq!(routing.get("RawData"), Some(&"analytics".to_string()));

        orchestrator.shutdown();
    }

    #[test]
    fn test_ingress_routing_cross_context_emits() {
        let mut context_map = ContextMap::new();
        context_map.register_context(ContextConfig {
            name: "ingest".to_string(),
            cores: None,
        });
        context_map.register_context(ContextConfig {
            name: "analytics".to_string(),
            cores: None,
        });
        context_map.assign_stream("RawData".to_string(), "ingest".to_string());
        context_map.add_cross_context_emit("RawData".to_string(), 0, "analytics".to_string());

        let emits = context_map.cross_context_emits();
        assert_eq!(
            emits.get(&("RawData".to_string(), 0)),
            Some(&"analytics".to_string())
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_cpu_affinity_verification() {
        let cores = verify_cpu_affinity();
        assert!(cores.is_some(), "Should be able to read CPU affinity");
        let cores = cores.unwrap();
        assert!(!cores.is_empty(), "Should have at least one allowed core");
    }

    /// Each context loads its part of the program unvalidated: the program
    /// is validated whole, and what `varpulis check` refuses builds nothing.
    #[test]
    fn contexts_refuse_what_check_refuses() {
        let program = varpulis_parser::parse(crate::engine::REFUSED_BY_CHECK).unwrap();
        let mut context_map = ContextMap::new();
        context_map.register_context(ContextConfig {
            name: "only".to_string(),
            cores: None,
        });
        let (output_tx, _rx) = mpsc::channel(8);
        let Err(err) = ContextOrchestrator::build(&context_map, &program, output_tx, 8) else {
            panic!("contexts were built for a program check refuses");
        };
        assert!(err.contains("error[E020]"), "{err}");
    }
}
