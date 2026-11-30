//! Window implementations for stream processing
//!
//! Includes:
//! - Time-based windows (tumbling, sliding)
//! - Count-based windows
//! - Partitioned windows
//! - Delay buffers (rstream equivalent)

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;

use crate::columnar::{ColumnarAccess, ColumnarBuffer};
use crate::event::{Event, SharedEvent};
use crate::persistence::{PartitionedWindowCheckpoint, SerializableEvent, WindowCheckpoint};

/// A tumbling window that collects events over a fixed duration.
///
/// Supports both row-oriented and columnar access patterns:
/// - `flush_shared()`: Row-oriented access for backward compatibility
/// - `flush_columnar()`: Columnar access for SIMD-optimized aggregations
#[derive(Debug)]
pub struct TumblingWindow {
    duration: Duration,
    /// Columnar storage for events (pub(crate) for checkpoint access)
    pub(crate) columnar: ColumnarBuffer,
    /// Window start time (pub(crate) for checkpoint access)
    pub(crate) window_start: Option<DateTime<Utc>>,
}

impl TumblingWindow {
    pub fn new(duration: Duration) -> Self {
        Self {
            duration,
            columnar: ColumnarBuffer::new(),
            window_start: None,
        }
    }

    /// Bin width for this tumbling window. Used by the phase-3b
    /// fusion logic in `engine::compilation` to convert a
    /// `Window(Tumbling)` into a `WindowedColumnarAggregate` op.
    pub const fn duration(&self) -> Duration {
        self.duration
    }

    /// Add a shared event to the window, returning completed window if triggered.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let event_time = event.timestamp;

        // Initialize window start on first event
        if self.window_start.is_none() {
            self.window_start = Some(event_time);
        }

        // Safe: we just set it above if it was None
        let window_start = self.window_start?;
        let window_end = window_start + self.duration;

        if event_time >= window_end {
            // Window is complete, emit and start new window
            let completed = self.columnar.take_all();
            self.window_start = Some(event_time);
            self.columnar.push(event);
            Some(completed)
        } else {
            self.columnar.push(event);
            None
        }
    }

    /// Add an event to the window (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Flush all events as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        self.columnar.take_all()
    }

    /// Flush and return the columnar buffer for SIMD-optimized aggregations.
    ///
    /// The returned buffer can be used with `Aggregator::apply_columnar()`.
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        self.window_start = None;
        std::mem::take(&mut self.columnar)
    }

    /// Flush all events (clones for backward compatibility).
    pub fn flush(&mut self) -> Vec<Event> {
        self.flush_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Get the number of events currently in the window.
    pub const fn len(&self) -> usize {
        self.columnar.len()
    }

    /// Check if the window is empty.
    pub const fn is_empty(&self) -> bool {
        self.columnar.is_empty()
    }

    /// Create a checkpoint of the current window state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: self
                .columnar
                .events()
                .iter()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect(),
            window_start_ms: self.window_start.map(|t| t.timestamp_millis()),
            last_emit_ms: None,
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore window state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        let events: Vec<SharedEvent> = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect();
        self.columnar = ColumnarBuffer::from_events(events);
        self.window_start = cp.window_start_ms.and_then(DateTime::from_timestamp_millis);
    }

    /// Advance watermark — close window if watermark passes window end.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        if let Some(start) = self.window_start {
            if wm >= start + self.duration && !self.columnar.is_empty() {
                let completed = self.columnar.take_all();
                self.window_start = Some(wm);
                return Some(completed);
            }
        }
        None
    }

    /// Close the window once event time `wm` has reached its end, as an event
    /// of this window arriving at `wm` would: its events come back, and the
    /// next event opens the next window. Nothing comes back while the window
    /// is still running or holds nothing.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        let start = self.window_start?;
        if wm < start + self.duration {
            return None;
        }
        self.window_start = None;
        let events = self.columnar.take_all();
        (!events.is_empty()).then_some(events)
    }
}

impl ColumnarAccess for TumblingWindow {
    fn columnar(&self) -> &ColumnarBuffer {
        &self.columnar
    }

    fn columnar_mut(&mut self) -> &mut ColumnarBuffer {
        &mut self.columnar
    }
}

/// A sliding window that maintains overlapping windows
#[derive(Debug)]
pub struct SlidingWindow {
    window_size: Duration,
    slide_interval: Duration,
    events: VecDeque<SharedEvent>,
    last_emit: Option<DateTime<Utc>>,
}

impl SlidingWindow {
    /// Whether this window currently holds no events — used to evict idle
    /// partition entries in [`PartitionedSlidingWindow`].
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub const fn new(window_size: Duration, slide_interval: Duration) -> Self {
        Self {
            window_size,
            slide_interval,
            events: VecDeque::new(),
            last_emit: None,
        }
    }

    /// Add a shared event, returning window contents if slide interval reached.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let event_time = event.timestamp;
        self.events.push_back(event);

        // Evict everything older than the cutoff.
        //
        // This used to drain the prefix up to the first in-window event, which
        // is only correct if the deque is sorted by timestamp. `push_back`
        // appends in ARRIVAL order, so a single out-of-order event sits behind
        // a newer one: `position` then stops at the newer event, the late one
        // is never reached, and eviction is poisoned for the life of the
        // window — unbounded overcount and unbounded memory. The prefix scan
        // bought nothing anyway, since `position` is itself linear.
        let cutoff = event_time - self.window_size;
        self.events.retain(|e| e.timestamp >= cutoff);

        // Check if we should emit based on slide interval
        let should_emit = match self.last_emit {
            None => true,
            Some(last) => event_time >= last + self.slide_interval,
        };

        should_emit.then(|| {
            self.last_emit = Some(event_time);
            self.events.iter().map(Arc::clone).collect()
        })
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Get current window contents as shared references.
    pub fn current_shared(&self) -> Vec<SharedEvent> {
        self.events.iter().map(Arc::clone).collect()
    }

    /// Get current window contents (clones for backward compatibility).
    pub fn current(&self) -> Vec<Event> {
        self.events.iter().map(|e| (**e).clone()).collect()
    }

    /// Create a checkpoint of the current window state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: self
                .events
                .iter()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect(),
            window_start_ms: None,
            last_emit_ms: self.last_emit.map(|t| t.timestamp_millis()),
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore window state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.events = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect::<Vec<_>>()
            .into();
        self.last_emit = cp.last_emit_ms.and_then(DateTime::from_timestamp_millis);
    }

    /// Whether event time `wm` has reached the window's next slide, so that
    /// [`Self::advance_watermark`] would emit: the cheap test that spares a
    /// scan of the window on every tick of the clock.
    pub fn slide_due(&self, wm: DateTime<Utc>) -> bool {
        !self.events.is_empty()
            && self
                .last_emit
                .is_none_or(|last| wm >= last + self.slide_interval)
    }

    /// Advance watermark — emit window if slide interval has passed relative to watermark.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        // Remove expired events. `retain` rather than a prefix drain, for the
        // same reason as in `add_shared`: the deque is in arrival order, not
        // timestamp order.
        let cutoff = wm - self.window_size;
        self.events.retain(|e| e.timestamp >= cutoff);

        let should_emit = match self.last_emit {
            None => !self.events.is_empty(),
            Some(last) => wm >= last + self.slide_interval && !self.events.is_empty(),
        };

        should_emit.then(|| {
            self.last_emit = Some(wm);
            self.events.iter().map(Arc::clone).collect()
        })
    }
}

/// A count-based window that emits after collecting N events.
///
/// Supports both row-oriented and columnar access patterns:
/// - `flush_shared()`: Row-oriented access for backward compatibility
/// - `flush_columnar()`: Columnar access for SIMD-optimized aggregations
#[derive(Debug)]
pub struct CountWindow {
    count: usize,
    columnar: ColumnarBuffer,
}

impl CountWindow {
    pub fn new(count: usize) -> Self {
        Self {
            count,
            columnar: ColumnarBuffer::with_capacity(count),
        }
    }

    /// Add a shared event, returning completed window if count reached.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        self.columnar.push(event);

        (self.columnar.len() >= self.count).then(|| self.columnar.take_all())
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Flush all events as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        self.columnar.take_all()
    }

    /// Flush and return the columnar buffer for SIMD-optimized aggregations.
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        std::mem::take(&mut self.columnar)
    }

    /// Flush all events (clones for backward compatibility).
    pub fn flush(&mut self) -> Vec<Event> {
        self.flush_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Get current count of events in buffer (for debugging)
    pub const fn current_count(&self) -> usize {
        self.columnar.len()
    }

    /// Create a checkpoint of the current window state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: self
                .columnar
                .events()
                .iter()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore window state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        let events: Vec<SharedEvent> = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect();
        self.columnar = ColumnarBuffer::from_events(events);
    }
}

impl ColumnarAccess for CountWindow {
    fn columnar(&self) -> &ColumnarBuffer {
        &self.columnar
    }

    fn columnar_mut(&mut self) -> &mut ColumnarBuffer {
        &mut self.columnar
    }
}

/// A sliding count window that maintains overlapping windows
#[derive(Debug)]
pub struct SlidingCountWindow {
    window_size: usize,
    slide_size: usize,
    events: VecDeque<SharedEvent>,
    events_since_emit: usize,
}

impl SlidingCountWindow {
    pub fn new(window_size: usize, slide_size: usize) -> Self {
        Self {
            window_size,
            slide_size,
            events: VecDeque::with_capacity(window_size),
            events_since_emit: 0,
        }
    }

    /// Add a shared event, returning window contents if slide interval reached.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        self.events.push_back(event);
        self.events_since_emit += 1;

        // Remove old events if window is overfull - drain excess in one operation
        let overflow = self.events.len().saturating_sub(self.window_size);
        if overflow > 0 {
            self.events.drain(0..overflow);
        }

        // Emit if we have enough events and slide interval reached
        (self.events.len() >= self.window_size && self.events_since_emit >= self.slide_size).then(
            || {
                self.events_since_emit = 0;
                self.events.iter().map(Arc::clone).collect()
            },
        )
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Get current count of events in buffer (for debugging)
    pub fn current_count(&self) -> usize {
        self.events.len()
    }

    /// Create a checkpoint of the current window state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: self
                .events
                .iter()
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore window state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.events = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect::<Vec<_>>()
            .into();
        self.events_since_emit = 0;
    }
}

/// A session window that groups events separated by gaps of inactivity.
///
/// Events are accumulated into a session. When a new event arrives after a gap
/// exceeding the configured duration, the current session is closed (emitted)
/// and a new session begins with the incoming event.
///
/// Supports both row-oriented and columnar access patterns:
/// - `flush_shared()`: Row-oriented access for backward compatibility
/// - `flush_columnar()`: Columnar access for SIMD-optimized aggregations
#[derive(Debug)]
pub struct SessionWindow {
    gap: Duration,
    /// Columnar storage for events (pub(crate) for checkpoint access)
    pub(crate) columnar: ColumnarBuffer,
    /// Last event time (pub(crate) for checkpoint access)
    pub(crate) last_event_time: Option<DateTime<Utc>>,
    /// C2b event-time mode: sessions live in `open_sessions`, merge on
    /// out-of-order arrivals, and close only when the watermark passes
    /// `session_end + gap` (see [`Self::drain_watermark`]). `add_shared`
    /// never self-fires in this mode.
    watermark_driven: bool,
    /// Open sessions, disjoint and sorted by start; consecutive sessions are
    /// separated by more than `gap` (otherwise they merge).
    open_sessions: Vec<OpenSession>,
}

/// One open event-time session (C2b watermark mode).
#[derive(Debug)]
struct OpenSession {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    events: Vec<SharedEvent>,
}

impl SessionWindow {
    pub fn new(gap: Duration) -> Self {
        Self {
            gap,
            columnar: ColumnarBuffer::new(),
            last_event_time: None,
            watermark_driven: false,
            open_sessions: Vec::new(),
        }
    }

    /// Create a session window in watermark-driven (event-time) mode.
    ///
    /// Out-of-order events extend or merge the correct session by their own
    /// timestamp; a session closes only when the watermark passes
    /// `session_end + gap`, never on arrival of a later event.
    pub fn new_watermark_driven(gap: Duration) -> Self {
        let mut w = Self::new(gap);
        w.watermark_driven = true;
        w
    }

    /// Whether this session window closes on watermark advance instead of
    /// on arrival / wall clock.
    pub const fn is_watermark_driven(&self) -> bool {
        self.watermark_driven
    }

    /// Add a shared event to the session window.
    /// Returns the completed session if the gap was exceeded.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        if self.watermark_driven {
            self.insert_event_time(event);
            return None;
        }
        let event_time = event.timestamp;
        if let Some(last_time) = self.last_event_time {
            if event_time - last_time > self.gap {
                // Gap exceeded — close current session, start new one
                let completed = self.columnar.take_all();
                self.columnar.push(event);
                self.last_event_time = Some(event_time);
                return Some(completed);
            }
        }
        // Within session gap (or first event)
        self.columnar.push(event);
        self.last_event_time = Some(event_time);
        None
    }

    /// File an event into the open session set by its own timestamp,
    /// merging sessions the event bridges (C2b event-time mode).
    fn insert_event_time(&mut self, event: SharedEvent) {
        let ts = event.timestamp;
        // First session whose extended interval [start − gap, end + gap]
        // can still reach `ts` from the left.
        let idx = self
            .open_sessions
            .partition_point(|s| s.end + self.gap < ts);
        if let Some(session) = self.open_sessions.get_mut(idx) {
            if ts >= session.start - self.gap {
                // Joins this session; extending the end may bridge into the
                // following session(s).
                if ts < session.start {
                    session.start = ts;
                }
                if ts > session.end {
                    session.end = ts;
                }
                session.events.push(event);
                while idx + 1 < self.open_sessions.len()
                    && self.open_sessions[idx + 1].start - self.open_sessions[idx].end <= self.gap
                {
                    let next = self.open_sessions.remove(idx + 1);
                    let session = &mut self.open_sessions[idx];
                    if next.end > session.end {
                        session.end = next.end;
                    }
                    session.events.extend(next.events);
                }
                return;
            }
        }
        // Standalone session between idx-1 and idx.
        self.open_sessions.insert(
            idx,
            OpenSession {
                start: ts,
                end: ts,
                events: vec![event],
            },
        );
    }

    /// Close every open session the watermark has passed (C2b event-time
    /// mode): a session graduates when `wm ≥ session_end + gap`. Returns one
    /// `(session_start_ms, events)` entry per closed session, in ascending
    /// session-start order.
    pub fn drain_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(i64, Vec<SharedEvent>)> {
        let mut out = Vec::new();
        let gap = self.gap;
        let mut i = 0;
        while i < self.open_sessions.len() {
            if wm >= self.open_sessions[i].end + gap {
                let s = self.open_sessions.remove(i);
                out.push((s.start.timestamp_millis(), s.events));
            } else {
                i += 1;
            }
        }
        out
    }

    /// Whether any event-time sessions are still open (C2b watermark mode).
    pub fn has_open_sessions(&self) -> bool {
        !self.open_sessions.is_empty()
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Check if this session has expired (last event time + gap < now).
    /// Returns accumulated events if expired, None otherwise.
    ///
    /// Watermark-driven sessions close on event time, never on the wall
    /// clock, so this sweep is a no-op for them (they graduate via
    /// [`Self::drain_watermark`]).
    pub fn check_expired(&mut self, now: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        if self.watermark_driven {
            return None;
        }
        if let Some(last) = self.last_event_time {
            if now - last > self.gap {
                return Some(self.flush_shared());
            }
        }
        None
    }

    /// Get the configured gap duration.
    pub const fn gap(&self) -> Duration {
        self.gap
    }

    /// Flush all events as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        self.last_event_time = None;
        if self.watermark_driven {
            let mut all: Vec<SharedEvent> = Vec::new();
            for s in self.open_sessions.drain(..) {
                all.extend(s.events);
            }
            return all;
        }
        self.columnar.take_all()
    }

    /// Flush and return the columnar buffer for SIMD-optimized aggregations.
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        self.last_event_time = None;
        std::mem::take(&mut self.columnar)
    }

    /// Flush all events (clones for backward compatibility).
    pub fn flush(&mut self) -> Vec<Event> {
        self.flush_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Serialize the buffered events for a checkpoint — the open event-time
    /// sessions in watermark mode, the single columnar buffer otherwise.
    pub(crate) fn checkpoint_events(&self) -> Vec<SerializableEvent> {
        if self.watermark_driven {
            return self
                .open_sessions
                .iter()
                .flat_map(|s| s.events.iter())
                .map(|e| SerializableEvent::from(e.as_ref()))
                .collect();
        }
        self.columnar
            .events()
            .iter()
            .map(|e| SerializableEvent::from(e.as_ref()))
            .collect()
    }

    /// Create a checkpoint of the current session state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: self.checkpoint_events(),
            window_start_ms: self.last_event_time.map(|t| t.timestamp_millis()),
            last_emit_ms: None,
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore session state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        if self.watermark_driven {
            // Re-file each event through the event-time path; session
            // intervals and merges are rebuilt from the timestamps.
            self.open_sessions.clear();
            for se in &cp.events {
                self.insert_event_time(Arc::new(Event::from(se.clone())));
            }
            return;
        }
        let events: Vec<SharedEvent> = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect();
        self.columnar = ColumnarBuffer::from_events(events);
        self.last_event_time = cp.window_start_ms.and_then(DateTime::from_timestamp_millis);
    }

    /// Advance watermark — close session if watermark exceeds last_event_time + gap.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        if let Some(last) = self.last_event_time {
            if wm >= last + self.gap && !self.columnar.is_empty() {
                return Some(self.flush_shared());
            }
        }
        None
    }

    /// Close the session once event time `wm` is more than the gap past its
    /// last event, exactly as an event arriving at `wm` would: an event right
    /// at the gap still belongs to the session.
    pub fn close_past(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        let last = self.last_event_time?;
        if wm - last <= self.gap {
            return None;
        }
        let events = self.flush_shared();
        (!events.is_empty()).then_some(events)
    }
}

impl ColumnarAccess for SessionWindow {
    fn columnar(&self) -> &ColumnarBuffer {
        &self.columnar
    }

    fn columnar_mut(&mut self) -> &mut ColumnarBuffer {
        &mut self.columnar
    }
}

/// A partitioned session window that maintains separate sessions per partition key
#[derive(Debug)]
pub struct PartitionedSessionWindow {
    partition_key: String,
    gap: Duration,
    windows: FxHashMap<String, SessionWindow>,
    /// No session ends before this (a lower bound, exact after each scan):
    /// until the event clock reaches it, there is nothing to scan.
    next_due: Option<DateTime<Utc>>,
    /// C2b event-time mode: per-key sessions are created watermark-driven
    /// and close only via [`Self::drain_watermark`].
    watermark_driven: bool,
}

impl PartitionedSessionWindow {
    pub fn new(partition_key: String, gap: Duration) -> Self {
        Self {
            partition_key,
            gap,
            windows: FxHashMap::default(),
            next_due: None,
            watermark_driven: false,
        }
    }

    /// Create a partitioned session window in watermark-driven (event-time)
    /// mode. See [`SessionWindow::new_watermark_driven`].
    pub fn new_watermark_driven(partition_key: String, gap: Duration) -> Self {
        let mut w = Self::new(partition_key, gap);
        w.watermark_driven = true;
        w
    }

    /// Whether per-key sessions close on watermark advance instead of on
    /// arrival / wall clock.
    pub const fn is_watermark_driven(&self) -> bool {
        self.watermark_driven
    }

    /// Add a shared event to the appropriate partition session.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );

        let watermark_driven = self.watermark_driven;
        let gap = self.gap;
        let window = self.windows.entry(key).or_insert_with(|| {
            if watermark_driven {
                SessionWindow::new_watermark_driven(gap)
            } else {
                SessionWindow::new(gap)
            }
        });

        let out = window.add_shared(event);
        if let Some(due) = window.last_event_time.map(|last| last + gap) {
            self.next_due = Some(self.next_due.map_or(due, |current| current.min(due)));
        }
        out
    }

    /// [`SessionWindow::close_past`] for every partition, by partition key;
    /// before the earliest possible end nothing is scanned. A closed
    /// partition is dropped until its next event.
    pub fn close_past(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        if self.next_due.is_some_and(|due| wm <= due) {
            return Vec::new();
        }
        let mut closed: Vec<(String, Vec<SharedEvent>)> = self
            .windows
            .iter_mut()
            .filter_map(|(key, window)| window.close_past(wm).map(|events| (key.clone(), events)))
            .collect();
        self.windows
            .retain(|_, window| window.last_event_time.is_some());
        let gap = self.gap;
        self.next_due = self
            .windows
            .values()
            .filter_map(|window| window.last_event_time.map(|last| last + gap))
            .min();
        closed.sort_by(|a, b| a.0.cmp(&b.0));
        closed
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Check all partitions for expired sessions.
    /// Returns a list of (partition_key, events) for each expired session,
    /// and removes those partitions from the map.
    ///
    /// Watermark-driven sessions close on event time, never on the wall
    /// clock — this sweep is a no-op for them.
    pub fn check_expired(&mut self, now: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        if self.watermark_driven {
            return Vec::new();
        }
        let mut expired = Vec::with_capacity(self.windows.len());
        let mut to_remove = Vec::new();
        for (key, window) in &mut self.windows {
            if let Some(events) = window.check_expired(now) {
                if !events.is_empty() {
                    expired.push((key.clone(), events));
                }
                to_remove.push(key.clone());
            }
        }
        for key in to_remove {
            self.windows.remove(&key);
        }
        expired
    }

    /// Get the configured gap duration.
    pub const fn gap(&self) -> Duration {
        self.gap
    }

    /// Flush all partition sessions as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        let mut all_events = Vec::new();
        for window in self.windows.values_mut() {
            all_events.extend(window.flush_shared());
        }
        all_events
    }

    /// Flush all partition sessions (clones for backward compatibility).
    pub fn flush(&mut self) -> Vec<Event> {
        self.flush_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Create a checkpoint of all partition sessions.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        let partitions = self
            .windows
            .iter()
            .map(|(key, window)| {
                (
                    key.clone(),
                    PartitionedWindowCheckpoint {
                        events: window.checkpoint_events(),
                        window_start_ms: window.last_event_time.map(|t| t.timestamp_millis()),
                    },
                )
            })
            .collect();

        WindowCheckpoint {
            events: Vec::new(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions,
        }
    }

    /// Restore partition sessions from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.windows.clear();
        for (key, pcp) in &cp.partitions {
            if self.watermark_driven {
                let mut window = SessionWindow::new_watermark_driven(self.gap);
                for se in &pcp.events {
                    window.insert_event_time(Arc::new(Event::from(se.clone())));
                }
                self.windows.insert(key.clone(), window);
                continue;
            }
            let mut window = SessionWindow::new(self.gap);
            let events: Vec<SharedEvent> = pcp
                .events
                .iter()
                .map(|se| Arc::new(Event::from(se.clone())))
                .collect();
            window.columnar = ColumnarBuffer::from_events(events);
            window.last_event_time = pcp
                .window_start_ms
                .and_then(DateTime::from_timestamp_millis);
            self.windows.insert(key.clone(), window);
        }
    }

    /// Advance watermark — close expired sessions across all partitions.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let mut expired = Vec::with_capacity(self.windows.len());
        let mut to_remove = Vec::new();
        for (key, window) in &mut self.windows {
            if let Some(events) = window.advance_watermark(wm) {
                if !events.is_empty() {
                    expired.push((key.clone(), events));
                }
                to_remove.push(key.clone());
            }
        }
        for key in to_remove {
            self.windows.remove(&key);
        }
        expired
    }

    /// Close graduated event-time sessions across all partitions (C2b
    /// watermark mode). Returns one `(session_start_ms, partition_key,
    /// events)` entry per closed session, ordered by session start then key;
    /// partitions with no remaining open sessions are removed.
    pub fn drain_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(i64, String, Vec<SharedEvent>)> {
        let mut out = Vec::new();
        for (key, window) in &mut self.windows {
            for (start, events) in window.drain_watermark(wm) {
                out.push((start, key.clone(), events));
            }
        }
        self.windows
            .retain(|_, w| w.has_open_sessions() || !w.is_watermark_driven());
        out.sort_by(|a, b| (a.0, a.1.as_str()).cmp(&(b.0, b.1.as_str())));
        out
    }
}

/// A partitioned tumbling window that maintains separate windows per partition key
#[derive(Debug)]
pub struct PartitionedTumblingWindow {
    partition_key: String,
    duration: Duration,
    windows: FxHashMap<String, TumblingWindow>,
    /// Each open window's end with its partition key, earliest first, so the
    /// event clock closes the windows it reached without visiting the others.
    /// An entry can be stale (its window moved on); closing re-files it.
    ends: BTreeSet<(DateTime<Utc>, String)>,
}

impl PartitionedTumblingWindow {
    /// Number of live partition keys currently held. Bounded by eviction of
    /// empty windows on watermark advance (see `advance_watermark`).
    pub fn partition_count(&self) -> usize {
        self.windows.len()
    }

    pub fn new(partition_key: String, duration: Duration) -> Self {
        Self {
            partition_key,
            duration,
            windows: FxHashMap::default(),
            ends: BTreeSet::new(),
        }
    }

    /// Bin width. Used by the phase-2 columnar fusion compiler pass to
    /// build a `StreamingPartitionedWindow` with the same bin size.
    pub const fn duration(&self) -> Duration {
        self.duration
    }

    /// Add a shared event to the appropriate partition window.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );
        let duration = self.duration;
        match self.windows.entry(key) {
            Entry::Occupied(mut entry) => {
                let before = entry.get().window_start;
                let out = entry.get_mut().add_shared(event);
                let after = entry.get().window_start;
                if before != after {
                    let key = entry.key().clone();
                    if let Some(start) = before {
                        self.ends.remove(&(start + duration, key.clone()));
                    }
                    if let Some(start) = after {
                        self.ends.insert((start + duration, key));
                    }
                }
                out
            }
            Entry::Vacant(entry) => {
                let key = entry.key().clone();
                let window = entry.insert(TumblingWindow::new(duration));
                let out = window.add_shared(event);
                if let Some(start) = window.window_start {
                    self.ends.insert((start + duration, key));
                }
                out
            }
        }
    }

    fn rebuild_ends(&mut self) {
        let duration = self.duration;
        self.ends = self
            .windows
            .iter()
            .filter_map(|(key, window)| {
                window
                    .window_start
                    .map(|start| (start + duration, key.clone()))
            })
            .collect();
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Flush all partition windows as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        let mut all_events = Vec::new();
        for window in self.windows.values_mut() {
            all_events.extend(window.flush_shared());
        }
        all_events
    }

    /// Flush all partition windows (clones for backward compatibility).
    pub fn flush(&mut self) -> Vec<Event> {
        self.flush_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Create a checkpoint of all partition windows.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        let partitions = self
            .windows
            .iter()
            .map(|(key, window)| {
                (
                    key.clone(),
                    PartitionedWindowCheckpoint {
                        events: window
                            .columnar
                            .events()
                            .iter()
                            .map(|e| SerializableEvent::from(e.as_ref()))
                            .collect(),
                        window_start_ms: window.window_start.map(|t| t.timestamp_millis()),
                    },
                )
            })
            .collect();

        WindowCheckpoint {
            events: Vec::new(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions,
        }
    }

    /// Restore partition windows from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.windows.clear();
        for (key, pcp) in &cp.partitions {
            let mut window = TumblingWindow::new(self.duration);
            let events: Vec<SharedEvent> = pcp
                .events
                .iter()
                .map(|se| Arc::new(Event::from(se.clone())))
                .collect();
            window.columnar = ColumnarBuffer::from_events(events);
            window.window_start = pcp
                .window_start_ms
                .and_then(DateTime::from_timestamp_millis);
            self.windows.insert(key.clone(), window);
        }
        self.rebuild_ends();
    }

    /// Advance watermark across all partitions.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let mut results = Vec::new();
        for (key, window) in &mut self.windows {
            if let Some(events) = window.advance_watermark(wm) {
                results.push((key.clone(), events));
            }
        }
        // Evict partition keys whose window is now empty (fired past the
        // watermark, or never filled) so a high-cardinality `partition_by`
        // cannot grow this map without bound. A later event for the key simply
        // re-creates its window — no data is lost. Mirrors the eviction the
        // partitioned session window already performs.
        self.windows.retain(|_, window| !window.is_empty());
        self.rebuild_ends();
        results
    }

    /// [`TumblingWindow::close_through`] for every partition whose window
    /// event time `wm` has reached: one entry per closed window, earliest end
    /// first. Only those windows are visited. A closed partition is dropped
    /// until its next event, so a high-cardinality `partition_by` does not
    /// grow the map.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let mut closed = Vec::new();
        while self.ends.first().is_some_and(|(end, _)| *end <= wm) {
            let Some((_, key)) = self.ends.pop_first() else {
                break;
            };
            let Some(window) = self.windows.get_mut(&key) else {
                continue;
            };
            let events = window.close_through(wm);
            match window.window_start {
                // A stale entry: the window moved on, and ends after `wm`.
                Some(start) => {
                    self.ends.insert((start + self.duration, key.clone()));
                }
                None => {
                    self.windows.remove(&key);
                }
            }
            if let Some(events) = events {
                closed.push((key, events));
            }
        }
        closed
    }
}

/// A partitioned sliding window that maintains separate windows per partition key
#[derive(Debug)]
pub struct PartitionedSlidingWindow {
    partition_key: String,
    window_size: Duration,
    slide_interval: Duration,
    windows: FxHashMap<String, SlidingWindow>,
    /// No partition's next slide comes before this (a lower bound, exact after
    /// each scan): until the event clock reaches it, there is nothing to scan.
    next_due: Option<DateTime<Utc>>,
}

impl PartitionedSlidingWindow {
    /// Number of live partition keys currently held. Bounded by eviction of
    /// empty windows on watermark advance (see `advance_watermark`).
    pub fn partition_count(&self) -> usize {
        self.windows.len()
    }

    pub fn new(partition_key: String, window_size: Duration, slide_interval: Duration) -> Self {
        Self {
            partition_key,
            window_size,
            slide_interval,
            windows: FxHashMap::default(),
            next_due: None,
        }
    }

    /// Add a shared event to the appropriate partition window.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );

        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| SlidingWindow::new(self.window_size, self.slide_interval));

        let out = window.add_shared(event);
        if let Some(due) = window.last_emit.map(|last| last + self.slide_interval) {
            self.next_due = Some(self.next_due.map_or(due, |current| current.min(due)));
        }
        out
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Get all current events from all partitions as shared references.
    pub fn current_all_shared(&self) -> Vec<SharedEvent> {
        let mut all_events = Vec::new();
        for window in self.windows.values() {
            all_events.extend(window.current_shared());
        }
        all_events
    }

    /// Get all current events from all partitions (clones for backward compatibility).
    pub fn current_all(&self) -> Vec<Event> {
        self.current_all_shared()
            .into_iter()
            .map(|e| (*e).clone())
            .collect()
    }

    /// Create a checkpoint of all partition windows.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        let partitions = self
            .windows
            .iter()
            .map(|(key, window)| {
                (
                    key.clone(),
                    PartitionedWindowCheckpoint {
                        events: window
                            .events
                            .iter()
                            .map(|e| SerializableEvent::from(e.as_ref()))
                            .collect(),
                        window_start_ms: window.last_emit.map(|t| t.timestamp_millis()),
                    },
                )
            })
            .collect();

        WindowCheckpoint {
            events: Vec::new(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions,
        }
    }

    /// Restore partition windows from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.windows.clear();
        for (key, pcp) in &cp.partitions {
            let mut window = SlidingWindow::new(self.window_size, self.slide_interval);
            window.events = pcp
                .events
                .iter()
                .map(|se| Arc::new(Event::from(se.clone())))
                .collect::<Vec<_>>()
                .into();
            window.last_emit = pcp
                .window_start_ms
                .and_then(DateTime::from_timestamp_millis);
            self.windows.insert(key.clone(), window);
        }
    }

    /// Advance watermark across all partitions.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let mut results = Vec::new();
        for (key, window) in &mut self.windows {
            if let Some(events) = window.advance_watermark(wm) {
                results.push((key.clone(), events));
            }
        }
        // Evict partition keys whose window is now empty (fired past the
        // watermark, or never filled) so a high-cardinality `partition_by`
        // cannot grow this map without bound. A later event for the key simply
        // re-creates its window — no data is lost. Mirrors the eviction the
        // partitioned session window already performs.
        self.windows.retain(|_, window| !window.is_empty());
        results
    }

    /// [`SlidingWindow::advance_watermark`] for the partitions whose next
    /// slide event time `wm` has reached, by partition key. Nothing is scanned
    /// before the earliest next slide.
    pub fn advance_due(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        if self.next_due.is_some_and(|due| wm < due) {
            return Vec::new();
        }
        let mut results: Vec<(String, Vec<SharedEvent>)> = self
            .windows
            .iter_mut()
            .filter(|(_, window)| window.slide_due(wm))
            .filter_map(|(key, window)| {
                window
                    .advance_watermark(wm)
                    .map(|events| (key.clone(), events))
            })
            .collect();
        self.windows.retain(|_, window| !window.is_empty());
        let slide = self.slide_interval;
        self.next_due = self
            .windows
            .values()
            .filter_map(|window| window.last_emit.map(|last| last + slide))
            .min();
        results.sort_by(|a, b| a.0.cmp(&b.0));
        results
    }
}

// =============================================================================
// DELAY BUFFER (rstream equivalent)
// =============================================================================

/// A delay buffer that outputs items as they are pushed out by newer items.
///
/// This is equivalent to an `rstream` operator over a one-item window:
/// - `retain 1 select rstream a` delays output by 1 item
/// - When a new item arrives, the oldest item is output
///
/// Use cases:
/// - Compare current value with previous value
/// - Detect changes between consecutive aggregations
/// - Implement "previous" reference in expressions
///
/// # Example
/// ```
/// # use varpulis_runtime::window::DelayBuffer;
/// let mut delay = DelayBuffer::new(1);
///
/// // First item: nothing output (buffer filling)
/// assert_eq!(delay.push(10), None);
///
/// // Second item: first item output
/// assert_eq!(delay.push(20), Some(10));
///
/// // Third item: second item output
/// assert_eq!(delay.push(30), Some(20));
/// ```
#[derive(Debug, Clone)]
pub struct DelayBuffer<T> {
    buffer: VecDeque<T>,
    delay: usize,
}

impl<T: Clone> DelayBuffer<T> {
    /// Create a new delay buffer with specified delay count.
    ///
    /// A delay of 1 means the previous item is output when a new item arrives.
    pub fn new(delay: usize) -> Self {
        Self {
            buffer: VecDeque::with_capacity(delay + 1),
            delay: delay.max(1), // Minimum delay of 1
        }
    }

    /// Push a new item and potentially output a delayed item.
    ///
    /// Returns `Some(item)` if there's an item to output (buffer was full),
    /// or `None` if the buffer is still filling up.
    pub fn push(&mut self, item: T) -> Option<T> {
        self.buffer.push_back(item);

        if self.buffer.len() > self.delay {
            self.buffer.pop_front()
        } else {
            None
        }
    }

    /// Get the current item (most recent) without removing it.
    pub fn current(&self) -> Option<&T> {
        self.buffer.back()
    }

    /// Get the previous item (one before current) without removing it.
    pub fn previous(&self) -> Option<&T> {
        if self.buffer.len() >= 2 {
            self.buffer.get(self.buffer.len() - 2)
        } else {
            None
        }
    }

    /// Get the oldest item in the buffer (the one that would be output next).
    pub fn oldest(&self) -> Option<&T> {
        self.buffer.front()
    }

    /// Check if the buffer is full (ready to output items).
    pub fn is_ready(&self) -> bool {
        self.buffer.len() >= self.delay
    }

    /// Get the current number of items in the buffer.
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    /// Check if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Clear the buffer.
    pub fn clear(&mut self) {
        self.buffer.clear();
    }

    /// Flush all items from the buffer, returning them in order.
    pub fn flush(&mut self) -> Vec<T> {
        self.buffer.drain(..).collect()
    }
}

/// A specialized delay buffer for comparing current vs previous values.
///
/// This is optimized for the common pattern "alert when the average moves by
/// more than a threshold since the last one":
/// ```text
/// let mut tracker = PreviousValueTracker::new();
/// tracker.update(current_avg);
/// if let Some(prev) = tracker.previous() {
///     if current > prev + threshold { ... }
/// }
/// ```
#[derive(Debug, Clone, Default)]
pub struct PreviousValueTracker<T> {
    current: Option<T>,
    previous: Option<T>,
}

impl<T: Clone> PreviousValueTracker<T> {
    /// Create a new tracker.
    pub const fn new() -> Self {
        Self {
            current: None,
            previous: None,
        }
    }

    /// Update with a new value, shifting current to previous.
    pub fn update(&mut self, value: T) {
        self.previous = self.current.take();
        self.current = Some(value);
    }

    /// Get the current value.
    pub const fn current(&self) -> Option<&T> {
        self.current.as_ref()
    }

    /// Get the previous value.
    pub const fn previous(&self) -> Option<&T> {
        self.previous.as_ref()
    }

    /// Check if we have both current and previous values (ready for comparison).
    pub const fn has_both(&self) -> bool {
        self.current.is_some() && self.previous.is_some()
    }

    /// Get both values as a tuple if both are available.
    pub const fn get_pair(&self) -> Option<(&T, &T)> {
        match (&self.current, &self.previous) {
            (Some(curr), Some(prev)) => Some((curr, prev)),
            _ => None,
        }
    }

    /// Reset the tracker.
    pub fn reset(&mut self) {
        self.current = None;
        self.previous = None;
    }
}

/// A partitioned delay buffer that maintains separate buffers per partition key.
#[derive(Debug)]
pub struct PartitionedDelayBuffer<T> {
    delay: usize,
    buffers: FxHashMap<String, DelayBuffer<T>>,
}

impl<T: Clone> PartitionedDelayBuffer<T> {
    /// Create a new partitioned delay buffer.
    pub fn new(delay: usize) -> Self {
        Self {
            delay,
            buffers: FxHashMap::default(),
        }
    }

    /// Push an item for a specific partition.
    pub fn push(&mut self, key: &str, item: T) -> Option<T> {
        let buffer = self
            .buffers
            .entry(key.to_string())
            .or_insert_with(|| DelayBuffer::new(self.delay));
        buffer.push(item)
    }

    /// Get the current value for a partition.
    pub fn current(&self, key: &str) -> Option<&T> {
        self.buffers.get(key).and_then(|b| b.current())
    }

    /// Get the previous value for a partition.
    pub fn previous(&self, key: &str) -> Option<&T> {
        self.buffers.get(key).and_then(|b| b.previous())
    }

    /// Check if a partition buffer is ready.
    pub fn is_ready(&self, key: &str) -> bool {
        self.buffers.get(key).is_some_and(|b| b.is_ready())
    }
}

/// A partitioned previous value tracker.
#[derive(Debug)]
pub struct PartitionedPreviousValueTracker<T> {
    trackers: FxHashMap<String, PreviousValueTracker<T>>,
}

impl<T: Clone> Default for PartitionedPreviousValueTracker<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> PartitionedPreviousValueTracker<T> {
    /// Create a new partitioned tracker.
    pub fn new() -> Self {
        Self {
            trackers: FxHashMap::default(),
        }
    }

    /// Update the value for a specific partition.
    pub fn update(&mut self, key: &str, value: T) {
        let tracker = self
            .trackers
            .entry(key.to_string())
            .or_insert_with(PreviousValueTracker::new);
        tracker.update(value);
    }

    /// Get the current value for a partition.
    pub fn current(&self, key: &str) -> Option<&T> {
        self.trackers.get(key).and_then(|t| t.current())
    }

    /// Get the previous value for a partition.
    pub fn previous(&self, key: &str) -> Option<&T> {
        self.trackers.get(key).and_then(|t| t.previous())
    }

    /// Check if a partition has both values.
    pub fn has_both(&self, key: &str) -> bool {
        self.trackers.get(key).is_some_and(|t| t.has_both())
    }

    /// Get both values for a partition.
    pub fn get_pair(&self, key: &str) -> Option<(&T, &T)> {
        self.trackers.get(key).and_then(|t| t.get_pair())
    }
}

// =============================================================================
// Incremental Sliding Window with Pre-computed Aggregates
// =============================================================================

/// A sliding window optimized for aggregations with O(1) updates
///
/// Instead of recomputing aggregations over all events on each emit,
/// this window maintains running totals that are updated incrementally:
/// - Adding an event: O(1) update to aggregates
/// - Removing expired events: O(k) where k is expired count
/// - Getting aggregates: O(1)
///
/// This is ~10-100x faster than recomputing for large windows.
#[derive(Debug)]
pub struct IncrementalSlidingWindow {
    window_size: Duration,
    slide_interval: Duration,
    /// Events with pre-extracted field value for the tracked field
    events: VecDeque<(SharedEvent, Option<f64>)>,
    last_emit: Option<DateTime<Utc>>,
    /// Field name to track for aggregations
    field: String,
    /// Running aggregates
    sum: f64,
    count: usize,
    /// For min/max, we need to track all values (can't incrementally update)
    /// Using the SIMD incremental tracker
    minmax: crate::simd::IncrementalMinMax,
}

impl IncrementalSlidingWindow {
    /// Create a new incremental sliding window
    pub fn new(window_size: Duration, slide_interval: Duration, field: impl Into<String>) -> Self {
        Self {
            window_size,
            slide_interval,
            events: VecDeque::new(),
            last_emit: None,
            field: field.into(),
            sum: 0.0,
            count: 0,
            minmax: crate::simd::IncrementalMinMax::new(),
        }
    }

    /// Add an event, returning aggregates if slide interval reached
    pub fn add(&mut self, event: SharedEvent) -> Option<IncrementalAggregates> {
        let event_time = event.timestamp;

        // Extract field value once
        let value = event.get_float(&self.field);

        // Update running aggregates
        if let Some(v) = value {
            if !v.is_nan() {
                self.sum += v;
                self.count += 1;
                self.minmax.add(v);
            }
        }

        self.events.push_back((event, value));

        // Remove old events
        let cutoff = event_time - self.window_size;
        while let Some((front_event, front_value)) = self.events.front() {
            if front_event.timestamp >= cutoff {
                break;
            }
            // Update aggregates for removed event
            if let Some(v) = front_value {
                if !v.is_nan() {
                    self.sum -= v;
                    self.count = self.count.saturating_sub(1);
                    self.minmax.remove(*v);
                }
            }
            self.events.pop_front();
        }

        // Check if we should emit
        let should_emit = match self.last_emit {
            None => true,
            Some(last) => event_time >= last + self.slide_interval,
        };

        should_emit.then(|| {
            self.last_emit = Some(event_time);
            IncrementalAggregates {
                sum: self.sum,
                count: self.count,
                avg: if self.count > 0 {
                    Some(self.sum / self.count as f64)
                } else {
                    None
                },
                min: self.minmax.min(),
                max: self.minmax.max(),
                event_count: self.events.len(),
            }
        })
    }

    /// Get current aggregates without emitting
    pub fn current_aggregates(&mut self) -> IncrementalAggregates {
        IncrementalAggregates {
            sum: self.sum,
            count: self.count,
            avg: if self.count > 0 {
                Some(self.sum / self.count as f64)
            } else {
                None
            },
            min: self.minmax.min(),
            max: self.minmax.max(),
            event_count: self.events.len(),
        }
    }

    /// Get events in the current window (for patterns that need event access)
    pub fn events(&self) -> impl Iterator<Item = &SharedEvent> {
        self.events.iter().map(|(e, _)| e)
    }

    /// Reset the window
    pub fn reset(&mut self) {
        self.events.clear();
        self.last_emit = None;
        self.sum = 0.0;
        self.count = 0;
        self.minmax.reset();
    }
}

/// Pre-computed aggregates from an incremental window
#[derive(Debug, Clone)]
pub struct IncrementalAggregates {
    pub sum: f64,
    pub count: usize,
    pub avg: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    /// Number of events in window (including those with null/NaN values)
    pub event_count: usize,
}

// =============================================================================
// BINNED SLIDING WINDOW
// =============================================================================

/// Pre-aggregated values for a single time bin.
#[derive(Debug, Clone)]
struct BinAggregate {
    sum: f64,
    count: usize,
    min: f64,
    max: f64,
}

impl BinAggregate {
    fn new() -> Self {
        Self {
            sum: 0.0,
            count: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    fn add(&mut self, v: f64) {
        self.sum += v;
        self.count += 1;
        if v < self.min {
            self.min = v;
        }
        if v > self.max {
            self.max = v;
        }
    }
}

/// A single time bin holding events and pre-aggregated values.
#[derive(Debug, Clone)]
struct WindowBin {
    events: Vec<SharedEvent>,
    /// Pre-aggregated values per tracked field.
    aggregates: FxHashMap<String, BinAggregate>,
}

impl WindowBin {
    fn new() -> Self {
        Self {
            events: Vec::new(),
            aggregates: FxHashMap::default(),
        }
    }

    fn add_event(&mut self, event: &SharedEvent, tracked_fields: &[String]) {
        for field in tracked_fields {
            if let Some(v) = event.get_float(field) {
                if !v.is_nan() {
                    self.aggregates
                        .entry(field.clone())
                        .or_insert_with(BinAggregate::new)
                        .add(v);
                }
            }
        }
        self.events.push(Arc::clone(event));
    }
}

/// A sliding window using time-binned aggregation for O(bins) emit cost.
///
/// Instead of storing individual events in a flat deque, events are grouped into
/// time bins (one per slide interval). Sliding the window adds/removes entire bins
/// rather than scanning individual events.
///
/// For a 1-hour window with 5-second slide, this means 720 bins instead of
/// potentially millions of events — a 10x+ improvement for wide windows.
///
/// Decomposable aggregations (sum, count, avg, min, max) are pre-computed per bin,
/// so emitting aggregates is O(bins_per_window) instead of O(events).
#[derive(Debug)]
#[allow(dead_code)]
pub struct BinnedSlidingWindow {
    window_size: Duration,
    slide_interval: Duration,
    /// Bins indexed by bin start time (milliseconds).
    bins: BTreeMap<i64, WindowBin>,
    /// Number of bins that fit in one window.
    bins_per_window: usize,
    /// Last emitted bin boundary (milliseconds). In watermark-driven mode
    /// this is the start of the last *finalized* grid window instead.
    last_emit_bin: Option<i64>,
    /// Fields to track for pre-aggregation.
    tracked_fields: Vec<String>,
    /// Slide interval in milliseconds (cached for hot path).
    slide_ms: i64,
    /// Window size in milliseconds (cached for hot path).
    window_ms: i64,
    /// C2b event-time mode: when true, `add_shared` only buffers (never
    /// self-fires) and emission/eviction happen exclusively in
    /// [`Self::drain_watermark`] when the watermark passes a window end.
    watermark_driven: bool,
    /// C2b: how long bins stay resident past the watermark so
    /// within-lateness events can still be admitted (milliseconds).
    allowed_lateness_ms: i64,
    /// Watermark mode: events that came after every grid window holding
    /// them had been finalized, so that no result takes them.
    late_events: u64,
}

impl BinnedSlidingWindow {
    /// Whether this window currently holds no bins (hence no events) — used to
    /// evict idle partition entries on watermark advance.
    pub fn is_empty(&self) -> bool {
        self.bins.is_empty()
    }

    /// Create a new binned sliding window.
    ///
    /// `tracked_fields` lists field names for which per-bin aggregates are
    /// maintained. Pass an empty slice if only event-level access is needed.
    pub fn new(
        window_size: Duration,
        slide_interval: Duration,
        tracked_fields: Vec<String>,
    ) -> Self {
        let slide_ms = slide_interval.num_milliseconds().max(1);
        let window_ms = window_size.num_milliseconds();
        let bins_per_window = (window_ms / slide_ms) as usize;

        Self {
            window_size,
            slide_interval,
            bins: BTreeMap::new(),
            bins_per_window,
            last_emit_bin: None,
            tracked_fields,
            slide_ms,
            window_ms,
            watermark_driven: false,
            allowed_lateness_ms: 0,
            late_events: 0,
        }
    }

    /// Watermark mode: events that came after every grid window holding them
    /// had been finalized. They are kept in their bin, and no result takes
    /// them (v1: accumulate, emit once).
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    /// Create a binned window in watermark-driven (event-time) mode.
    ///
    /// Events are filed into slide-grid bins by their own timestamp; grid
    /// windows `[w, w + window)` emit only when the watermark passes
    /// `w + window` (see [`Self::drain_watermark`]). A tumbling event-time
    /// window is expressed as `slide_interval == window_size`.
    pub fn new_watermark_driven(
        window_size: Duration,
        slide_interval: Duration,
        tracked_fields: Vec<String>,
        allowed_lateness: Duration,
    ) -> Self {
        let mut w = Self::new(window_size, slide_interval, tracked_fields);
        w.watermark_driven = true;
        w.allowed_lateness_ms = allowed_lateness.num_milliseconds().max(0);
        w
    }

    /// Whether this window emits on watermark advance instead of on arrival.
    pub const fn is_watermark_driven(&self) -> bool {
        self.watermark_driven
    }

    /// Compute the bin key (start time in ms) for a given event timestamp.
    #[inline]
    fn bin_key(&self, event_time_ms: i64) -> i64 {
        (event_time_ms / self.slide_ms) * self.slide_ms
    }

    /// Add a shared event, returning window contents if slide interval reached.
    ///
    /// Returns `Some(events)` when the window slides, containing all events
    /// currently within the window. Returns `None` otherwise.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let event_time_ms = event.timestamp.timestamp_millis();
        let bin_key = self.bin_key(event_time_ms);

        // Watermark mode: the latest grid window holding the event starts at
        // its bin; when that one is finalized, so are all the others.
        if self.watermark_driven && self.last_emit_bin.is_some_and(|last| bin_key <= last) {
            self.late_events += 1;
        }

        // Insert into bin
        let bin = self.bins.entry(bin_key).or_insert_with(WindowBin::new);
        bin.add_event(&event, &self.tracked_fields);

        // C2b watermark mode: buffer only. Firing here (on arrival) would
        // mis-place out-of-order events; emission and eviction are driven
        // exclusively by `drain_watermark`.
        if self.watermark_driven {
            return None;
        }

        // Expire old bins
        let cutoff = bin_key - self.window_ms;
        // split_off returns everything >= cutoff; we keep that part
        let keep = self.bins.split_off(&cutoff);
        self.bins = keep;

        // Check if we should emit
        let should_emit = match self.last_emit_bin {
            None => true,
            Some(last) => bin_key > last,
        };

        should_emit.then(|| {
            self.last_emit_bin = Some(bin_key);
            self.collect_events()
        })
    }

    /// Collect all events from all bins (Arc clone, no deep copy).
    fn collect_events(&self) -> Vec<SharedEvent> {
        let estimated_size: usize = self.bins.values().map(|b| b.events.len()).sum();
        let mut events = Vec::with_capacity(estimated_size);
        for bin in self.bins.values() {
            events.extend(bin.events.iter().map(Arc::clone));
        }
        events
    }

    /// Get pre-aggregated results across all bins for a given field.
    ///
    /// This is O(bins_per_window) — much faster than scanning all events.
    /// Returns `None` if no data exists for the field.
    pub fn bin_aggregates(&self, field: &str) -> Option<IncrementalAggregates> {
        let mut sum = 0.0;
        let mut count = 0usize;
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        let mut event_count = 0usize;

        for bin in self.bins.values() {
            event_count += bin.events.len();
            if let Some(agg) = bin.aggregates.get(field) {
                sum += agg.sum;
                count += agg.count;
                if agg.min < min {
                    min = agg.min;
                }
                if agg.max > max {
                    max = agg.max;
                }
            }
        }

        if count == 0 {
            return None;
        }

        Some(IncrementalAggregates {
            sum,
            count,
            avg: Some(sum / count as f64),
            min: Some(min),
            max: Some(max),
            event_count,
        })
    }

    /// Get current window contents as shared references.
    pub fn current_shared(&self) -> Vec<SharedEvent> {
        self.collect_events()
    }

    /// Number of bins currently in the window.
    pub fn bin_count(&self) -> usize {
        self.bins.len()
    }

    /// Create a checkpoint of the current window state.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        // Serialize all events from all bins (aggregates are recomputed on restore)
        let events: Vec<SerializableEvent> = self
            .bins
            .values()
            .flat_map(|bin| bin.events.iter())
            .map(|e| SerializableEvent::from(e.as_ref()))
            .collect();

        WindowCheckpoint {
            events,
            window_start_ms: None,
            last_emit_ms: self.last_emit_bin,
            partitions: std::collections::HashMap::new(),
        }
    }

    /// Restore window state from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.bins.clear();
        self.last_emit_bin = cp.last_emit_ms;

        // Re-insert all events into bins (aggregates recomputed automatically)
        for se in &cp.events {
            let event = Arc::new(Event::from(se.clone()));
            let event_time_ms = event.timestamp.timestamp_millis();
            let bin_key = self.bin_key(event_time_ms);

            let bin = self.bins.entry(bin_key).or_insert_with(WindowBin::new);
            bin.add_event(&event, &self.tracked_fields);
        }
    }

    /// Whether event time `wm` is in a later bin than the last emission, so
    /// that [`Self::advance_watermark`] would emit.
    pub fn slide_due(&self, wm: DateTime<Utc>) -> bool {
        !self.bins.is_empty()
            && self
                .last_emit_bin
                .is_none_or(|last| self.bin_key(wm.timestamp_millis()) > last)
    }

    /// Advance watermark — emit window if slide interval has passed.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        let wm_ms = wm.timestamp_millis();

        // Expire old bins
        let cutoff = wm_ms - self.window_ms;
        let keep = self.bins.split_off(&cutoff);
        self.bins = keep;

        let should_emit = match self.last_emit_bin {
            None => !self.bins.is_empty(),
            Some(last) => {
                let current_bin = self.bin_key(wm_ms);
                current_bin > last && !self.bins.is_empty()
            }
        };

        should_emit.then(|| {
            self.last_emit_bin = Some(self.bin_key(wm_ms));
            self.collect_events()
        })
    }

    /// Drain every grid window whose end the watermark has passed (C2b
    /// event-time mode).
    ///
    /// Windows are the slide-grid intervals `[w, w + window)` for `w` a
    /// multiple of the slide. A window graduates when `w + window ≤ wm`;
    /// graduated windows are returned in ascending window-start order, each
    /// as its own `(window_start_ms, events)` entry so a downstream
    /// aggregation runs once per window instead of merging simultaneous
    /// graduations. Windows at or below the horizon are final even when
    /// empty: a later within-lateness event may still be admitted into a
    /// resident bin, but an already-graduated window is never re-emitted
    /// (v1 semantics: accumulate and emit once; no retraction).
    ///
    /// Bins are evicted only once `bin_start + window < wm − allowed_lateness`,
    /// keeping them resident through the lateness horizon.
    pub fn drain_watermark(&mut self, wm_ms: i64) -> Vec<(i64, Vec<SharedEvent>)> {
        let mut emissions = Vec::new();
        let (w_ms, s_ms) = (self.window_ms, self.slide_ms);
        let Some(emit_horizon) = wm_ms.checked_sub(w_ms) else {
            return emissions;
        };
        // Largest final window start: every grid window at or below this has
        // been passed by the watermark.
        let grid_horizon = emit_horizon.div_euclid(s_ms) * s_ms;

        if let Some(&min_bin) = self.bins.keys().next() {
            // First candidate: the window after the last finalized one, or
            // the earliest grid window overlapping the oldest bin.
            let mut w = match self.last_emit_bin {
                Some(last) => last + s_ms,
                None => ((min_bin - w_ms).div_euclid(s_ms) + 1) * s_ms,
            };
            while w <= grid_horizon {
                match self.bins.range(w..).next() {
                    None => break,
                    Some((&next_bin, _)) if next_bin >= w + w_ms => {
                        // Empty stretch: jump to the first grid window that
                        // overlaps the next occupied bin.
                        let jump = ((next_bin - w_ms).div_euclid(s_ms) + 1) * s_ms;
                        w = jump.max(w + s_ms);
                    }
                    Some(_) => {
                        let end = w + w_ms;
                        let mut events: Vec<SharedEvent> = Vec::new();
                        for bin in self.bins.range(w..end).map(|(_, b)| b) {
                            // The trailing bin may straddle the window end
                            // when the window is not a multiple of the slide.
                            events.extend(
                                bin.events
                                    .iter()
                                    .filter(|e| e.timestamp.timestamp_millis() < end)
                                    .map(Arc::clone),
                            );
                        }
                        if !events.is_empty() {
                            emissions.push((w, events));
                        }
                        w += s_ms;
                    }
                }
            }
        }

        if self.last_emit_bin.is_none_or(|last| grid_horizon > last) {
            self.last_emit_bin = Some(grid_horizon);
        }

        // Evict bins past the lateness horizon: bin_end < wm − lateness.
        let evict_cutoff = wm_ms
            .saturating_sub(self.allowed_lateness_ms)
            .saturating_sub(w_ms);
        let keep = self.bins.split_off(&evict_cutoff);
        self.bins = keep;

        emissions
    }
}

/// A partitioned binned sliding window that maintains separate binned windows per partition key.
#[derive(Debug)]
pub struct PartitionedBinnedSlidingWindow {
    partition_key: String,
    window_size: Duration,
    slide_interval: Duration,
    tracked_fields: Vec<String>,
    windows: FxHashMap<String, BinnedSlidingWindow>,
    /// C2b event-time mode: per-key windows are created watermark-driven and
    /// emit only via [`Self::drain_watermark`].
    watermark_driven: bool,
    /// C2b: lateness slack forwarded to per-key windows.
    allowed_lateness: Duration,
    /// The slide bin of the clock at the last scan: partitions only come due
    /// when the clock enters a later bin.
    last_due_bin: Option<i64>,
    /// [`BinnedSlidingWindow::late_events`] of every partition, kept here
    /// since an idle partition's window is dropped.
    late_events: u64,
}

impl PartitionedBinnedSlidingWindow {
    pub fn new(
        partition_key: String,
        window_size: Duration,
        slide_interval: Duration,
        tracked_fields: Vec<String>,
    ) -> Self {
        Self {
            partition_key,
            window_size,
            slide_interval,
            tracked_fields,
            windows: FxHashMap::default(),
            watermark_driven: false,
            allowed_lateness: Duration::zero(),
            last_due_bin: None,
            late_events: 0,
        }
    }

    /// [`BinnedSlidingWindow::late_events`] over all partitions.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    /// Create a partitioned binned window in watermark-driven (event-time)
    /// mode. See [`BinnedSlidingWindow::new_watermark_driven`].
    pub fn new_watermark_driven(
        partition_key: String,
        window_size: Duration,
        slide_interval: Duration,
        tracked_fields: Vec<String>,
        allowed_lateness: Duration,
    ) -> Self {
        let mut w = Self::new(partition_key, window_size, slide_interval, tracked_fields);
        w.watermark_driven = true;
        w.allowed_lateness = allowed_lateness;
        w
    }

    /// Whether per-key windows emit on watermark advance instead of on arrival.
    pub const fn is_watermark_driven(&self) -> bool {
        self.watermark_driven
    }

    /// Construct a per-key inner window in the mode this partitioned window
    /// was compiled in.
    fn new_inner_window(&self) -> BinnedSlidingWindow {
        if self.watermark_driven {
            BinnedSlidingWindow::new_watermark_driven(
                self.window_size,
                self.slide_interval,
                self.tracked_fields.clone(),
                self.allowed_lateness,
            )
        } else {
            BinnedSlidingWindow::new(
                self.window_size,
                self.slide_interval,
                self.tracked_fields.clone(),
            )
        }
    }

    /// Add a shared event to the appropriate partition window.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let key = event.get(&self.partition_key).map_or_else(
            || "default".to_string(),
            |v| v.to_partition_key().into_owned(),
        );

        if let Some(window) = self.windows.get_mut(&key) {
            let before = window.late_events();
            let result = window.add_shared(event);
            self.late_events += window.late_events() - before;
            return result;
        }
        let mut window = self.new_inner_window();
        let result = window.add_shared(event);
        self.windows.insert(key, window);
        result
    }

    /// Get all current events from all partitions.
    pub fn current_all_shared(&self) -> Vec<SharedEvent> {
        let mut all_events = Vec::new();
        for window in self.windows.values() {
            all_events.extend(window.current_shared());
        }
        all_events
    }

    /// Create a checkpoint of all partition windows.
    pub fn checkpoint(&self) -> WindowCheckpoint {
        let partitions = self
            .windows
            .iter()
            .map(|(key, window)| {
                let events: Vec<SerializableEvent> = window
                    .bins
                    .values()
                    .flat_map(|bin| bin.events.iter())
                    .map(|e| SerializableEvent::from(e.as_ref()))
                    .collect();

                (
                    key.clone(),
                    PartitionedWindowCheckpoint {
                        events,
                        window_start_ms: window.last_emit_bin,
                    },
                )
            })
            .collect();

        WindowCheckpoint {
            events: Vec::new(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions,
        }
    }

    /// Restore partition windows from a checkpoint.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.windows.clear();
        for (key, pcp) in &cp.partitions {
            let mut window = self.new_inner_window();
            window.last_emit_bin = pcp.window_start_ms;

            for se in &pcp.events {
                let event = Arc::new(Event::from(se.clone()));
                let event_time_ms = event.timestamp.timestamp_millis();
                let bin_key = window.bin_key(event_time_ms);

                let bin = window.bins.entry(bin_key).or_insert_with(WindowBin::new);
                bin.add_event(&event, &self.tracked_fields);
            }

            self.windows.insert(key.clone(), window);
        }
    }

    /// Advance watermark across all partitions.
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let mut results = Vec::new();
        for (key, window) in &mut self.windows {
            if let Some(events) = window.advance_watermark(wm) {
                results.push((key.clone(), events));
            }
        }
        // Evict partition keys whose window is now empty (fired past the
        // watermark, or never filled) so a high-cardinality `partition_by`
        // cannot grow this map without bound. A later event for the key simply
        // re-creates its window — no data is lost. Mirrors the eviction the
        // partitioned session window already performs.
        self.windows.retain(|_, window| !window.is_empty());
        results
    }

    /// [`Self::advance_watermark`] once per slide bin of event time `wm`,
    /// by partition key: within a bin, no partition can come due again.
    pub fn advance_due(&mut self, wm: DateTime<Utc>) -> Vec<(String, Vec<SharedEvent>)> {
        let slide_ms = self.slide_interval.num_milliseconds().max(1);
        let bin = wm.timestamp_millis().div_euclid(slide_ms);
        if self.last_due_bin.is_some_and(|last| bin <= last) {
            return Vec::new();
        }
        self.last_due_bin = Some(bin);
        let mut due = self.advance_watermark(wm);
        due.sort_by(|a, b| a.0.cmp(&b.0));
        due
    }

    /// Drain graduated grid windows across all partitions (C2b event-time
    /// mode). Returns one `(window_start_ms, partition_key, events)` entry
    /// per graduated per-key window, ordered by window start then key so
    /// output is deterministic.
    pub fn drain_watermark(&mut self, wm_ms: i64) -> Vec<(i64, String, Vec<SharedEvent>)> {
        let mut out = Vec::new();
        for (key, window) in &mut self.windows {
            for (start, events) in window.drain_watermark(wm_ms) {
                out.push((start, key.clone(), events));
            }
        }
        out.sort_by(|a, b| (a.0, a.1.as_str()).cmp(&(b.0, b.1.as_str())));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tumbling_window() {
        let mut window = TumblingWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add events within first window
        for i in 0..3 {
            let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(i));
            assert!(window.add(event).is_none());
        }

        // Add event that triggers new window
        let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(6));
        let result = window.add(event);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3);
    }

    #[test]
    fn test_sliding_window() {
        let mut window = SlidingWindow::new(Duration::seconds(10), Duration::seconds(2));
        let base_time = Utc::now();

        // Add first event - should emit
        let event = Event::new("Test").with_timestamp(base_time);
        assert!(window.add(event).is_some());

        // Add event within slide interval - should not emit
        let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(1));
        assert!(window.add(event).is_none());

        // Add event after slide interval - should emit
        let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(3));
        let result = window.add(event);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3);
    }

    #[test]
    fn test_count_window() {
        let mut window = CountWindow::new(3);

        // Add events
        let event1 = Event::new("Test").with_field("value", 1i64);
        assert!(window.add(event1).is_none());
        assert_eq!(window.current_count(), 1);

        let event2 = Event::new("Test").with_field("value", 2i64);
        assert!(window.add(event2).is_none());
        assert_eq!(window.current_count(), 2);

        // Third event should complete window
        let event3 = Event::new("Test").with_field("value", 3i64);
        let result = window.add(event3);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3);
        assert_eq!(window.current_count(), 0);
    }

    #[test]
    fn test_count_window_flush() {
        let mut window = CountWindow::new(5);

        // Add fewer events than count
        for i in 0..3 {
            let event = Event::new("Test").with_field("value", i as i64);
            window.add(event);
        }

        // Flush should return partial window
        let flushed = window.flush();
        assert_eq!(flushed.len(), 3);
        assert_eq!(window.current_count(), 0);
    }

    #[test]
    fn test_sliding_count_window() {
        let mut window = SlidingCountWindow::new(5, 2);

        // Fill initial window (need 5 events)
        for i in 0..5 {
            let event = Event::new("Test").with_field("value", i as i64);
            let result = window.add(event);
            if i < 4 {
                assert!(result.is_none(), "Should not emit before window is full");
            } else {
                assert!(result.is_some(), "Should emit when window is full");
                assert_eq!(result.unwrap().len(), 5);
            }
        }

        // Add 2 more events (slide size = 2)
        for i in 5..7 {
            let event = Event::new("Test").with_field("value", i as i64);
            let result = window.add(event);
            if i < 6 {
                assert!(result.is_none());
            } else {
                assert!(result.is_some());
                // Window still has 5 events (oldest were dropped)
                assert_eq!(result.unwrap().len(), 5);
            }
        }
    }

    #[test]
    fn test_tumbling_window_flush() {
        let mut window = TumblingWindow::new(Duration::seconds(10));
        let base_time = Utc::now();

        // Add some events
        for i in 0..3 {
            let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(i));
            window.add(event);
        }

        // Flush should return all events
        let flushed = window.flush();
        assert_eq!(flushed.len(), 3);
    }

    #[test]
    fn test_sliding_window_current() {
        let mut window = SlidingWindow::new(Duration::seconds(10), Duration::seconds(1));
        let base_time = Utc::now();

        // Add events
        window.add(Event::new("Test").with_timestamp(base_time));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(1)));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(2)));

        // current() should return all events in window
        let current = window.current();
        assert_eq!(current.len(), 3);
    }

    #[test]
    fn test_sliding_window_expiry() {
        let mut window = SlidingWindow::new(Duration::seconds(5), Duration::seconds(1));
        let base_time = Utc::now();

        // Add early event
        window.add(Event::new("Test").with_timestamp(base_time));

        // Add event much later - should expire the first one
        let later_event = Event::new("Test").with_timestamp(base_time + Duration::seconds(10));
        window.add(later_event);

        // Current should only have the later event
        let current = window.current();
        assert_eq!(current.len(), 1);
    }

    #[test]
    fn test_partitioned_tumbling_window() {
        let mut window = PartitionedTumblingWindow::new("region".to_string(), Duration::seconds(5));
        let base_time = Utc::now();

        // Add events for "east" region
        let event1 = Event::new("Test")
            .with_timestamp(base_time)
            .with_field("region", "east");
        window.add(event1);

        // Add events for "west" region
        let event2 = Event::new("Test")
            .with_timestamp(base_time)
            .with_field("region", "west");
        window.add(event2);

        // Trigger east window completion
        let event3 = Event::new("Test")
            .with_timestamp(base_time + Duration::seconds(6))
            .with_field("region", "east");
        let result = window.add(event3);
        assert!(result.is_some());
        // Only "east" events should be in result
        assert_eq!(result.unwrap().len(), 1);
    }

    #[test]
    fn test_partitioned_sliding_window() {
        let mut window = PartitionedSlidingWindow::new(
            "region".to_string(),
            Duration::seconds(10),
            Duration::seconds(2),
        );
        let base_time = Utc::now();

        // Add event for "east"
        let event = Event::new("Test")
            .with_timestamp(base_time)
            .with_field("region", "east");
        let result = window.add(event);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 1);

        // Add event for "west" within slide interval
        let event = Event::new("Test")
            .with_timestamp(base_time + Duration::seconds(1))
            .with_field("region", "west");
        let result = window.add(event);
        // First event for west partition, should emit
        assert!(result.is_some());
    }

    #[test]
    fn test_count_window_multiple_completions() {
        let mut window = CountWindow::new(2);

        // Complete first window
        window.add(Event::new("Test").with_field("batch", 1i64));
        let result = window.add(Event::new("Test").with_field("batch", 1i64));
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 2);

        // Complete second window
        window.add(Event::new("Test").with_field("batch", 2i64));
        let result = window.add(Event::new("Test").with_field("batch", 2i64));
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 2);
    }

    // ==========================================================================
    // DelayBuffer Tests (rstream equivalent)
    // ==========================================================================

    #[test]
    fn test_delay_buffer_basic() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(1);

        // First item: buffer filling
        assert_eq!(delay.push(10), None);
        assert!(!delay.is_empty());
        assert_eq!(delay.len(), 1);

        // Second item: first item output
        assert_eq!(delay.push(20), Some(10));
        assert_eq!(delay.len(), 1);

        // Third item: second item output
        assert_eq!(delay.push(30), Some(20));
        assert_eq!(delay.len(), 1);
    }

    #[test]
    fn test_delay_buffer_delay_2() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(2);

        // First two items: buffer filling
        assert_eq!(delay.push(10), None);
        assert_eq!(delay.push(20), None);
        assert_eq!(delay.len(), 2);

        // Third item: first item output
        assert_eq!(delay.push(30), Some(10));

        // Fourth item: second item output
        assert_eq!(delay.push(40), Some(20));
    }

    #[test]
    fn test_delay_buffer_current_previous() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(2);

        delay.push(10);
        delay.push(20);

        assert_eq!(delay.current(), Some(&20));
        assert_eq!(delay.previous(), Some(&10));
        assert_eq!(delay.oldest(), Some(&10));
    }

    #[test]
    fn test_delay_buffer_is_ready() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(3);

        assert!(!delay.is_ready());
        delay.push(1);
        assert!(!delay.is_ready());
        delay.push(2);
        assert!(!delay.is_ready());
        delay.push(3);
        assert!(delay.is_ready());
    }

    #[test]
    fn test_delay_buffer_flush() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(2);

        delay.push(10);
        delay.push(20);
        delay.push(30);

        let flushed = delay.flush();
        assert_eq!(flushed, vec![20, 30]);
        assert!(delay.is_empty());
    }

    #[test]
    fn test_delay_buffer_clear() {
        let mut delay: DelayBuffer<i32> = DelayBuffer::new(2);

        delay.push(10);
        delay.push(20);

        delay.clear();
        assert!(delay.is_empty());
        assert_eq!(delay.len(), 0);
    }

    #[test]
    fn test_delay_buffer_with_events() {
        let mut delay: DelayBuffer<Event> = DelayBuffer::new(1);

        let e1 = Event::new("Test").with_field("value", 100i64);
        let e2 = Event::new("Test").with_field("value", 200i64);

        assert!(delay.push(e1).is_none());
        let output = delay.push(e2);
        assert!(output.is_some());
        assert_eq!(output.unwrap().get_int("value"), Some(100));
    }

    // ==========================================================================
    // PreviousValueTracker Tests
    // ==========================================================================

    #[test]
    fn test_previous_value_tracker_basic() {
        let mut tracker: PreviousValueTracker<f64> = PreviousValueTracker::new();

        // Initially empty
        assert!(tracker.current().is_none());
        assert!(tracker.previous().is_none());
        assert!(!tracker.has_both());

        // First value
        tracker.update(10.0);
        assert_eq!(tracker.current(), Some(&10.0));
        assert!(tracker.previous().is_none());
        assert!(!tracker.has_both());

        // Second value
        tracker.update(20.0);
        assert_eq!(tracker.current(), Some(&20.0));
        assert_eq!(tracker.previous(), Some(&10.0));
        assert!(tracker.has_both());

        // Third value
        tracker.update(30.0);
        assert_eq!(tracker.current(), Some(&30.0));
        assert_eq!(tracker.previous(), Some(&20.0));
    }

    #[test]
    fn test_previous_value_tracker_get_pair() {
        let mut tracker: PreviousValueTracker<i32> = PreviousValueTracker::new();

        // No pair yet
        assert!(tracker.get_pair().is_none());

        tracker.update(1);
        assert!(tracker.get_pair().is_none());

        tracker.update(2);
        let pair = tracker.get_pair();
        assert!(pair.is_some());
        let (curr, prev) = pair.unwrap();
        assert_eq!(*curr, 2);
        assert_eq!(*prev, 1);
    }

    #[test]
    fn test_previous_value_tracker_reset() {
        let mut tracker: PreviousValueTracker<i32> = PreviousValueTracker::new();

        tracker.update(1);
        tracker.update(2);
        assert!(tracker.has_both());

        tracker.reset();
        assert!(!tracker.has_both());
        assert!(tracker.current().is_none());
        assert!(tracker.previous().is_none());
    }

    #[test]
    fn test_previous_value_tracker_threshold_comparison() {
        let mut tracker: PreviousValueTracker<f64> = PreviousValueTracker::new();
        let threshold = 5.0;

        tracker.update(100.0);
        tracker.update(107.0);

        if let Some((curr, prev)) = tracker.get_pair() {
            let diff = curr - prev;
            assert!(diff > threshold, "Should detect change > threshold");
        }
    }

    // ==========================================================================
    // PartitionedDelayBuffer Tests
    // ==========================================================================

    #[test]
    fn test_partitioned_delay_buffer() {
        let mut buffer: PartitionedDelayBuffer<i32> = PartitionedDelayBuffer::new(1);

        // Push to partition "a"
        assert_eq!(buffer.push("a", 10), None);
        assert_eq!(buffer.push("a", 20), Some(10));

        // Push to partition "b" - independent
        assert_eq!(buffer.push("b", 100), None);
        assert_eq!(buffer.push("b", 200), Some(100));

        // Check current values
        assert_eq!(buffer.current("a"), Some(&20));
        assert_eq!(buffer.current("b"), Some(&200));
    }

    #[test]
    fn test_partitioned_delay_buffer_previous() {
        let mut buffer: PartitionedDelayBuffer<i32> = PartitionedDelayBuffer::new(2);

        buffer.push("x", 1);
        buffer.push("x", 2);

        assert_eq!(buffer.current("x"), Some(&2));
        assert_eq!(buffer.previous("x"), Some(&1));
        assert!(buffer.is_ready("x"));
        assert!(!buffer.is_ready("y")); // non-existent partition
    }

    // ==========================================================================
    // PartitionedPreviousValueTracker Tests
    // ==========================================================================

    #[test]
    fn test_partitioned_previous_tracker() {
        let mut tracker: PartitionedPreviousValueTracker<f64> =
            PartitionedPreviousValueTracker::new();

        // Update IBM
        tracker.update("IBM", 100.0);
        tracker.update("IBM", 105.0);

        // Update MSFT
        tracker.update("MSFT", 200.0);
        tracker.update("MSFT", 198.0);

        // Check IBM
        assert!(tracker.has_both("IBM"));
        let (curr, prev) = tracker.get_pair("IBM").unwrap();
        assert_eq!(*curr, 105.0);
        assert_eq!(*prev, 100.0);

        // Check MSFT
        assert!(tracker.has_both("MSFT"));
        let (curr, prev) = tracker.get_pair("MSFT").unwrap();
        assert_eq!(*curr, 198.0);
        assert_eq!(*prev, 200.0);

        // Non-existent partition
        assert!(!tracker.has_both("AAPL"));
    }

    #[test]
    fn test_partitioned_previous_tracker_avg_change_detection() {
        // Streams example:
        // Alert when average price changes by more than THRESHOLD
        let mut tracker: PartitionedPreviousValueTracker<f64> =
            PartitionedPreviousValueTracker::new();
        let threshold = 1.0;

        // Simulate averages arriving over time
        let averages = vec![
            ("ibm", 100.0),
            ("msft", 50.0),
            ("ibm", 100.5), // small change
            ("msft", 52.5), // big change > threshold
            ("ibm", 102.5), // big change > threshold
        ];

        let mut alerts = Vec::new();

        for (symbol, avg) in averages {
            tracker.update(symbol, avg);

            if let Some((curr, prev)) = tracker.get_pair(symbol) {
                let diff = (curr - prev).abs();
                if diff > threshold {
                    alerts.push((symbol.to_string(), diff));
                }
            }
        }

        assert_eq!(alerts.len(), 2);
        assert_eq!(alerts[0].0, "msft");
        assert!((alerts[0].1 - 2.5).abs() < 0.001);
        assert_eq!(alerts[1].0, "ibm");
        assert!((alerts[1].1 - 2.0).abs() < 0.001);
    }

    #[test]
    fn test_incremental_sliding_window_basic() {
        let mut window =
            IncrementalSlidingWindow::new(Duration::seconds(5), Duration::seconds(1), "price");
        let base_time = Utc::now();

        // Add events with prices
        for i in 0..5 {
            let event = Event::new("Trade")
                .with_timestamp(base_time + Duration::milliseconds(i * 500))
                .with_field("price", varpulis_core::Value::Float(100.0 + i as f64));
            let shared = Arc::new(event);
            let _ = window.add(shared);
        }

        // Get aggregates
        let agg = window.current_aggregates();
        assert_eq!(agg.count, 5);
        assert_eq!(agg.sum, 510.0); // 100 + 101 + 102 + 103 + 104
        assert!((agg.avg.unwrap() - 102.0).abs() < 0.001);
        assert_eq!(agg.min, Some(100.0));
        assert_eq!(agg.max, Some(104.0));
    }

    #[test]
    fn test_incremental_sliding_window_expiry() {
        let mut window =
            IncrementalSlidingWindow::new(Duration::seconds(2), Duration::seconds(1), "value");
        let base_time = Utc::now();

        // Add 3 events at t=0, t=1, t=2
        for i in 0..3 {
            let event = Event::new("Metric")
                .with_timestamp(base_time + Duration::seconds(i))
                .with_field("value", varpulis_core::Value::Float(10.0 * (i + 1) as f64));
            window.add(Arc::new(event));
        }

        // At t=2, window contains t=0,1,2 (all within 2s)
        let agg = window.current_aggregates();
        assert_eq!(agg.count, 3);
        assert_eq!(agg.sum, 60.0); // 10 + 20 + 30

        // Add event at t=3 - should expire t=0
        let event = Event::new("Metric")
            .with_timestamp(base_time + Duration::seconds(3))
            .with_field("value", varpulis_core::Value::Float(40.0));
        window.add(Arc::new(event));

        let agg = window.current_aggregates();
        assert_eq!(agg.count, 3); // t=1,2,3
        assert_eq!(agg.sum, 90.0); // 20 + 30 + 40 (10 expired)
        assert_eq!(agg.min, Some(20.0)); // 10 was removed
    }

    #[test]
    fn test_incremental_sliding_window_emit() {
        let mut window =
            IncrementalSlidingWindow::new(Duration::seconds(5), Duration::seconds(2), "value");
        let base_time = Utc::now();

        // First event should emit
        let event = Event::new("Test")
            .with_timestamp(base_time)
            .with_field("value", varpulis_core::Value::Float(100.0));
        let result = window.add(Arc::new(event));
        assert!(result.is_some());

        // Event at t=1 should not emit (slide interval is 2s)
        let event = Event::new("Test")
            .with_timestamp(base_time + Duration::seconds(1))
            .with_field("value", varpulis_core::Value::Float(200.0));
        let result = window.add(Arc::new(event));
        assert!(result.is_none());

        // Event at t=2 should emit
        let event = Event::new("Test")
            .with_timestamp(base_time + Duration::seconds(2))
            .with_field("value", varpulis_core::Value::Float(300.0));
        let result = window.add(Arc::new(event));
        assert!(result.is_some());

        let agg = result.unwrap();
        assert_eq!(agg.count, 3);
        assert_eq!(agg.sum, 600.0);
    }

    // ==========================================================================
    // SessionWindow Tests
    // ==========================================================================

    #[test]
    fn test_session_window_basic() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Events within 5s gap — all in same session
        assert!(window
            .add(Event::new("Test").with_timestamp(base_time))
            .is_none());
        assert!(window
            .add(Event::new("Test").with_timestamp(base_time + Duration::seconds(2)))
            .is_none());
        assert!(window
            .add(Event::new("Test").with_timestamp(base_time + Duration::seconds(4)))
            .is_none());

        // Event after 6s gap — closes session
        let result =
            window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(10)));
        assert!(result.is_some());
        assert_eq!(
            result.unwrap().len(),
            3,
            "First session should have 3 events"
        );
    }

    #[test]
    fn test_session_window_no_gap() {
        let mut window = SessionWindow::new(Duration::seconds(10));
        let base_time = Utc::now();

        // All events within gap — no session closes
        for i in 0..5 {
            assert!(window
                .add(Event::new("Test").with_timestamp(base_time + Duration::seconds(i)))
                .is_none());
        }

        // Flush returns all events
        let flushed = window.flush();
        assert_eq!(flushed.len(), 5);
    }

    #[test]
    fn test_session_window_multiple_sessions() {
        let mut window = SessionWindow::new(Duration::seconds(3));
        let base_time = Utc::now();

        // Session 1: t=0, t=1, t=2
        window.add(Event::new("Test").with_timestamp(base_time));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(1)));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(2)));

        // Gap of 5s -> session 1 closes
        let result =
            window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(7)));
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3);

        // Session 2: t=7, t=8
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(8)));

        // Gap of 4s -> session 2 closes
        let result =
            window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(12)));
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 2);
    }

    #[test]
    fn test_session_window_flush() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        window.add(Event::new("Test").with_timestamp(base_time));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(1)));

        let flushed = window.flush();
        assert_eq!(flushed.len(), 2);

        // After flush, window is empty
        let flushed_again = window.flush();
        assert_eq!(flushed_again.len(), 0);
    }

    // ==========================================================================
    // PartitionedSessionWindow Tests
    // ==========================================================================

    #[test]
    fn test_session_window_check_expired_not_expired() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add events
        window.add(Event::new("Test").with_timestamp(base_time));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(2)));

        // Check at a time within the gap — should not expire
        let check_time = base_time + Duration::seconds(4);
        assert!(window.check_expired(check_time).is_none());
    }

    #[test]
    fn test_session_window_check_expired_returns_events() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add events
        window.add(Event::new("Test").with_timestamp(base_time));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(1)));
        window.add(Event::new("Test").with_timestamp(base_time + Duration::seconds(2)));

        // Check at a time past the gap — should expire
        let check_time = base_time + Duration::seconds(8);
        let result = window.check_expired(check_time);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3);

        // After expiry, window should be empty
        let flushed = window.flush();
        assert_eq!(flushed.len(), 0);
    }

    #[test]
    fn test_session_window_check_expired_empty() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        // Empty window should return None
        assert!(window.check_expired(Utc::now()).is_none());
    }

    #[test]
    fn test_session_window_gap_getter() {
        let window = SessionWindow::new(Duration::seconds(7));
        assert_eq!(window.gap(), Duration::seconds(7));
    }

    #[test]
    fn test_partitioned_session_window_check_expired() {
        let mut window = PartitionedSessionWindow::new("region".to_string(), Duration::seconds(5));
        let base_time = Utc::now();

        // Add events to two partitions at different times
        window.add(
            Event::new("Test")
                .with_timestamp(base_time)
                .with_field("region", "east"),
        );
        window.add(
            Event::new("Test")
                .with_timestamp(base_time + Duration::seconds(3))
                .with_field("region", "west"),
        );

        // At base_time + 6s: east expired (last=0, gap=5), west still active (last=3)
        // Note: partition keys are formatted via Display, which quotes strings
        let check_time = base_time + Duration::seconds(6);
        let expired = window.check_expired(check_time);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].1.len(), 1);

        // At base_time + 9s: west now expired too
        let check_time2 = base_time + Duration::seconds(9);
        let expired2 = window.check_expired(check_time2);
        assert_eq!(expired2.len(), 1);
    }

    #[test]
    fn test_partitioned_session_window_removes_expired() {
        let mut window = PartitionedSessionWindow::new("region".to_string(), Duration::seconds(3));
        let base_time = Utc::now();

        window.add(
            Event::new("Test")
                .with_timestamp(base_time)
                .with_field("region", "east"),
        );
        window.add(
            Event::new("Test")
                .with_timestamp(base_time)
                .with_field("region", "west"),
        );

        // Expire both partitions
        let check_time = base_time + Duration::seconds(5);
        let expired = window.check_expired(check_time);
        assert_eq!(expired.len(), 2);

        // After expiry, flush should return nothing
        let flushed = window.flush();
        assert_eq!(flushed.len(), 0);
    }

    #[test]
    fn test_partitioned_session_window_gap_getter() {
        let window = PartitionedSessionWindow::new("k".to_string(), Duration::seconds(10));
        assert_eq!(window.gap(), Duration::seconds(10));
    }

    #[test]
    fn test_partitioned_session_window() {
        let mut window = PartitionedSessionWindow::new("region".to_string(), Duration::seconds(5));
        let base_time = Utc::now();

        // East: t=0, t=2
        window.add(
            Event::new("Test")
                .with_timestamp(base_time)
                .with_field("region", "east"),
        );
        window.add(
            Event::new("Test")
                .with_timestamp(base_time + Duration::seconds(2))
                .with_field("region", "east"),
        );

        // West: t=0
        window.add(
            Event::new("Test")
                .with_timestamp(base_time)
                .with_field("region", "west"),
        );

        // East: gap of 6s -> east session closes
        let result = window.add(
            Event::new("Test")
                .with_timestamp(base_time + Duration::seconds(8))
                .with_field("region", "east"),
        );
        assert!(result.is_some());
        assert_eq!(
            result.unwrap().len(),
            2,
            "East session should have 2 events"
        );

        // West still open (no gap exceeded)
        let result = window.add(
            Event::new("Test")
                .with_timestamp(base_time + Duration::seconds(3))
                .with_field("region", "west"),
        );
        assert!(result.is_none(), "West session should still be open");
    }

    #[test]
    fn test_tumbling_window_checkpoint_restore() {
        let mut window = TumblingWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add 2 events within first window
        let e1 = Event::new("Test").with_timestamp(base_time);
        assert!(window.add(e1).is_none());
        let e2 = Event::new("Test").with_timestamp(base_time + Duration::seconds(1));
        assert!(window.add(e2).is_none());

        // Checkpoint
        let cp = window.checkpoint();

        // Restore into a new window
        let mut restored = TumblingWindow::new(Duration::seconds(5));
        restored.restore(&cp);

        // Add event that triggers window close (falls into next window)
        let e3 = Event::new("Test").with_timestamp(base_time + Duration::seconds(6));
        let result = restored.add(e3);
        assert!(
            result.is_some(),
            "Window should close on event past boundary"
        );
        let emitted = result.unwrap();
        assert_eq!(
            emitted.len(),
            2,
            "Restored window should contain the 2 checkpointed events"
        );
    }

    #[test]
    fn test_count_window_checkpoint_restore() {
        let mut window = CountWindow::new(3);

        // Add 2 events
        let e1 = Event::new("Test").with_field("value", 1i64);
        assert!(window.add(e1).is_none());
        let e2 = Event::new("Test").with_field("value", 2i64);
        assert!(window.add(e2).is_none());

        // Checkpoint
        let cp = window.checkpoint();

        // Restore into a new window
        let mut restored = CountWindow::new(3);
        restored.restore(&cp);

        // Add 1 more event to fill window
        let e3 = Event::new("Test").with_field("value", 3i64);
        let result = restored.add(e3);
        assert!(result.is_some(), "Window should emit after 3rd event");
        let emitted = result.unwrap();
        assert_eq!(emitted.len(), 3, "All 3 events should be returned");
    }

    #[test]
    fn test_sliding_count_window_checkpoint_restore() {
        // window_size=4, slide_size=2
        let mut window = SlidingCountWindow::new(4, 2);

        // Add 2 events (not enough to fill window yet)
        let e1 = Event::new("Test").with_field("seq", 1i64);
        assert!(window.add(e1).is_none());
        let e2 = Event::new("Test").with_field("seq", 2i64);
        assert!(window.add(e2).is_none());

        // Checkpoint
        let cp = window.checkpoint();

        // Restore into a new window
        let mut restored = SlidingCountWindow::new(4, 2);
        restored.restore(&cp);

        // Add 2 more events to fill the window (4 total) and reach slide_size
        let e3 = Event::new("Test").with_field("seq", 3i64);
        assert!(restored.add(e3).is_none());
        let e4 = Event::new("Test").with_field("seq", 4i64);
        let result = restored.add(e4);
        assert!(
            result.is_some(),
            "Should emit when window is full and slide interval reached"
        );
        assert_eq!(
            result.unwrap().len(),
            4,
            "Window should contain all 4 events"
        );

        // Continue sliding: add 2 more events
        let e5 = Event::new("Test").with_field("seq", 5i64);
        assert!(restored.add(e5).is_none());
        let e6 = Event::new("Test").with_field("seq", 6i64);
        let result = restored.add(e6);
        assert!(result.is_some(), "Should emit after slide_size more events");
        let emitted = result.unwrap();
        assert_eq!(
            emitted.len(),
            4,
            "Sliding window should still hold 4 events"
        );
    }

    #[test]
    fn test_session_window_checkpoint_restore() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add 2 events 1 second apart (within session gap)
        let e1 = Event::new("Test").with_timestamp(base_time);
        assert!(window.add(e1).is_none());
        let e2 = Event::new("Test").with_timestamp(base_time + Duration::seconds(1));
        assert!(window.add(e2).is_none());

        // Checkpoint
        let cp = window.checkpoint();

        // Restore into a new window
        let mut restored = SessionWindow::new(Duration::seconds(5));
        restored.restore(&cp);

        // Add event with 6s gap from last event to close the session
        let e3 = Event::new("Test").with_timestamp(base_time + Duration::seconds(7));
        let result = restored.add(e3);
        assert!(
            result.is_some(),
            "Session should close due to gap exceeding 5s"
        );
        let emitted = result.unwrap();
        assert_eq!(
            emitted.len(),
            2,
            "Closed session should contain the 2 checkpointed events"
        );
    }

    #[test]
    fn test_tumbling_window_advance_watermark() {
        let mut window = TumblingWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add 3 events within first window
        for i in 0..3 {
            let event = Event::new("Test").with_timestamp(base_time + Duration::seconds(i));
            assert!(window.add(event).is_none());
        }

        // Advance watermark past window boundary (base_time + 5s)
        let result = window.advance_watermark(base_time + Duration::seconds(6));
        assert!(
            result.is_some(),
            "Watermark past window end should emit events"
        );
        let emitted = result.unwrap();
        assert_eq!(
            emitted.len(),
            3,
            "All 3 events in the window should be emitted"
        );
    }

    #[test]
    fn test_session_window_advance_watermark() {
        let mut window = SessionWindow::new(Duration::seconds(5));
        let base_time = Utc::now();

        // Add events within session
        let e1 = Event::new("Test").with_timestamp(base_time);
        assert!(window.add(e1).is_none());
        let e2 = Event::new("Test").with_timestamp(base_time + Duration::seconds(2));
        assert!(window.add(e2).is_none());

        // Advance watermark past last_event_time + gap (base_time + 2s + 5s = base_time + 7s)
        let result = window.advance_watermark(base_time + Duration::seconds(8));
        assert!(
            result.is_some(),
            "Watermark past session gap should close the session"
        );
        let emitted = result.unwrap();
        assert_eq!(
            emitted.len(),
            2,
            "Closed session should contain the 2 events"
        );
    }

    // =========================================================================
    // BinnedSlidingWindow tests
    // =========================================================================

    #[test]
    fn test_binned_sliding_basic() {
        // 10s window, 1s slide → 10 bins (ratio=10, triggers binned selection)
        let mut window =
            BinnedSlidingWindow::new(Duration::seconds(10), Duration::seconds(1), Vec::new());
        // Use a fixed base time aligned to a second boundary
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        // First event should trigger emit (first event always emits)
        let e1 = Arc::new(Event::new("A").with_timestamp(base_time));
        let result = window.add_shared(e1);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 1);

        // Event in same bin should not emit (same second)
        let e2 = Arc::new(Event::new("A").with_timestamp(base_time + Duration::milliseconds(500)));
        let result = window.add_shared(e2);
        assert!(result.is_none());

        // Event in next bin should emit (next second)
        let e3 = Arc::new(Event::new("A").with_timestamp(base_time + Duration::seconds(1)));
        let result = window.add_shared(e3);
        assert!(result.is_some());
        assert_eq!(result.unwrap().len(), 3); // all 3 events in window
    }

    #[test]
    fn test_binned_sliding_expiry() {
        // 5s window, 1s slide
        let mut window =
            BinnedSlidingWindow::new(Duration::seconds(5), Duration::seconds(1), Vec::new());
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        // Add events at t=0, t=1, t=2, t=3, t=4
        for i in 0..5 {
            let e = Arc::new(Event::new("A").with_timestamp(base_time + Duration::seconds(i)));
            window.add_shared(e);
        }

        // At t=6, the t=0 bin should be expired
        let e6 = Arc::new(Event::new("A").with_timestamp(base_time + Duration::seconds(6)));
        let result = window.add_shared(e6);
        assert!(result.is_some());
        let events = result.unwrap();
        // t=0 expired (cutoff = 6-5 = 1), so events at t=1,2,3,4,6 = 5 events
        assert_eq!(events.len(), 5);
    }

    #[test]
    fn test_binned_sliding_equivalence_with_sliding() {
        // Both windows should produce the same output events for the same input
        let window_size = Duration::seconds(10);
        let slide = Duration::seconds(1);
        let mut binned = BinnedSlidingWindow::new(window_size, slide, Vec::new());
        let mut regular = SlidingWindow::new(window_size, slide);
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        for i in 0..20 {
            let e = Arc::new(Event::new("A").with_timestamp(base_time + Duration::seconds(i)));
            let binned_result = binned.add_shared(Arc::clone(&e));
            let regular_result = regular.add_shared(e);

            match (&binned_result, &regular_result) {
                (Some(b), Some(r)) => {
                    assert_eq!(
                        b.len(),
                        r.len(),
                        "Event count mismatch at t={i}: binned={}, regular={}",
                        b.len(),
                        r.len()
                    );
                }
                (None, None) => {}
                _ => panic!(
                    "Emit mismatch at t={i}: binned={}, regular={}",
                    binned_result.is_some(),
                    regular_result.is_some()
                ),
            }
        }
    }

    #[test]
    fn test_binned_sliding_bin_aggregates() {
        let mut window = BinnedSlidingWindow::new(
            Duration::seconds(10),
            Duration::seconds(1),
            vec!["value".to_string()],
        );
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        // Add events with known values
        for i in 0..5 {
            let e = Event::new("A")
                .with_timestamp(base_time + Duration::seconds(i))
                .with_field("value", varpulis_core::Value::Float(i as f64 * 10.0));
            window.add_shared(Arc::new(e));
        }

        let agg = window.bin_aggregates("value").unwrap();
        assert_eq!(agg.count, 5);
        assert!((agg.sum - 100.0).abs() < f64::EPSILON); // 0+10+20+30+40
        assert!((agg.avg.unwrap() - 20.0).abs() < f64::EPSILON);
        assert!((agg.min.unwrap() - 0.0).abs() < f64::EPSILON);
        assert!((agg.max.unwrap() - 40.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_binned_sliding_checkpoint_restore() {
        let mut window = BinnedSlidingWindow::new(
            Duration::seconds(10),
            Duration::seconds(1),
            vec!["val".to_string()],
        );
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        for i in 0..5 {
            let e = Event::new("A")
                .with_timestamp(base_time + Duration::seconds(i))
                .with_field("val", varpulis_core::Value::Float(i as f64));
            window.add_shared(Arc::new(e));
        }

        let cp = window.checkpoint();

        // Restore into new window
        let mut restored = BinnedSlidingWindow::new(
            Duration::seconds(10),
            Duration::seconds(1),
            vec!["val".to_string()],
        );
        restored.restore(&cp);

        // Verify event count
        assert_eq!(restored.current_shared().len(), 5);
        assert_eq!(restored.bin_count(), window.bin_count());

        // Verify aggregates recomputed correctly
        let orig_agg = window.bin_aggregates("val").unwrap();
        let rest_agg = restored.bin_aggregates("val").unwrap();
        assert_eq!(orig_agg.count, rest_agg.count);
        assert!((orig_agg.sum - rest_agg.sum).abs() < f64::EPSILON);
    }

    #[test]
    fn test_binned_sliding_watermark() {
        let mut window =
            BinnedSlidingWindow::new(Duration::seconds(10), Duration::seconds(2), Vec::new());
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        // Add events at t=0, t=2, t=4, t=6, t=8
        for i in (0..10).step_by(2) {
            let e = Arc::new(Event::new("A").with_timestamp(base_time + Duration::seconds(i)));
            window.add_shared(e);
        }

        // Advance watermark to t+12 — should expire some bins
        // cutoff = 12-10 = 2, bins with key >= 2000ms survive
        // Bins: 0,2000,4000,6000,8000 → bins 2000,4000,6000,8000 survive (4 events)
        let result = window.advance_watermark(base_time + Duration::seconds(12));
        assert!(
            result.is_some(),
            "Should emit after watermark advance past bins"
        );
        let events = result.unwrap();
        assert_eq!(events.len(), 4, "t=0 expired, t=2,4,6,8 survive");
    }

    #[test]
    fn test_partitioned_binned_sliding() {
        let mut window = PartitionedBinnedSlidingWindow::new(
            "device_id".to_string(),
            Duration::seconds(10),
            Duration::seconds(1),
            Vec::new(),
        );
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        // Add events for two partitions
        let e1 = Event::new("A")
            .with_timestamp(base_time)
            .with_field("device_id", varpulis_core::Value::Str("dev1".into()));
        window.add_shared(Arc::new(e1));

        let e2 = Event::new("A")
            .with_timestamp(base_time)
            .with_field("device_id", varpulis_core::Value::Str("dev2".into()));
        window.add_shared(Arc::new(e2));

        // Trigger emit for dev1 at next slide
        let e3 = Event::new("A")
            .with_timestamp(base_time + Duration::seconds(1))
            .with_field("device_id", varpulis_core::Value::Str("dev1".into()));
        let result = window.add_shared(Arc::new(e3));
        assert!(result.is_some());
        // dev1 should have 2 events
        assert_eq!(result.unwrap().len(), 2);

        // All events across partitions
        assert_eq!(window.current_all_shared().len(), 3);
    }

    #[test]
    fn test_partitioned_binned_checkpoint_restore() {
        let mut window = PartitionedBinnedSlidingWindow::new(
            "key".to_string(),
            Duration::seconds(10),
            Duration::seconds(1),
            Vec::new(),
        );
        let base_time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();

        for part in &["a", "b"] {
            let e = Event::new("A")
                .with_timestamp(base_time)
                .with_field("key", varpulis_core::Value::Str((*part).into()));
            window.add_shared(Arc::new(e));
        }

        let cp = window.checkpoint();
        let mut restored = PartitionedBinnedSlidingWindow::new(
            "key".to_string(),
            Duration::seconds(10),
            Duration::seconds(1),
            Vec::new(),
        );
        restored.restore(&cp);

        assert_eq!(restored.current_all_shared().len(), 2);
    }

    // =========================================================================
    // C2b — watermark-driven (event-time) window modes
    // =========================================================================

    /// Fixed epoch-aligned event-time base (multiple of every window size
    /// used below, so grid windows land on round offsets).
    const C2B_BASE_MS: i64 = 1_700_000_000_000;

    fn c2b_event(offset_ms: i64) -> SharedEvent {
        Arc::new(
            Event::new("T")
                .with_timestamp(DateTime::from_timestamp_millis(C2B_BASE_MS + offset_ms).unwrap())
                .with_field("v", offset_ms),
        )
    }

    /// Window starts relative to the base, extracted for compact asserts.
    fn rel_starts(emissions: &[(i64, Vec<SharedEvent>)]) -> Vec<(i64, Vec<i64>)> {
        emissions
            .iter()
            .map(|(start, events)| {
                (
                    start - C2B_BASE_MS,
                    events
                        .iter()
                        .map(|e| e.timestamp.timestamp_millis() - C2B_BASE_MS)
                        .collect(),
                )
            })
            .collect()
    }

    #[test]
    fn binned_wm_never_self_fires_and_files_out_of_order_by_timestamp() {
        // Tumbling event-time window: slide == window == 1s.
        let mut w = BinnedSlidingWindow::new_watermark_driven(
            Duration::seconds(1),
            Duration::seconds(1),
            Vec::new(),
            Duration::zero(),
        );
        // Arrival order 0, 1, 3, 2 — ts=2 arrives after ts=3 crossed its
        // window boundary. In arrival-driven mode the window would already
        // have fired; here nothing fires on add.
        for off in [0, 1_000, 3_000, 2_000] {
            assert!(
                w.add_shared(c2b_event(off)).is_none(),
                "must never self-fire"
            );
        }
        // Watermark reaches 3s: windows [0,1), [1,2), [2,3) graduate; the
        // out-of-order ts=2 event sits in ITS window [2,3), not a later one.
        let drained = rel_starts(&w.drain_watermark(C2B_BASE_MS + 3_000));
        assert_eq!(
            drained,
            vec![(0, vec![0]), (1_000, vec![1_000]), (2_000, vec![2_000]),]
        );
        // Final drain: the last window graduates too.
        let drained = rel_starts(&w.drain_watermark(i64::MAX));
        assert_eq!(drained, vec![(3_000, vec![3_000])]);
    }

    #[test]
    fn binned_wm_sliding_emits_overlapping_grid_windows() {
        // 2s window sliding by 1s (ratio < 10 — the shape that used to
        // compile to the arrival-driven SlidingWindow).
        let mut w = BinnedSlidingWindow::new_watermark_driven(
            Duration::seconds(2),
            Duration::seconds(1),
            Vec::new(),
            Duration::zero(),
        );
        for off in [500, 1_500, 3_500] {
            assert!(w.add_shared(c2b_event(off)).is_none());
        }
        // wm = 3.5s → windows ending ≤ 3.5s: [-1,1), [0,2), [1,3).
        let drained = rel_starts(&w.drain_watermark(C2B_BASE_MS + 3_500));
        assert_eq!(
            drained,
            vec![
                (-1_000, vec![500]),
                (0, vec![500, 1_500]),
                (1_000, vec![1_500]),
            ]
        );
        // Everything else graduates on the final drain.
        let drained = rel_starts(&w.drain_watermark(i64::MAX));
        assert_eq!(drained, vec![(2_000, vec![3_500]), (3_000, vec![3_500])]);
    }

    #[test]
    fn binned_wm_lateness_admits_into_resident_bin_but_never_reemits() {
        let mut w = BinnedSlidingWindow::new_watermark_driven(
            Duration::seconds(1),
            Duration::seconds(1),
            Vec::new(),
            Duration::seconds(2),
        );
        w.add_shared(c2b_event(0));
        w.add_shared(c2b_event(2_500));
        // wm = 3s: [0,1) and [2,3) emit. Bin 0 stays resident (lateness 2s:
        // evict only when bin_end 1s < wm − 2s).
        let drained = rel_starts(&w.drain_watermark(C2B_BASE_MS + 3_000));
        assert_eq!(drained, vec![(0, vec![0]), (2_000, vec![2_500])]);
        assert_eq!(w.bin_count(), 2, "bins stay resident through lateness");
        // A within-lateness event (ts=0.5 ≥ wm − 2s) is admitted into the
        // resident bin — and its already-graduated window must NOT re-emit.
        w.add_shared(c2b_event(500));
        assert!(w.drain_watermark(C2B_BASE_MS + 3_000).is_empty());
        assert!(
            rel_starts(&w.drain_watermark(i64::MAX)).is_empty(),
            "graduated windows never re-emit (v1: accumulate, emit once)"
        );
        // Advancing the watermark past the lateness horizon evicts the bins.
        assert_eq!(w.bin_count(), 0, "final drain evicts everything");
    }

    #[test]
    fn binned_wm_checkpoint_restore_roundtrip_preserves_drain() {
        let make = || {
            BinnedSlidingWindow::new_watermark_driven(
                Duration::seconds(1),
                Duration::seconds(1),
                Vec::new(),
                Duration::zero(),
            )
        };
        let mut a = make();
        for off in [0, 1_000, 3_000, 2_000] {
            a.add_shared(c2b_event(off));
        }
        let mut b = make();
        b.restore(&a.checkpoint());
        assert_eq!(
            rel_starts(&a.drain_watermark(i64::MAX)),
            rel_starts(&b.drain_watermark(i64::MAX)),
            "restored window must drain identically"
        );
    }

    #[test]
    fn partitioned_binned_wm_drains_ordered_by_window_then_key() {
        let mut w = PartitionedBinnedSlidingWindow::new_watermark_driven(
            "dev".to_string(),
            Duration::seconds(1),
            Duration::seconds(1),
            Vec::new(),
            Duration::zero(),
        );
        for (off, dev) in [(0, "b"), (0, "a"), (1_200, "a")] {
            let e = Event::new("T")
                .with_timestamp(DateTime::from_timestamp_millis(C2B_BASE_MS + off).unwrap())
                .with_field("dev", varpulis_core::Value::Str(dev.into()));
            assert!(w.add_shared(Arc::new(e)).is_none());
        }
        let drained: Vec<(i64, String, usize)> = w
            .drain_watermark(i64::MAX)
            .into_iter()
            .map(|(start, key, events)| (start - C2B_BASE_MS, key, events.len()))
            .collect();
        assert_eq!(
            drained,
            vec![
                (0, "a".to_string(), 1),
                (0, "b".to_string(), 1),
                (1_000, "a".to_string(), 1),
            ]
        );
    }

    #[test]
    fn session_wm_out_of_order_arrival_builds_correct_sessions() {
        // gap 1.5s; arrival order 0, 5, 1, 3 (event-time seconds). The
        // arrival-driven session would close {0} on seeing 5 and then absorb
        // 1 into the {5} session. Event-time sessions must come out as
        // {0,1}, {3}, {5}.
        let mut w = SessionWindow::new_watermark_driven(Duration::milliseconds(1_500));
        for off in [0, 5_000, 1_000, 3_000] {
            assert!(
                w.add_shared(c2b_event(off)).is_none(),
                "must never self-fire"
            );
        }
        let drained = rel_starts(&w.drain_watermark(DateTime::<Utc>::MAX_UTC));
        assert_eq!(
            drained,
            vec![
                (0, vec![0, 1_000]),
                (3_000, vec![3_000]),
                (5_000, vec![5_000]),
            ]
        );
    }

    #[test]
    fn session_wm_event_bridges_and_merges_two_sessions() {
        let mut w = SessionWindow::new_watermark_driven(Duration::milliseconds(1_500));
        w.add_shared(c2b_event(0));
        w.add_shared(c2b_event(3_000));
        // ts=1.5s reaches {0} (1.5 − 0 ≤ gap) and bridges to {3} (3 − 1.5 ≤ gap).
        w.add_shared(c2b_event(1_500));
        let drained = rel_starts(&w.drain_watermark(DateTime::<Utc>::MAX_UTC));
        assert_eq!(drained.len(), 1, "bridged sessions must merge");
        let mut members = drained[0].1.clone();
        members.sort_unstable();
        assert_eq!((drained[0].0, members), (0, vec![0, 1_500, 3_000]));
    }

    #[test]
    fn session_wm_closes_only_when_watermark_passes_end_plus_gap() {
        let mut w = SessionWindow::new_watermark_driven(Duration::seconds(2));
        w.add_shared(c2b_event(0));
        w.add_shared(c2b_event(10_000));
        // Wall-clock sweep must not touch event-time sessions.
        assert!(w.check_expired(DateTime::<Utc>::MAX_UTC).is_none());
        // wm = 5s closes {0} (0 + 2s ≤ 5s) but not {10}.
        let drained = rel_starts(
            &w.drain_watermark(DateTime::from_timestamp_millis(C2B_BASE_MS + 5_000).unwrap()),
        );
        assert_eq!(drained, vec![(0, vec![0])]);
        // wm = 12s closes {10}.
        let drained = rel_starts(
            &w.drain_watermark(DateTime::from_timestamp_millis(C2B_BASE_MS + 12_000).unwrap()),
        );
        assert_eq!(drained, vec![(10_000, vec![10_000])]);
    }

    #[test]
    fn session_wm_checkpoint_restore_rebuilds_sessions() {
        let mut a = SessionWindow::new_watermark_driven(Duration::milliseconds(1_500));
        for off in [0, 5_000, 1_000, 3_000] {
            a.add_shared(c2b_event(off));
        }
        let mut b = SessionWindow::new_watermark_driven(Duration::milliseconds(1_500));
        b.restore(&a.checkpoint());
        let wm = DateTime::<Utc>::MAX_UTC;
        assert_eq!(
            rel_starts(&a.drain_watermark(wm)),
            rel_starts(&b.drain_watermark(wm)),
            "restored session window must drain identically"
        );
    }

    #[test]
    fn partitioned_session_wm_wall_clock_sweep_is_noop() {
        let mut w =
            PartitionedSessionWindow::new_watermark_driven("dev".to_string(), Duration::seconds(1));
        let e = Event::new("T")
            .with_timestamp(DateTime::from_timestamp_millis(C2B_BASE_MS).unwrap())
            .with_field("dev", varpulis_core::Value::Str("a".into()));
        assert!(w.add_shared(Arc::new(e)).is_none());
        assert!(w.check_expired(DateTime::<Utc>::MAX_UTC).is_empty());
        let drained = w.drain_watermark(DateTime::<Utc>::MAX_UTC);
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].1, "a");
    }
}
