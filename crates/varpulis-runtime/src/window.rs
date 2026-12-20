//! Window implementations for stream processing
//!
//! Includes:
//! - Time-based windows (tumbling, sliding)
//! - Count-based windows
//! - Partitioned windows
//! - Delay buffers (rstream equivalent)

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::{time_range, PartitionKey};

use crate::columnar::{ColumnarAccess, ColumnarBuffer};
use crate::event::{Event, SharedEvent};
use crate::persistence::{PartitionedWindowCheckpoint, SerializableEvent, WindowCheckpoint};

// =============================================================================
// TIME WINDOWS
// =============================================================================
//
// A time window is judged in the time its events carry: it holds them by
// their own time, whatever order they come in, and only the clock closes it
// (see "When windows close" in docs/reference/windows-aggregations.md). The
// engine closes a stream's windows once the clocks of the event types
// feeding it have passed their end, or at the end of a bounded input; taking
// an event never closes one.
//
// An event comes too late when a window it belongs to has already given its
// result, or when the window it would open has already been passed by the
// clock the windows were last closed at. It is then dropped and counted in
// `late_events`, never filed in another window.
//
// A window's last instant is the latest time an event of it can carry: for
// a window from 9:00 to 9:05, 9:04:59.999999999; for a session, its last
// event plus the gap. The clock closes the window once it passes that
// instant, and the result of an `.aggregate()` over the window carries it
// (see `EventTimeWindow::last_instant`).

/// Events held by their own time, earliest first. Events of one instant keep
/// the order they came in.
#[derive(Debug, Default)]
struct TimeOrdered {
    events: VecDeque<SharedEvent>,
    /// `events.len()`, which a `const fn` can read.
    len: usize,
}

impl TimeOrdered {
    const fn new() -> Self {
        Self {
            events: VecDeque::new(),
            len: 0,
        }
    }

    fn insert(&mut self, event: SharedEvent) {
        let ts = event.timestamp;
        if self.events.back().is_none_or(|last| last.timestamp <= ts) {
            self.events.push_back(event);
        } else {
            let at = self.events.partition_point(|e| e.timestamp <= ts);
            self.events.insert(at, event);
        }
        self.len += 1;
    }

    fn first_time(&self) -> Option<DateTime<Utc>> {
        self.events.front().map(|e| e.timestamp)
    }

    const fn is_empty(&self) -> bool {
        self.len == 0
    }

    const fn len(&self) -> usize {
        self.len
    }

    fn count_before(&self, end: DateTime<Utc>) -> usize {
        self.events.partition_point(|e| e.timestamp < end)
    }

    /// Take the events stamped before `end`.
    fn take_before(&mut self, end: DateTime<Utc>) -> Vec<SharedEvent> {
        let n = self.count_before(end);
        self.len -= n;
        self.events.drain(..n).collect()
    }

    /// The events stamped before `end`, which stay held.
    fn before(&self, end: DateTime<Utc>) -> Vec<SharedEvent> {
        let n = self.count_before(end);
        self.events.range(..n).map(Arc::clone).collect()
    }

    fn drop_before(&mut self, start: DateTime<Utc>) {
        let n = self.count_before(start);
        self.len -= n;
        self.events.drain(..n);
    }

    fn take_all(&mut self) -> Vec<SharedEvent> {
        self.len = 0;
        self.events.drain(..).collect()
    }

    /// Add the events of `later`, all stamped after these.
    fn append(&mut self, later: Self) {
        self.len += later.len;
        self.events.extend(later.events);
    }

    fn serialized(&self) -> Vec<SerializableEvent> {
        self.events
            .iter()
            .map(|e| SerializableEvent::from(e.as_ref()))
            .collect()
    }

    fn restored(events: &[SerializableEvent]) -> Self {
        let mut held = Self::default();
        for se in events {
            held.insert(Arc::new(Event::from(se.clone())));
        }
        held
    }
}

/// `at + span`, held at the latest time a `DateTime` can carry.
fn later(at: DateTime<Utc>, span: Duration) -> DateTime<Utc> {
    at.checked_add_signed(span)
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// `at - span`, held at the earliest time a `DateTime` can carry.
fn earlier(at: DateTime<Utc>, span: Duration) -> DateTime<Utc> {
    at.checked_sub_signed(span)
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

fn millis(at: Option<DateTime<Utc>>) -> Option<i64> {
    at.map(|t| t.timestamp_millis())
}

/// A time to the nanosecond, as a snapshot keeps it beside its
/// milliseconds: none when an `i64` does not hold it.
fn nanos(at: Option<DateTime<Utc>>) -> Option<i64> {
    at.and_then(|t| t.timestamp_nanos_opt())
}

/// The latest of two clocks.
fn latest(clock: Option<DateTime<Utc>>, wm: DateTime<Utc>) -> Option<DateTime<Utc>> {
    // The end of a bounded input closes every window at the latest time a
    // `DateTime` holds; it is no clock to judge later events by.
    if wm == DateTime::<Utc>::MAX_UTC {
        return clock;
    }
    Some(clock.map_or(wm, |c| c.max(wm)))
}

/// What a time window does that a partitioned one does per key.
pub trait EventTimeWindow: std::fmt::Debug {
    /// An empty window like this one, for a new partition.
    fn fresh(&self) -> Self
    where
        Self: Sized;

    /// Take an event, or refuse it as too late against `clock`, the latest
    /// clock the windows were closed at (see the section's comment).
    fn admit(&mut self, event: SharedEvent, clock: Option<DateTime<Utc>>) -> bool;

    /// Close the earliest window, when event time `wm` has reached its end.
    fn close_next(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>>;

    /// The clock at which [`Self::close_next`] has something to do: close a
    /// window, or, for a window that holds nothing, the clock from which it
    /// can be dropped: any event it would refuse as late is refused from
    /// then on by the clock, or, for a session window, by the bound that a
    /// window opened again for its key starts with ([`Self::opened_at`]).
    /// `None`: it holds nothing and has closed nothing.
    fn wake_at(&self) -> Option<DateTime<Utc>>;

    /// [`Partitioned`] opens this window for a key that has none, at
    /// `clock`. A session window takes a bound from it (see its own); the
    /// others take nothing, the clock alone refusing what their key's
    /// windows dropped before would.
    fn opened_at(&mut self, _clock: Option<DateTime<Utc>>) {}

    /// Whether it holds no event.
    fn is_empty(&self) -> bool;

    fn checkpoint_partition(&self) -> PartitionedWindowCheckpoint;

    fn restore_partition(&mut self, cp: &PartitionedWindowCheckpoint);

    /// The last instant of the window [`Self::close_next`] closes next: the
    /// latest time an event of that window can carry, and the time the
    /// result of an `.aggregate()` over it carries. The clock closes the
    /// window once it passes that instant, so it is the clock just before
    /// [`Self::wake_at`]. Held to the clocks' range
    /// ([`varpulis_core::time_range`]): past the latest time they hold, it
    /// is that time. `None` when the window holds no event.
    fn last_instant(&self) -> Option<DateTime<Utc>> {
        if self.is_empty() {
            return None;
        }
        Some(time_range::just_before(self.wake_at()?))
    }

    /// [`Self::close_next`], with where the window it closes ends, which
    /// gives its last instant ([`Self::last_instant`]). The windows of this
    /// module give it from the end they close at.
    fn close_next_dated(&mut self, wm: DateTime<Utc>) -> Option<(WindowEnd, Vec<SharedEvent>)> {
        if self.is_empty() {
            return None;
        }
        let wakes = self.wake_at()?;
        Some((WindowEnd::Before(wakes), self.close_next(wm)?))
    }
}

/// Where a time window that closed ends, which gives its last instant
/// ([`WindowEnd::last_instant`]) when a result takes it: a close that no
/// `.aggregate()` dates works none out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowEnd {
    /// The end of a tumbling or sliding window: it holds the events before
    /// that time, and its last instant is a nanosecond before it.
    Before(DateTime<Utc>),
    /// Where a session closes, its last event plus the gap: it holds the
    /// events up to that time, its last instant.
    Through(DateTime<Utc>),
}

impl WindowEnd {
    /// The window's last instant, held to the clocks' range
    /// ([`EventTimeWindow::last_instant`]).
    #[inline]
    pub fn last_instant(self) -> DateTime<Utc> {
        match self {
            Self::Before(end) => time_range::just_before(end),
            Self::Through(at) => time_range::clamp(at),
        }
    }
}

/// A tumbling window, `.window(<duration>)`.
///
/// A window opens with its first event in time and lasts `duration`; the
/// first event at or after its end opens the next one. It closes once the
/// clock reaches its end.
///
/// Too late: an event stamped before the end of a window that has closed,
/// or one that would open a window whose end the clock has already reached.
#[derive(Debug)]
pub struct TumblingWindow {
    duration: Duration,
    /// The events of the windows still open, earliest first.
    pending: TimeOrdered,
    /// The end of the last window closed.
    closed_through: Option<DateTime<Utc>>,
    /// The latest clock the window was closed at.
    clock: Option<DateTime<Utc>>,
    late_events: u64,
}

impl TumblingWindow {
    pub fn new(duration: Duration) -> Self {
        Self {
            duration,
            pending: TimeOrdered::default(),
            closed_through: None,
            clock: None,
            late_events: 0,
        }
    }

    pub const fn duration(&self) -> Duration {
        self.duration
    }

    /// Take an event. `false` when it comes too late: it is dropped and
    /// counted in [`Self::late_events`].
    pub fn add_shared(&mut self, event: SharedEvent) -> bool {
        let taken = self.admit(event, self.clock);
        if !taken {
            self.late_events += 1;
        }
        taken
    }

    /// [`Self::add_shared`] for an owned event.
    pub fn add(&mut self, event: Event) -> bool {
        self.add_shared(Arc::new(event))
    }

    /// The windows event time `wm` has closed, earliest first, each with its
    /// events in time order.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Vec<Vec<SharedEvent>> {
        self.clock = latest(self.clock, wm);
        std::iter::from_fn(|| self.close_next(wm)).collect()
    }

    /// [`Self::close_through`], each window with its end, which gives its
    /// last instant, the time its result carries: its end less one
    /// nanosecond ([`WindowEnd::last_instant`]).
    pub fn close_through_dated(&mut self, wm: DateTime<Utc>) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        let mut closed = Vec::new();
        self.close_onto(wm, &mut closed, usize::MAX);
        closed
    }

    /// [`Self::close_through_dated`] onto the end of `closed`, a list the
    /// engine keeps from one close to the next, `most` windows at most: the
    /// earliest of those `wm` has closed.
    pub(crate) fn close_onto(
        &mut self,
        wm: DateTime<Utc>,
        closed: &mut Vec<(WindowEnd, Vec<SharedEvent>)>,
        most: usize,
    ) {
        self.clock = latest(self.clock, wm);
        closed.extend(std::iter::from_fn(|| self.close_next_dated(wm)).take(most));
    }

    /// [`Self::close_onto`] of no window: the clock moves to `wm`.
    pub(crate) fn move_clock(&mut self, wm: DateTime<Utc>) {
        self.clock = latest(self.clock, wm);
    }

    /// The number of events held.
    pub const fn len(&self) -> usize {
        self.pending.len()
    }

    pub const fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Events dropped for coming too late.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint::single(self.checkpoint_partition(), self.clock)
    }

    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.restore_partition(&cp.as_partition());
        self.clock = cp.clock();
    }
}

impl EventTimeWindow for TumblingWindow {
    fn fresh(&self) -> Self {
        Self::new(self.duration)
    }

    fn admit(&mut self, event: SharedEvent, clock: Option<DateTime<Utc>>) -> bool {
        let ts = event.timestamp;
        if self.closed_through.is_some_and(|closed| ts < closed) {
            return false;
        }
        let opens = self.pending.first_time().is_none_or(|first| ts < first);
        if opens && clock.is_some_and(|clock| clock >= later(ts, self.duration)) {
            return false;
        }
        self.pending.insert(event);
        true
    }

    fn close_next(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        self.close_next_dated(wm).map(|(_, events)| events)
    }

    fn close_next_dated(&mut self, wm: DateTime<Utc>) -> Option<(WindowEnd, Vec<SharedEvent>)> {
        let end = later(self.pending.first_time()?, self.duration);
        if wm < end {
            return None;
        }
        self.closed_through = Some(end);
        // An end past what a date holds is held at its latest time: the
        // window holds every event left, which no later window can.
        if end == DateTime::<Utc>::MAX_UTC {
            return Some((WindowEnd::Before(end), self.pending.take_all()));
        }
        Some((WindowEnd::Before(end), self.pending.take_before(end)))
    }

    fn wake_at(&self) -> Option<DateTime<Utc>> {
        self.pending
            .first_time()
            .or(self.closed_through)
            .map(|at| later(at, self.duration))
    }

    fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    fn checkpoint_partition(&self) -> PartitionedWindowCheckpoint {
        PartitionedWindowCheckpoint {
            events: self.pending.serialized(),
            window_start_ms: millis(self.pending.first_time()),
            closed_through_ms: millis(self.closed_through),
            since_emit: None,
            key: None,
            closed_through_ns: nanos(self.closed_through),
            window_start_ns: nanos(self.pending.first_time()),
        }
    }

    fn restore_partition(&mut self, cp: &PartitionedWindowCheckpoint) {
        self.pending = TimeOrdered::restored(&cp.events);
        self.closed_through = cp.closed_through();
    }
}

/// A sliding window, `.window(<size>, sliding: <slide>)`.
///
/// The first window opens with the first event in time and lasts `size`;
/// the next opens `slide` after it, and so on, while the events go on. Each
/// closes once the clock reaches its end, and gives its result when it
/// holds an event. An event that comes after the end of the last window
/// that held one opens a new series.
///
/// Too late: an event stamped before the end of a window that has closed,
/// or one that would open a series whose first window the clock has already
/// passed.
#[derive(Debug)]
pub struct SlidingWindow {
    window_size: Duration,
    slide_interval: Duration,
    /// The events of the windows still to close, earliest first.
    pending: TimeOrdered,
    /// The start of the series' next window.
    next_start: Option<DateTime<Utc>>,
    /// The end of the last window closed.
    closed_through: Option<DateTime<Utc>>,
    clock: Option<DateTime<Utc>>,
    late_events: u64,
}

impl SlidingWindow {
    pub const fn new(window_size: Duration, slide_interval: Duration) -> Self {
        Self {
            window_size,
            slide_interval,
            pending: TimeOrdered::new(),
            next_start: None,
            closed_through: None,
            clock: None,
            late_events: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// The span of each window.
    pub const fn window_size(&self) -> Duration {
        self.window_size
    }

    /// Take an event. `false` when it comes too late: it is dropped and
    /// counted in [`Self::late_events`].
    pub fn add_shared(&mut self, event: SharedEvent) -> bool {
        let taken = self.admit(event, self.clock);
        if !taken {
            self.late_events += 1;
        }
        taken
    }

    /// [`Self::add_shared`] for an owned event.
    pub fn add(&mut self, event: Event) -> bool {
        self.add_shared(Arc::new(event))
    }

    /// The windows event time `wm` has closed, earliest first.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Vec<Vec<SharedEvent>> {
        self.clock = latest(self.clock, wm);
        std::iter::from_fn(|| self.close_next(wm)).collect()
    }

    /// [`Self::close_through`], each window with its end, which gives its
    /// last instant, the time its result carries: its end less one
    /// nanosecond ([`WindowEnd::last_instant`]).
    pub fn close_through_dated(&mut self, wm: DateTime<Utc>) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        let mut closed = Vec::new();
        self.close_onto(wm, &mut closed, usize::MAX);
        closed
    }

    /// [`Self::close_through_dated`] onto the end of `closed`, a list the
    /// engine keeps from one close to the next, `most` windows at most: the
    /// earliest of those `wm` has closed.
    pub(crate) fn close_onto(
        &mut self,
        wm: DateTime<Utc>,
        closed: &mut Vec<(WindowEnd, Vec<SharedEvent>)>,
        most: usize,
    ) {
        self.clock = latest(self.clock, wm);
        closed.extend(std::iter::from_fn(|| self.close_next_dated(wm)).take(most));
    }

    /// [`Self::close_onto`] of no window: the clock moves to `wm`.
    pub(crate) fn move_clock(&mut self, wm: DateTime<Utc>) {
        self.clock = latest(self.clock, wm);
    }

    /// The events held, earliest first.
    pub fn current_shared(&self) -> Vec<SharedEvent> {
        self.pending.events.iter().map(Arc::clone).collect()
    }

    /// Events dropped for coming too late.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint::single(self.checkpoint_partition(), self.clock)
    }

    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.restore_partition(&cp.as_partition());
        self.clock = cp.clock();
    }

    /// Where the next window starts: on the series while the earliest event
    /// held is inside the last window closed, else with that event.
    fn next_window_start(&self) -> Option<DateTime<Utc>> {
        let first = self.pending.first_time()?;
        match (self.next_start, self.closed_through) {
            (Some(next), Some(closed)) if first < closed => Some(next),
            _ => Some(first),
        }
    }
}

impl EventTimeWindow for SlidingWindow {
    fn fresh(&self) -> Self {
        Self::new(self.window_size, self.slide_interval)
    }

    fn admit(&mut self, event: SharedEvent, clock: Option<DateTime<Utc>>) -> bool {
        let ts = event.timestamp;
        if self.closed_through.is_some_and(|closed| ts < closed) {
            return false;
        }
        let opens = self.pending.first_time().is_none_or(|first| ts < first);
        if opens && clock.is_some_and(|clock| clock >= later(ts, self.window_size)) {
            return false;
        }
        self.pending.insert(event);
        true
    }

    fn close_next(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        self.close_next_dated(wm).map(|(_, events)| events)
    }

    fn close_next_dated(&mut self, wm: DateTime<Utc>) -> Option<(WindowEnd, Vec<SharedEvent>)> {
        let start = self.next_window_start()?;
        let end = later(start, self.window_size);
        if wm < end {
            return None;
        }
        self.pending.drop_before(start);
        // An end past what a date holds is held at its latest time: the
        // series' last window, with every event left.
        if end == DateTime::<Utc>::MAX_UTC {
            self.next_start = None;
            self.closed_through = Some(end);
            return Some((WindowEnd::Before(end), self.pending.take_all()));
        }
        let events = self.pending.before(end);
        let next = later(start, self.slide_interval);
        self.pending.drop_before(next);
        self.next_start = Some(next);
        self.closed_through = Some(end);
        Some((WindowEnd::Before(end), events))
    }

    fn wake_at(&self) -> Option<DateTime<Utc>> {
        self.next_window_start()
            .or(self.closed_through)
            .map(|at| later(at, self.window_size))
    }

    fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    fn checkpoint_partition(&self) -> PartitionedWindowCheckpoint {
        PartitionedWindowCheckpoint {
            events: self.pending.serialized(),
            window_start_ms: millis(self.next_start),
            closed_through_ms: millis(self.closed_through),
            since_emit: None,
            key: None,
            closed_through_ns: nanos(self.closed_through),
            window_start_ns: nanos(self.next_start),
        }
    }

    fn restore_partition(&mut self, cp: &PartitionedWindowCheckpoint) {
        self.pending = TimeOrdered::restored(&cp.events);
        self.next_start = cp.window_start();
        self.closed_through = cp.closed_through();
    }
}

/// One session of a [`SessionWindow`].
#[derive(Debug)]
struct OpenSession {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    events: TimeOrdered,
}

/// A session window, `.window(session: <gap>)`.
///
/// Events no more than `gap` apart in time are one session, whatever order
/// they come in, and an event that falls within the gap of two sessions
/// joins them. A session closes once the clock is more than `gap` past its
/// last event.
///
/// Too late: an event within the gap of a session that has closed, or
/// before it, and one that would start a session the clock has already
/// closed. A key's window of a [`Partitioned`] one also refuses an event
/// stamped more than two gaps before the clock it was opened at.
#[derive(Debug)]
pub struct SessionWindow {
    gap: Duration,
    /// The sessions from `first_open` on: disjoint, by start, each more
    /// than `gap` from the next.
    sessions: Vec<OpenSession>,
    /// Where the open sessions start in `sessions`. A close takes the first
    /// open session and moves past it. The places before are those of
    /// closed sessions; they go at once when they are as many as the open
    /// sessions, which then move to the front. The open sessions moved are
    /// never more than the closed ones whose places go, so closing N
    /// sessions takes time in proportion to N.
    first_open: usize,
    /// The time a session closed would still take: its last event plus the
    /// gap, for the latest session closed; before any, the bound the window
    /// was opened with for its key.
    closed_through: Option<DateTime<Utc>>,
    clock: Option<DateTime<Utc>>,
    late_events: u64,
}

impl SessionWindow {
    pub fn new(gap: Duration) -> Self {
        Self {
            gap,
            sessions: Vec::new(),
            first_open: 0,
            closed_through: None,
            clock: None,
            late_events: 0,
        }
    }

    pub const fn gap(&self) -> Duration {
        self.gap
    }

    /// Take an event. `false` when it comes too late: it is dropped and
    /// counted in [`Self::late_events`].
    pub fn add_shared(&mut self, event: SharedEvent) -> bool {
        let taken = self.admit(event, self.clock);
        if !taken {
            self.late_events += 1;
        }
        taken
    }

    /// [`Self::add_shared`] for an owned event.
    pub fn add(&mut self, event: Event) -> bool {
        self.add_shared(Arc::new(event))
    }

    /// The sessions event time `wm` has closed, earliest first.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Vec<Vec<SharedEvent>> {
        self.clock = latest(self.clock, wm);
        std::iter::from_fn(|| self.close_next(wm)).collect()
    }

    /// [`Self::close_through`], each session with where it closes, which
    /// gives its last instant, the time its result carries: its last event
    /// plus the gap ([`WindowEnd::last_instant`]).
    pub fn close_through_dated(&mut self, wm: DateTime<Utc>) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        let mut closed = Vec::new();
        self.close_onto(wm, &mut closed, usize::MAX);
        closed
    }

    /// [`Self::close_through_dated`] onto the end of `closed`, a list the
    /// engine keeps from one close to the next, `most` windows at most: the
    /// earliest of those `wm` has closed.
    pub(crate) fn close_onto(
        &mut self,
        wm: DateTime<Utc>,
        closed: &mut Vec<(WindowEnd, Vec<SharedEvent>)>,
        most: usize,
    ) {
        self.clock = latest(self.clock, wm);
        closed.extend(std::iter::from_fn(|| self.close_next_dated(wm)).take(most));
    }

    /// [`Self::close_onto`] of no window: the clock moves to `wm`.
    pub(crate) fn move_clock(&mut self, wm: DateTime<Utc>) {
        self.clock = latest(self.clock, wm);
    }

    /// Close the sessions whose last event is more than the gap before the
    /// wall clock `now`, for a live host that sweeps its sessions (see
    /// `Engine::flush_expired_sessions`), their events one after the other.
    /// The wall clock does not become the clock later events are judged
    /// late by.
    pub fn check_expired(&mut self, now: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        let mut closed: Vec<SharedEvent> = Vec::new();
        while let Some(events) = self.close_next(now) {
            closed.extend(events);
        }
        (!closed.is_empty()).then_some(closed)
    }

    /// [`Self::check_expired`], each session apart with where it closes,
    /// earliest first.
    pub fn check_expired_dated(
        &mut self,
        now: DateTime<Utc>,
    ) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        std::iter::from_fn(|| self.close_next_dated(now)).collect()
    }

    /// Every session, closed now (the end of a bounded input, a shutdown).
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        self.check_expired(DateTime::<Utc>::MAX_UTC)
            .unwrap_or_default()
    }

    /// Whether a session is open.
    pub fn has_open_sessions(&self) -> bool {
        !self.open().is_empty()
    }

    /// The open sessions, by start.
    fn open(&self) -> &[OpenSession] {
        &self.sessions[self.first_open..]
    }

    /// Events dropped for coming too late.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint::single(self.checkpoint_partition(), self.clock)
    }

    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.restore_partition(&cp.as_partition());
        self.clock = cp.clock();
    }

    /// File an event in the session it falls in, joining the sessions it
    /// bridges.
    fn insert(&mut self, event: SharedEvent) {
        let ts = event.timestamp;
        let gap = self.gap;
        let idx = self.first_open + self.open().partition_point(|s| later(s.end, gap) < ts);
        match self.sessions.get_mut(idx) {
            Some(session) if ts >= earlier(session.start, gap) => {
                session.start = session.start.min(ts);
                session.end = session.end.max(ts);
                session.events.insert(event);
                while idx + 1 < self.sessions.len()
                    && self.sessions[idx + 1].start - self.sessions[idx].end <= gap
                {
                    let next = self.sessions.remove(idx + 1);
                    let session = &mut self.sessions[idx];
                    session.end = session.end.max(next.end);
                    session.events.append(next.events);
                }
            }
            _ => {
                let mut events = TimeOrdered::default();
                events.insert(event);
                self.sessions.insert(
                    idx,
                    OpenSession {
                        start: ts,
                        end: ts,
                        events,
                    },
                );
            }
        }
    }
}

impl EventTimeWindow for SessionWindow {
    fn fresh(&self) -> Self {
        Self::new(self.gap)
    }

    fn admit(&mut self, event: SharedEvent, clock: Option<DateTime<Utc>>) -> bool {
        let ts = event.timestamp;
        if self.closed_through.is_some_and(|closed| ts <= closed) {
            return false;
        }
        let gap = self.gap;
        let open = self.open();
        let joins = open
            .get(open.partition_point(|s| later(s.end, gap) < ts))
            .is_some_and(|s| ts >= earlier(s.start, gap));
        if !joins && clock.is_some_and(|clock| clock > later(ts, gap)) {
            return false;
        }
        self.insert(event);
        true
    }

    fn close_next(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        self.close_next_dated(wm).map(|(_, events)| events)
    }

    /// The session closes at its last event plus the gap, its last
    /// instant.
    fn close_next_dated(&mut self, wm: DateTime<Utc>) -> Option<(WindowEnd, Vec<SharedEvent>)> {
        let session = self.sessions.get_mut(self.first_open)?;
        let closes = later(session.end, self.gap);
        // The latest time a date holds, the end of a bounded input, closes
        // every session, one whose close is held there too.
        if wm <= closes && wm != DateTime::<Utc>::MAX_UTC {
            return None;
        }
        let mut events = std::mem::take(&mut session.events);
        self.first_open += 1;
        if self.first_open * 2 >= self.sessions.len() {
            self.sessions.drain(..self.first_open);
            self.first_open = 0;
        }
        self.closed_through = Some(self.closed_through.map_or(closes, |c| c.max(closes)));
        Some((WindowEnd::Through(closes), events.take_all()))
    }

    fn wake_at(&self) -> Option<DateTime<Utc>> {
        let at = match self.open().first() {
            Some(session) => session.end,
            // Two gaps past where its sessions closed. A window opened again
            // for its key from then on takes nothing at or before where they
            // closed (`opened_at`), so it refuses what this one would (H39).
            None => later(self.closed_through?, self.gap),
        };
        Some(later(later(at, self.gap), Duration::nanoseconds(1)))
    }

    /// Opened for a key at clock C, the window takes nothing at or before
    /// C - 2 gaps - 1 ns. The key may have given sessions that no window
    /// holds now: it was dropped once the clock was more than two gaps
    /// past where they closed (`wake_at`), so this refuses whatever they
    /// would (H39). One event out of order never meets it: an event that
    /// opens a session is at most a gap behind the clock, and one that
    /// joins that session at most a gap before it. Only a chain does: events
    /// of the key, each at most a gap before the earliest so far.
    fn opened_at(&mut self, clock: Option<DateTime<Utc>>) {
        let Some(clock) = clock else {
            return;
        };
        // In one step when the gap is above zero: taken from a clock, a
        // span above zero can only reach the earliest time a `DateTime`
        // holds, where each of the three steps stops too.
        let back = (self.gap > Duration::zero())
            .then(|| {
                self.gap
                    .checked_add(&self.gap)?
                    .checked_add(&Duration::nanoseconds(1))
            })
            .flatten();
        let bound = match back {
            Some(back) => earlier(clock, back),
            None => earlier(
                earlier(earlier(clock, self.gap), self.gap),
                Duration::nanoseconds(1),
            ),
        };
        self.closed_through = Some(self.closed_through.map_or(bound, |c| c.max(bound)));
    }

    fn is_empty(&self) -> bool {
        self.open().is_empty()
    }

    fn checkpoint_partition(&self) -> PartitionedWindowCheckpoint {
        PartitionedWindowCheckpoint {
            events: self
                .open()
                .iter()
                .flat_map(|s| s.events.serialized())
                .collect(),
            window_start_ms: None,
            closed_through_ms: millis(self.closed_through),
            since_emit: None,
            key: None,
            closed_through_ns: nanos(self.closed_through),
            window_start_ns: None,
        }
    }

    fn restore_partition(&mut self, cp: &PartitionedWindowCheckpoint) {
        // The sessions are rebuilt from the events' times.
        self.sessions.clear();
        self.first_open = 0;
        for se in &cp.events {
            self.insert(Arc::new(Event::from(se.clone())));
        }
        self.closed_through = cp.closed_through();
    }
}

/// A time window per value of a key field, `.partition_by(<field>)`.
///
/// Each key has its own windows, opened by its own events, and the clock
/// closes them all. Two events share a key when `==` calls their values
/// equal ([`PartitionKey`]). An event without the field joins no window: it
/// is dropped and counted in [`Self::events_without_key`].
///
/// A key whose windows hold nothing is dropped once any event they would
/// refuse as late is refused without them: by the clock, or, for a session
/// window, by the bound its window takes when the key comes back
/// ([`EventTimeWindow::opened_at`]). So the keys held are bounded by the
/// events of the last windows, not by every key ever seen.
#[derive(Debug)]
pub struct Partitioned<W> {
    partition_key: String,
    template: W,
    windows: FxHashMap<PartitionKey, W>,
    /// When each key's windows next have something to do, earliest first.
    due: BTreeSet<(DateTime<Utc>, PartitionKey)>,
    clock: Option<DateTime<Utc>>,
    late_events: u64,
    without_key: u64,
}

/// [`TumblingWindow`] per key.
pub type PartitionedTumblingWindow = Partitioned<TumblingWindow>;
/// [`SlidingWindow`] per key.
pub type PartitionedSlidingWindow = Partitioned<SlidingWindow>;
/// [`SessionWindow`] per key.
pub type PartitionedSessionWindow = Partitioned<SessionWindow>;

impl PartitionedTumblingWindow {
    pub fn new(partition_key: String, duration: Duration) -> Self {
        Self::with_template(partition_key, TumblingWindow::new(duration))
    }

    pub const fn duration(&self) -> Duration {
        self.template.duration
    }
}

impl PartitionedSlidingWindow {
    pub fn new(partition_key: String, window_size: Duration, slide_interval: Duration) -> Self {
        Self::with_template(
            partition_key,
            SlidingWindow::new(window_size, slide_interval),
        )
    }

    /// The span of each window.
    pub const fn window_size(&self) -> Duration {
        self.template.window_size
    }
}

impl PartitionedSessionWindow {
    pub fn new(partition_key: String, gap: Duration) -> Self {
        Self::with_template(partition_key, SessionWindow::new(gap))
    }

    pub const fn gap(&self) -> Duration {
        self.template.gap
    }

    /// [`SessionWindow::check_expired`] for every key, with the key.
    pub fn check_expired(&mut self, now: DateTime<Utc>) -> Vec<(PartitionKey, Vec<SharedEvent>)> {
        self.close_with(now, false, |key, _, events| (key, events))
    }

    /// [`Self::check_expired`], each session with where it closes: the
    /// earliest first, and by key when two end together.
    pub fn check_expired_dated(
        &mut self,
        now: DateTime<Utc>,
    ) -> Vec<(PartitionKey, WindowEnd, Vec<SharedEvent>)> {
        self.close_with(now, false, |key, end, events| (key, end, events))
    }

    /// [`Self::check_expired_dated`] without the keys, which the engine's
    /// sweep does not read.
    #[cfg(feature = "async-runtime")]
    pub(crate) fn check_expired_unkeyed(
        &mut self,
        now: DateTime<Utc>,
    ) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        self.close_with(now, false, |_, end, events| (end, events))
    }

    /// [`Self::check_expired_unkeyed`] of the keys due past `after`, where
    /// the engine's sweep last stopped in these windows: each key due by
    /// then holds a window that holds nothing, which the sweep keeps
    /// (`Engine::flush_expired_sessions`). `None` takes every key.
    #[cfg(feature = "async-runtime")]
    pub(crate) fn check_expired_unkeyed_after(
        &mut self,
        after: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Vec<(WindowEnd, Vec<SharedEvent>)> {
        let Some(after) = after else {
            return self.check_expired_unkeyed(now);
        };
        let from = past(after);
        let mut closed = Vec::new();
        let mut kept = Vec::new();
        while let Some((at, key)) = self
            .due
            .range(from.clone()..)
            .next()
            .filter(|(at, _)| *at <= now)
            .cloned()
        {
            self.due.remove(&(at, key.clone()));
            let Some(window) = self.windows.get_mut(&key) else {
                continue;
            };
            let events = window.close_next_dated(now);
            match window.wake_at() {
                // Its next session: taken again in this loop if `now` has
                // expired it too.
                Some(at) if !window.is_empty() || at > now => {
                    self.due.insert((at, key));
                }
                // A sweep by the wall clock drops no key.
                Some(at) => kept.push((at, key)),
                None => {
                    self.windows.remove(&key);
                }
            }
            if let Some((end, events)) = events {
                closed.push((end, events));
            }
        }
        self.due.extend(kept);
        closed
    }
}

/// The first entry of a due list past `after`: the least key at the
/// nanosecond after it.
#[cfg(feature = "async-runtime")]
fn past(after: DateTime<Utc>) -> (DateTime<Utc>, PartitionKey) {
    (
        time_range::add(after, Duration::nanoseconds(1)),
        PartitionKey::of(&varpulis_core::Value::Null),
    )
}

impl<W: EventTimeWindow> Partitioned<W> {
    fn with_template(partition_key: String, template: W) -> Self {
        Self {
            partition_key,
            template,
            windows: FxHashMap::default(),
            due: BTreeSet::new(),
            clock: None,
            late_events: 0,
            without_key: 0,
        }
    }

    /// The number of keys held.
    pub fn partition_count(&self) -> usize {
        self.windows.len()
    }

    /// The field the windows are keyed by.
    pub fn partition_key(&self) -> &str {
        &self.partition_key
    }

    /// Take an event into its key's windows. `false` when it comes too
    /// late, or carries no key: it is dropped and counted in
    /// [`Self::late_events`] or [`Self::events_without_key`].
    pub fn add_shared(&mut self, event: SharedEvent) -> bool {
        let Some(key) = event.get(&self.partition_key).map(PartitionKey::of) else {
            self.without_key += 1;
            return false;
        };
        let clock = self.clock;
        match self.windows.entry(key) {
            Entry::Occupied(mut entry) => {
                let before = entry.get().wake_at();
                if !entry.get_mut().admit(event, clock) {
                    self.late_events += 1;
                    return false;
                }
                let after = entry.get().wake_at();
                if before != after {
                    let key = entry.key().clone();
                    if let Some(at) = before {
                        self.due.remove(&(at, key.clone()));
                    }
                    if let Some(at) = after {
                        self.due.insert((at, key));
                    }
                }
            }
            Entry::Vacant(entry) => {
                let mut window = self.template.fresh();
                window.opened_at(clock);
                if !window.admit(event, clock) {
                    self.late_events += 1;
                    return false;
                }
                if let Some(at) = window.wake_at() {
                    self.due.insert((at, entry.key().clone()));
                }
                entry.insert(window);
            }
        }
        true
    }

    /// [`Self::add_shared`] for an owned event.
    pub fn add(&mut self, event: Event) -> bool {
        self.add_shared(Arc::new(event))
    }

    /// The windows event time `wm` has closed, with their key, the earliest
    /// end first; at one end, by key.
    pub fn close_through(&mut self, wm: DateTime<Utc>) -> Vec<(PartitionKey, Vec<SharedEvent>)> {
        self.close_with(wm, true, |key, _, events| (key, events))
    }

    /// [`Self::close_through`], each window with where it ends, which gives
    /// its last instant, the time its result carries
    /// ([`WindowEnd::last_instant`]): the earliest first, and by key when
    /// two end together.
    pub fn close_through_dated(
        &mut self,
        wm: DateTime<Utc>,
    ) -> Vec<(PartitionKey, WindowEnd, Vec<SharedEvent>)> {
        self.close_with(wm, true, |key, end, events| (key, end, events))
    }

    /// [`Self::close_through_dated`] without the keys, which the engine
    /// does not read, onto the end of `closed`, a list the engine keeps from
    /// one close to the next, `most` windows at most: the earliest of those
    /// `wm` has closed.
    pub(crate) fn close_onto(
        &mut self,
        wm: DateTime<Utc>,
        closed: &mut Vec<(WindowEnd, Vec<SharedEvent>)>,
        most: usize,
    ) {
        self.close_each(wm, true, closed, most, |_, end, events| (end, events));
    }

    /// [`Self::close_each`] into a list of its own.
    fn close_with<T>(
        &mut self,
        wm: DateTime<Utc>,
        is_clock: bool,
        keep: impl FnMut(PartitionKey, WindowEnd, Vec<SharedEvent>) -> T,
    ) -> Vec<T> {
        let mut closed = Vec::new();
        self.close_each(wm, is_clock, &mut closed, usize::MAX, keep);
        closed
    }

    /// Close what `wm` has closed, `most` windows at most, each kept onto
    /// `closed` as `keep` makes it of its key, where it ends and its events.
    /// The windows come out by when they are due
    /// ([`EventTimeWindow::wake_at`]), and by key when two are due together,
    /// so by last instant, the clock just before.
    fn close_each<T>(
        &mut self,
        wm: DateTime<Utc>,
        is_clock: bool,
        closed: &mut Vec<T>,
        most: usize,
        mut keep: impl FnMut(PartitionKey, WindowEnd, Vec<SharedEvent>) -> T,
    ) {
        if is_clock {
            self.clock = latest(self.clock, wm);
        }
        // A sweep by the wall clock drops no key: only the clock that judges
        // late events can tell when a key's past no longer matters.
        let mut kept = Vec::new();
        let mut left = most;
        while left > 0 && self.due.first().is_some_and(|(at, _)| *at <= wm) {
            let Some((_, key)) = self.due.pop_first() else {
                break;
            };
            let Some(window) = self.windows.get_mut(&key) else {
                continue;
            };
            let events = window.close_next_dated(wm);
            match window.wake_at() {
                // Its next window: popped again in this loop if `wm` has
                // reached it too, so the windows come out by end.
                Some(at) if !window.is_empty() => {
                    self.due.insert((at, key.clone()));
                }
                Some(at) if at > wm => {
                    self.due.insert((at, key.clone()));
                }
                Some(at) if !is_clock => kept.push((at, key.clone())),
                _ => {
                    self.windows.remove(&key);
                }
            }
            if let Some((end, events)) = events {
                closed.push(keep(key, end, events));
                left -= 1;
            }
        }
        self.due.extend(kept);
    }

    /// Events dropped for coming too late.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    /// Events dropped for want of the key field.
    pub const fn events_without_key(&self) -> u64 {
        self.without_key
    }

    /// The clock at which a close has something to do: close a key's
    /// window, or drop a key whose window holds nothing
    /// ([`EventTimeWindow::wake_at`]). `None` while it holds no key.
    pub(crate) fn next_close(&self) -> Option<DateTime<Utc>> {
        self.due.first().map(|(at, _)| *at)
    }

    /// [`Self::next_close`] past `after`, where the engine's sweep last
    /// stopped in these windows ([`Partitioned::check_expired_unkeyed_after`]).
    #[cfg(feature = "async-runtime")]
    pub(crate) fn next_close_after(&self, after: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
        match after {
            Some(after) => self.due.range(past(after)..).next().map(|(at, _)| *at),
            None => self.next_close(),
        }
    }

    /// What a close at `wm` does when nothing is due by then: move the
    /// clock the windows were last closed at, which a key opened from then
    /// on takes its bound from ([`EventTimeWindow::opened_at`]).
    pub(crate) fn move_clock(&mut self, wm: DateTime<Utc>) {
        self.clock = latest(self.clock, wm);
    }

    pub fn checkpoint(&self) -> WindowCheckpoint {
        WindowCheckpoint {
            events: Vec::new(),
            window_start_ms: None,
            last_emit_ms: None,
            partitions: self
                .windows
                .iter()
                .map(|(key, window)| {
                    (
                        key.snapshot_text(),
                        window.checkpoint_partition().with_key(key),
                    )
                })
                .collect(),
            closed_through_ms: None,
            clock_ms: millis(self.clock),
            since_emit: None,
            closed_through_ns: None,
            clock_ns: nanos(self.clock),
            window_start_ns: None,
        }
    }

    /// A snapshot written before keys had a kind filed a number and a
    /// string of the same text under one key, and the events without the
    /// key under `"default"`: such a partition takes the key of its first
    /// event, and one of events without the key is dropped and counted.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.windows.clear();
        self.due.clear();
        for (text, pcp) in &cp.partitions {
            let Some(key) = pcp.key(&self.partition_key, text) else {
                self.without_key += pcp.events.len() as u64;
                continue;
            };
            let mut window = self.template.fresh();
            window.restore_partition(pcp);
            if let Some(at) = window.wake_at() {
                self.due.insert((at, key.clone()));
                self.windows.insert(key, window);
            }
        }
        self.clock = cp.clock();
    }
}

// =============================================================================
// WHAT A HOST CALLED BEFORE THE CLOCK CLOSED THE WINDOWS
// =============================================================================
//
// Kept for the hosts that call them, over the windows as they are now: the
// clock closes them, and `close_through` gives each window apart.

/// `windows`, their events one after the other; `None` when there is none.
fn one_after_the_other(windows: Vec<Vec<SharedEvent>>) -> Option<Vec<SharedEvent>> {
    (!windows.is_empty()).then(|| windows.into_iter().flatten().collect())
}

fn cloned(events: Vec<SharedEvent>) -> Vec<Event> {
    events.into_iter().map(|e| (*e).clone()).collect()
}

impl TumblingWindow {
    /// Every window held, closed as the end of the input closes them: their
    /// events, the earliest window first.
    #[deprecated(note = "use `close_through`, which gives each window apart")]
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        one_after_the_other(self.close_through(DateTime::<Utc>::MAX_UTC)).unwrap_or_default()
    }

    /// [`Self::flush_shared`], in a columnar buffer.
    #[deprecated(note = "use `close_through`, which gives each window apart")]
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        #[allow(deprecated)]
        ColumnarBuffer::from_events(self.flush_shared())
    }

    /// [`Self::flush_shared`], the events cloned.
    #[deprecated(note = "use `close_through`, which gives each window apart")]
    pub fn flush(&mut self) -> Vec<Event> {
        #[allow(deprecated)]
        cloned(self.flush_shared())
    }

    /// The windows event time `wm` closes, their events one after the
    /// other; `None` when it closes none.
    #[deprecated(note = "use `close_through`, which gives each window apart")]
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        one_after_the_other(self.close_through(wm))
    }
}

impl SlidingWindow {
    /// [`Self::current_shared`], the events cloned.
    #[deprecated(note = "use `current_shared`")]
    pub fn current(&self) -> Vec<Event> {
        cloned(self.current_shared())
    }

    /// Whether event time `wm` has reached the end of the next window to
    /// close.
    #[deprecated(note = "use `close_through`")]
    pub fn slide_due(&self, wm: DateTime<Utc>) -> bool {
        self.next_window_start()
            .is_some_and(|start| later(start, self.window_size) <= wm)
    }

    /// The last window event time `wm` closes; `None` when it closes none.
    #[deprecated(note = "use `close_through`, which gives every window it closes")]
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        self.close_through(wm).pop()
    }
}

impl SessionWindow {
    /// [`Self::new`]: every session window is judged in event time.
    #[deprecated(note = "use `new`: every session window is judged in event time")]
    pub fn new_watermark_driven(gap: Duration) -> Self {
        Self::new(gap)
    }

    /// `true`: every session window is judged in event time.
    #[deprecated(note = "every session window is judged in event time")]
    pub const fn is_watermark_driven(&self) -> bool {
        true
    }

    /// The sessions event time `wm` closes, each with the time of its first
    /// event in milliseconds, earliest first.
    #[deprecated(note = "use `close_through`")]
    pub fn drain_watermark(&mut self, wm: DateTime<Utc>) -> Vec<(i64, Vec<SharedEvent>)> {
        self.close_through(wm)
            .into_iter()
            .map(|events| {
                let start = events.first().map_or(0, |e| e.timestamp.timestamp_millis());
                (start, events)
            })
            .collect()
    }

    /// [`Self::flush_shared`], in a columnar buffer.
    #[deprecated(note = "use `close_through`, which gives each session apart")]
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        ColumnarBuffer::from_events(self.flush_shared())
    }

    /// [`Self::flush_shared`], the events cloned.
    #[deprecated(note = "use `close_through`, which gives each session apart")]
    pub fn flush(&mut self) -> Vec<Event> {
        cloned(self.flush_shared())
    }

    /// The sessions event time `wm` closes, their events one after the
    /// other; `None` when it closes none.
    #[deprecated(note = "use `close_through`, which gives each session apart")]
    pub fn advance_watermark(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        one_after_the_other(self.close_through(wm))
    }

    /// [`Self::advance_watermark`].
    #[deprecated(note = "use `close_through`, which gives each session apart")]
    pub fn close_past(&mut self, wm: DateTime<Utc>) -> Option<Vec<SharedEvent>> {
        one_after_the_other(self.close_through(wm))
    }
}

/// A count-based window that emits after collecting N events.
///
/// Supports both row-oriented and columnar access patterns:
/// - `flush_shared()`: Row-oriented access for backward compatibility
/// - `flush_columnar()`: Columnar access for SIMD-optimized aggregations
///
/// It keeps the earliest time of the events it holds
/// ([`Self::earliest_held`]), which it gives at their own times once it
/// fills, however far the clocks have gone by then. The events come in by
/// [`Self::add_shared`]; [`ColumnarAccess::columnar_mut`] lends its buffer
/// to build columns.
#[derive(Debug)]
pub struct CountWindow {
    count: usize,
    columnar: ColumnarBuffer,
    /// The earliest time of the events it holds; `None` while it holds none.
    earliest: Option<DateTime<Utc>>,
}

impl CountWindow {
    pub fn new(count: usize) -> Self {
        Self {
            count,
            columnar: ColumnarBuffer::with_capacity(count),
            earliest: None,
        }
    }

    /// Add a shared event, returning completed window if count reached.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let at = event.timestamp;
        self.columnar.push(event);
        if self.columnar.len() >= self.count {
            self.earliest = None;
            return Some(self.columnar.take_all());
        }
        if self.earliest.is_none_or(|earliest| at < earliest) {
            self.earliest = Some(at);
        }
        None
    }

    /// The earliest time of the events it holds, each of which it gives at
    /// its own time once it fills; `None` while it holds none.
    pub const fn earliest_held(&self) -> Option<DateTime<Utc>> {
        self.earliest
    }

    /// Add an event (wraps in Arc).
    pub fn add(&mut self, event: Event) -> Option<Vec<Event>> {
        self.add_shared(Arc::new(event))
            .map(|events| events.into_iter().map(|e| (*e).clone()).collect())
    }

    /// Flush all events as SharedEvent references.
    pub fn flush_shared(&mut self) -> Vec<SharedEvent> {
        self.earliest = None;
        self.columnar.take_all()
    }

    /// Flush and return the columnar buffer for SIMD-optimized aggregations.
    pub fn flush_columnar(&mut self) -> ColumnarBuffer {
        self.earliest = None;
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
            closed_through_ms: None,
            clock_ms: None,
            since_emit: None,
            closed_through_ns: None,
            clock_ns: None,
            window_start_ns: None,
        }
    }

    /// Restore window state from a checkpoint: the events it held, and so
    /// the earliest time among them.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        let events: Vec<SharedEvent> = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect();
        self.earliest = events.iter().map(|e| e.timestamp).min();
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
///
/// Each result gives every event it holds, at its own time. It keeps the
/// earliest time of those its next result gives again
/// ([`Self::earliest_held`]).
#[derive(Debug)]
pub struct SlidingCountWindow {
    window_size: usize,
    slide_size: usize,
    events: VecDeque<SharedEvent>,
    events_since_emit: usize,
    /// The events taken so far, the number the next one is taken under in
    /// [`Self::lows`].
    taken: u64,
    /// The events its next result gives again, by the number they were
    /// taken under, each earlier than all those after it: the earliest of
    /// them first. One taken after another and no later than it leaves
    /// the window after it, so the other is left out.
    lows: VecDeque<(u64, DateTime<Utc>)>,
}

impl SlidingCountWindow {
    pub fn new(window_size: usize, slide_size: usize) -> Self {
        Self {
            window_size,
            slide_size,
            events: VecDeque::with_capacity(window_size),
            events_since_emit: 0,
            taken: 0,
            lows: VecDeque::new(),
        }
    }

    /// Add a shared event, returning window contents if slide interval reached.
    pub fn add_shared(&mut self, event: SharedEvent) -> Option<Vec<SharedEvent>> {
        let at = event.timestamp;
        self.events.push_back(event);
        self.events_since_emit += 1;

        // Remove old events if window is overfull - drain excess in one operation
        let overflow = self.events.len().saturating_sub(self.window_size);
        if overflow > 0 {
            self.events.drain(0..overflow);
        }

        // Emit if we have enough events and slide interval reached
        let given = (self.events.len() >= self.window_size
            && self.events_since_emit >= self.slide_size)
            .then(|| {
                self.events_since_emit = 0;
                self.events.iter().map(Arc::clone).collect()
            });
        self.take_low(at);
        self.keep_given_again();
        given
    }

    /// The earliest time of the events its next result gives again, each
    /// at its own time, however far the clocks have gone by then; `None`
    /// when it gives none of those it holds again.
    pub fn earliest_held(&self) -> Option<DateTime<Utc>> {
        self.lows.front().map(|&(_, at)| at)
    }

    /// Note the time `at` of the event just taken in [`Self::lows`].
    fn take_low(&mut self, at: DateTime<Utc>) {
        while self.lows.back().is_some_and(|&(_, low)| low >= at) {
            self.lows.pop_back();
        }
        self.lows.push_back((self.taken, at));
        self.taken += 1;
    }

    /// Leave out of [`Self::lows`] the events the window drops before its
    /// next result. That result comes once it holds `window_size` events
    /// and `slide_size` have come since the last, and gives the last
    /// `window_size` it holds then: the last of those it holds now, as many
    /// as it keeps past the events still to come.
    fn keep_given_again(&mut self) {
        let held = self.events.len();
        let to_come = self
            .window_size
            .saturating_sub(held)
            .max(self.slide_size.saturating_sub(self.events_since_emit))
            .max(1);
        let again = self.window_size.saturating_sub(to_come).min(held);
        let first = self.taken - again as u64;
        while self.lows.front().is_some_and(|&(taken, _)| taken < first) {
            self.lows.pop_front();
        }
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
            closed_through_ms: None,
            clock_ms: None,
            since_emit: Some(self.events_since_emit),
            closed_through_ns: None,
            clock_ns: None,
            window_start_ns: None,
        }
    }

    /// Restore window state from a checkpoint. A snapshot written before it
    /// kept the count since the last emission counts from the restore. The
    /// events its next result gives again follow from those two.
    pub fn restore(&mut self, cp: &WindowCheckpoint) {
        self.events = cp
            .events
            .iter()
            .map(|se| Arc::new(Event::from(se.clone())))
            .collect::<Vec<_>>()
            .into();
        self.events_since_emit = cp.since_emit.unwrap_or(0);
        self.taken = 0;
        self.lows.clear();
        for i in 0..self.events.len() {
            let at = self.events[i].timestamp;
            self.take_low(at);
        }
        self.keep_given_again();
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
        let cutoff = earlier(event_time, self.window_size);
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
            Some(last) => event_time >= later(last, self.slide_interval),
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

#[cfg(test)]
mod tests {
    use varpulis_core::Value;

    use super::*;

    /// A window whose end is past what a date holds is held at its latest
    /// time. The end of a bounded input closes it there with every event it
    /// holds, the ones stamped at that time too, and closing again finds
    /// nothing.
    #[test]
    fn a_window_whose_end_is_held_at_the_latest_date_closes_with_every_event() {
        let last = DateTime::<Utc>::MAX_UTC;
        let at = |t: DateTime<Utc>, k: &str| {
            Event::new("T")
                .with_timestamp(t)
                .with_field("k", Value::Str(k.into()))
        };
        let near = last - Duration::seconds(1);
        let count = |closed: Vec<Vec<SharedEvent>>| closed.iter().map(Vec::len).sum::<usize>();

        let mut tumbling = TumblingWindow::new(Duration::minutes(1));
        tumbling.add(at(near, "a"));
        tumbling.add(at(last, "a"));
        assert_eq!(count(tumbling.close_through(last)), 2);
        assert!(tumbling.close_through(last).is_empty());

        let mut sliding = SlidingWindow::new(Duration::minutes(5), Duration::minutes(1));
        sliding.add(at(near, "a"));
        sliding.add(at(last, "a"));
        let windows = sliding.close_through(last);
        assert_eq!(windows.last().map(Vec::len), Some(2), "{windows:?}");
        assert!(sliding.close_through(last).is_empty());

        let mut session = SessionWindow::new(Duration::minutes(1));
        session.add(at(last, "a"));
        assert_eq!(count(session.close_through(last)), 1);

        let mut keyed = PartitionedSessionWindow::new("k".to_string(), Duration::minutes(1));
        keyed.add(at(near, "a"));
        keyed.add(at(last, "b"));
        let closed: usize = keyed.close_through(last).iter().map(|(_, e)| e.len()).sum();
        assert_eq!(closed, 2);
        assert!(keyed.close_through(last).is_empty());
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

    /// A count window keeps no time, and reads none back: restored from
    /// a checkpoint that holds times, it gives what it gives without them.
    #[test]
    fn a_count_window_keeps_and_reads_no_time() {
        let event = |i: i64| Event::new("Test").with_field("value", i);
        let timed = |cp: &WindowCheckpoint| WindowCheckpoint {
            window_start_ms: Some(1),
            window_start_ns: Some(1_000_001),
            closed_through_ms: Some(2),
            closed_through_ns: Some(2_000_002),
            clock_ms: Some(3),
            clock_ns: Some(3_000_003),
            last_emit_ms: Some(4),
            ..cp.clone()
        };
        let no_time = |cp: &WindowCheckpoint| {
            (
                cp.window_start_ms,
                cp.window_start_ns,
                cp.closed_through_ms,
                cp.closed_through_ns,
                cp.clock_ms,
                cp.clock_ns,
                cp.last_emit_ms,
            ) == (None, None, None, None, None, None, None)
        };
        let values = |events: Option<Vec<Event>>| -> Option<Vec<Option<Value>>> {
            events.map(|events| events.iter().map(|e| e.get("value").cloned()).collect())
        };

        let mut count = CountWindow::new(3);
        count.add(event(1));
        count.add(event(2));
        let cp = count.checkpoint();
        assert!(no_time(&cp));
        let mut plain = CountWindow::new(3);
        plain.restore(&cp);
        let mut with_times = CountWindow::new(3);
        with_times.restore(&timed(&cp));
        for i in 3..8 {
            assert_eq!(
                values(plain.add(event(i))),
                values(with_times.add(event(i)))
            );
        }

        let mut sliding = SlidingCountWindow::new(3, 2);
        for i in 1..5 {
            sliding.add(event(i));
        }
        let cp = sliding.checkpoint();
        assert!(no_time(&cp));
        let mut plain = SlidingCountWindow::new(3, 2);
        plain.restore(&cp);
        let mut with_times = SlidingCountWindow::new(3, 2);
        with_times.restore(&timed(&cp));
        for i in 5..10 {
            assert_eq!(
                values(plain.add(event(i))),
                values(with_times.add(event(i)))
            );
        }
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

    // =========================================================================
    // Time windows: event time, closed by the clock only
    // =========================================================================

    fn at(secs: f64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis((secs * 1000.0) as i64).unwrap()
    }

    fn ev(secs: f64) -> Event {
        Event::new("A")
            .with_field("x", (secs * 10.0) as i64)
            .with_timestamp(at(secs))
    }

    fn keyed(secs: f64, k: &str) -> Event {
        ev(secs).with_field("k", k)
    }

    /// The times of each window's events, in seconds.
    fn times(windows: &[Vec<SharedEvent>]) -> Vec<Vec<f64>> {
        windows
            .iter()
            .map(|w| {
                w.iter()
                    .map(|e| e.timestamp.timestamp_millis() as f64 / 1000.0)
                    .collect()
            })
            .collect()
    }

    #[test]
    fn a_tumbling_window_opens_with_its_first_event_and_closes_on_the_clock() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        assert!(w.add(ev(1.0)));
        assert!(w.add(ev(3.0)));
        // An event past the end closes nothing: only the clock does.
        assert!(w.add(ev(6.5)));
        assert!(w.close_through(at(5.9)).is_empty());
        assert_eq!(times(&w.close_through(at(6.0))), vec![vec![1.0, 3.0]]);
        // The next window opens with the next event, at 6.5.
        assert!(w.close_through(at(11.4)).is_empty());
        assert_eq!(times(&w.close_through(at(11.5))), vec![vec![6.5]]);
    }

    #[test]
    fn a_tumbling_window_files_events_by_their_time() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        for t in [0.0, 1.0, 6.0, 3.0, 7.0, 8.0] {
            assert!(w.add(ev(t)));
        }
        assert_eq!(
            times(&w.close_through(DateTime::<Utc>::MAX_UTC)),
            vec![vec![0.0, 1.0, 3.0], vec![6.0, 7.0, 8.0]]
        );
    }

    #[test]
    fn an_event_whose_tumbling_window_has_closed_is_late() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        w.add(ev(0.0));
        w.add(ev(7.0));
        assert_eq!(times(&w.close_through(at(7.0))), vec![vec![0.0]]);
        // Stamped inside the closed window: late, not filed with 7.
        assert!(!w.add(ev(4.0)));
        // After its end, it opens the next window, before 7.
        assert!(w.add(ev(5.5)));
        assert_eq!(w.late_events(), 1);
        assert_eq!(
            times(&w.close_through(DateTime::<Utc>::MAX_UTC)),
            vec![vec![5.5, 7.0]]
        );
    }

    #[test]
    fn an_event_that_would_open_a_window_the_clock_has_passed_is_late() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        w.add(ev(20.0));
        assert!(w.close_through(at(20.0)).is_empty());
        // Its window [10, 15) ended before the clock (20).
        assert!(!w.add(ev(10.0)));
        // [16, 21) has not.
        assert!(w.add(ev(16.0)));
        assert_eq!(w.late_events(), 1);
    }

    #[test]
    fn the_end_of_the_input_is_no_clock_for_later_events() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        w.add(ev(1.0));
        assert_eq!(w.close_through(DateTime::<Utc>::MAX_UTC).len(), 1);
        assert!(w.add(ev(2000.0)));
    }

    #[test]
    fn a_restored_tumbling_window_closes_and_judges_as_before() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        w.add(ev(0.0));
        w.add(ev(30.0));
        w.close_through(at(30.0));
        w.add(ev(31.0));
        let cp = w.checkpoint();
        let mut r = TumblingWindow::new(Duration::seconds(5));
        r.restore(&cp);
        assert!(!r.add(ev(4.0)), "the closed window is remembered");
        assert!(!r.add(ev(10.0)), "so is the clock");
        assert!(r.add(ev(26.0)));
        assert_eq!(times(&r.close_through(at(35.0))), vec![vec![26.0, 30.0]]);
    }

    #[test]
    fn a_sliding_window_opens_its_windows_from_its_first_event() {
        // H6: five events within 5 s are seen together.
        let mut w = SlidingWindow::new(Duration::seconds(5), Duration::seconds(2));
        for t in [0.0, 2.5, 3.0, 3.5, 4.0, 20.0] {
            assert!(w.add(ev(t)));
        }
        assert_eq!(
            times(&w.close_through(at(20.0))),
            vec![
                vec![0.0, 2.5, 3.0, 3.5, 4.0],
                vec![2.5, 3.0, 3.5, 4.0],
                vec![4.0],
            ]
        );
        // After a pause, 20 opens a new series.
        assert!(w.close_through(at(24.9)).is_empty());
        assert_eq!(
            times(&w.close_through(DateTime::<Utc>::MAX_UTC)),
            vec![vec![20.0]]
        );
    }

    #[test]
    fn a_sliding_window_gives_the_same_windows_batched_or_one_by_one() {
        // H7.
        let events = [0.0, 1.0, 1.5, 4.0, 4.0, 6.0, 9.5, 10.0, 17.0];
        let mut one = SlidingWindow::new(Duration::milliseconds(7500), Duration::seconds(2));
        let mut by_one = Vec::new();
        for t in events {
            one.add(ev(t));
            by_one.extend(one.close_through(at(t)));
        }
        by_one.extend(one.close_through(DateTime::<Utc>::MAX_UTC));
        let mut all = SlidingWindow::new(Duration::milliseconds(7500), Duration::seconds(2));
        for t in events {
            all.add(ev(t));
        }
        let mut batched = all.close_through(at(17.0));
        batched.extend(all.close_through(DateTime::<Utc>::MAX_UTC));
        assert_eq!(times(&by_one), times(&batched));
    }

    #[test]
    fn a_restored_sliding_window_goes_on_where_it_was() {
        // H8.
        let run = |restore_after: Option<usize>| {
            let mut w = SlidingWindow::new(Duration::seconds(5), Duration::seconds(2));
            let mut out = Vec::new();
            for (i, t) in [0.0, 1.0, 3.0, 6.0, 8.0, 13.0].into_iter().enumerate() {
                w.add(ev(t));
                out.extend(w.close_through(at(t)));
                if restore_after == Some(i) {
                    let cp = w.checkpoint();
                    w = SlidingWindow::new(Duration::seconds(5), Duration::seconds(2));
                    w.restore(&cp);
                }
            }
            out.extend(w.close_through(DateTime::<Utc>::MAX_UTC));
            times(&out)
        };
        let straight = run(None);
        for i in 0..6 {
            assert_eq!(run(Some(i)), straight, "restored after event {i}");
        }
    }

    #[test]
    fn a_session_files_events_by_their_time_and_closes_past_its_gap() {
        let mut w = SessionWindow::new(Duration::seconds(5));
        for t in [0.0, 12.0, 2.0, 9.0] {
            assert!(w.add(ev(t)));
        }
        // 9 is more than 5 s after 2 and within 5 s of 12.
        assert!(w.close_through(at(7.0)).is_empty(), "the gap itself is in");
        assert_eq!(times(&w.close_through(at(7.5))), vec![vec![0.0, 2.0]]);
        assert_eq!(
            times(&w.close_through(DateTime::<Utc>::MAX_UTC)),
            vec![vec![9.0, 12.0]]
        );
    }

    #[test]
    fn an_event_bridging_two_sessions_joins_them() {
        let mut w = SessionWindow::new(Duration::seconds(5));
        w.add(ev(0.0));
        w.add(ev(10.0));
        w.add(ev(5.0));
        assert_eq!(
            times(&w.close_through(DateTime::<Utc>::MAX_UTC)),
            vec![vec![0.0, 5.0, 10.0]]
        );
    }

    #[test]
    fn an_event_for_a_session_that_has_closed_is_late() {
        // P16: no second session for the late event.
        let mut w = SessionWindow::new(Duration::seconds(5));
        for t in [0.0, 2.0, 20.0] {
            w.add(ev(t));
        }
        assert_eq!(times(&w.close_through(at(20.0))), vec![vec![0.0, 2.0]]);
        assert!(!w.add(ev(4.0)));
        assert!(!w.add(ev(7.0)), "within the gap of the closed session");
        assert!(w.add(ev(16.0)), "within the gap of the open one");
        assert_eq!(w.late_events(), 2);
    }

    #[test]
    fn a_partitioned_session_keeps_a_key_two_gaps_past_its_closed_sessions() {
        // H39: another key moves the clock past u's session, which closes
        // (u is late through 20 s); u at 21 opens a session, and u at 19,
        // within the gap of the closed one, would have joined it.
        let mut w = PartitionedSessionWindow::new("k".to_string(), Duration::seconds(4));
        assert!(w.add(keyed(16.0, "u")));
        assert!(w.add(keyed(25.0, "v")));
        assert_eq!(w.close_through(at(25.0)).len(), 1);
        assert!(w.add(keyed(21.0, "u")));
        assert!(
            !w.add(keyed(19.0, "u")),
            "within the gap of u's closed session"
        );
        assert_eq!(w.late_events(), 1);
        // The emptied key goes once the clock is two gaps past 20 s.
        let mut w = PartitionedSessionWindow::new("k".to_string(), Duration::seconds(4));
        w.add(keyed(16.0, "u"));
        assert_eq!(w.close_through(at(28.0)).len(), 1);
        assert_eq!(w.partition_count(), 1, "kept through 28 s");
        assert!(w.close_through(at(28.5)).is_empty());
        assert_eq!(w.partition_count(), 0, "dropped past 28 s");
    }

    fn keyed_at(t: DateTime<Utc>, k: &str) -> Event {
        Event::new("A")
            .with_field("x", 1)
            .with_field("k", k)
            .with_timestamp(t)
    }

    #[test]
    fn a_partitioned_session_refuses_a_chain_past_two_gaps_before_its_key_came_back() {
        // H39, a chain: the clock at 30 s drops u, whose session closed at
        // 20 s. u at 26 opens a session and u at 23 joins it; u at 19,
        // within the gap of u's closed session, would join it too.
        let mut w = PartitionedSessionWindow::new("k".to_string(), Duration::seconds(4));
        assert!(w.add(keyed(16.0, "u")));
        assert!(w.add(keyed(30.0, "v")));
        assert_eq!(w.close_through(at(30.0)).len(), 1);
        assert_eq!(w.partition_count(), 1, "u is dropped");
        assert!(w.add(keyed(26.0, "u")));
        assert!(w.add(keyed(23.0, "u")));
        assert!(!w.add(keyed(19.0, "u")), "more than two gaps before 30 s");
        assert_eq!(w.late_events(), 1);
        let closed: Vec<Vec<SharedEvent>> = w
            .close_through(DateTime::<Utc>::MAX_UTC)
            .into_iter()
            .map(|(_, events)| events)
            .collect();
        assert_eq!(times(&closed), vec![vec![23.0, 26.0], vec![30.0]]);
    }

    #[test]
    fn a_key_opened_at_a_clock_takes_nothing_two_gaps_and_a_nanosecond_before_it() {
        let (gap, ns) = (Duration::seconds(4), Duration::nanoseconds(1));
        let mut w = PartitionedSessionWindow::new("k".to_string(), gap);
        assert!(w.add(keyed(30.0, "v")));
        assert!(w.close_through(at(30.0)).is_empty());
        let clock = at(30.0);
        // A new key: a gap behind the clock it opens a session, and a gap
        // before that one event out of order joins it.
        assert!(w.add(keyed_at(clock - gap, "w")));
        assert!(
            w.add(keyed_at(clock - gap - gap, "w")),
            "one event out of order, two gaps before the clock"
        );
        // A chain: one more, a nanosecond earlier.
        assert!(
            !w.add(keyed_at(clock - gap - gap - ns, "w")),
            "a chain, past the bound"
        );
        assert_eq!(w.late_events(), 1);
    }

    #[test]
    fn a_restore_keeps_the_bound_a_key_was_opened_with() {
        // To the millisecond, as a checkpoint keeps every time.
        let gap = Duration::seconds(4);
        let ms = |ms: i64| DateTime::from_timestamp_millis(ms).unwrap();
        let keyed_ms = |t: i64, k: &str| keyed_at(ms(t), k);
        let mut w = PartitionedSessionWindow::new("k".to_string(), gap);
        assert!(w.add(keyed_ms(30_000, "v")));
        assert!(w.close_through(ms(30_000)).is_empty());
        assert!(w.add(keyed_ms(26_000, "w")));
        let cp = w.checkpoint();
        let mut r = PartitionedSessionWindow::new("k".to_string(), gap);
        r.restore(&cp);
        assert!(r.add(keyed_ms(22_000, "w")), "two gaps before 30 s");
        assert!(!r.add(keyed_ms(21_999, "w")), "past the bound");
        // A key opened after the restore: its bound is from the clock restored.
        assert!(r.add(keyed_ms(26_000, "z")));
        assert!(r.add(keyed_ms(22_000, "z")));
        assert!(!r.add(keyed_ms(21_999, "z")));
        assert_eq!(r.late_events(), 2);
    }

    #[test]
    fn a_wall_clock_sweep_closes_sessions_without_judging_later_events() {
        let mut w = SessionWindow::new(Duration::seconds(5));
        w.add(ev(0.0));
        assert_eq!(w.check_expired(at(100.0)).map(|e| e.len()), Some(1));
        assert!(w.add(ev(50.0)));
    }

    #[test]
    fn a_partitioned_window_closes_each_key_on_the_clock_earliest_first() {
        let mut w = PartitionedTumblingWindow::new("k".to_string(), Duration::seconds(5));
        w.add(keyed(2.0, "b"));
        w.add(keyed(1.0, "a"));
        w.add(keyed(2.0, "c"));
        w.add(keyed(7.0, "a"));
        let closed = w.close_through(at(7.0));
        let order: Vec<(String, usize)> = closed
            .iter()
            .map(|(k, e)| (k.to_string(), e.len()))
            .collect();
        let expected = [("a", 1), ("b", 1), ("c", 1)].map(|(k, n)| (k.to_string(), n));
        assert_eq!(order, expected);
        assert_eq!(
            w.partition_count(),
            3,
            "closed keys stay while they can judge a late event"
        );
        assert!(!w.add(keyed(4.0, "b")), "b's window has closed");
        assert!(w.close_through(at(11.0)).is_empty());
        assert_eq!(w.partition_count(), 3);
        let closed = w.close_through(at(12.0));
        assert_eq!(closed.len(), 1);
        assert_eq!(w.partition_count(), 1, "a's window has just closed");
        // A dropped key's late event is still late: the clock says so.
        assert!(!w.add(keyed(4.5, "b")));
        assert_eq!(w.late_events(), 2);
    }

    /// The last instants of closed windows, with how many events each held.
    fn dated(closed: &[(WindowEnd, Vec<SharedEvent>)]) -> Vec<(DateTime<Utc>, usize)> {
        closed
            .iter()
            .map(|(end, e)| (end.last_instant(), e.len()))
            .collect()
    }

    /// [`dated`] with the key of each window.
    fn keyed_dated(
        closed: &[(PartitionKey, WindowEnd, Vec<SharedEvent>)],
    ) -> Vec<(String, DateTime<Utc>, usize)> {
        closed
            .iter()
            .map(|(k, end, e)| (k.to_string(), end.last_instant(), e.len()))
            .collect()
    }

    /// Each window closes with its last instant, the latest time an event of
    /// it can carry: a tumbling or sliding window's end less a nanosecond, a
    /// session's last event plus the gap.
    #[test]
    fn each_time_window_closes_with_its_last_instant() {
        let ns = Duration::nanoseconds(1);

        let mut tumbling = TumblingWindow::new(Duration::seconds(5));
        assert_eq!(tumbling.last_instant(), None, "no event, no window");
        for t in [1.0, 3.0, 6.5] {
            tumbling.add(ev(t));
        }
        assert_eq!(tumbling.last_instant(), Some(at(6.0) - ns));
        assert!(tumbling.close_through_dated(at(6.0) - ns).is_empty());
        assert_eq!(
            dated(&tumbling.close_through_dated(at(20.0))),
            [(at(6.0) - ns, 2), (at(11.5) - ns, 1)]
        );

        let mut sliding = SlidingWindow::new(Duration::seconds(5), Duration::seconds(2));
        for t in [0.0, 2.5, 4.0] {
            sliding.add(ev(t));
        }
        assert_eq!(
            dated(&sliding.close_through_dated(at(20.0))),
            [(at(5.0) - ns, 3), (at(7.0) - ns, 2), (at(9.0) - ns, 1)]
        );

        let mut session = SessionWindow::new(Duration::seconds(5));
        for t in [0.0, 2.0, 10.0] {
            session.add(ev(t));
        }
        assert_eq!(session.last_instant(), Some(at(7.0)));
        assert!(session.close_through_dated(at(7.0)).is_empty());
        assert_eq!(
            dated(&session.close_through_dated(at(7.0) + ns)),
            [(at(7.0), 2)]
        );
        // The sweep of a live host closes each session apart, with its own.
        session.add(ev(12.0));
        assert_eq!(
            dated(&session.check_expired_dated(at(100.0))),
            [(at(17.0), 2)]
        );
    }

    /// 100,000 sessions of one event each close, 60,000 then the rest, each
    /// at its last instant, the earliest first, in time in proportion to
    /// their number. A close moves no open session, and the places of the
    /// closed ones go once they are as many as the open ones.
    #[test]
    fn a_session_window_closes_a_hundred_thousand_sessions_in_linear_time() {
        const N: i64 = 100_000;
        let mut session = SessionWindow::new(Duration::seconds(1));
        for i in 0..N {
            assert!(session.add(ev(3.0 * i as f64)));
        }
        let started = std::time::Instant::now();
        let mut closed = session.close_through_dated(at(180_000.0));
        assert_eq!(closed.len(), 60_000);
        assert_eq!(session.open().len(), 40_000);
        assert!(
            session.first_open <= session.open().len(),
            "{} places of closed sessions held",
            session.first_open
        );
        closed.extend(session.close_through_dated(DateTime::<Utc>::MAX_UTC));
        let took = started.elapsed();
        assert!(session.sessions.is_empty());
        assert_eq!(closed.len(), N as usize);
        for (i, (end, events)) in (0..N).zip(&closed) {
            assert_eq!(end.last_instant(), at(3.0 * i as f64 + 1.0), "session {i}");
            assert_eq!(events.len(), 1, "session {i}");
        }
        assert!(took < std::time::Duration::from_secs(1), "{took:?}");
    }

    /// A partitioned window gives its windows by last instant, whatever the
    /// order of their keys, and by key when two end together.
    #[test]
    fn a_partitioned_window_gives_its_windows_by_last_instant_then_key() {
        let ns = Duration::nanoseconds(1);
        let k = |s: &str| s.to_string();

        let mut tumbling = PartitionedTumblingWindow::new("k".to_string(), Duration::seconds(5));
        for (t, key) in [(0.0, "z"), (1.0, "m"), (2.0, "a"), (2.0, "b")] {
            tumbling.add(keyed(t, key));
        }
        assert_eq!(
            keyed_dated(&tumbling.close_through_dated(at(10.0))),
            [
                (k("z"), at(5.0) - ns, 1),
                (k("m"), at(6.0) - ns, 1),
                (k("a"), at(7.0) - ns, 1),
                (k("b"), at(7.0) - ns, 1),
            ]
        );

        let mut sliding = PartitionedSlidingWindow::new(
            "k".to_string(),
            Duration::seconds(4),
            Duration::seconds(2),
        );
        for (t, key) in [(0.0, "z"), (1.0, "a")] {
            sliding.add(keyed(t, key));
        }
        assert_eq!(
            keyed_dated(&sliding.close_through_dated(at(10.0))),
            [(k("z"), at(4.0) - ns, 1), (k("a"), at(5.0) - ns, 1)]
        );

        let mut session = PartitionedSessionWindow::new("k".to_string(), Duration::seconds(5));
        for (t, key) in [(0.0, "z"), (1.0, "a"), (3.0, "z"), (4.0, "b")] {
            session.add(keyed(t, key));
        }
        assert_eq!(
            keyed_dated(&session.close_through_dated(at(8.5))),
            [(k("a"), at(6.0), 1), (k("z"), at(8.0), 2)]
        );
        assert_eq!(
            keyed_dated(&session.check_expired_dated(at(100.0))),
            [(k("b"), at(9.0), 1)]
        );
    }

    /// A window whose last instant would be past the latest time the clocks
    /// hold has that time as its last instant, and closes there with every
    /// event it holds.
    #[test]
    fn a_window_past_the_latest_time_closes_with_that_time() {
        let last = time_range::LAST;
        let near = last - Duration::seconds(1);
        let at = |t: DateTime<Utc>, k: &str| {
            Event::new("T")
                .with_timestamp(t)
                .with_field("k", Value::Str(k.into()))
        };
        let end = DateTime::<Utc>::MAX_UTC;

        let mut tumbling = TumblingWindow::new(Duration::minutes(1));
        tumbling.add(at(near, "a"));
        tumbling.add(at(last, "a"));
        assert_eq!(dated(&tumbling.close_through_dated(end)), [(last, 2)]);

        let mut sliding = SlidingWindow::new(Duration::minutes(5), Duration::minutes(1));
        sliding.add(at(near, "a"));
        assert_eq!(dated(&sliding.close_through_dated(end)), [(last, 1)]);

        let mut session = SessionWindow::new(Duration::minutes(1));
        session.add(at(near, "a"));
        assert_eq!(dated(&session.close_through_dated(end)), [(last, 1)]);

        // Both last instants are held there; b's session ends first, past
        // that time, and comes out first.
        let mut keyed = PartitionedSessionWindow::new("k".to_string(), Duration::minutes(1));
        keyed.add(at(near, "b"));
        keyed.add(at(last, "a"));
        assert_eq!(
            keyed_dated(&keyed.close_through_dated(end)),
            [("b".to_string(), last, 1), ("a".to_string(), last, 1)]
        );
    }

    #[test]
    fn a_restored_partitioned_window_keeps_its_keys_and_clock() {
        let mut w = PartitionedSlidingWindow::new(
            "k".to_string(),
            Duration::seconds(4),
            Duration::seconds(2),
        );
        w.add(keyed(0.0, "a"));
        w.add(keyed(1.0, "b"));
        w.add(keyed(3.0, "a"));
        w.close_through(at(4.0));
        let cp = w.checkpoint();
        let mut r = PartitionedSlidingWindow::new(
            "k".to_string(),
            Duration::seconds(4),
            Duration::seconds(2),
        );
        r.restore(&cp);
        assert!(!r.add(keyed(2.0, "a")), "a's first window has closed");
        let mut straight: Vec<(PartitionKey, usize)> = w
            .close_through(DateTime::<Utc>::MAX_UTC)
            .into_iter()
            .map(|(k, e)| (k, e.len()))
            .collect();
        let mut restored: Vec<(PartitionKey, usize)> = r
            .close_through(DateTime::<Utc>::MAX_UTC)
            .into_iter()
            .map(|(k, e)| (k, e.len()))
            .collect();
        straight.sort();
        restored.sort();
        assert_eq!(straight, restored);
    }

    /// The methods a host called before the clock closed the windows give
    /// the windows `close_through` gives.
    #[test]
    #[allow(deprecated)]
    fn the_former_methods_give_the_windows_close_through_gives() {
        let mut w = TumblingWindow::new(Duration::seconds(5));
        for secs in [0.0, 1.0, 6.0] {
            assert!(w.add(ev(secs)));
        }
        assert_eq!(w.len(), 3);
        assert_eq!(w.advance_watermark(at(5.0)).map(|e| e.len()), Some(2));
        assert!(w.advance_watermark(at(5.5)).is_none());
        assert_eq!(w.flush().len(), 1);
        assert!(w.is_empty());

        let mut s = SlidingWindow::new(Duration::seconds(4), Duration::seconds(2));
        assert!(s.add(ev(0.0)));
        assert!(s.add(ev(3.0)));
        assert_eq!(s.current().len(), 2);
        assert!(!s.slide_due(at(3.9)));
        assert!(s.slide_due(at(4.0)));
        assert_eq!(
            s.advance_watermark(at(6.0)).map(|e| e.len()),
            Some(1),
            "[0, 4) then [2, 6): the last"
        );

        let mut g = SessionWindow::new_watermark_driven(Duration::seconds(2));
        assert!(g.is_watermark_driven());
        for secs in [0.0, 1.0, 10.0] {
            assert!(g.add(ev(secs)));
        }
        let drained: Vec<(i64, usize)> = g
            .drain_watermark(at(5.0))
            .into_iter()
            .map(|(start, events)| (start, events.len()))
            .collect();
        assert_eq!(drained, vec![(0, 2)]);
        assert_eq!(g.close_past(at(20.0)).map(|e| e.len()), Some(1));
    }

    /// A snapshot written before keys had a kind: no key beside each
    /// partition, `7` filed as `"7"`, and the events without the key under
    /// `"default"`. A partition takes its first event's key; the keyless
    /// events are dropped and counted.
    #[test]
    fn a_snapshot_with_text_keys_takes_each_partitions_first_key() {
        let mut w = PartitionedTumblingWindow::new("k".to_string(), Duration::seconds(5));
        assert!(w.add(ev(0.0).with_field("k", 7_i64)));
        assert!(w.add(ev(1.0).with_field("k", "u")));
        let mut cp = w.checkpoint();
        let mut int_key = cp.partitions.remove("\u{1}n7").expect("the int key");
        int_key.key = None;
        let mut keyless = int_key.clone();
        keyless.events = vec![SerializableEvent::from(&ev(2.0))];
        cp.partitions.insert("7".to_string(), int_key);
        cp.partitions.insert("default".to_string(), keyless);
        if let Some(u) = cp.partitions.get_mut("u") {
            u.key = None;
        }

        let mut r = PartitionedTumblingWindow::new("k".to_string(), Duration::seconds(5));
        r.restore(&cp);
        assert_eq!(r.events_without_key(), 1);
        assert_eq!(r.partition_count(), 2);
        assert!(r.add(ev(3.0).with_field("k", 7_i64)));
        assert!(r.add(ev(3.5).with_field("k", "7")));
        let mut closed: Vec<(Value, usize)> = r
            .close_through(at(100.0))
            .into_iter()
            .map(|(k, e)| (k.into_value(), e.len()))
            .collect();
        closed.sort_by(|a, b| format!("{:?}", a.0).cmp(&format!("{:?}", b.0)));
        assert_eq!(
            closed,
            vec![
                (Value::Int(7), 2),
                (Value::str("7"), 1),
                (Value::str("u"), 1)
            ]
        );
    }

    #[test]
    fn a_restored_sliding_count_window_keeps_its_count() {
        // H8, by count: restored after one event, `.window(2, sliding: 2)`
        // still gives its result on the second.
        let mut w = SlidingCountWindow::new(2, 2);
        assert!(w.add(ev(17.0)).is_none());
        let cp = w.checkpoint();
        let mut r = SlidingCountWindow::new(2, 2);
        r.restore(&cp);
        assert_eq!(r.add(ev(18.0)).map(|e| e.len()), Some(2));
    }

    /// A count window keeps the earliest time of the events it holds, and a
    /// sliding count window the earliest of those its next result gives
    /// again: the earliest of the events held now in the result a copy of
    /// it gives, fed later events until it gives one. A copy put back from
    /// a snapshot keeps the same; out of order and at one instant alike.
    #[test]
    fn a_count_window_keeps_the_earliest_time_its_next_result_gives() {
        let base = DateTime::from_timestamp(1_600_000_000, 0).unwrap();
        let later = base + Duration::days(1);
        let at = |t: DateTime<Utc>| Arc::new(Event::new("T").with_timestamp(t));
        // The earliest time held now in `given`: those of `later` come after.
        let held_in = |given: Vec<SharedEvent>| {
            given
                .iter()
                .map(|e| e.timestamp)
                .filter(|t| *t < later)
                .min()
        };
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for (size, slide) in [
            (1, 1),
            (2, 1),
            (3, 1),
            (2, 2),
            (3, 2),
            (5, 2),
            (2, 3),
            (3, 5),
        ] {
            let mut count = CountWindow::new(size);
            let mut sliding = SlidingCountWindow::new(size, slide);
            for i in 0..300 {
                let t = base + Duration::seconds((next() % 60) as i64);
                count.add_shared(at(t));
                sliding.add_shared(at(t));

                let mut copy = CountWindow::new(size);
                copy.restore(&count.checkpoint());
                assert_eq!(
                    copy.earliest_held(),
                    count.earliest_held(),
                    "count {size}, {i}"
                );
                let given = (0..size).find_map(|_| copy.add_shared(at(later)));
                let want = given.and_then(held_in);
                assert_eq!(count.earliest_held(), want, "count {size}, event {i}");

                let mut copy = SlidingCountWindow::new(size, slide);
                copy.restore(&sliding.checkpoint());
                assert_eq!(
                    copy.earliest_held(),
                    sliding.earliest_held(),
                    "sliding {size}/{slide}, event {i}"
                );
                let given = (0..size + slide).find_map(|_| copy.add_shared(at(later)));
                let want = given.and_then(held_in);
                assert_eq!(
                    sliding.earliest_held(),
                    want,
                    "sliding {size}/{slide}, event {i}"
                );
            }
            count.flush_shared();
            assert_eq!(count.earliest_held(), None);
        }
    }
}
