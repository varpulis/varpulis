//! When a batch closes windows between its events.
//!
//! A batch gives what its events give one at a time: before the streams
//! read an event, a pass closes the windows and absences that the clocks
//! have passed, the event's time among them, and gives alone the events of
//! outer joins that they have ([`Engine::process_batch_sync`]).
//! A pass that closes nothing gives nothing, so a batch leaves one out until
//! a clock reaches the earliest time anything held can close
//! ([`CloseGate`]). From the deadline of a wait that is over later than that
//! says, a pass goes before every event: its pattern counts it under its maximum
//! of open runs as soon as its clock has passed it
//! ([`SaseEngine::end_lateness`]).
//!
//! # What an event makes due
//!
//! No clock moves while the streams read an event, so what it makes closes
//! before a later event, but for what the clocks have passed already. A pass
//! follows the event then ([`Engine::made_due`]):
//!
//! - a wait it starts with a deadline they have passed: an event behind the
//!   latest clock by more than the `within`, or one behind it by less that
//!   finds a run at the step before the wait. A pattern with an absence in
//!   the middle has a pass too, which puts aside again the runs at a step
//!   that the event was offered;
//! - an event of a side that an outer join keeps, when nothing they have not
//!   passed can match it any more: it comes out alone at once;
//! - a window that a wait held back, once the event cancels the wait: the
//!   clock of a wait stands still until each type that can cancel it has
//!   been read, and the window's goes on without them. Once they are read,
//!   no wait left open is due before the clock of a window it holds back, but
//!   for one that is over later than its deadline says, since an event behind
//!   its type started it ([`SaseEngine::has_late_waits`]).
//!
//! It opens no window that the clocks have passed: it comes late for one.
//!
//! # What an event makes
//!
//! What an event opens closes no sooner than a span after where it is filed
//! ([`CloseGate::span`]), and the gate counts that span from the event's
//! time. So what an event makes, and what that makes in turn, is filed at
//! the event's time or later, or at a deadline the gate waits for:
//!
//! - a count window's result: the time of the event that filled the
//!   window, the one running, whatever events reach its `.aggregate()`;
//! - a pattern's match that an event completes: the latest of that event's
//!   time and its events' times;
//! - a pattern's match that time completes: its deadline, which the gate
//!   waits for, so a pass goes before the event whose clock passes it;
//! - a join's match: the time of the latest of its events;
//! - what an outer join gives alone: its event's time plus the window, which
//!   the gate waits for as for a deadline;
//! - `.select()`, `.emit()`, `.emit as`: the time of the event they take;
//! - `.score()`: a copy of the event it takes, with the fields it adds;
//! - a `.trend_aggregate()` result: the time of the event it runs on;
//! - an `emit` in a function that `.process()` calls: the time of the
//!   event the function runs on;
//! - a time window's result, and its events that go on: only in a pass,
//!   after which the gate works out anew what it waits for.
//!
//! `.where()`, `.having()`, `.print()`, `.log()`, `.alert()` and `.to()`
//! pass on the events they take, and what lateness sends to a side output
//! goes to the output alone. A count window whose events go on without an
//! `.aggregate()` gives each at its own time, before the event that filled
//! it: a pass goes before every event then ([`GateShape::every_event`]),
//! and no stream that closes on the clock, an outer join among them, reads
//! one, since the load refuses it (E017). A timer's event is an input
//! event, which its host fires at its deadline; the timers due together
//! come in one batch, in time order.
//!
//! # What a pass left out leaves behind
//!
//! A pass left out still has something to do: move the clock each window
//! and pattern was last closed at, which judges what comes later and never
//! goes back. A later pass moves it as far when the close time it finds is
//! no earlier than the one the pass left out would have found. A stream's
//! close time goes down only in these ways, which the gate covers:
//!
//! - an event behind the latest clock: the windows it reaches judge it
//!   against the clocks they were last closed at, and what it starts above
//!   (a pattern's run, a window whose events go on) can hold the streams
//!   below back under the clocks: the pass left out goes before it
//!   ([`CloseGate::owed_before`]);
//! - an event that starts the clock of a type feeding a stream, an input
//!   type or a type that streams make, from outside: held back by a span
//!   on its way (a time window whose events go on, a `.watermark()` above),
//!   or behind the others, the type starts below their clocks, even in time
//!   order: the pass left out goes before it;
//! - an event at or after the latest clock: what it makes or starts is
//!   filed at its time or later, or due no sooner (see above). A pattern
//!   above holds a stream back to its earliest deadline, and the event's
//!   type, which feeds the pattern, holds it back at least as far, from a
//!   clock no later than the event: so the close time does not go down;
//! - a restore comes between batches, and the next batch works out its gate
//!   anew;
//! - with an idle grace, the wall clock moves the clocks between events,
//!   and a pass goes before every event ([`Engine::batch_gate`]).
//!
//! A session window per key also bounds a key that an event opens by the
//! clock before the event: no pass moves that clock, which moves once each
//! event is read ([`Engine::move_session_clocks`]).
//!
//! After two passes in a row that closed something, a pass goes before the
//! next event, and the gate works out nothing until one closes nothing
//! ([`Engine::note_pass`]).

use std::collections::HashMap;

use chrono::{DateTime, Duration, Utc};

use super::super::types::{RuntimeOp, StreamDefinition, WindowType};
use super::{before, Engine, WindowCloser};
use crate::persistence::WindowCheckpoint;
use crate::sase::SaseEngine;

/// What an event can make due, and which passes a batch may leave out,
/// worked out once for the streams, what their clocks wait for and which
/// types have been read.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GateShape {
    /// A pass goes before every event of a batch, and none is left out.
    every_event: bool,
    /// As [`CloseGate::span`].
    span: Option<Duration>,
    /// How far behind the latest clock an event is, at the least, that
    /// starts a wait the clocks have passed: the shortest `within` of the
    /// patterns that time completes matches of, or ends runs of, with how
    /// far behind the latest clock theirs stay (`WindowCloser::lag`); that
    /// alone when the event can find a run whose deadline the clocks can have
    /// passed long ago ([`SaseEngine::leaves_runs_due`]). `None`
    /// without such a pattern.
    starts: Option<Duration>,
    /// A wait goes by the clock of a type not read yet, which an idle grace
    /// moves.
    pub(super) unread: bool,
    /// Such a wait holds back the windows of its stream, or of one below.
    holds: bool,
    /// A stream's first time window is a session window per key, whose
    /// clock moves once each event is read
    /// ([`Engine::move_session_clocks`]).
    pub(super) sessions: bool,
}

impl GateShape {
    /// Whether anything can follow an event: what it made due itself
    /// ([`Engine::made_due`]), or the clock of a session window per key.
    pub(super) fn follows(&self) -> bool {
        self.holds || self.sessions || self.starts.is_some()
    }
}

/// What the passes of a batch wait for.
pub(super) struct CloseGate {
    /// No pass closes anything before a clock reaches it: the earliest time
    /// anything held can close, past the `.watermark()` of its stream and
    /// the hold-back of the types feeding it, or earlier;
    /// [`DateTime::MAX_UTC`] while nothing is held.
    next: DateTime<Utc>,
    /// An event that runs stamped before it lowers [`Self::next`]: `next`
    /// less [`Self::span`]; [`DateTime::MIN_UTC`] without a span.
    lowers_below: DateTime<Utc>,
    /// The latest clock: an event stamped before it is behind.
    latest: Option<DateTime<Utc>>,
    /// The least span from where an event is filed to the first close of
    /// what it opens: the shortest time window, session gap or `within` of
    /// the streams that close on the clock, with the `.watermark()` of its
    /// stream. `None` when none has one.
    span: Option<Duration>,
    /// A pass was left out since the last one ran.
    pub(super) owed: bool,
    /// The types feeding a stream's clock that had no clock of their own
    /// as the batch started, each until an event of it comes while a pass
    /// is owed: the first event of one starts it.
    unclocked: Vec<String>,
    /// The last pass ran and closed something.
    closed: bool,
}

impl CloseGate {
    /// Whether the pass left out goes before an input event stamped `at`
    /// of `event_type`: one was left out, and the event is behind the
    /// clocks, which a window judges it against, or it starts the clock of
    /// a type feeding a stream's, which can start below the others
    /// (`readable`: its time is usable, and starts it).
    pub(super) fn owed_before(
        &mut self,
        at: DateTime<Utc>,
        event_type: &str,
        readable: bool,
    ) -> bool {
        self.owed
            && (self.behind(at)
                || (readable && !self.unclocked.is_empty() && self.first_clock(event_type)))
    }

    /// Whether `event_type` is on the list of types without a clock, which
    /// its event starts: it is taken off it.
    fn first_clock(&mut self, event_type: &str) -> bool {
        // The first byte tells most names apart without comparing them.
        let first = event_type.as_bytes().first();
        let Some(at) = self
            .unclocked
            .iter()
            .position(|t| t.as_bytes().first() == first && t == event_type)
        else {
            return false;
        };
        self.unclocked.swap_remove(at);
        true
    }

    /// Whether an event stamped `at` is behind the clocks: a window judges
    /// it against the clock it was last closed at, which a pass left out
    /// leaves behind.
    pub(super) fn behind(&self, at: DateTime<Utc>) -> bool {
        self.latest.is_some_and(|latest| at < latest)
    }

    /// Before the streams read an input event stamped `at`: whether a pass
    /// can close anything. `clocked`: its type's clock took its time in.
    ///
    /// A pass closes nothing before the latest clock reaches [`Self::next`]:
    /// a window closes once the clocks of the types feeding it have passed
    /// its end, an absence once they have passed its deadline. Past it, a
    /// pass goes before every event, whatever the event moves.
    pub(super) fn due_before(&mut self, at: DateTime<Utc>, clocked: bool) -> bool {
        if clocked && self.latest.is_none_or(|latest| at > latest) {
            self.latest = Some(at);
        }
        let due = self.latest.is_some_and(|latest| latest >= self.next);
        if !due {
            self.owed = true;
            self.closed = false;
        }
        due
    }

    /// Take in what an input event stamped `at` opened. It closes no sooner
    /// than a span after where it is filed, which is its time or later, or a
    /// deadline already waited for (see the module). So a span after its
    /// time is the earliest the gate waits for from then on.
    pub(super) fn opened(&mut self, at: DateTime<Utc>) {
        if at < self.lowers_below {
            if let Some(span) = self.span {
                self.next = at
                    .checked_add_signed(span)
                    .unwrap_or(DateTime::<Utc>::MAX_UTC);
                self.lowers_below = at;
            }
        }
    }
}

impl Engine {
    /// The gate of a batch of `events` input events; `None` when a pass goes
    /// before each of them, as one event at a time: a batch of one, an idle
    /// grace (the wall clock moves the clocks too), or streams that a pass
    /// left out could change otherwise ([`GateShape::every_event`]).
    #[inline]
    pub(super) fn batch_gate(&mut self, events: usize) -> Option<CloseGate> {
        if events < 2 || self.idle_grace.is_some() {
            return None;
        }
        self.gate_of_streams()
    }

    /// [`Self::batch_gate`] of a batch of two events or more, with no idle
    /// grace.
    fn gate_of_streams(&mut self) -> Option<CloseGate> {
        let shape = self.gate_shape();
        if shape.every_event {
            return None;
        }
        let mut gate = CloseGate {
            next: DateTime::<Utc>::MIN_UTC,
            lowers_below: DateTime::<Utc>::MIN_UTC,
            latest: self.latest_clock(),
            span: shape.span,
            owed: false,
            unclocked: self.unclocked_sources(),
            closed: false,
        };
        self.note_next_close(&mut gate);
        Some(gate)
    }

    /// The latest clock, the one an idle grace gives the types not read yet
    /// among them. `None` while none has been read.
    fn latest_clock(&self) -> Option<DateTime<Utc>> {
        let clocks = self.source_clocks.values().copied();
        clocks.chain(self.unread_clock).max()
    }

    /// Whether an event stamped `at`, which the streams have read, can have
    /// made something due itself (see the module). `gate` has the latest
    /// clock at hand.
    pub(super) fn made_due(&mut self, at: DateTime<Utc>, gate: Option<&CloseGate>) -> bool {
        let shape = self.gate_shape();
        let behind = |by| {
            let latest = gate.and_then(|gate| gate.latest);
            let latest = latest.or_else(|| self.latest_clock());
            latest.is_some_and(|latest| before(latest, by) > at)
        };
        shape.holds
            || shape.starts.is_some_and(behind)
            || (self.late_waits && self.let_a_window_go())
    }

    /// Whether what the streams have read since the last pass ended a late
    /// wait that held back a window, or an absence, of its stream or of one
    /// below.
    #[inline(never)]
    fn let_a_window_go(&mut self) -> bool {
        let order = self.window_close_order();
        let holds = |closer: &&WindowCloser| closer.windows || !closer.below.is_empty();
        order.iter().filter(holds).any(|closer| {
            let stream = self.streams.get(&closer.stream);
            let sase = stream.and_then(|stream| stream.sase_engine.as_ref());
            sase.is_some_and(SaseEngine::let_a_late_wait_go)
        })
    }

    /// The types feeding a stream's clock that have no clock yet: each type
    /// a stream holding a time window or an absence waits for, and each
    /// type that streams make and that has not come from outside yet. Only
    /// the first event of a program's types finds any. Those of an outer join
    /// are left out: the first event of one can only move its clock on.
    fn unclocked_sources(&mut self) -> Vec<String> {
        let order = self.window_close_order();
        let mut unclocked: Vec<String> = Vec::new();
        let sources = order.iter().flat_map(|closer| closer.sources.iter());
        for name in sources
            .map(|(name, _)| name)
            .chain(self.made_unclocked.iter())
        {
            if !self.source_clocks.contains_key(name) && !unclocked.contains(name) {
                unclocked.push(name.clone());
            }
        }
        unclocked
    }

    /// After a pass `gate` ran, which `closed` something or not: what it
    /// waits for now. After two passes in a row that closed something, the
    /// next follows the next event, and nothing is worked out: where every
    /// event closes a window, the gate costs no more than what it saves.
    pub(super) fn note_pass(&mut self, gate: &mut CloseGate, closed: bool) {
        if closed && gate.closed {
            gate.owed = false;
            gate.next = DateTime::<Utc>::MIN_UTC;
            gate.lowers_below = DateTime::<Utc>::MIN_UTC;
        } else {
            self.note_next_close(gate);
        }
        gate.closed = closed;
    }

    /// Once an event is read, or a clock moved without one: each session
    /// window per key takes its close time as the clock it was last closed
    /// at. A key that an event opens takes its bound from the clock before
    /// the event ([`crate::window::SessionWindow`]), so the pass before the
    /// event leaves that clock where it was, and the close time with the
    /// window. It is worked out here when that pass was left out (`owed`).
    pub(super) fn move_session_clocks(&mut self, owed: bool) {
        let order = self.window_close_order();
        // One that the event started holds the stream back from now on, not
        // from the pass before it.
        let late_waits = self.late_waits;
        for closer in order.iter().filter(|closer| closer.keyed_sessions) {
            let at = (owed || cfg!(debug_assertions))
                .then(|| self.close_times::<false>(closer))
                .flatten()
                .map(|(wm, _)| wm);
            let stream = self.streams.get_mut(&closer.stream);
            let window = stream.and_then(first_time_window_mut);
            if let Some((_, WindowType::PartitionedSession(window))) = window {
                if let Some(wm) = at.filter(|_| owed) {
                    window.put_off(wm);
                }
                debug_assert!(
                    window.catches_up_with(at) || late_waits,
                    "the pass left another time"
                );
                window.catch_up();
            }
        }
    }

    /// Once a snapshot is put back, `saved` being what it holds of each window:
    /// a session window per key takes the close time of its stream where the
    /// snapshot is of an earlier version, which wrote no clock of it, or does not
    /// have the stream. The next event is judged by it, as in a program that did
    /// not stop: a key that the event opens takes its bound from it.
    pub(in crate::engine) fn start_session_clocks(
        &mut self,
        saved: &HashMap<String, WindowCheckpoint>,
    ) {
        let orders = [self.window_close_order(), self.turns_close_order()];
        for closer in orders.iter().flat_map(|order| order.iter()) {
            // One of this version has its shape, and its clock once it has one.
            let is_whole =
                |window: &WindowCheckpoint| window.shape.is_some() || window.clock().is_some();
            if !closer.keyed_sessions || saved.get(&closer.stream).is_some_and(is_whole) {
                continue;
            }
            let times = self.close_times::<false>(closer);
            let stream = self.streams.get_mut(&closer.stream);
            let window = stream.and_then(first_time_window_mut);
            if let Some(((_, WindowType::PartitionedSession(window)), (wm, _))) = window.zip(times)
            {
                window.move_clock(wm);
            }
        }
    }

    /// What the gate waits for, the earliest time anything a stream holds
    /// can close, which a stream's `.watermark()` and the hold-back of the
    /// types feeding it put that much later (`WindowCloser::lag`).
    ///
    /// A stream that a pattern above holds back closes once that pattern
    /// lets it, which an event can do with no clock moving: a pass follows
    /// the event then ([`Engine::made_due`]).
    pub(super) fn note_next_close(&mut self, gate: &mut CloseGate) {
        gate.owed = false;
        let order = self.window_close_order();
        gate.next = order
            .iter()
            .filter_map(|closer| {
                let stream = self.streams.get(&closer.stream)?;
                let at = earliest(stream, closer.absences, super::earliest_deadline)?;
                Some(if closer.lag.is_zero() {
                    at
                } else {
                    at.checked_add_signed(closer.lag)
                        .unwrap_or(DateTime::<Utc>::MAX_UTC)
                })
            })
            .min()
            .unwrap_or(DateTime::<Utc>::MAX_UTC);
        gate.lowers_below = gate
            .span
            .and_then(|span| gate.next.checked_sub_signed(span))
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
    }

    /// [`GateShape`] of the streams and their clocks, worked out once
    /// (`Engine::batch_gate_shape`, forgotten with what the clocks wait
    /// for, and once a type is first read).
    #[allow(clippy::inline_always)] // an event that nothing follows costs it no call
    #[inline(always)]
    pub(super) fn gate_shape(&mut self) -> GateShape {
        if let Some(shape) = self.batch_gate_shape {
            return shape;
        }
        let shape = self.work_out_gate_shape();
        self.batch_gate_shape = Some(shape);
        shape
    }

    /// A pass goes before every event when what an event opens can close as
    /// soon as a clock moves, or when a pass left out can change more than the
    /// clock a window or pattern judges later events by:
    ///
    /// - a count window whose events go on without an `.aggregate()`: it
    ///   gives them at their own times, before the event that filled it,
    ///   which the windows below judge by the clocks a pass moves.
    fn work_out_gate_shape(&mut self) -> GateShape {
        let (order, in_turns) = (self.window_close_order(), self.turns_close_order());
        let waits_unread = |closer: &WindowCloser| {
            let joined = closer.unmatched.iter().flat_map(|clocks| &clocks.sources);
            let clocks = closer.pattern_clock.iter().chain(joined);
            let types = clocks.flat_map(|clock| &*clock.types);
            let mut types = types.map(|(ty, _)| ty);
            types.any(|ty| !self.source_clocks.contains_key(ty))
        };
        let mut at_once = self.streams.values().filter(|stream| !stream.in_turns);
        let mut shape = GateShape {
            every_event: at_once.any(count_window_goes_on),
            sessions: order.iter().any(|closer| closer.keyed_sessions),
            unread: in_turns.iter().any(waits_unread),
            ..GateShape::default()
        };
        for closer in order.iter() {
            if waits_unread(closer) {
                shape.unread = true;
                shape.holds |= closer.windows || !closer.below.is_empty();
            }
            let Some(stream) = self.streams.get(&closer.stream) else {
                continue;
            };
            // The least span of what this stream closes: none, and what it
            // opens could close at once.
            let window = first_time_window(stream).and_then(|(_, window)| window.span());
            let within = (closer.absences.then(|| shortest_within(stream))).flatten();
            let least = |a: Option<Duration>, b: Duration| Some(a.map_or(b, |a| a.min(b)));
            if let Some(within) = within {
                let sase = stream.sase_engine.as_ref();
                let after = if sase.is_some_and(SaseEngine::leaves_runs_due) {
                    Duration::zero()
                } else {
                    within
                };
                let behind = after.checked_add(&closer.lag).unwrap_or(Duration::MAX);
                shape.starts = least(shape.starts, behind);
            }
            let Some(own) = within
                .map_or(window, |within| least(window, within))
                .filter(|own| *own > Duration::zero())
            else {
                shape.every_event = true;
                continue;
            };
            let held = closer.out_of_order.unwrap_or_default();
            let own = own.checked_add(&held).unwrap_or(Duration::MAX);
            shape.span = least(shape.span, own);
        }
        shape
    }
}

/// Whether the first time window of `stream` is a session window per key.
pub(super) fn keyed_sessions(stream: &StreamDefinition) -> bool {
    matches!(
        first_time_window(stream),
        Some((_, WindowType::PartitionedSession(_)))
    )
}

/// Whether the first time window of `stream` is a session window, per key or
/// not.
pub(super) fn is_session(stream: &StreamDefinition) -> bool {
    matches!(
        first_time_window(stream),
        Some((
            _,
            WindowType::Session(_) | WindowType::PartitionedSession(_)
        ))
    )
}

/// The first time window of `stream`, the one a close takes from
/// (`Engine::collect_clock_closes`), and its place among the ops.
pub(super) fn first_time_window(stream: &StreamDefinition) -> Option<(usize, &WindowType)> {
    let mut ops = stream.operations.iter().enumerate();
    ops.find_map(|(idx, op)| match op {
        RuntimeOp::Window(window) if window.span().is_some() => Some((idx, window)),
        _ => None,
    })
}

/// [`first_time_window`], to change.
pub(super) fn first_time_window_mut(
    stream: &mut StreamDefinition,
) -> Option<(usize, &mut WindowType)> {
    let mut ops = stream.operations.iter_mut().enumerate();
    ops.find_map(|(idx, op)| match op {
        RuntimeOp::Window(window) if window.span().is_some() => Some((idx, window)),
        _ => None,
    })
}

/// What a close of `stream` at `wm` that takes nothing does in a pass
/// ([`WindowType::move_clock`]).
#[inline]
pub(super) fn move_window_clock(stream: &mut StreamDefinition, wm: DateTime<Utc>) {
    if let Some((_, window)) = first_time_window_mut(stream) {
        window.move_clock(wm);
    }
}

/// The clock at which a close takes something from the first time window of
/// `stream` ([`WindowType::next_close`]).
#[inline]
pub(super) fn window_due(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    first_time_window(stream)?.1.next_close()
}

/// The earliest time a close takes something from `stream`: its first time
/// window's next close, and the earliest end of a run of its pattern, or the
/// first event that an outer join gives alone, when time completes them
/// (`absences`).
pub(super) fn next_close(stream: &StreamDefinition, absences: bool) -> Option<DateTime<Utc>> {
    earliest(stream, absences, |stream| match &stream.sase_engine {
        Some(sase) => sase.earliest_end(),
        None => stream.join_buffer.as_ref()?.earliest_unmatched(),
    })
}

/// The earlier of the next close of the first time window of `stream` and of
/// what time completes in it first (`absences`), as `of` gives it.
fn earliest(
    stream: &StreamDefinition,
    absences: bool,
    of: impl Fn(&StreamDefinition) -> Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    let first = absences.then(|| of(stream)).flatten();
    window_due(stream).into_iter().chain(first).min()
}

/// The shortest `within` of a stream's pattern: no run's deadline is
/// nearer its start. The window of an outer join, which is as far from an event
/// to the last instant it could match at.
pub(super) fn shortest_within(stream: &StreamDefinition) -> Option<Duration> {
    let Some(sase) = stream.sase_engine.as_ref() else {
        return super::outer_join(stream).map(|join| join.spans().0);
    };
    let within = sase
        .nfa()
        .states
        .iter()
        .filter_map(|state| state.timeout)
        .min()?;
    Some(Duration::from_std(within).unwrap_or(Duration::MAX))
}

/// Whether a count window of `stream` passes its events on without an
/// `.aggregate()` after it.
pub(super) fn count_window_goes_on(stream: &StreamDefinition) -> bool {
    let ops = &stream.operations;
    ops.iter().enumerate().any(|(idx, op)| {
        op.is_count_window()
            && !ops[idx + 1..].iter().any(|op| {
                matches!(
                    op,
                    RuntimeOp::Aggregate(_) | RuntimeOp::PartitionedAggregate(_)
                )
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A batch leaves out the passes that close nothing, but not with an
    /// idle grace set: the wall clock moves the clocks then, between the
    /// events of a batch too, and a pass goes before each.
    #[test]
    fn an_idle_grace_gives_a_pass_before_every_event_of_a_batch() {
        let program = varpulis_parser::parse(
            "stream S = A
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)
",
        )
        .unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        assert!(engine.batch_gate(2).is_some());
        engine.set_idle_grace(Some(std::time::Duration::from_secs(1)));
        assert!(engine.batch_gate(2).is_none());
    }

    /// What a stream holds closes no sooner than the latest clock is past
    /// its end by the hold-back of the types feeding it. `W1`'s events go
    /// on at their own times, so `W2`'s clock stays a millisecond behind
    /// `A`'s: `W2`'s window from 0 waits for `A`'s clock at 2 ms, and the
    /// gate waits for that, before `W1`'s window from 1.2 ms ends.
    #[test]
    fn the_gate_waits_for_the_hold_back_of_the_types_feeding_a_stream() {
        let program = varpulis_parser::parse(
            "stream W1 = A
    .window(1ms)

stream W2 = W1
    .window(1ms)
    .aggregate(n: count())
    .emit(n: n)
",
        )
        .unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        let at =
            |micros: i64| DateTime::from_timestamp_micros(1_600_000_000_000_000 + micros).unwrap();
        for micros in [0, 600, 1200] {
            let event = crate::Event::new("A").with_timestamp(at(micros));
            engine.process_batch_sync(vec![event]).unwrap();
        }
        let gate = engine.batch_gate(2).unwrap();
        assert_eq!(gate.next, at(2000));
    }

    /// A session window per key leaves out the passes that close nothing:
    /// the clock a key it opens takes its bound from moves without them,
    /// once each event is read ([`Engine::move_session_clocks`]).
    #[test]
    fn a_session_window_per_key_leaves_out_the_passes_that_close_nothing() {
        let program = varpulis_parser::parse(
            "event A:
    u: str

stream S = A
    .partition_by(u)
    .window(session: 1m)
    .aggregate(n: count())
    .emit(n: n)
",
        )
        .unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        assert!(engine.gate_shape().sessions);
        assert!(engine.batch_gate(2).is_some());
    }

    /// What an event of a program can make due itself, by how far behind the
    /// latest clock it is: nothing without a pattern that time completes; a
    /// wait it starts, once it is the `within` behind, or behind at all when
    /// a step comes before the wait, with how far behind the clocks the wait
    /// stays; and with a type that can cancel a wait not read yet, anything
    /// a wait above holds back.
    #[test]
    fn what_an_event_can_make_due_itself() {
        let secs = |s: i64| DateTime::from_timestamp(1_600_000_000 + s, 0).unwrap();
        let after = |program: &str, read: &[&str], behind: i64| {
            let program = varpulis_parser::parse(program).unwrap();
            let mut engine = Engine::new_sync();
            engine.load(&program).unwrap();
            for ty in read {
                let event = crate::Event::new(*ty).with_timestamp(secs(100));
                engine.process_batch_sync(vec![event]).unwrap();
            }
            engine.made_due(secs(100 - behind), None)
        };
        let window = "stream W = A
    .window(10s)
    .aggregate(n: count())
";
        assert!(!after(window, &["A"], 1000));
        let absence = "pattern P = A as a -> NOT B within 10s

stream S = P
";
        assert!(!after(absence, &["A", "B"], 10));
        assert!(after(absence, &["A", "B"], 11));
        assert!(!after(absence, &["A"], 0), "nothing below the wait");
        let at_once = "pattern P = A as a -> NOT B within 0s

stream S = P
";
        assert!(!after(at_once, &["A", "B"], 0));
        assert!(after(at_once, &["A", "B"], 1));
        let held = &format!(
            "{absence}    .watermark(out_of_order: 5s)
"
        );
        assert!(!after(held, &["A", "B"], 15));
        assert!(after(held, &["A", "B"], 16));
        // A run can have waited for its step past its end.
        let after_a_step = "pattern P = A as a -> C -> NOT B within 10s

stream S = P
";
        assert!(!after(after_a_step, &["A", "B", "C"], 0));
        assert!(after(after_a_step, &["A", "B", "C"], 1));
        let held = &format!(
            "{after_a_step}    .watermark(out_of_order: 5s)
"
        );
        assert!(!after(held, &["A", "B", "C"], 5));
        assert!(after(held, &["A", "B", "C"], 6));
        let below = &format!("{absence}\nstream W = S\n    .window(1m)\n");
        assert!(after(below, &["A"], 0), "the wait holds the window back");
        assert!(!after(below, &["A", "B"], 0));
    }
}
