//! When a batch closes windows between its events.
//!
//! A batch gives what its events give one at a time: after each event, the
//! windows and absences its clocks close go before the next event runs
//! ([`Engine::process_batch_sync`], `Engine::dispatch_batch`). A pass that
//! closes nothing gives nothing, so a batch leaves one out until a clock
//! reaches the earliest time anything held can close ([`CloseGate`]).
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
//! - an `.aggregate()` without a window: the time of the last event that
//!   reached it;
//! - a pattern's match that an event completes: the latest of that event's
//!   time and its events' times;
//! - a pattern's match that time completes: its deadline, which the gate
//!   waits for, so a pass follows the event whose clock passes it;
//! - a join's pair: the time of the later of its two events;
//! - `.select()`, `.emit()`, `.emit as`: the time of the event they take;
//! - `.enrich()` and `.score()`: a copy of the event they take, with the
//!   fields they add;
//! - a forecast: the time of the event its stream runs on;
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
//! it: a pass follows every event then ([`GateShape::EveryEvent`]). A
//! timer's event is an input event, which its host fires at its deadline;
//! the timers due together come in one batch, in time order.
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
//!   ([`CloseGate::owed_before`]). What it opens can close once the clocks
//!   are a span past it, which they can be already: a pass follows it then
//!   ([`CloseGate::due_after`]);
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
//! - a watermark a host gives (`Engine::advance_external_watermark`) comes
//!   in a call of its own, which ends with a pass, as a batch does;
//! - a restore or a reload comes between batches, and the next batch works
//!   out its gate anew;
//! - with an idle grace, the wall clock moves the clocks between events,
//!   and a pass follows every event ([`Engine::batch_gate`]).
//!
//! A session window per key also bounds a key it opens by that clock,
//! which moves after each event whose pass is left out
//! ([`Engine::pass_left_out`]).
//!
//! After two passes in a row that closed something, a pass follows the
//! next event, and the gate works out nothing until one closes nothing
//! ([`Engine::note_pass`]).

use chrono::{DateTime, Duration, Utc};

use super::super::types::{RuntimeOp, StreamDefinition, WindowType};
use super::Engine;
use crate::window::EventTimeWindow;

/// Whether a batch may leave out the passes that close nothing, and the
/// least span of what they wait for, worked out once for the streams and
/// what their clocks wait for.
#[derive(Clone, Copy, Debug)]
pub(crate) enum GateShape {
    /// A pass after every event, as one event at a time.
    EveryEvent,
    /// A pass once a clock reaches what the gate waits for; `span` as
    /// [`CloseGate::span`], `sessions` as [`CloseGate::sessions`].
    Skips {
        span: Option<Duration>,
        sessions: bool,
    },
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
    owed: bool,
    /// A stream's first time window is a session window per key, whose
    /// clock moves after each event whose pass is left out
    /// ([`Engine::pass_left_out`]).
    sessions: bool,
    /// The types feeding a stream's clock that had no clock of their own
    /// as the batch started, each until an event of it comes while a pass
    /// is owed: the first event of one starts it.
    unclocked: Vec<String>,
    /// The pass after the last event ran and closed something.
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

    /// After an input event stamped `at` has run: whether a pass can close
    /// anything. `read`: its time moved its type's clock. `ran`: a stream
    /// read it; one that every stream of its type dropped as late opens
    /// nothing.
    ///
    /// A pass closes nothing before the latest clock reaches [`Self::next`]:
    /// a window closes once the clocks of the types feeding it have passed
    /// its end, an absence once they have passed its deadline. Past it, a
    /// pass follows every event, whatever the event moved or ended.
    ///
    /// What an event opens closes no sooner than a span after where it is
    /// filed, which is its time or later, or a deadline already waited for
    /// (see the module). So a span after its time is the earliest the gate
    /// waits for from then on, the event's own pass among them: an event
    /// behind the clocks can open what they have passed already, a run whose
    /// deadline they passed, which one event at a time closes after it.
    pub(super) fn due_after(&mut self, at: DateTime<Utc>, read: bool, ran: bool) -> bool {
        if read && self.latest.is_none_or(|latest| at > latest) {
            self.latest = Some(at);
        }
        if ran && at < self.lowers_below {
            if let Some(span) = self.span {
                self.next = at
                    .checked_add_signed(span)
                    .unwrap_or(DateTime::<Utc>::MAX_UTC);
                self.lowers_below = at;
            }
        }
        let due = self.latest.is_some_and(|latest| latest >= self.next);
        if !due {
            self.owed = true;
            self.closed = false;
        }
        due
    }
}

impl Engine {
    /// The gate of a batch of `events` input events; `None` when a pass
    /// follows each of them, as one event at a time: a batch of one, an
    /// idle grace (the wall clock moves the clocks too), or streams that a
    /// pass left out could change otherwise ([`Self::gate_shape`]).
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
        let GateShape::Skips { span, sessions } = self.gate_shape() else {
            return None;
        };
        let mut gate = CloseGate {
            next: DateTime::<Utc>::MIN_UTC,
            lowers_below: DateTime::<Utc>::MIN_UTC,
            latest: self.source_clocks.values().max().copied(),
            span,
            owed: false,
            sessions,
            unclocked: self.unclocked_sources(),
            closed: false,
        };
        self.note_next_close(&mut gate);
        Some(gate)
    }

    /// The types feeding a stream's clock that have no clock yet: each type
    /// a stream holding a time window or an absence waits for, and each
    /// type that streams make and that has not come from outside yet. Only
    /// the first event of a program's types finds any.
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

    /// After an event whose pass `gate` left out: what that pass would do
    /// that an event at or after the clocks can tell. A key a session window
    /// per key opens takes its bound from the clock the window was last
    /// closed at ([`crate::window::SessionWindow`]), so that clock moves as
    /// the pass would move it. The pass would close nothing: the gate runs
    /// it once anything is due.
    pub(super) fn pass_left_out(&mut self, gate: Option<&CloseGate>) {
        if !gate.is_some_and(|gate| gate.sessions) {
            return;
        }
        if self.window_close_order.is_none() {
            self.window_close_order();
        }
        let Some(order) = &self.window_close_order else {
            return;
        };
        for closer in order.iter().filter(|closer| closer.keyed_sessions) {
            let Some(wm) = self.clock_close_time(closer) else {
                continue;
            };
            let window = self
                .streams
                .get_mut(&closer.stream)
                .and_then(first_time_window_mut);
            if let Some(RuntimeOp::Window(WindowType::PartitionedSession(window))) = window {
                window.move_clock(wm);
            }
        }
    }

    /// What the gate waits for, the earliest time anything a stream holds
    /// can close, which a stream's `.watermark()` and the hold-back of the
    /// types feeding it put that much later (`WindowCloser::lag`).
    ///
    /// A stream that a pattern above holds back closes once that pattern
    /// lets it, which an event can do with no clock moving. While it waits
    /// on the pattern alone, the clocks of the types feeding it have passed
    /// what it holds, and so has the latest clock: a pass follows every
    /// event ([`CloseGate::due_after`]).
    pub(super) fn note_next_close(&mut self, gate: &mut CloseGate) {
        gate.owed = false;
        let order = self.window_close_order();
        gate.next = order
            .iter()
            .filter_map(|closer| {
                let stream = self.streams.get(&closer.stream)?;
                let at = next_close(stream, closer.absences)?;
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
    /// for).
    fn gate_shape(&mut self) -> GateShape {
        if let Some(shape) = self.batch_gate_shape {
            return shape;
        }
        let shape = self.work_out_gate_shape();
        self.batch_gate_shape = Some(shape);
        shape
    }

    /// A pass follows every event when a pass left out can change more than
    /// the clock a window or pattern judges later events by:
    ///
    /// - a count window whose events go on without an `.aggregate()`: it
    ///   gives them at their own times, before the event that filled it,
    ///   which the windows below judge by the clocks a pass moves.
    fn work_out_gate_shape(&mut self) -> GateShape {
        let order = self.window_close_order();
        if self.streams.values().any(count_window_goes_on) {
            return GateShape::EveryEvent;
        }
        let mut span: Option<Duration> = None;
        let sessions = order.iter().any(|closer| closer.keyed_sessions);
        for closer in order.iter() {
            let Some(stream) = self.streams.get(&closer.stream) else {
                continue;
            };
            // The least span of what this stream closes: none, and what it
            // opens could close at once.
            let window = first_time_window(stream).and_then(Self::time_span);
            let own = if closer.absences {
                match (window, shortest_within(stream)) {
                    (Some(window), Some(within)) => Some(window.min(within)),
                    (window, within) => window.or(within),
                }
            } else {
                window
            };
            let Some(own) = own.filter(|own| *own > Duration::zero()) else {
                return GateShape::EveryEvent;
            };
            let own = match closer.out_of_order {
                Some(held) => own.checked_add(&held).unwrap_or(Duration::MAX),
                None => own,
            };
            span = Some(span.map_or(own, |span| span.min(own)));
        }
        GateShape::Skips { span, sessions }
    }
}

/// Whether the first time window of `stream` is a session window per key.
pub(super) fn keyed_sessions(stream: &StreamDefinition) -> bool {
    matches!(
        first_time_window(stream),
        Some(RuntimeOp::Window(WindowType::PartitionedSession(_)))
    )
}

/// The first time window of `stream`, the one a close takes from
/// (`Engine::collect_clock_closes`).
pub(super) fn first_time_window(stream: &StreamDefinition) -> Option<&RuntimeOp> {
    stream
        .operations
        .iter()
        .find(|op| Engine::is_time_window(op))
}

/// What a close of `stream` at `wm` that takes nothing does: the clock its
/// first time window was last closed at moves to `wm`
/// (`Engine::clock_closes_onto` with no window to take).
pub(super) fn move_window_clock(stream: &mut StreamDefinition, wm: DateTime<Utc>) {
    for op in &mut stream.operations {
        let RuntimeOp::Window(window) = op else {
            continue;
        };
        match window {
            WindowType::Tumbling(w) => w.move_clock(wm),
            WindowType::Sliding(w) => w.move_clock(wm),
            WindowType::Session(w) => w.move_clock(wm),
            WindowType::PartitionedTumbling(w) => w.move_clock(wm),
            WindowType::PartitionedSliding(w) => w.move_clock(wm),
            WindowType::PartitionedSession(w) => w.move_clock(wm),
            WindowType::Count(_) | WindowType::SlidingCount(_) => continue,
        }
        return;
    }
}

/// [`first_time_window`], to change.
fn first_time_window_mut(stream: &mut StreamDefinition) -> Option<&mut RuntimeOp> {
    stream
        .operations
        .iter_mut()
        .find(|op| Engine::is_time_window(op))
}

/// The earliest time a close takes something from `stream`: its first time
/// window's next close, and its pattern's earliest deadline when time
/// completes it (`absences`).
pub(super) fn next_close(stream: &StreamDefinition, absences: bool) -> Option<DateTime<Utc>> {
    let window = match first_time_window(stream) {
        Some(RuntimeOp::Window(window)) => match window {
            WindowType::Tumbling(w) => held(w),
            WindowType::Sliding(w) => held(w),
            WindowType::Session(w) => held(w),
            WindowType::PartitionedTumbling(w) => w.next_close(),
            WindowType::PartitionedSliding(w) => w.next_close(),
            WindowType::PartitionedSession(w) => w.next_close(),
            WindowType::Count(_) | WindowType::SlidingCount(_) => None,
        },
        _ => None,
    };
    let deadline = absences
        .then(|| stream.sase_engine.as_ref()?.earliest_deadline())
        .flatten();
    match (window, deadline) {
        (Some(window), Some(deadline)) => Some(window.min(deadline)),
        (window, deadline) => window.or(deadline),
    }
}

/// When a close takes a window from `window`: when it is due while it holds
/// an event; never while it holds none.
pub(super) fn held(window: &impl EventTimeWindow) -> Option<DateTime<Utc>> {
    if window.is_empty() {
        None
    } else {
        window.wake_at()
    }
}

/// The shortest `within` of a stream's pattern: no run's deadline is
/// nearer its start.
fn shortest_within(stream: &StreamDefinition) -> Option<Duration> {
    let sase = stream.sase_engine.as_ref()?;
    let within = sase
        .nfa()
        .states
        .iter()
        .filter_map(|state| state.timeout)
        .min()?;
    Some(Duration::from_std(within).unwrap_or(Duration::MAX))
}

/// The earliest time of an event the count window of `stream` holds and
/// gives at that time once it fills, however far the clocks have gone by
/// then: for a sliding count window, the earliest of those its next result
/// gives again, and for a count window per key, the earliest of its keys'.
/// `None` while it holds none, and for a stream with no count window. It
/// holds back the streams below when the window's events go on
/// ([`count_window_goes_on`]).
pub(super) fn held_since(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    stream.operations.iter().find_map(|op| match op {
        RuntimeOp::Window(WindowType::Count(w)) => Some(w.earliest_held()),
        RuntimeOp::Window(WindowType::SlidingCount(w)) => Some(w.earliest_held()),
        RuntimeOp::PartitionedWindow(w) => Some(w.earliest_held()),
        RuntimeOp::PartitionedSlidingCountWindow(w) => Some(w.earliest_held()),
        _ => None,
    })?
}

/// Whether a count window of `stream` passes its events on without an
/// `.aggregate()` after it.
pub(super) fn count_window_goes_on(stream: &StreamDefinition) -> bool {
    let ops = &stream.operations;
    ops.iter().enumerate().any(|(idx, op)| {
        let counts = matches!(
            op,
            RuntimeOp::Window(WindowType::Count(_) | WindowType::SlidingCount(_))
                | RuntimeOp::PartitionedWindow(_)
                | RuntimeOp::PartitionedSlidingCountWindow(_)
        );
        counts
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
    /// events of a batch too, and a pass follows each.
    #[test]
    fn an_idle_grace_gives_a_pass_after_every_event_of_a_batch() {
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
    /// what such a pass would do that a later event can tell, move the
    /// clock a key it opens takes its bound from, is done without it
    /// ([`Engine::pass_left_out`]).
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
        assert!(engine.batch_gate(2).is_some_and(|gate| gate.sessions));
    }
}
