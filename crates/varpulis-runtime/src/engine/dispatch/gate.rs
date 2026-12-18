//! When a batch closes windows between its events.
//!
//! A batch gives what its events give one at a time: after each event, the
//! windows and absences its clocks close go before the next event runs
//! ([`Engine::process_batch_sync`], `Engine::dispatch_batch`). A pass that
//! closes nothing gives nothing, so a batch leaves one out until a clock
//! reaches the earliest time anything held can close ([`CloseGate`]).
//!
//! A pass left out still has something to do: move the clock each window
//! and pattern was last closed at, which judges what comes later. Only an
//! event behind the clocks can come before that clock: the pass left out
//! goes before such an event. Where more than that can tell a pass left
//! out, a pass follows every event ([`GateShape`]).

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
    /// [`CloseGate::span`].
    Skips { span: Option<Duration> },
}

/// What the passes of a batch wait for.
pub(super) struct CloseGate {
    /// No pass closes anything before a clock reaches it: the earliest time
    /// anything held can close, past the `.watermark()` of its stream, or
    /// earlier; [`DateTime::MAX_UTC`] while nothing is held.
    next: DateTime<Utc>,
    /// The latest clock: an event stamped before it is behind.
    latest: Option<DateTime<Utc>>,
    /// The least span from where an event is filed to the first close of
    /// what it opens: the shortest time window, session gap or `within` of
    /// the streams that close on the clock, with the `.watermark()` of its
    /// stream. `None` when none has one.
    span: Option<Duration>,
    /// A pass was left out since the last one ran.
    owed: bool,
}

impl CloseGate {
    /// Whether an event stamped `at` is behind the clocks: a window judges
    /// it against the clock it was last closed at, which a pass left out
    /// leaves behind.
    pub(super) fn behind(&self, at: DateTime<Utc>) -> bool {
        self.latest.is_some_and(|latest| at < latest)
    }

    /// Whether a pass was left out since the last one ran.
    pub(super) const fn owed(&self) -> bool {
        self.owed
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
    /// filed, and what an event makes is filed at its time or later, or at
    /// the deadline of a pattern above that it completes, which the gate
    /// already waits for. So a span after its time is the earliest the gate
    /// waits for from then on.
    pub(super) fn due_after(&mut self, at: DateTime<Utc>, read: bool, ran: bool) -> bool {
        if read && self.latest.is_none_or(|latest| at > latest) {
            self.latest = Some(at);
        }
        let due = self.latest.is_some_and(|latest| latest >= self.next);
        if ran {
            if let Some(span) = self.span {
                let opens = at
                    .checked_add_signed(span)
                    .unwrap_or(DateTime::<Utc>::MAX_UTC);
                self.next = self.next.min(opens);
            }
        }
        if !due {
            self.owed = true;
        }
        due
    }
}

impl Engine {
    /// The gate of a batch of `events` input events; `None` when a pass
    /// follows each of them, as one event at a time: a batch of one, an
    /// idle grace (the wall clock moves the clocks too), or streams that a
    /// pass left out could change otherwise ([`Self::gate_shape`]).
    pub(super) fn batch_gate(&mut self, events: usize) -> Option<CloseGate> {
        if events < 2 || self.idle_grace.is_some() {
            return None;
        }
        let GateShape::Skips { span } = self.gate_shape() else {
            return None;
        };
        let mut gate = CloseGate {
            next: DateTime::<Utc>::MIN_UTC,
            latest: self.source_clocks.values().max().copied(),
            span,
            owed: false,
        };
        self.note_next_close(&mut gate);
        Some(gate)
    }

    /// After a pass: what the gate waits for now, the earliest time anything
    /// a stream holds can close, which a stream's `.watermark()` puts that
    /// much later.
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
                Some(match self.window_out_of_order.get(&closer.stream) {
                    Some(held) => at
                        .checked_add_signed(*held)
                        .unwrap_or(DateTime::<Utc>::MAX_UTC),
                    None => at,
                })
            })
            .min()
            .unwrap_or(DateTime::<Utc>::MAX_UTC);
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
    ///   gives them at their own times, before the event that filled it;
    /// - a partitioned session window: a key it opens takes its bound from
    ///   the clock it was last closed at ([`crate::window::SessionWindow`]),
    ///   whether the event that opens it is behind the clocks or not.
    fn work_out_gate_shape(&mut self) -> GateShape {
        let order = self.window_close_order();
        if self.streams.values().any(count_window_goes_on) {
            return GateShape::EveryEvent;
        }
        let mut span: Option<Duration> = None;
        for closer in order.iter() {
            let Some(stream) = self.streams.get(&closer.stream) else {
                continue;
            };
            // The least span of what this stream closes: none, and what it
            // opens could close at once.
            let window = first_time_window(stream);
            if window.is_some_and(|op| {
                matches!(op, RuntimeOp::Window(WindowType::PartitionedSession(_)))
            }) {
                return GateShape::EveryEvent;
            }
            let window = window.and_then(Self::time_span);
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
            let own = match self.window_out_of_order.get(&closer.stream) {
                Some(held) => own.checked_add(held).unwrap_or(Duration::MAX),
                None => own,
            };
            span = Some(span.map_or(own, |span| span.min(own)));
        }
        GateShape::Skips { span }
    }
}

/// The first time window of `stream`, the one a close takes from
/// (`Engine::collect_clock_closes`).
fn first_time_window(stream: &StreamDefinition) -> Option<&RuntimeOp> {
    stream.operations.iter().find(|op| {
        matches!(op, RuntimeOp::Window(window)
            if !matches!(window, WindowType::Count(_) | WindowType::SlidingCount(_)))
    })
}

/// The earliest time a close takes something from `stream`: its first time
/// window's next close, and its pattern's earliest deadline when time
/// completes it (`absences`).
fn next_close(stream: &StreamDefinition, absences: bool) -> Option<DateTime<Utc>> {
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
fn held(window: &impl EventTimeWindow) -> Option<DateTime<Utc>> {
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

/// Whether a count window of `stream` passes its events on without an
/// `.aggregate()` after it.
fn count_window_goes_on(stream: &StreamDefinition) -> bool {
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
}
