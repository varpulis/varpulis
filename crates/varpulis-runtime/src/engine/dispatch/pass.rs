//! The order in which one pass closes what the clocks have passed.
//!
//! A pass closes, in every stream that holds a time window or an absence,
//! what the clocks of the types feeding it have passed: once an input event
//! has moved the clock of its type and before any stream reads the event,
//! once more after it when it made something due itself ([`super::gate`]),
//! when the host says so, and at an idle tick. One pass can close the
//! windows of several streams: when one type feeds them all, when the clock
//! jumps. It takes their closes in one order:
//!
//! - the earliest last instant first, an absence at its deadline, the time
//!   its match carries;
//! - at one instant, upstream first, then as the program declares the
//!   streams, in close order ([`Engine::window_close_order`]); within a
//!   stream, its absences before its windows, and its windows by key;
//! - what a close gives runs through the streams below before the next
//!   close, so each stream below, and the output, take what the pass gives
//!   in that order;
//! - a close that what a stream above gave makes due takes its place in the
//!   order then, never before the close that made it due.
//!
//! So the pass gives the results of `.aggregate()`s and the matches of
//! absences in time order, but for two things that come after their time.
//! A window that a `.watermark()` keeps behind an absence above it closes
//! right after the match or the cancellation that lets it. A window
//! whose events go on gives them at their own times when it closes, and
//! what they start or feed comes then. Within the pass, a stream below two
//! windowed streams, a join, a sequence or an absence, takes their results
//! as it would take the same results fed in time order after what the
//! earlier passes gave it, but for those two things. A result behind the
//! clock its type has reached is late, and the stream judges it as it
//! judges a late input event.
//!
//! The clocks a pass closes on do not change, nor which windows it closes,
//! nor the time a result carries. Each stream closes on its own close times
//! ([`Engine::close_times`]); a close takes a stream's windows and pattern
//! no further than the order lets it, and no further than what the streams
//! above still have due can reach it ([`Engine::step_reach`]), so nothing
//! those give comes behind the clock it leaves. At the end of the pass every
//! stream stands at its close times, as when the streams closed one after
//! another.
//!
//! What a close gives reaches a stream below at the close's instant or
//! later, less the span of each window on the way whose events go on
//! without an `.aggregate()`, the closing stream's own among them
//! ([`Engine::window_span`]): those give each event at its own time, up to
//! their size before the instant that closes them. A count window of more
//! than one event whose events go on gives them at their own times,
//! however far back: the load refuses a stream that holds a time window or
//! an absence below one (E017). A time window whose events go on holds the
//! streams below it back to the earliest time it can still give in the
//! pass, its open window's start ([`Engine::held_from`]). The clock that
//! completes a wait does not move in a pass, so a wait is due from the start
//! of the pass, or from the result that starts it, or not at all.
//!
//! A pass goes through the streams upstream first, as long as their closes
//! come in time order that way:
//!
//! - a stream with nothing due takes its close times at its turn as the
//!   clock its windows and pattern were last closed at, as a close that
//!   takes nothing does ([`Engine::settle`]): nothing the pass has given
//!   reaches it at a time it has closed;
//! - the first stream with something due and no stream below it that
//!   closes on the clock waits for the others, and closes after them when
//!   none of them has anything due: one stream's closes come in time order
//!   already;
//! - a stream with streams below it that close on the clock, with nothing
//!   waiting, closes at its turn as far as it can before any stream after
//!   it in close order closes ([`Engine::alone_through`]): up to the
//!   earliest close due of each of them, and no further than the earliest
//!   close that what it gives can make due below it
//!   ([`WindowCloser::due_below_after`]). A stream after it found with
//!   nothing due then, which nothing it gives can make due, only takes its
//!   close times at its turn. Below a window whose events go on, none is
//!   found so: what that window gives reaches it at its own time, before
//!   the close.
//!
//! Once a second stream has something due while one waits, or a stream
//! has more due than it can close at its turn, the pass puts the closes of
//! all the streams in order ([`Engine::pass_order`]).
//!
//! A wait completes once the clock of what can still cancel or extend it
//! ([`super::PatternClock`]) has passed its deadline: its pattern keeps no
//! clock of its own. Passes alone complete the waits, as their other
//! closes. An event, or a result a pass gives the pattern, completes none:
//! it only starts, cancels or extends them. A wait that an event starts
//! with a deadline the clock has passed already completes in the same call.
//!
//! The end of the input takes no pass: it takes the streams one after
//! another, upstream first, each once the streams above have given all
//! they give at the end (`drain`).

use std::cmp::Ordering;

use chrono::{DateTime, Duration, Utc};
use varpulis_core::time_range;

use super::super::types::{RuntimeOp, StreamDefinition, WindowType};
use super::gate::{first_time_window, held, move_window_clock, next_close};
use super::{before, Ahead, CloseAt, CloseTimes, Engine, WindowCloser};
use crate::event::SharedEvent;

/// Where each stream of a pass stands, by its place in close order.
pub(super) struct PassOrder {
    /// Its close times ([`Engine::close_times`]): `None` when none of the
    /// types feeding it has been read.
    times: Vec<Option<CloseTimes>>,
    /// The times a step may take it to: its close times, no later than
    /// what the streams above it have due can reach it
    /// ([`Engine::step_reach`]).
    capped: Vec<Option<CloseTimes>>,
    /// The clock at which its earliest close by `capped` comes due
    /// ([`Engine::due_by`]); empty when the closes need no order.
    due: Vec<Option<DateTime<Utc>>>,
}

/// What a stream has due as a pass comes to it ([`Engine::settle`]).
#[derive(Debug)]
pub(super) enum Settle {
    /// Nothing: its window's clock has moved to its close times.
    Quiet,
    /// Nothing, and a pattern: the stream closes at its turn, as every
    /// stream does when nothing needs order. Its pattern has moved to its
    /// close times, and gives what that completes
    /// ([`Engine::collect_absences`]); the rest of the close runs it, then
    /// closes the stream's windows ([`Engine::close_collected`]).
    Close(Option<(usize, Vec<SharedEvent>)>),
    /// A close, the earliest due then ([`Engine::due_by`]).
    Due(DateTime<Utc>),
}

/// One step of a pass: the stream at `idx` in close order closes what is
/// due by these times.
#[derive(Clone, Copy, Debug)]
pub(super) struct PassStep {
    pub(super) idx: usize,
    pub(super) windows_at: DateTime<Utc>,
    pub(super) absences_at: Option<DateTime<Utc>>,
}

impl PassOrder {
    /// The next step ([`next_due`]), with the times it closes through.
    pub(super) fn next_step(&self, order: &[WindowCloser]) -> Option<PassStep> {
        let (idx, through) = next_due(order, &self.due)?;
        let (windows_at, absences_at) = self.capped.get(idx).copied().flatten()?;
        Some(PassStep {
            idx,
            windows_at: windows_at.min(through),
            absences_at: absences_at.map(|at| at.min(through)),
        })
    }
}

/// Whether what the streams of `order` have `due` needs putting in order:
/// two of them have something due, or one has and a stream below it closes
/// on the clock.
pub(super) fn needs_order(order: &[WindowCloser], due: &[Option<DateTime<Utc>>]) -> bool {
    let mut with_due = order.iter().zip(due).filter(|(_, due)| due.is_some());
    match (with_due.next(), with_due.next()) {
        (Some(_), Some(_)) => true,
        (Some((closer, _)), None) => !closer.below.is_empty(),
        _ => false,
    }
}

/// The stream whose earliest close comes `due` first, upstream first when
/// two come due together, and the clock through which it closes: that
/// close's alone when a stream below it closes on the clock, since what it
/// gives can make a close of theirs due; otherwise every close of its own
/// before the next stream's turn. `None` once nothing is due.
pub(super) fn next_due(
    order: &[WindowCloser],
    due: &[Option<DateTime<Utc>>],
) -> Option<(usize, DateTime<Utc>)> {
    let (idx, first) = due
        .iter()
        .enumerate()
        .filter_map(|(idx, due)| Some((idx, (*due)?)))
        .min_by_key(|&(idx, due)| (due, idx))?;
    if !order[idx].below.is_empty() {
        return Some((idx, first));
    }
    let through = due
        .iter()
        .enumerate()
        .filter(|&(other, _)| other != idx)
        .filter_map(|(other, due)| {
            let due = (*due)?;
            // A stream before it in close order goes first at one instant.
            Some(if other < idx {
                time_range::just_before(due)
            } else {
                due
            })
        })
        .min()
        .unwrap_or(DateTime::<Utc>::MAX_UTC);
    Some((idx, through))
}

/// The earliest a close that what a close at `due` gives makes due below
/// can come: `due` and `span` together, a negative `span` as none, as
/// [`time_range::add`] gives them, and never before `due`. The sum is
/// worked out only for a time after `due`.
struct Made {
    due: DateTime<Utc>,
    span: Duration,
    at: Option<DateTime<Utc>>,
}

impl Made {
    fn at(&mut self) -> DateTime<Utc> {
        let (due, span) = (self.due, self.span);
        *self
            .at
            .get_or_insert_with(|| time_range::add(due, span.max(Duration::zero())).max(due))
    }

    /// Whether it comes after `time`.
    #[inline]
    fn after(&mut self, time: DateTime<Utc>) -> bool {
        match time.cmp(&self.due) {
            Ordering::Less => true,
            // Inside the range, a span past `due` is a sum past it.
            Ordering::Equal if (time_range::FIRST..time_range::LAST).contains(&self.due) => {
                self.span > Duration::zero()
            }
            Ordering::Equal | Ordering::Greater => self.sum_after(time),
        }
    }

    /// Whether the sum comes after `time` ([`Self::at`]).
    #[inline(never)]
    fn sum_after(&mut self, time: DateTime<Utc>) -> bool {
        self.at() > time
    }

    /// Whether it comes before `time`.
    fn before(&mut self, time: DateTime<Utc>) -> bool {
        time > self.due && self.at() < time
    }
}

impl Engine {
    /// How far the stream at `idx` in close order, the first with something
    /// due, `due` first, closes before any stream after it closes, `limit`
    /// at most, the latest of its close times: no later than the earliest
    /// close due of each of them, which at one instant comes after it, and
    /// no later than the earliest close that what it gives can make due
    /// below it ([`WindowCloser::due_below_after`]). A stream below it whose
    /// close times can move in the pass holds it back to the earliest close
    /// it holds; one that waits until it has closed all it has due
    /// ([`WindowCloser::above`]) does not hold it back.
    ///
    /// The close times worked out go to [`Engine::pass_times`], each with
    /// whether its stream has nothing due by them that the pass can change:
    /// none by its close times, which stay where they are through the pass
    /// ([`WindowCloser::steady`]), and nothing this stream gives can make
    /// anything due by them.
    #[inline]
    pub(super) fn alone_through(
        &mut self,
        order: &[WindowCloser],
        idx: usize,
        due: DateTime<Utc>,
        limit: DateTime<Utc>,
        at: CloseAt,
        ahead_of: &mut Option<usize>,
    ) -> DateTime<Utc> {
        // What a close of its own can make due below it comes due no sooner:
        // a pattern's close gives each match at its deadline, a nanosecond
        // before the close or later.
        let after = order[idx].due_below_after;
        let mut made = after.map(|span| Made {
            due,
            span,
            at: None,
        });
        // Through a window whose events go on, what it gives reaches a
        // stream below at its own time, before the close: none is quiet.
        let gives_before = after.is_some_and(|after| after < Duration::zero());
        let mut through = limit;
        if self.pass_times.len() < order.len() {
            self.pass_times.resize(order.len(), Ahead::default());
        }
        for (other, closer) in order.iter().enumerate().skip(idx + 1) {
            let times = if ahead_of.is_some_and(|ahead| other > ahead) && closer.steady() {
                self.pass_times[other].times
            } else {
                self.close_times::<true>(closer, at)
            };
            self.pass_times[other] = Ahead {
                times,
                quiet: false,
            };
            let Some(times) = times else {
                continue;
            };
            let behind = closer
                .above
                .iter()
                .find(|&&(above, _)| above == idx)
                .map(|&(_, behind)| behind);
            let next = match behind {
                Some(None) => continue,
                Some(Some(_)) if !closer.steady() => self
                    .streams
                    .get(&closer.stream)
                    .and_then(|stream| next_close(stream, closer.absences)),
                _ => self.due_by(closer, times),
            };
            match next {
                Some(next) => through = through.min(next),
                None => {
                    self.pass_times[other].quiet = closer.steady()
                        && (behind.is_none()
                            || (!gives_before
                                && made.as_mut().is_some_and(|made| made.after(times.0))));
                }
            }
        }
        if let Some(made) = made.as_mut() {
            if made.before(through) {
                through = made.at();
            }
        }
        ahead_of.get_or_insert(idx);
        through
    }

    /// What the stream of `closer` takes at its turn when the pass has
    /// found it with nothing due that it can change ([`Engine::alone_through`]):
    /// its close time, as the clock its windows were last closed at.
    pub(super) fn move_clock(&mut self, closer: &WindowCloser, wm: DateTime<Utc>) {
        if let Some(stream) = self.streams.get_mut(&closer.stream) {
            move_window_clock(stream, wm);
        }
    }

    /// What the stream of `closer` has due by `times`, its close times. With
    /// nothing due, a close takes it to them: the clock its window was last
    /// closed at moves to them, as a close that takes nothing does, or, with
    /// a pattern to move, its pattern completes what they pass
    /// ([`Engine::collect_absences`]), and the rest of the close comes after
    /// ([`Settle::Close`]).
    #[allow(clippy::inline_always)] // each stream a pass looks at costs it no call
    #[inline(always)]
    pub(super) fn settle(
        &mut self,
        closer: &WindowCloser,
        (wm, absences_at): CloseTimes,
    ) -> Settle {
        let Some(stream) = self.streams.get_mut(&closer.stream) else {
            return Settle::Quiet;
        };
        let mut due = closer
            .windows
            .then(|| window_due(stream))
            .flatten()
            .filter(|due| *due <= wm);
        if closer.absences {
            due = pattern_due(stream, due, absences_at);
        }
        if let Some(due) = due {
            return Settle::Due(due);
        }
        if absences_at.is_some() {
            return Settle::Close(Self::collect_absences(stream, absences_at));
        }
        move_window_clock(stream, wm);
        Settle::Quiet
    }

    /// The close times of every stream a pass `at` closes, and when each
    /// one's earliest close is due; no due at all when what they close needs
    /// no order after all.
    pub(super) fn pass_order(&mut self, order: &[WindowCloser], at: CloseAt) -> PassOrder {
        let times: Vec<Option<CloseTimes>> = order
            .iter()
            .map(|closer| self.close_times::<true>(closer, at))
            .collect();
        let mut pass = PassOrder {
            times,
            capped: vec![None; order.len()],
            due: vec![None; order.len()],
        };
        for idx in 0..order.len() {
            self.work_out_due(order, &mut pass, idx);
        }
        if !needs_order(order, &pass.due) {
            pass.due.clear();
        }
        pass
    }

    /// After `step`: when the next close of its stream is due, and of each
    /// stream below it, which what it gave can have made due, or whose
    /// close times a pattern above holds back. `false` when the step took
    /// nothing, its next close due where it was: the rest of the pass then
    /// closes each stream in close order, on the close times it has at its
    /// turn.
    pub(super) fn after_pass_step(
        &mut self,
        order: &[WindowCloser],
        pass: &mut PassOrder,
        step: PassStep,
        at: CloseAt,
    ) -> bool {
        let idx = step.idx;
        let was = pass.due[idx];
        self.work_out_due(order, pass, idx);
        if pass.due[idx] == was {
            debug_assert!(false, "a step of {} took nothing", order[idx].stream);
            return false;
        }
        for &below in &order[idx].below {
            let closer = &order[below];
            // Only a pattern above, which holds its clock back, and its own
            // pattern, whose waits its windows stay behind, move a stream's
            // close times in a pass: the clocks of the types feeding it do
            // not move.
            if closer.absences || !closer.held_by.is_empty() {
                pass.times[below] = self.close_times::<true>(closer, at);
            }
            self.work_out_due(order, pass, below);
        }
        true
    }

    /// The times a step may take the stream at `idx` to, and when its next
    /// close by them is due, the streams above it worked out.
    fn work_out_due(&self, order: &[WindowCloser], pass: &mut PassOrder, idx: usize) {
        let closer = &order[idx];
        let cap = self.step_reach(order, pass, idx);
        let capped = pass.times[idx].map(|(wm, absences_at)| match cap {
            Some(cap) => (wm.min(cap), absences_at.map(|at| at.min(cap))),
            None => (wm, absences_at),
        });
        pass.capped[idx] = capped;
        pass.due[idx] = capped.and_then(|times| self.due_by(closer, times));
    }

    /// How far a step may take the stream at `idx` in close order while the
    /// streams above it can still give it something in the pass: no later
    /// than the earliest time what they give can reach it at. `None` when
    /// none of them can.
    ///
    /// - A close gives what it gives at its last instant or later, and it
    ///   reaches the stream so through the windows on the way whose events
    ///   go on, which give each at its own time. Where the walk that works
    ///   that out stops, past a circle of streams, which the load refuses
    ///   (E042), or at a stream it reaches further back more times than
    ///   there are streams, as down a ladder of merges
    ///   ([`WindowCloser::above`]), it can reach it at any time. The load
    ///   refuses the stream below a count window of more than one event
    ///   whose events go on (E017).
    /// - A window whose events go on gives the events it holds at their own
    ///   times, from its open window's start, once it closes them: while it
    ///   has a close due by its close times, or a pattern above it can move
    ///   them ([`Engine::held_from`]).
    fn step_reach(
        &self,
        order: &[WindowCloser],
        pass: &PassOrder,
        idx: usize,
    ) -> Option<DateTime<Utc>> {
        let due = |at: usize| pass.due.get(at).copied().flatten();
        let closer = &order[idx];
        let mut reach: Option<DateTime<Utc>> = None;
        let mut cap = |at: DateTime<Utc>| {
            reach = Some(reach.map_or(at, |was| was.min(at)));
        };
        for &(above, behind) in &closer.above {
            if let Some(due) = due(above) {
                cap(match behind {
                    Some(_) => time_range::just_before(due),
                    None => DateTime::<Utc>::MIN_UTC,
                });
            }
            if behind.is_some() {
                if let Some(from) = self.held_from(order, pass, above) {
                    cap(from);
                }
            }
        }
        reach
    }

    /// The earliest time the window whose events go on of the stream at
    /// `idx` can still give in the pass: its open window's start, while it
    /// has a close due by its close times, or a pattern above it can move
    /// them and a stream above it has a close due. `None` when its events
    /// do not go on, or it gives nothing more in the pass.
    fn held_from(
        &self,
        order: &[WindowCloser],
        pass: &PassOrder,
        idx: usize,
    ) -> Option<DateTime<Utc>> {
        let closer = &order[idx];
        let span = closer.goes_on?;
        let next = window_due(self.streams.get(&closer.stream)?)?;
        let closes = pass
            .times
            .get(idx)
            .copied()
            .flatten()
            .is_some_and(|(wm, _)| next <= wm)
            || (!closer.steady()
                && closer
                    .above
                    .iter()
                    .any(|&(above, _)| pass.due.get(above).copied().flatten().is_some()));
        closes.then(|| before(next, span))
    }

    /// The clock at which a stream's earliest close due by `times` comes
    /// due: its first time window's next window, or its next key's; or a
    /// nanosecond past the earliest deadline of its pattern, when time
    /// completes it. `None` when nothing is due.
    #[inline]
    fn due_by(
        &self,
        closer: &WindowCloser,
        (wm, absences_at): CloseTimes,
    ) -> Option<DateTime<Utc>> {
        let stream = self.streams.get(&closer.stream)?;
        let mut due = closer
            .windows
            .then(|| window_due(stream))
            .flatten()
            .filter(|due| *due <= wm);
        if closer.absences {
            due = pattern_due(stream, due, absences_at);
        }
        due
    }

    /// Whether no stream holds anything the clocks have passed, as a pass
    /// leaves them. A call checks it in a debug build once it is done with
    /// an event.
    pub(super) fn nothing_due(&self) -> bool {
        let order = self.window_close_order.iter();
        order.flat_map(|order| order.iter()).all(|closer| {
            self.close_times::<false>(closer, CloseAt::Clock)
                .is_none_or(|times| self.due_by(closer, times).is_none())
        })
    }
}

/// The least time from an event that `stream` takes to when a close that
/// the event makes due comes due, past the closes due of what it holds: a
/// tumbling window's size, per key or not, since a window an event opens
/// ends that far past it; a session window's gap and a nanosecond, the
/// least a session an event opens or carries on closes past it. Zero for a
/// sliding window, one of whose windows can end just past an event, and
/// when time completes its pattern's matches (`absences`), whose deadlines
/// an event can bring closer.
pub(super) fn opens_after(stream: &StreamDefinition, absences: bool) -> Duration {
    if absences {
        return Duration::zero();
    }
    let session = |gap: Duration| {
        gap.checked_add(&Duration::nanoseconds(1))
            .unwrap_or(Duration::MAX)
    };
    match first_time_window(stream) {
        Some(RuntimeOp::Window(window)) => match window {
            WindowType::Tumbling(w) => w.duration(),
            WindowType::PartitionedTumbling(w) => w.duration(),
            WindowType::Session(w) => session(w.gap()),
            WindowType::PartitionedSession(w) => session(w.gap()),
            WindowType::Sliding(_)
            | WindowType::PartitionedSliding(_)
            | WindowType::Count(_)
            | WindowType::SlidingCount(_) => Duration::zero(),
        },
        _ => Duration::zero(),
    }
}

/// The earliest close `stream` has due ([`Engine::due_by`]): `windows`, the
/// one of its windows, or what time completes in its pattern by
/// `absences_at`.
#[inline(never)]
fn pattern_due(
    stream: &StreamDefinition,
    windows: Option<DateTime<Utc>>,
    absences_at: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    let absences = absences_at.and_then(|at| absence_due(stream, at));
    windows.into_iter().chain(absences).min()
}

/// The clock at which a close takes something from the first time window of
/// `stream`: its next window's end while it holds an event, or, per key,
/// the next key's ([`crate::window::Partitioned::next_close`]).
#[inline]
fn window_due(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    for op in &stream.operations {
        let RuntimeOp::Window(window) = op else {
            continue;
        };
        return match window {
            WindowType::Tumbling(w) => held(w),
            WindowType::Sliding(w) => held(w),
            WindowType::Session(w) => held(w),
            WindowType::PartitionedTumbling(w) => w.next_close(),
            WindowType::PartitionedSliding(w) => w.next_close(),
            WindowType::PartitionedSession(w) => w.next_close(),
            WindowType::Count(_) | WindowType::SlidingCount(_) => continue,
        };
    }
    None
}

/// The clock at which a close completes something in the pattern of
/// `stream` when time completes it by `at`: a nanosecond past its earliest
/// deadline, which a clock must pass. A wait that an event started with a
/// deadline the clock had passed already completes there too
/// ([`crate::sase::SaseEngine::complete_through`]). `None` when no deadline
/// is before `at`.
fn absence_due(stream: &StreamDefinition, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let sase = stream.sase_engine.as_ref()?;
    if !sase.may_end_runs_by(at) {
        return None;
    }
    let deadline = sase.earliest_deadline().filter(|deadline| *deadline < at)?;
    Some(time_range::add(deadline, Duration::nanoseconds(1)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// `Made` compares as the sum it stands for, worked out every time, at
    /// the first close, around it and at the ends of the clocks' range.
    #[test]
    fn made_compares_as_its_sum() {
        let nano = Duration::nanoseconds(1);
        let mid = DateTime::from_timestamp_nanos(1_700_000_000_000_000_000);
        let mut dues = vec![mid, DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC];
        for end in [time_range::FIRST, time_range::LAST] {
            dues.extend([end - nano, end, end + nano]);
        }
        let spans = [
            Duration::zero(),
            nano,
            Duration::milliseconds(10) - nano,
            Duration::days(1),
            Duration::MAX,
        ];
        for &due in &dues {
            for &span in &spans {
                let sum = time_range::add(due, span).max(due);
                let mut times = vec![sum, due];
                for at in [sum, due] {
                    times.extend([time_range::add(at, nano), time_range::add(at, -nano)]);
                }
                times.extend([DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC]);
                for &time in &times {
                    let mut made = Made {
                        due,
                        span,
                        at: None,
                    };
                    assert_eq!(made.after(time), sum > time, "{due} + {span} after {time}");
                    let mut made = Made {
                        due,
                        span,
                        at: None,
                    };
                    assert_eq!(
                        made.before(time),
                        sum < time,
                        "{due} + {span} before {time}"
                    );
                    assert_eq!(made.at(), sum);
                }
            }
        }
    }
}
