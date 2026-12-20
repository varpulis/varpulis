//! The order in which one pass closes what the clocks have passed.
//!
//! A pass closes, in every stream that holds a time window or an absence,
//! what the clocks of the types feeding it have passed: after an event, at
//! a watermark a host gives, at an idle tick, and at the end of the input.
//! One pass can close the windows of several streams: when one type feeds
//! them all, when the clock jumps, when the end of the input releases a
//! quiet type. It takes their closes in one order:
//!
//! - the earliest last instant first, an absence at its deadline, the time
//!   its match carries;
//! - at one instant, upstream first, in close order
//!   ([`Engine::window_close_order`]); within a stream, its absences before
//!   its windows, and its windows by key;
//! - what a close gives runs through the streams below before the next
//!   close, so each stream below, and the output, take what the pass gives
//!   in that order;
//! - a close that what a stream above gave makes due takes its place in the
//!   order then, never before the close that made it due.
//!
//! So the pass gives the results of `.aggregate()`s and the matches of
//! absences in time order, but for two things that come after their time.
//! The absences that a later result makes due come right after that result,
//! in time order, before the windows that wait for them; at the end of the
//! input, before that result reaches any stream
//! ([`Engine::complete_passed`]), unless what the streams above the pattern
//! still have due holds them back. A window whose events go on gives them
//! at their own times when it closes, and what they start or feed comes
//! then. Within the pass, a stream below two windowed streams, a join, a
//! sequence or an absence, takes their results as it would take the same
//! results fed in time order after what the earlier passes gave it, but for
//! those two things. A result behind the clock its type has reached is
//! late, and the stream judges it as it judges a late input event.
//!
//! The clocks a pass closes on do not change, nor which windows it closes,
//! nor the time a result carries. Each stream closes on its own close times
//! ([`Engine::close_times`]); a close takes a stream's windows and pattern
//! no further than the order lets it, and no further than what the streams
//! above still have due can reach it ([`Engine::step_reach`], and [`reach`]
//! in the sweep), so nothing those give comes behind the clock it leaves.
//! At the end of the pass every stream stands at its close times, as when
//! the streams closed one after another.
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
//! pass, its open window's start ([`Engine::held_from`]). A stream below an
//! absence waits for a wait whose deadline it would pass, while a stream
//! whose results can complete the wait, on its forbidden side or above it,
//! still has a close due in the pass ([`WindowCloser::completers`]). At the
//! end of the input, every stream whose results reach the pattern can
//! complete it: what the pattern reads there takes its release past the
//! deadline ([`Engine::close_times`]). A result that passes a deadline there
//! completes the wait before it reaches any stream, the waits of several
//! patterns in the order of their deadlines, each no further than what the
//! streams above its pattern still have due can reach it
//! ([`Engine::end_reach`]): the streams below a pattern read its matches and
//! the results they share with it in time order, but where a stream above
//! holds a wait back.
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
//! A wait that an event behind its pattern's own clock starts can have a
//! deadline that clock has passed already. A pass completes it once the
//! clocks of the types its stream reads have passed its deadline, and
//! gives the match at its place, as any other: the pattern completes what
//! a clock has passed without taking its own clock back
//! ([`crate::sase::SaseEngine::complete_through`]). Until then, the next
//! event the pattern takes completes it, in the cleanup that event starts
//! with, as every wait the pattern's clock has passed, and the end of the
//! input at the latest. An input event gives that match in its call. In a
//! pass, the pattern holds a match that a result so completes, dated after
//! that result, while the pass runs
//! ([`crate::sase::SaseEngine::set_in_pass`]): the match counts among the
//! closes due, and the pass gives it at its deadline, or before the first
//! result it gives the pattern past that deadline. The pass gives every
//! match it holds before it ends.
//!
//! The sweep of session windows (`Engine::flush_expired_sessions`) takes
//! the sessions of several streams in the same order, by the wall clock.

use std::cmp::Ordering;

use chrono::{DateTime, Duration, Utc};
use varpulis_core::time_range;

use super::super::types::{RuntimeOp, StreamDefinition, WindowType};
use super::gate::{first_time_window, held, move_window_clock, next_close};
use super::{before, Ahead, CloseAt, CloseTimes, Engine, PassHold, WindowCloser};
use crate::event::SharedEvent;

/// Where each stream of a pass stands, by its place in close order.
pub(super) struct PassOrder {
    /// Its close times ([`Engine::close_times`]): `None` when none of the
    /// types feeding it has been read.
    times: Vec<Option<CloseTimes>>,
    /// The times a step may take it to: its close times, no later than
    /// what the streams above it have due can reach it ([`reach`]).
    capped: Vec<Option<CloseTimes>>,
    /// How far what the streams above it have due lets a step take it
    /// ([`Engine::step_reach`]): the matches its pattern holds go no
    /// further. `None` when nothing holds it back.
    reach: Vec<Option<DateTime<Utc>>>,
    /// The clock at which its earliest close by `capped` comes due
    /// ([`Engine::due_by`]); empty when the closes need no order.
    due: Vec<Option<DateTime<Utc>>>,
    /// The pass is the end of the input, which releases a pattern to the
    /// latest time it has read ([`Engine::close_times`]): what any stream
    /// above it gives can complete its waits, not only what reaches it as a
    /// type that holds its deadlines back ([`Engine::step_reach`]).
    end: bool,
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
    /// The matches its pattern holds that are dated before it go
    /// ([`crate::sase::SaseEngine::take_held_before`]).
    pub(super) held_at: DateTime<Utc>,
}

impl PassOrder {
    /// The next step ([`next_due`]), with the times it closes through.
    pub(super) fn next_step(&self, order: &[WindowCloser]) -> Option<PassStep> {
        let (idx, through) = next_due(order, &self.due)?;
        let (windows_at, absences_at) = self.capped.get(idx).copied().flatten()?;
        let reach = self.reach.get(idx).copied().flatten();
        Some(PassStep {
            idx,
            windows_at: windows_at.min(through),
            absences_at: absences_at.map(|at| at.min(through)),
            held_at: reach.map_or(through, |reach| reach.min(through)),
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

/// How far a step may take the stream of `closer` while the streams above
/// it have closes `due`: no later than the earliest time what those closes
/// give can reach it at, the last instant of each less how far before it
/// what it gives can reach this stream ([`WindowCloser::above`]). `None`
/// when none of them has anything due.
pub(super) fn reach(closer: &WindowCloser, due: &[Option<DateTime<Utc>>]) -> Option<DateTime<Utc>> {
    closer
        .above
        .iter()
        .filter_map(|&(above, behind)| {
            let due = due.get(above).copied().flatten()?;
            Some(behind.map_or(DateTime::<Utc>::MIN_UTC, |behind| {
                before(time_range::just_before(due), behind)
            }))
        })
        .min()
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
                _ => self.due_by(closer, times, None),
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
            let holding = self.pass_hold == PassHold::On;
            due = pattern_due(stream, due, absences_at, holding.then_some(None));
        }
        if let Some(due) = due {
            return Settle::Due(due);
        }
        if absences_at.is_some() {
            return Settle::Close(Self::collect_absences(stream, absences_at, wm));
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
            reach: vec![None; order.len()],
            due: vec![None; order.len()],
            end: at == CloseAt::EndOfInput,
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
            // Only a pattern above, which holds its clock back, and the
            // types its own pattern reads move a stream's close times in a
            // pass: the clocks of the types feeding it do not move.
            if closer.absences || !closer.held_by.is_empty() {
                pass.times[below] = self.close_times::<true>(closer, at);
            }
            self.work_out_due(order, pass, below);
        }
        true
    }

    /// At the end of the input, how far the streams above the stream at
    /// `idx` in close order let its pattern complete as the pass stands
    /// ([`Engine::step_reach`]): no later than what they still have due can
    /// reach it at. `None` when nothing holds it back. Only the streams
    /// above it count, and the streams above each of them are among them
    /// ([`WindowCloser::above`]).
    pub(super) fn end_reach(
        &mut self,
        order: &[WindowCloser],
        idx: usize,
    ) -> Option<DateTime<Utc>> {
        let mut above: smallvec::SmallVec<[usize; 8]> = order[idx]
            .above
            .iter()
            .map(|&(above, _)| above)
            .filter(|&above| above < idx)
            .collect();
        if above.is_empty() && order[idx].held_at.is_empty() {
            return None;
        }
        above.sort_unstable();
        above.dedup();
        let mut pass = PassOrder {
            times: vec![None; idx],
            capped: vec![None; idx],
            reach: vec![None; idx],
            due: vec![None; idx],
            end: true,
        };
        for &at in &above {
            pass.times[at] = self.close_times::<true>(&order[at], CloseAt::EndOfInput);
        }
        for &at in &above {
            self.work_out_due(order, &mut pass, at);
        }
        self.step_reach(order, &pass, idx)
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
        pass.reach[idx] = cap;
        pass.due[idx] = capped.and_then(|times| self.due_by(closer, times, cap));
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
    /// - A pattern above completes a wait at its deadline, and the result
    ///   that completes it can come later in the pass: while a stream whose
    ///   results can complete it has a close due
    ///   ([`WindowCloser::completers`]; at the end of the input, every
    ///   stream whose results reach the pattern, [`PassOrder::end`]), no
    ///   later than the pattern's earliest deadline, as far behind it as the
    ///   pattern holds the stream's clock.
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
        for &(pattern, behind) in &closer.held_at {
            let completing = if pass.end {
                order[pattern].above.iter().any(|&(c, _)| due(c).is_some())
            } else {
                order[pattern].completers.iter().any(|&c| due(c).is_some())
            };
            if !completing {
                continue;
            }
            let deadline = self
                .streams
                .get(&order[pattern].stream)
                .and_then(|stream| stream.sase_engine.as_ref())
                .and_then(|sase| sase.earliest_deadline());
            if let Some(deadline) = deadline {
                cap(before(deadline, behind));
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
    /// due: its first time window's next window, or the next key whose
    /// window it closes or drops; or a nanosecond past the earliest
    /// deadline of its pattern, when time completes it; or a nanosecond
    /// past the earliest match its pattern holds in a pass, by `held_by`
    /// when given ([`held_due`]). `None` when nothing is due.
    #[inline]
    fn due_by(
        &self,
        closer: &WindowCloser,
        (wm, absences_at): CloseTimes,
        held_by: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let stream = self.streams.get(&closer.stream)?;
        let mut due = closer
            .windows
            .then(|| window_due(stream))
            .flatten()
            .filter(|due| *due <= wm);
        if closer.absences {
            let holding = self.pass_hold == PassHold::On;
            due = pattern_due(stream, due, absences_at, holding.then_some(held_by));
        }
        due
    }

    /// The clock at which the sweep takes the next session of the stream of
    /// `closer` that the wall clock `now` has expired; for sessions per
    /// key, the next key past `after`, where the sweep's last step of the
    /// stream stopped, which may hold a window that holds nothing.
    /// `None` when nothing is due.
    #[cfg(feature = "async-runtime")]
    pub(super) fn session_due(
        &self,
        closer: &WindowCloser,
        now: DateTime<Utc>,
        after: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        let stream = self.streams.get(&closer.stream)?;
        let due = stream.operations.iter().find_map(|op| match op {
            RuntimeOp::Window(WindowType::Session(w)) => Some(held(w)),
            RuntimeOp::Window(WindowType::PartitionedSession(w)) => Some(w.next_close_after(after)),
            _ => None,
        })?;
        due.filter(|due| *due <= now)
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
/// one of its windows, or one of its pattern's: what time completes by
/// `absences_at`, and, while the pass holds what it gives the pattern
/// (`held` is `Some`), the earliest match it holds, if it comes no later
/// than the time `held` carries, when it carries one.
#[allow(clippy::option_option)] // whether the pass holds, and the time it holds to if any
#[inline(never)]
fn pattern_due(
    stream: &StreamDefinition,
    windows: Option<DateTime<Utc>>,
    absences_at: Option<DateTime<Utc>>,
    held: Option<Option<DateTime<Utc>>>,
) -> Option<DateTime<Utc>> {
    let due = earliest(windows, absences_at.and_then(|at| absence_due(stream, at)));
    match held {
        Some(by) => {
            let held = held_due(stream).filter(|due| by.is_none_or(|by| *due <= by));
            earliest(due, held)
        }
        None => due,
    }
}

/// The earlier of two times, either of which may be missing.
fn earliest(a: Option<DateTime<Utc>>, b: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, None) => a,
        (None, b) => b,
    }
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
/// deadline, which a clock must pass. A wait that an event behind the
/// pattern's own clock started, whose deadline that clock has passed
/// already, completes there too ([`crate::sase::SaseEngine::complete_through`]).
/// `None` when no deadline is before `at`.
fn absence_due(stream: &StreamDefinition, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let sase = stream.sase_engine.as_ref()?;
    if !sase.may_end_runs_by(at) {
        return None;
    }
    let deadline = sase.earliest_deadline().filter(|deadline| *deadline < at)?;
    Some(time_range::add(deadline, Duration::nanoseconds(1)))
}

/// The clock at which a pass gives the earliest match the pattern of
/// `stream` holds ([`crate::sase::SaseEngine::set_in_pass`]): a nanosecond
/// past its time, as a match time completes there. The match is complete
/// already, so the stream's close times do not hold it back. `None` when
/// the pattern holds none.
pub(super) fn held_due(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    let held = stream.sase_engine.as_ref()?.earliest_held()?;
    Some(time_range::add(held, Duration::nanoseconds(1)))
}

/// A nanosecond past the latest match the pattern of `stream` holds in a
/// pass: a close through it gives them all. `None` when it holds none.
pub(super) fn held_through(stream: &StreamDefinition) -> Option<DateTime<Utc>> {
    let held = stream.sase_engine.as_ref()?.latest_held()?;
    Some(time_range::add(held, Duration::nanoseconds(1)))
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
