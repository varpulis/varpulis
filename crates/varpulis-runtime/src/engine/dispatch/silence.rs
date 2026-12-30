//! When events come, and how long a type has been silent.
//!
//! An event has a time, when it happened, and an arrival, when it came. A host
//! that knows the arrival gives it ([`Engine::process_batch_sync_at`]): when
//! its bus stored the message, say, so that a message read again, or hours
//! late, arrived when it did the first time.
//!
//! - Nothing happens after it has come: an event stamped later than its
//!   arrival is read at its arrival ([`Engine::hold_to`]).
//! - Silence is counted on arrivals. With an idle grace
//!   ([`Engine::set_idle_grace`]), a type has been silent since its last event
//!   came, and a type not read yet since the first event of any type did, up
//!   to the arrival of the event at hand, or to the time the host tells when
//!   nothing comes ([`Engine::tick_sync_at`]). So what silence closes depends
//!   on what came, and when, and on nothing else: neither on how fast the
//!   events are fed, nor on how often the host ticks, nor on a restart, since
//!   a snapshot keeps the arrivals.
//!
//! Where the host gives no arrival, an event arrives as it is fed, by the
//! host's own clock ([`HostClock`]), under an idle grace alone: without one, it
//! has none.

use std::time::Instant;

use chrono::{DateTime, TimeDelta, Utc};
use tracing::warn;
use varpulis_core::time_range;

use super::super::budget;
use super::super::error::EngineError;
use super::super::output::Output;
use super::Engine;
use crate::event::Event;
use crate::persistence::SilenceCheckpoint;

/// How far ahead of its arrival an event is stamped before it counts in
/// [`crate::engine::LossCounters::times_ahead`]: the clocks of two machines
/// drift apart by less.
const DRIFT: TimeDelta = TimeDelta::minutes(1);

/// When an input event came, or the time that a tick tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Arrival {
    pub(super) at: DateTime<Utc>,
    /// Whether the host says so. It is now otherwise, by [`HostClock`].
    pub(super) given: bool,
}

impl Arrival {
    /// `time`, no later than this arrival.
    #[inline]
    pub(super) fn hold(self, time: DateTime<Utc>) -> DateTime<Utc> {
        if time <= self.at {
            return time;
        }
        time.min(self.latest())
    }

    /// The latest time of an event that came then. The host's clock is behind
    /// the wall clock once the machine has slept or its clock was set forward,
    /// and an event stamped by a clock that is right may be after it.
    fn latest(self) -> DateTime<Utc> {
        if self.given {
            self.at
        } else {
            self.at.max(Utc::now())
        }
    }
}

/// What has come of an input event type, or first of any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Heard {
    /// The latest time read.
    latest: DateTime<Utc>,
    /// The latest arrival.
    arrival: Arrival,
}

impl Heard {
    /// Another event of the type, stamped `at`, came at `arrival`. One that
    /// came before the last, as a message that is read again does, leaves the
    /// silence as it is.
    fn hear(&mut self, at: DateTime<Utc>, arrival: Arrival) {
        self.latest = self.latest.max(at);
        self.arrival = if arrival.given && !self.arrival.given {
            arrival
        } else {
            Arrival {
                at: self.arrival.at.max(arrival.at),
                given: arrival.given,
            }
        };
    }

    /// Where the clock of the type stands at `now`, once it has been silent
    /// since before `past`, a grace earlier: at the latest time read, plus the
    /// silence beyond the grace, but no later than `past` where the host tells
    /// the time.
    fn silent_until(&mut self, now: Arrival, past: DateTime<Utc>) -> Option<DateTime<Utc>> {
        // Not given, it is when this process fed the event or took it from a
        // snapshot, which can be long after the time that the host tells: a
        // host that reads what came while it was down. The silence starts with
        // the first time told.
        if !self.arrival.given && now.at < self.arrival.at {
            self.arrival.at = now.at;
        }
        if past < self.arrival.at {
            return None;
        }
        let clock = time_range::add(self.latest, past - self.arrival.at);
        // An event that no arrival was given for can be stamped after the time
        // told. It can also be stamped after the host's own clock, and be right
        // ([`Arrival::latest`]).
        let told = now.given || self.arrival.given;
        Some(if told { clock.min(past) } else { clock })
    }

    /// For a snapshot, in nanoseconds since the epoch, when the host gave the
    /// arrival.
    fn saved(&self) -> Option<(i64, i64)> {
        let latest = time_range::nanos(self.latest);
        let arrival = time_range::nanos(self.arrival.at);
        self.arrival.given.then_some((latest, arrival))
    }

    const fn restored((latest_ns, arrival_ns): (i64, i64)) -> Self {
        Self {
            latest: DateTime::from_timestamp_nanos(latest_ns),
            arrival: Arrival {
                at: DateTime::from_timestamp_nanos(arrival_ns),
                given: true,
            },
        }
    }
}

/// The clock of a host that says of no event when it came: one reading of the
/// wall clock, then what an [`Instant`] has counted. A wall clock that is set,
/// back or forward, moves nothing.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HostClock {
    from: DateTime<Utc>,
    since: Instant,
}

impl HostClock {
    fn start() -> Self {
        Self {
            from: Utc::now(),
            since: Instant::now(),
        }
    }

    fn now(&self) -> DateTime<Utc> {
        time_range::add_std(self.from, self.since.elapsed())
    }
}

/// The silence of a snapshot, put back before the host has set an idle grace.
#[derive(Debug, Clone)]
pub(crate) struct SilenceKept {
    saved: SilenceCheckpoint,
    /// How many events the engine had read: it is of no use once one more is.
    events: u64,
}

impl Engine {
    /// [`Self::process_batch_sync`], for events that came at `arrival`, as
    /// their host knows it: when its bus stored them, say.
    ///
    /// An event stamped later than `arrival` is read at `arrival`: nothing
    /// happens after it has come. It counts in
    /// [`LossCounters::times_ahead`](super::super::LossCounters::times_ahead)
    /// when it is stamped more than a minute later. One with no usable time is
    /// placed at the latest time read of its type, else of any type, else at
    /// its arrival, and never after its arrival.
    ///
    /// With an idle grace set, silence is counted on the arrivals, and what it
    /// had closed by `arrival` closes before the events are read, as if the
    /// host had called [`Self::tick_sync_at`] with `arrival` just before. So
    /// the results are the same, whatever the number of ticks and however fast
    /// the events are fed. Events are given in the order they came: one that
    /// came before the last moves nothing back.
    ///
    /// The clock of the machine counts for nothing. An `arrival` outside the
    /// clocks' range (years 1677 to 2262) is none, and the events are read as
    /// [`Self::process_batch_sync`] reads them.
    pub fn process_batch_sync_at(
        &mut self,
        events: Vec<Event>,
        arrival: DateTime<Utc>,
    ) -> Result<(), EngineError> {
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        let given = Some(arrival).filter(|&at| time_range::holds(at));
        if let (Some(arrival), false) = (given, events.is_empty()) {
            let told = Arrival {
                at: arrival,
                given: true,
            };
            if self.advance_quiet_sources(told) {
                self.close_windows_sync()?;
            }
            self.moved.clear();
        }
        self.process(events, given)
    }

    /// [`Self::process_batch_sync_outputs`] for the events that the host's
    /// timers fired as it told them the time `now`. They are its own: none is
    /// ahead of its arrival. In a program whose events come with their
    /// arrivals, the type of each has been silent since `now`, and no other type
    /// moves on.
    #[doc(hidden)]
    pub fn process_fired_outputs(
        &mut self,
        events: Vec<Event>,
        now: DateTime<Utc>,
    ) -> Result<Vec<Output>, EngineError> {
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        self.collected_outputs.clear();
        let mut heard = self.source_seen.values();
        let arrivals_given = heard.any(|heard| heard.arrival.given);
        self.process(events, arrivals_given.then_some(now))?;
        Ok(self.take_outputs())
    }

    /// When an input event comes: at the time `given`, or now under an idle
    /// grace. `None` where nothing goes by it.
    #[inline]
    pub(super) fn arrival(&mut self, given: Option<DateTime<Utc>>) -> Option<Arrival> {
        match given {
            Some(at) => Some(Arrival { at, given: true }),
            None if self.idle_grace.is_some() => Some(self.host_now()),
            None => None,
        }
    }

    /// Now, on the host's own clock.
    #[inline(never)]
    pub(in super::super) fn host_now(&mut self) -> Arrival {
        let clock = self.host_clock.get_or_insert_with(HostClock::start);
        Arrival {
            at: clock.now(),
            given: false,
        }
    }

    /// Hold `event`, fed next, to when it comes ([`Self::hold_to`]): for a
    /// host that reads its time first.
    #[doc(hidden)]
    pub fn hold_to_arrival(&mut self, event: &mut Event, given: Option<DateTime<Utc>>) {
        if let Some(arrival) = self.arrival(given) {
            self.hold_to(event, arrival);
        }
    }

    /// Stamp `event`, which has no time and comes now: under an idle grace, by
    /// the clock that silence goes by.
    #[doc(hidden)]
    pub fn stamp_now(&mut self, event: &mut Event) {
        if let Some(arrival) = self.arrival(None) {
            event.timestamp = arrival.latest();
        }
    }

    /// Hold the time of `event` to its `arrival`. An event with no usable time,
    /// as one stamped outside the clocks' range has none, stands at its arrival
    /// until [`Engine::place`] places it. What a `timer()` fires is stamped by
    /// the host, when it is due, and stays there.
    pub(super) fn hold_to(&mut self, event: &mut Event, arrival: Arrival) {
        if Self::outside_the_clocks(event) {
            Self::mark_outside_the_clocks(event);
        }
        if event.time_unreadable() {
            event.timestamp = arrival.latest();
            return;
        }
        let at = arrival.hold(event.timestamp);
        if at == event.timestamp || (!arrival.given && self.is_timer_event(&event.event_type)) {
            return;
        }
        if event.timestamp - at > DRIFT {
            self.note_ahead(event, at);
        }
        event.timestamp = at;
    }

    /// Count `event`, which came at `arrival` and is stamped later. Its type is
    /// a text of the input: the log has it in quotes, escaped.
    #[cold]
    fn note_ahead(&mut self, event: &Event, arrival: DateTime<Utc>) {
        self.times_ahead += 1;
        if self.times_ahead.is_power_of_two() {
            warn!(
                event_type = ?event.event_type,
                time = %event.timestamp,
                %arrival,
                times_ahead = self.times_ahead,
                "an event is stamped after it came, and is read at its arrival: the clock of what \
                 stamped it is ahead, or the field is not when it happened"
            );
        }
    }

    /// `event`, whose type has a clock or not, came at `arrival`: the silence
    /// of its type starts again, and that of the types not read yet starts with
    /// the first event.
    pub(super) fn hear(&mut self, event: &Event, arrival: Arrival, has_clock: bool) {
        let heard = Heard {
            latest: event.timestamp,
            arrival,
        };
        // An arrival that the host gives takes the place of one it did not.
        let first = self.first_read.as_ref();
        if first.is_none_or(|first| arrival.given && !first.arrival.given) {
            self.first_read = Some(heard);
        }
        match self.source_seen.get_mut(&*event.event_type) {
            Some(last) => last.hear(event.timestamp, arrival),
            None if has_clock => {
                self.source_seen.insert(event.event_type.to_string(), heard);
            }
            None => {}
        }
    }

    /// For a live host: once an input event type has sent nothing for `grace`,
    /// its event time moves on with the time that goes by, less the grace
    /// (events still in flight may be that late), so the windows it feeds
    /// close even when it has nothing more to say. A brute force on a sparse
    /// source is then raised about a grace after its window ends, instead of
    /// whenever that source speaks again.
    ///
    /// A host that gives the arrival of each event
    /// ([`Self::process_batch_sync_at`]) tells the time that goes by with it,
    /// and with [`Self::tick_sync_at`] while nothing comes. For one that gives
    /// none, it is that of the machine: silence is counted on its clock, from
    /// when an event is fed, and an event stamped after that is read at the
    /// time it is fed.
    ///
    /// `None`, the default, judges a program in event time alone.
    pub fn set_idle_grace(&mut self, grace: Option<std::time::Duration>) {
        self.idle_grace = grace;
        if grace.is_none() {
            // The clock of the types not read yet goes back to none.
            if self.unread_clock.is_some() {
                self.end_runs_over();
            }
            self.forget_silence();
            self.first_behind.clear();
        } else if let Some(kept) = self.silence_kept.take() {
            if kept.events == self.events_processed {
                self.take_up_silence(&kept.saved);
            }
        }
        self.seed_quiet_sources();
    }

    /// The events that this program is fed fire its timers: the type of none is
    /// silent, since what it has to say comes with the next event.
    #[doc(hidden)]
    pub fn timers_go_by_events(&mut self) {
        let timers = self.get_timers().into_iter();
        self.never_silent = timers.map(|(_, _, event_type)| event_type).collect();
    }

    fn forget_silence(&mut self) {
        self.source_seen.clear();
        self.first_read = None;
        self.unread_clock = None;
    }

    /// Start counting silence from now for every type whose clock is known
    /// but whose last event is not (a snapshot without arrivals, a grace just
    /// set), and for the types not read yet, from the latest time read.
    fn seed_quiet_sources(&mut self) {
        let Some(arrival) = self.arrival(None) else {
            return;
        };
        for (source, clock) in &self.source_clocks {
            self.source_seen.entry(source.clone()).or_insert(Heard {
                latest: *clock,
                arrival,
            });
        }
        if self.first_read.is_none() {
            let latest = self.source_clocks.values().copied().max();
            self.first_read = latest.map(|latest| Heard { latest, arrival });
        }
    }

    /// Move the clock of every type that has been quiet past the grace to
    /// its latest event time plus the silence beyond the grace, as of `now`.
    /// Whether one moved that something can wait for. None goes back, where
    /// `now` is before the last.
    pub(in super::super) fn advance_quiet_sources(&mut self, now: Arrival) -> bool {
        let Some(grace) = self.idle_grace else {
            return false;
        };
        // Worked out once: each type is then judged by a comparison. A grace
        // longer than the calendar has room for lets no type go.
        let past = now.at.checked_sub_signed(time_range::delta(grace));
        let past = past.unwrap_or(DateTime::<Utc>::MIN_UTC);
        self.moved.clear();
        let mut any_moved = false;
        for (source, heard) in &mut self.source_seen {
            if self.never_silent.contains(source) {
                continue;
            }
            let Some(moved) = heard.silent_until(now, past) else {
                continue;
            };
            let was = self.source_clocks.get(source).copied();
            if was.is_none_or(|was| moved > was) {
                self.source_clocks.insert(source.clone(), moved);
                let was = was.unwrap_or(DateTime::<Utc>::MIN_UTC);
                self.moved.types.push((source.as_str().into(), was));
                any_moved = true;
            }
        }
        // A type not read yet has been quiet since the first event read.
        self.moved.unread = Some(self.unread_clock.unwrap_or(DateTime::<Utc>::MIN_UTC));
        let first = self.first_read.as_mut();
        let unread = first.and_then(|first| first.silent_until(now, past));
        // `None` is before any time.
        self.unread_clock = self.unread_clock.max(unread);
        any_moved || (self.unread_clock.is_some() && self.gate_shape().unread)
    }

    /// Close, as of `now`, the windows that time has closed while nothing
    /// arrived: with an idle grace set, a quiet type's event time has moved
    /// on (see [`Self::set_idle_grace`]). A live host calls it when it has
    /// had nothing to feed for a while; without a grace it only closes what
    /// the clocks already passed. What is emitted is collected like the
    /// output of a batch.
    ///
    /// `now` is on the clock of the arrivals ([`Self::process_batch_sync_at`]),
    /// or on the host's own when it gives none, and every event that came
    /// before it has been given: a type that has one left to give is silent
    /// until then. A `now` before the last, or before the last arrival, moves
    /// nothing back; one outside the clocks' range (years 1677 to 2262) moves
    /// nothing.
    pub fn tick_sync_at(&mut self, now: DateTime<Utc>) -> Result<(), EngineError> {
        let _running = self.enter();
        let _outside = budget::begin_input(None);
        let unread = self.unread_clock;
        let moved = time_range::holds(now) && {
            let told = Arrival {
                at: now,
                given: true,
            };
            self.advance_quiet_sources(told) || self.unread_clock > unread
        };
        self.close_windows_sync()?;
        if moved {
            self.let_go_of_the_passed();
        }
        Ok(())
    }

    /// The silence as it stands, for a snapshot: `None` without an idle grace,
    /// and where the host gave no arrival. The silence of such a host starts
    /// again with its next process: the time it was down is none of its
    /// sources', and what they sent then is still to be read.
    pub(in super::super) fn silence_checkpoint(&self) -> Option<SilenceCheckpoint> {
        self.idle_grace?;
        let types = self.source_seen.iter();
        let types = types.filter_map(|(source, heard)| Some((source.clone(), heard.saved()?)));
        let saved = SilenceCheckpoint {
            types: types.collect(),
            first: self.first_read.as_ref().and_then(Heard::saved),
            unread: self.unread_clock.map(time_range::nanos),
        };
        (!saved.types.is_empty() || saved.first.is_some()).then_some(saved)
    }

    /// The silence goes on as it stood in a snapshot, `saved`, or counts from
    /// now for what the snapshot does not say. With no idle grace set yet, it
    /// is kept for the grace that the host sets before it feeds an event.
    pub(in super::super) fn restore_silence(&mut self, saved: Option<&SilenceCheckpoint>) {
        self.forget_silence();
        self.silence_kept = None;
        if let Some(saved) = saved {
            if self.idle_grace.is_some() {
                self.take_up_silence(saved);
            } else {
                self.silence_kept = Some(Box::new(SilenceKept {
                    saved: saved.clone(),
                    events: self.events_processed,
                }));
            }
        }
        self.seed_quiet_sources();
    }

    /// The silence of the types that this program reads, as it stood.
    fn take_up_silence(&mut self, saved: &SilenceCheckpoint) {
        let types = saved.types.iter();
        self.source_seen = types
            .filter(|(source, _)| self.source_clocks.contains_key(*source))
            .map(|(source, at)| (source.clone(), Heard::restored(*at)))
            .collect();
        self.first_read = saved.first.map(Heard::restored);
        self.unread_clock = saved.unread.map(DateTime::from_timestamp_nanos);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sase::StepClocks;

    const GRACE: std::time::Duration = std::time::Duration::from_mins(1);

    /// An engine that is told no arrival, under a grace of a minute, on a
    /// machine whose wall clock was set since it started, or that has slept: the
    /// wall clock is so many hours ahead of the engine's own.
    fn engine(hours_ahead: i64) -> Engine {
        let program = varpulis_parser::parse(
            "pattern Open = Order as o -> NOT Payment
    within 10m

stream Unpaid = Open
    .emit(order: o.id)

stream Read = E
    .emit(n: n)
",
        )
        .unwrap();
        let mut engine = Engine::new_sync();
        engine.load(&program).unwrap();
        engine.set_idle_grace(Some(GRACE));
        let mut clock = HostClock::start();
        clock.from -= TimeDelta::hours(hours_ahead);
        engine.host_clock = Some(clock);
        engine
    }

    /// Each output, and how many seconds after `from` it is dated.
    fn given(engine: &mut Engine, from: DateTime<Utc>) -> Vec<(String, i64)> {
        let given = engine.take_outputs().into_iter().map(Output::into_event);
        let dated = given.map(|event| {
            let after = event.timestamp - from;
            (event.event_type.to_string(), after.num_seconds())
        });
        dated.collect()
    }

    /// Where the host says of no event when it came, an event that is ahead, or
    /// that has no time, is read now: by the engine's own clock, or by the wall
    /// clock where that is later. An event before then keeps its time.
    #[test]
    fn an_event_that_no_arrival_was_told_for_is_read_no_later_than_now() {
        let hours = TimeDelta::hours;
        let minute = TimeDelta::minutes(1);
        for (hours_ahead, now) in [(0, 0), (1, 0), (-1, 1)] {
            // How long after the wall clock's now an event is stamped, if it is,
            // and whether it keeps that time.
            for (stamped, keeps) in [
                (Some(hours(-24)), true),
                (Some(hours(now) - minute), true),
                (Some(hours(24)), false),
                (None, false),
            ] {
                for unreadable in [false, true] {
                    let mut engine = engine(hours_ahead);
                    let from = Utc::now();
                    let mut event = Event::new("E").with_field("n", 1i64);
                    match stamped {
                        Some(after) => event.timestamp = from + after,
                        None => engine.stamp_now(&mut event),
                    }
                    if unreadable {
                        event = event.with_field("@time_unreadable", true);
                    }
                    let stamp = event.timestamp;
                    engine.process_batch_sync(vec![event]).unwrap();
                    let read = engine.take_outputs().into_iter().map(Output::into_event);
                    let read: Vec<_> = read.map(|event| event.timestamp).collect();
                    let says = format!("{hours_ahead} h, {stamped:?}, {unreadable}: {read:?}");
                    let [read] = read[..] else { panic!("{says}") };
                    if keeps && !unreadable {
                        assert_eq!(read, stamp, "{says}");
                    } else {
                        assert!((read - from - hours(now)).abs() < minute, "{says}");
                    }
                    let ahead = u64::from(!unreadable && stamped == Some(hours(24)));
                    assert_eq!(engine.loss_counters().times_ahead, ahead, "{says}");
                }
            }
        }
    }

    /// Silence is counted on the engine's own clock, wherever the wall clock
    /// stands: what a type that has gone silent holds back comes a grace after
    /// its time, no sooner and no later.
    #[test]
    fn a_silence_that_no_arrival_was_told_for_goes_by_the_clock_of_the_engine() {
        for hours_ahead in [0, 1, -1] {
            let mut engine = engine(hours_ahead);
            let from = Utc::now();
            for (event_type, after) in [("Payment", -1), ("Order", 0)] {
                let event = Event::new(event_type).with_field("id", 7i64);
                let event = event.with_timestamp(from + TimeDelta::seconds(after));
                engine.process_batch_sync(vec![event]).unwrap();
            }
            for (gone_by, comes) in [(0, false), (630, false), (60, true)] {
                let clock = engine.host_clock.as_mut().unwrap();
                clock.from += TimeDelta::seconds(gone_by);
                engine.flush_watermark_sync().unwrap();
                let expected = comes.then(|| ("Unpaid".to_string(), 600));
                let given = given(&mut engine, from);
                assert_eq!(
                    given,
                    Vec::from_iter(expected),
                    "{hours_ahead} h, {gone_by} s"
                );
            }
        }
    }

    /// A silence that began with a time told takes no clock past the engine's
    /// own, less the grace, whatever the type was stamped before it.
    #[test]
    fn a_silence_that_began_with_a_time_told_ends_a_grace_before_now() {
        let mut engine = engine(0);
        let from = Utc::now();
        for (event_type, stamped, came) in [
            ("Payment", -60, None),
            ("Payment", -120, Some(-120)),
            ("Order", -5, Some(-5)),
        ] {
            let at = |minutes| from + TimeDelta::minutes(minutes);
            let event = Event::new(event_type).with_field("id", 7i64);
            let event = vec![event.with_timestamp(at(stamped))];
            match came {
                Some(came) => engine.process_batch_sync_at(event, at(came)).unwrap(),
                None => engine.process_batch_sync(event).unwrap(),
            }
        }
        // The order has five minutes left.
        engine.flush_watermark_sync().unwrap();
        assert_eq!(given(&mut engine, from), []);
    }

    /// A time outside the range of the clocks tells nothing: a tick moves no
    /// clock, and an event is read as if no arrival was told for it.
    #[test]
    fn a_time_outside_the_range_of_the_clocks_tells_nothing() {
        let from = DateTime::from_timestamp(1_764_583_200, 0).unwrap();
        let event = |event_type: &str| {
            let event = Event::new(event_type).with_field("id", 7i64);
            vec![event.with_timestamp(from)]
        };
        for out in [DateTime::<Utc>::MAX_UTC, DateTime::<Utc>::MIN_UTC] {
            let mut engine = engine(0);
            engine.process_batch_sync_at(event("Order"), from).unwrap();
            engine.tick_sync_at(out).unwrap();
            assert_eq!(given(&mut engine, from), []);
            let told = from + TimeDelta::seconds(661);
            engine.tick_sync_at(told).unwrap();
            assert_eq!(given(&mut engine, from), [("Unpaid".to_string(), 600)]);
            // Without a grace, an event that no arrival is told for keeps its time.
            engine.set_idle_grace(None);
            engine.process_batch_sync_at(event("E"), out).unwrap();
            assert_eq!(given(&mut engine, from), [("Read".to_string(), 0)]);
            assert_eq!(engine.loss_counters().times_ahead, 0);
        }
    }

    /// What a sequence has read ahead of the sources before goes at the tick that
    /// moves their clocks past it, whether they have sent something or nothing, and
    /// whether a step takes it or an absence at the end forbids it.
    #[test]
    fn a_tick_lets_go_of_what_its_silent_sources_have_passed() {
        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
        for (last, first_read) in [("B", true), ("B", false), ("NOT B", true), ("NOT B", false)] {
            let program = format!(
                "pattern Pair = A as a -> {last} within 1h

stream Paired = Pair
    .emit(a: a.n)
"
            );
            let program = varpulis_parser::parse(&program).unwrap();
            let mut engine = Engine::new_sync();
            engine.load(&program).unwrap();
            engine.set_idle_grace(Some(GRACE));
            let first = first_read.then_some(("A", 0));
            let read = first.into_iter().chain((1..=10).map(|secs| ("B", secs)));
            for (ty, secs) in read {
                let mut event = Event::new(ty);
                event.timestamp = at(secs);
                engine.process_batch_sync_at(vec![event], at(secs)).unwrap();
            }
            let held = |engine: &Engine| {
                let sase = engine.streams["Paired"].sase_engine.as_ref().unwrap();
                let held = sase.read_ahead(&StepClocks::new(&|_| None));
                held.map_or(0, |held| held.events.len())
            };
            assert_eq!(held(&engine), 10);
            for (tick, left) in [(60, 10), (65, 5), (65, 5), (70, 0)] {
                engine.tick_sync_at(at(tick)).unwrap();
                assert_eq!(held(&engine), left, "at {tick}, {last}, {first_read}");
            }
        }
    }
}
