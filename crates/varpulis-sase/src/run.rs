//! Active pattern run (partial match in progress)

use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::{time_range, Value};

use super::advance::{OrLeft, OrsLeft};
use super::and_op::AndState;
use super::event_parts::EventParts;
use super::fingerprint::Fingerprint;
use super::kleene::{KleeneCapture, KleeneLimits};
use super::negation::NegationConstraint;
use super::nfa::Nfa;
use super::types::{SharedEvent, StackEntry, TimeSemantics};
use crate::ahead::When;
use crate::clock::Timestamp;
use crate::ExprEvaluator;

/// An active pattern run (partial match in progress)
#[derive(Debug, Clone)]
pub struct Run {
    /// Current NFA state
    pub current_state: usize,
    /// The events the run took, in the order it took them, but for those a
    /// closure took past the ones it lists ([`KleeneCapture`])
    pub stack: Vec<StackEntry>,
    /// The last event each step took, by alias (Arc for efficient sharing)
    pub captured: FxHashMap<String, SharedEvent>,
    /// When this run started (wall-clock time for metrics)
    pub started_at: Timestamp,
    /// Deadline for completion (from WITHIN) - wall-clock time (legacy)
    pub deadline: Option<Timestamp>,
    /// Event timestamp when this run started (for event-time processing)
    pub event_time_started_at: Option<DateTime<Utc>>,
    /// Deadline in event-time (for watermark-based timeout): the run's
    /// start plus [`Run::event_time_within`], held to the range of the
    /// engine's clocks ([`varpulis_core::time_range`]). Past their last
    /// instant it is that instant, which no time read is after, so the run
    /// does not expire.
    pub event_time_deadline: Option<DateTime<Utc>>,
    /// The event-time WITHIN the deadline was set from. An event stamped
    /// before the run's start moves the start, and the deadline with it;
    /// a deadline held at the clocks' last instant no longer gives the
    /// WITHIN back, so it is kept. A run restored from a checkpoint written
    /// without it takes the span from its start to its deadline
    /// ([`Run::event_time_span`]).
    pub event_time_within: Option<Duration>,
    /// The value of the partition-by field
    pub partition_key: Option<Value>,
    /// Is this run invalidated by negation?
    pub invalidated: bool,
    /// Waiting for the first point of a trend whose anchor step follows an absence: an event
    /// that the absence forbids has come since the step before it. No later event completes
    /// the anchor step for the run, which keeps the anchor that it has.
    pub base_stays: bool,
    /// At a trend, or waiting for one: an event of its group came past its `within`, and the
    /// step that it waits for can still come. It is of its group no more, and among
    /// [`crate::SaseEngine::kept_runs`], whatever the pattern's clock says.
    pub aside: bool,
    /// NEG-01: Pending negation constraints that must be confirmed
    pub pending_negations: Vec<NegationConstraint>,
    /// AND-01: State tracking for AND operator (if in an AND state). Boxed,
    /// as the capture below: most runs have neither, and a run is moved whole.
    pub and_state: Option<Box<AndState>>,
    /// What its closures took, however many: a run is not one per subset.
    pub kleene_capture: Option<Box<KleeneCapture>>,
    /// Creation order, unique in the process. The matches one event
    /// completes are emitted in this order, whichever structure held the
    /// runs (the visited list or the predicate index), so the order does
    /// not depend on how runs were stored. A run cut from another, for events of a
    /// closure that wait on, comes right after it.
    pub seq: u64,
    /// The `or` families this run belongs to, innermost last (see
    /// [`crate::nfa::OrGroup`]). Empty unless the run is following an `or`
    /// whose alternatives it forked into.
    pub or_families: Vec<OrFamily>,
    /// The time of the latest event the run has taken whose time was read:
    /// under event time an event stamped before it is hidden from the run
    /// ([`Run::hides`]). An event with no usable time does not move it, as
    /// it moves no clock. A run restored from a checkpoint written before
    /// it was kept takes the latest time of its events.
    pub latest_event_time: Option<DateTime<Utc>>,
    /// The place of that event among those that the pattern has read
    /// ([`Arrival::place`]), the greatest of those of its time: a run that a late event
    /// moves on goes on after it.
    pub latest_event_place: u64,
    /// The time of the earliest event the run has taken whose time was
    /// read: a `.not()` clause does not cancel the run for an event stamped
    /// before it ([`Run::began_after`]). Kept as the latest is.
    pub earliest_event_time: Option<DateTime<Utc>>,
    /// The time of the latest event a `.not()` clause forbids that the run
    /// let pass for being stamped before its earliest event
    /// ([`Run::let_pass`]). The operands of an `and` that starts the
    /// pattern come in any order: should the run take one stamped at or
    /// before it, that event is inside the run after all, and the run is
    /// cancelled.
    pub forbidden_let_pass: Option<DateTime<Utc>>,
    /// The time from which the run watches the absences it waits out
    /// ([`Run::pending_negations`]): its latest event's time when it began
    /// to watch them, the first event of the closure for an absence after a
    /// closure (`A -> all X -> NOT B -> C`). A forbidden event the run
    /// hides is inside them when stamped at or after it. Where it watches
    /// what ends the closure to come alone, after a closure with an end of
    /// its own, the time of the event that ended that one.
    pub absences_from: Option<DateTime<Utc>>,
    /// At a trend, or waiting for it: the fingerprint of the run's group,
    /// once an event has asked for it. A checkpoint does not keep it.
    pub fingerprint: Fingerprint,
    /// The furthest behind the clock of its own type that an event of the run
    /// came ([`Arrival::late`]), one that waits in an `and` too. What else the
    /// run needs can come as far behind, so it is over that much later than its
    /// deadline says. Which events it takes, and the date of a match that time
    /// completes, stay those of its deadline. Zero for a run restored from a
    /// checkpoint written without it.
    pub late: Duration,
}

/// How the event at hand comes to the runs.
#[derive(Debug, Clone, Copy)]
pub struct Arrival {
    /// The wall-clock time.
    pub now: Timestamp,
    /// How far the clock of the event's type was past its time as it was read
    /// ([`crate::StepClocks::late_by`]).
    pub late: Duration,
    /// Its place among the events that the pattern has read, where it holds some of
    /// them: of two events of one time, the one with the greater comes after the other.
    pub place: u64,
}

impl Arrival {
    /// The place of an event that comes after all that was read at its time.
    const LAST: u64 = u64::MAX;

    /// That of an event that comes behind no other, at this moment.
    pub fn in_time() -> Self {
        Self {
            now: Timestamp::now(),
            late: Duration::ZERO,
            place: Self::LAST,
        }
    }
}

/// What a run counts for among the deadlines ([`Run::held`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) state: usize,
    pub(crate) deadline: Option<DateTime<Utc>>,
    pub(crate) late: Duration,
}

/// A run's place in the family of runs following one `or`.
///
/// The family is the run before the `or` and the copies it forked into
/// alternatives (see [`crate::nfa::OrGroup`]). The first of them to leave
/// the `or` ends the others, but those that go another way through the same
/// alternative ([`Self::way`]). A copy in an alternative that starts with an
/// `or` of its own has a place in each of the two, under one number: the
/// run before them has one in the outer `or` alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrFamily {
    /// Index of the `or` in [`crate::nfa::Nfa::or_groups`].
    pub group: usize,
    /// Shared by the members of the family; with the `or`, unique in the
    /// process.
    pub family: u64,
    /// The alternatives (their first state) this run has forked into and
    /// leaves to the copy that took them. Only the run before the `or` has
    /// any.
    pub forked: Vec<usize>,
    /// Where the alternative this run follows starts, as a position in
    /// [`crate::nfa::OrGroup::entries`] (source order). When members leave
    /// the `or` on the same event, the lowest wins: the leftmost
    /// alternative. Meaningless for the run before the `or`.
    pub rank: usize,
    /// Which way through its alternative this run goes: 0 for the run that started it, a
    /// number of its own for a copy of it that has a match of its own there, made by a step
    /// after `each`, or for the events of a closure that wait apart from the others. Of one
    /// way, the first to leave the `or` ends the others.
    pub way: u64,
}

/// Source of [`Run::seq`].
static NEXT_RUN_SEQ: AtomicU64 = AtomicU64::new(0);

/// Source of [`OrFamily::family`] and of [`OrFamily::way`]. No way is 0.
static NEXT_OR_FAMILY: AtomicU64 = AtomicU64::new(1);

impl OrFamily {
    /// A number that no family has had yet, nor a way.
    pub fn next_id() -> u64 {
        NEXT_OR_FAMILY.fetch_add(1, Ordering::Relaxed)
    }

    /// After a restore: ids handed out from now on are past `id`, which a
    /// restored run carries.
    pub fn reserve_past(id: u64) {
        NEXT_OR_FAMILY.fetch_max(id.saturating_add(1), Ordering::Relaxed);
    }

    /// The run numbered `seq` leaves the `or` from this place in it.
    pub(crate) const fn left_by(&self, seq: u64) -> OrLeft {
        OrLeft {
            family: self.family,
            group: self.group,
            seq,
            rank: self.rank,
            way: self.way,
        }
    }

    /// Whether this `or` is over for the member, by those that have `left` it: all but
    /// one that went another way through the alternative that the member follows. The run
    /// before the `or`, which has forked into some, follows none.
    ///
    /// For one `event` of its closure, by those that held it. What an absence before the
    /// `or` has forbidden to an event in a copy it has forbidden to it in the run before.
    pub(crate) fn is_left(&self, left: &OrsLeft, event: Option<&SharedEvent>) -> bool {
        let event = event.filter(|_| self.forked.is_empty());
        let left = left.of_the_or(self.family, self.group, event);
        if self.forked.is_empty() {
            self.left_by(0).is_over(left)
        } else {
            !left.is_empty()
        }
    }
}

impl Run {
    /// This copy of a run has a match of its own, as it has where no `or` is: in an
    /// alternative of an `or`, neither ends the other ([`OrFamily::way`]).
    pub(crate) fn go_its_own_way(&mut self) {
        if !self.or_families.is_empty() {
            let way = OrFamily::next_id();
            self.or_families.iter_mut().for_each(|m| m.way = way);
        }
    }

    /// Other members of the run's families left the `or`s of `left`. The run
    /// ends if it is in one of them, or goes on for the events of its closure that they
    /// had let go. Before an `or` whose alternative starts
    /// with one, it starts no more alternatives of that one, and ends once
    /// none is open to it.
    pub(crate) fn others_left(&mut self, nfa: &Nfa, left: &OrsLeft) {
        let is_left = |m: &OrFamily| !left.of_the_or(m.family, m.group, None).is_empty();
        if left.one_had_let_go() && self.or_families.iter().any(is_left) {
            let families = std::mem::take(&mut self.or_families);
            self.goes_on_without(nfa, |event| families.iter().any(|m| m.is_left(left, event)));
            self.or_families = families;
        } else {
            self.invalidated |= self.or_families.iter().any(|m| m.is_left(left, None));
        }
        if self.invalidated {
            return;
        }
        for m in (self.or_families.iter_mut()).filter(|m| !m.forked.is_empty()) {
            for inner in left.of(m.family) {
                let closed = &nfa.or_groups[inner.group].entries;
                m.forked.retain(|e| !closed.contains(e));
                m.forked.extend(closed);
                let all = &nfa.or_groups[m.group].entries;
                self.invalidated |= m.forked.len() == all.len();
            }
        }
    }

    /// The events of the run's closure that are `over` wait no more, where each has a match
    /// of its own, and the run ends once none waits. Any other run ends whole if it is `over`.
    #[inline(never)]
    pub(crate) fn goes_on_without(
        &mut self,
        nfa: &Nfa,
        over: impl Fn(Option<&SharedEvent>) -> bool,
    ) {
        let mut ends = over(None);
        if let Some(waited) = nfa.waited_in(self).filter(|waited| waited.each) {
            let waiting = waited.waiting(self).filter(|(_, event)| over(Some(event)));
            let places: Vec<u32> = waiting.map(|(place, _)| place).collect();
            waited.let_go(self, &places);
            ends = (ends || !places.is_empty()) && !waited.one_waits(self);
        }
        self.invalidated |= ends;
    }
}

impl Default for Run {
    fn default() -> Self {
        Self {
            current_state: 0,
            stack: Vec::new(),
            captured: FxHashMap::default(),
            started_at: Timestamp::now(),
            deadline: None,
            event_time_started_at: None,
            event_time_deadline: None,
            event_time_within: None,
            partition_key: None,
            invalidated: false,
            base_stays: false,
            aside: false,
            pending_negations: Vec::new(),
            and_state: None,
            kleene_capture: None,
            seq: Self::next_seq(),
            or_families: Vec::new(),
            latest_event_time: None,
            latest_event_place: 0,
            earliest_event_time: None,
            forbidden_let_pass: None,
            absences_from: None,
            fingerprint: Fingerprint::default(),
            late: Duration::ZERO,
        }
    }
}

impl Run {
    /// A creation number later than every run made so far. A restore takes
    /// one per run, in checkpoint order, which keeps the runs' relative order.
    pub fn next_seq() -> u64 {
        Self::next_seqs(1)
    }

    /// The first of `n` creation numbers in a row, each later than every run made so
    /// far: for a run and those that can be cut from it
    /// ([`super::each::Waited::for_the_others`]).
    pub(crate) fn next_seqs(n: u32) -> u64 {
        NEXT_RUN_SEQ.fetch_add(u64::from(n.max(1)), Ordering::Relaxed)
    }

    /// Create a new run starting at the given NFA state.
    pub fn new(start_state: usize) -> Self {
        Self {
            current_state: start_state,
            stack: Vec::new(),
            captured: FxHashMap::default(),
            started_at: Timestamp::now(),
            deadline: None,
            event_time_started_at: None,
            event_time_deadline: None,
            event_time_within: None,
            partition_key: None,
            invalidated: false,
            base_stays: false,
            aside: false,
            pending_negations: Vec::new(),
            and_state: None,
            kleene_capture: None,
            seq: Self::next_seq(),
            or_families: Vec::new(),
            latest_event_time: None,
            latest_event_place: 0,
            earliest_event_time: None,
            forbidden_let_pass: None,
            absences_from: None,
            fingerprint: Fingerprint::default(),
            late: Duration::ZERO,
        }
    }

    /// Whether an event stamped `event_ts` is hidden from this run, under
    /// event time (H45): it is stamped before the latest event the run has
    /// taken, so in time it does not come after that event. Offered to the
    /// run, it would extend it backwards in time, break its contiguity,
    /// cancel it as an absence it is not inside, and pass its `within` with
    /// a negative distance. It may still open a run, and be taken by a run
    /// whose latest event is not later than it. An event at the same time is
    /// not hidden: arrival order decides between the two. The caller asks
    /// only for an event whose time was read: one placed at a guessed time
    /// is taken in the order it arrives.
    ///
    /// Inside an `and`, whose events come in any order, the bound is the
    /// latest event the run took before the `and`, or the event that opened
    /// the run there (`AndState::after`).
    #[inline]
    pub fn hides(&self, event_ts: DateTime<Utc>) -> bool {
        let latest = match &self.and_state {
            Some(and) => and.after,
            None => self.latest_event_time,
        };
        latest.is_some_and(|t| event_ts < t)
    }

    /// The events that it has in its `and`, those that wait there after those that it has
    /// taken, each with when it was read.
    pub(crate) fn of_its_and(&self) -> impl Iterator<Item = (When, &SharedEvent)> {
        self.and_state.as_deref().into_iter().flat_map(|and| {
            // They are the last that it took.
            let taken = &self.stack[self.stack.len().saturating_sub(and.taken.len())..];
            let taken = taken.iter().map(|entry| &entry.event);
            let waiting = and.waiting.iter().map(|its| (its.when(), &its.event));
            and.taken.iter().copied().zip(taken).chain(waiting)
        })
    }

    /// After a restore: say when each event of its `and` was read, by the place that
    /// `place_of` gives it.
    pub(crate) fn read_again(&mut self, mut place_of: impl FnMut(&SharedEvent) -> u64) {
        let Some(and) = &mut self.and_state else {
            return;
        };
        for waiting in &mut and.waiting {
            waiting.place = place_of(&waiting.event);
        }
        let first = self.stack.len().saturating_sub(and.how_many_matched());
        and.taken.clear();
        self.latest_event_place = 0;
        for StackEntry { event, .. } in &self.stack[first..] {
            let when = (event.timestamp, place_of(event));
            and.taken.push(when);
            if self.latest_event_time == Some(when.0) && !event.time_unreadable() {
                self.latest_event_place = self.latest_event_place.max(when.1);
            }
        }
    }

    /// Whether `event`, which the run hides ([`Run::hides`]), still cancels
    /// it: an absence the run watches since before the event's time
    /// ([`Run::absences_from`]) forbids it. The run hides an event stamped
    /// before its latest event, and an absence after a closure is watched
    /// from the closure's first event (`A -> all X -> NOT B -> C`): a B
    /// stamped between two Xs is inside it. After a single step the absence
    /// starts at the run's latest event, and no hidden event is inside it.
    /// The parts of each forbidden event's condition that read the event
    /// alone are those the engine read once for the event (`EventParts`).
    /// Where an `and` holds an event that came before it, that one may have
    /// ended the absence: it is noted, as an event that the run does not hide.
    ///
    /// An absence that is asked of each event of a closure ([`super::each`])
    /// ends the wait of those that it fits and that are not after `event`, and
    /// cancels the run once nothing can come of it.
    pub(crate) fn absence_ends_with(
        &mut self,
        nfa: &Nfa,
        event: &varpulis_core::Event,
        limits: KleeneLimits,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        if (self.absences_from).is_some_and(|from| event.timestamp < from) {
            return false;
        }
        let of_each = |n: &NegationConstraint| n.asks_each && *event.event_type == n.forbidden_type;
        let asked = self.pending_negations.iter().any(of_each);
        let waited = nfa.waited_in(self).filter(|_| asked);
        let forbids =
            |n: &NegationConstraint, captured: &_| n.violated_in(event, captured, evaluator, parts);
        // What ends the closure to come is watched from the end of the one before, where that one
        // has an end of its own: nothing that the run hides comes after it.
        let watched =
            |n: &NegationConstraint| !n.ends_the_closure || nfa.closure_with_an_end(self).is_none();
        let of_the_run = |n: &&NegationConstraint| waited.is_none() || !n.asks_each;
        let mut of_the_run = self.pending_negations.iter().filter(of_the_run);
        if of_the_run.any(|n| forbids(n, &self.captured) && watched(n))
            && !(self.and_state.as_mut()).is_some_and(|and| and.note_forbidden())
        {
            return true;
        }
        let Some(waited) = waited else {
            return false;
        };
        let watched = std::mem::take(&mut self.pending_negations);
        let answers = waited.ask(self, |taken, captured| {
            let mut of_each = watched.iter().filter(|n| n.asks_each);
            taken.timestamp <= event.timestamp && of_each.any(|n| forbids(n, captured))
        });
        self.pending_negations = watched;
        waited.let_go(self, &answers.yes);
        waited.is_over(nfa, self, limits.max_events)
    }

    /// `event` has ended the closure before the one to come, which has an end of its own: what
    /// ends that one is watched from here on, where the run watches nothing else.
    pub(crate) fn watch_the_end_from(&mut self, event: &varpulis_core::Event) {
        let mut watched = self.pending_negations.iter();
        let in_time = self.event_time_started_at.is_some() && !event.time_unreadable();
        if in_time && !self.pending_negations.is_empty() && watched.all(|n| n.ends_the_closure) {
            self.absences_from = Some(event.timestamp);
        }
    }

    /// Whether `event` is stamped before the time from which the run watches its absences
    /// ([`Run::absences_from`]), under event time.
    pub(crate) fn watches_from_after(&self, event: &varpulis_core::Event) -> bool {
        self.event_time_started_at.is_some()
            && !event.time_unreadable()
            && (self.absences_from).is_some_and(|from| event.timestamp < from)
    }

    /// Whether the earliest event the run has taken whose time was read is
    /// stamped after `event_ts`, under event time: an event stamped before
    /// the run began is not inside it, and a `.not()` clause does not cancel
    /// the run for it (H45), unless the run later takes an event stamped at
    /// or before it ([`Run::let_pass`]). A run that has taken none yet began
    /// at the event that opened it, which waits in an `and` and is in its
    /// match. One that holds no such event began at no known time, and this
    /// is false. As for [`Run::hides`], the caller asks only for an event
    /// whose time was read.
    #[inline]
    pub fn began_after(&self, event_ts: DateTime<Utc>) -> bool {
        let opening = || self.and_state.as_ref()?.anchor.as_ref();
        let waits_at = || Some(opening().filter(|e| !e.time_unreadable())?.timestamp);
        let first = self.earliest_event_time.or_else(waits_at);
        first.is_some_and(|first| event_ts < first)
    }

    /// A `.not()` clause forbids an event stamped `event_ts`, which it
    /// does not hold against the run for now: the run began after it
    /// ([`Run::began_after`]). Should the run take an event stamped at or
    /// before it, the run is cancelled ([`Run::forbidden_let_pass`]).
    pub fn let_pass(&mut self, event_ts: DateTime<Utc>) {
        if self.forbidden_let_pass.is_none_or(|t| event_ts > t) {
            self.forbidden_let_pass = Some(event_ts);
        }
    }

    /// Keep how late the events the run has taken came, and the latest and the
    /// earliest of their times. An event with no usable time was given a time
    /// already read, or its arrival, and moves neither of these. An earliest
    /// time at or before an event a `.not()` clause let pass puts that event
    /// inside the run, which is cancelled ([`Run::let_pass`]).
    #[inline]
    fn took(&mut self, event: &SharedEvent, arrival: &Arrival) {
        self.late = self.late.max(arrival.late);
        let ts = event.timestamp;
        let follows = |t| ts > t || (ts == t && arrival.place > self.latest_event_place);
        let later = self.latest_event_time.is_none_or(follows);
        let earlier = self.earliest_event_time.is_none_or(|t| ts < t);
        if (later || earlier) && !event.time_unreadable() {
            if later {
                self.latest_event_time = Some(ts);
                self.latest_event_place = arrival.place;
            }
            if earlier {
                self.earliest_event_time = Some(ts);
                if self.forbidden_let_pass.is_some_and(|t| ts <= t) {
                    self.invalidated = true;
                }
            }
        }
    }

    /// Some of the events that it had taken have left it: read again the time of the latest.
    pub(crate) fn read_its_latest_time(&mut self) {
        let events = self.stack.iter().map(|entry| &entry.event);
        let read = events.filter(|event| !event.time_unreadable());
        self.latest_event_time = read.map(|event| event.timestamp).max();
    }

    /// Set event-time deadline based on timeout duration. A deadline past
    /// the last instant the clocks hold is that instant
    /// ([`varpulis_core::time_range::add_std`]).
    #[inline]
    pub(crate) fn set_event_time_deadline(&mut self, timeout: Duration) {
        if let Some(started_at) = self.event_time_started_at {
            self.event_time_within = Some(timeout);
            self.event_time_deadline = Some(time_range::add_std(started_at, timeout));
        }
    }

    /// The run's event-time WITHIN as a span: the one its deadline was set
    /// from, else the span from its start to its deadline.
    pub fn event_time_span(&self) -> Option<TimeDelta> {
        match self.event_time_within {
            Some(within) => Some(time_range::delta(within)),
            None => Some(self.event_time_deadline? - self.event_time_started_at?),
        }
    }

    /// Under event time, start the run's WITHIN at `at` when `at` is before
    /// its start, the deadline moving with it: the window starts at the
    /// earliest event the run takes. An `and` takes its events in any order
    /// and moves the start so. A run with no event-time deadline is left as
    /// it is.
    #[inline]
    pub(crate) fn start_no_later_than(&mut self, at: DateTime<Utc>) {
        if let (Some(start), Some(deadline)) =
            (self.event_time_started_at, self.event_time_deadline)
        {
            if at < start {
                let within = self.event_time_span().unwrap_or(deadline - start);
                self.event_time_started_at = Some(at);
                self.event_time_deadline = Some(time_range::add(at, within));
            }
        }
    }

    /// Push a matched event onto the run's stack and update captured aliases.
    pub fn push(&mut self, event: SharedEvent, alias: Option<Arc<str>>) {
        self.push_at(event, alias, Arrival::in_time());
    }

    /// Put an event the run took on its stack. The stack has room for one at
    /// first: most runs end with the event that opened them.
    fn put_on_stack(&mut self, event: SharedEvent, alias: Option<Arc<str>>, timestamp: Timestamp) {
        if self.stack.is_empty() {
            self.stack.reserve_exact(1);
        }
        self.stack.push(StackEntry {
            event,
            alias,
            timestamp,
        });
    }

    /// Take `event` in place of the event the run took last, its trend's
    /// anchor, under `alias`, the alias of the step that takes it: a run
    /// past the pattern's first step that waits for its trend's first point
    /// moves the trend's base to the last event before it. Taken by the
    /// other alternative of an `or`, the event is held under that
    /// alternative's alias, and the former anchor's alias holds nothing.
    /// The run keeps its earlier steps, its start and its `within`; it
    /// watches the absences it waits out from `event` on.
    pub(crate) fn anchor_again(
        &mut self,
        event: SharedEvent,
        alias: Option<&str>,
        arrival: Arrival,
    ) {
        self.took(&event, &arrival);
        self.fingerprint = Fingerprint::default();
        if let Some(entry) = self.stack.last_mut() {
            if entry.alias.as_deref() != alias {
                if let Some(former) = entry.alias.take() {
                    self.captured.remove(&*former);
                }
                entry.alias = alias.map(Arc::from);
            }
            if let Some(alias) = entry.alias.as_deref() {
                match self.captured.get_mut(alias) {
                    Some(held) => *held = Arc::clone(&event),
                    None => {
                        self.captured.insert(alias.to_string(), Arc::clone(&event));
                    }
                }
            }
            entry.event = event;
            entry.timestamp = arrival.now;
        }
        if !self.pending_negations.is_empty() {
            self.absences_from = self.latest_event_time;
        }
    }

    /// The time from which the run watched the absences before its trend's anchor, the last
    /// event on its stack: that of the event before it, or of the first of a closure. It is
    /// what [`Run::absences_from`] says until the run watches others.
    pub(crate) fn began_before_the_anchor(&self) -> Option<DateTime<Utc>> {
        let (_, before) = self.stack.split_last()?;
        let last = &before.last()?.event;
        let closures = self.kleene_capture.iter().flat_map(|of| of.by_closure());
        let mut firsts = closures.filter_map(|(_, events, _)| {
            let ends_there = events.last().is_some_and(|event| Arc::ptr_eq(event, last));
            events.first().filter(|_| ends_there)
        });
        let first = firsts.next().unwrap_or(last);
        let up_to = before
            .iter()
            .position(|entry| Arc::ptr_eq(&entry.event, first))?;
        let events = before[..=up_to].iter().map(|entry| &entry.event);
        let read = events.filter(|event| !event.time_unreadable());
        read.map(|event| event.timestamp).max()
    }

    /// What the run held by alias before it took its trend's anchor, the last event on its
    /// stack, for a step that can give it one of the aliases `anchors`: what it holds, but
    /// where a step before has that alias too.
    pub(crate) fn captured_before_the_anchor<'a>(
        &self,
        anchors: impl Iterator<Item = &'a str>,
    ) -> Cow<'_, FxHashMap<String, SharedEvent>> {
        let mut captured = Cow::Borrowed(&self.captured);
        let before = &self.stack[..self.stack.len().saturating_sub(1)];
        for alias in anchors {
            let mut under = before.iter().rev();
            if let Some(held) = under.find(|entry| entry.alias.as_deref() == Some(alias)) {
                (captured.to_mut()).insert(alias.to_string(), Arc::clone(&held.event));
            }
        }
        captured
    }

    /// Become the run `event` opens at `state`, a step that takes it under
    /// `alias`, in place of the run this one is, which holds one event: at
    /// the pattern's first step, a run that waits for its trend's first
    /// point moves the trend's base to the last event before it
    /// (`SaseEngine::move_base`). Everything is as a new run has it, its
    /// place among the runs created and its `within` ([`Run::starts`])
    /// included; what it keeps is the room it holds its event in.
    pub(crate) fn restart(
        &mut self,
        state: usize,
        event: SharedEvent,
        alias: Option<&str>,
        semantics: TimeSemantics,
        within: Option<Duration>,
        late: Duration,
    ) {
        debug_assert_eq!(self.stack.len(), 1, "the run holds its trend's base only");
        let mut run = Self {
            stack: std::mem::take(&mut self.stack),
            captured: std::mem::take(&mut self.captured),
            ..Self::new(state)
        };
        run.starts(semantics, event.timestamp, within);
        let now = run.started_at;
        let place = Arrival::LAST;
        run.anchor_again(event, alias, Arrival { now, late, place });
        *self = run;
    }

    /// Start the run's clock under `semantics`, at an event stamped `at`:
    /// its start in event time, and its deadline when the pattern has a
    /// `within`.
    pub(crate) fn starts(
        &mut self,
        semantics: TimeSemantics,
        at: DateTime<Utc>,
        within: Option<Duration>,
    ) {
        match semantics {
            TimeSemantics::ProcessingTime => {
                self.deadline = within.map(|within| Timestamp::now() + within);
            }
            TimeSemantics::EventTime => {
                self.event_time_started_at = Some(at);
                if let Some(within) = within {
                    self.set_event_time_deadline(within);
                }
            }
        }
    }

    /// PERF(Opt2): Push with a pre-captured timestamp to avoid per-event Timestamp::now()
    #[inline]
    pub fn push_at(&mut self, event: SharedEvent, alias: Option<Arc<str>>, arrival: Arrival) {
        self.took(&event, &arrival);
        self.fingerprint = Fingerprint::default();
        if let Some(ref a) = alias {
            self.captured.insert(a.to_string(), Arc::clone(&event));
        }
        self.put_on_stack(event, alias, arrival.now);
    }

    /// PERF(Opt4): Push for Kleene self-loop where alias key already exists in captured.
    /// Updates existing captured value via get_mut (no key allocation) and borrows alias.
    #[inline]
    pub fn push_at_kleene(
        &mut self,
        event: SharedEvent,
        alias: &Option<Arc<str>>,
        arrival: Arrival,
    ) {
        self.took(&event, &arrival);
        if let Some(ref a) = alias {
            if let Some(entry) = self.captured.get_mut(&**a) {
                *entry = Arc::clone(&event);
            } else {
                self.captured.insert(a.to_string(), Arc::clone(&event));
            }
        }
        self.put_on_stack(event, alias.clone(), arrival.now);
    }

    /// The closure `alias`, where the run is, takes `event` past those it
    /// lists: the event is the last the run took, and the closure's, and
    /// the stack stays as it is.
    pub(crate) fn take_past_the_list(
        &mut self,
        event: SharedEvent,
        alias: Option<&str>,
        arrival: &Arrival,
    ) {
        self.took(&event, arrival);
        let Some(alias) = alias else {
            return;
        };
        match self.captured.get_mut(alias) {
            Some(last) => *last = event,
            None => {
                self.captured.insert(alias.to_string(), event);
            }
        }
    }

    /// How many events the run's closures took past those they list.
    pub(crate) fn past_the_lists(&self) -> u32 {
        self.kleene_capture
            .as_deref()
            .map_or(0, KleeneCapture::truncated)
    }

    /// The event the run took last: the last of its stack, or the last of
    /// the closure that entry is of, when it took more than it lists.
    pub(crate) fn last_event(&self) -> Option<&SharedEvent> {
        let entry = self.stack.last()?;
        let past = entry.alias.as_deref().filter(|_| self.past_the_lists() > 0);
        let last = past.and_then(|alias| self.captured.get(alias));
        Some(last.unwrap_or(&entry.event))
    }

    /// Whether the run took one event, and no other.
    pub(crate) fn took_one_event(&self) -> bool {
        self.stack.len() == 1 && self.past_the_lists() == 0
    }

    /// Check if run has timed out based on wall-clock time (legacy mode)
    pub fn is_timed_out(&self) -> bool {
        if let Some(deadline) = self.deadline {
            Timestamp::now() > deadline
        } else {
            false
        }
    }

    /// True when `event_ts` falls outside this run's event-time WITHIN window.
    ///
    /// Distinct from [`Run::is_timed_out_event_time`]: that answers "can this
    /// run ever complete?" (watermark-driven, and the watermark deliberately
    /// lags by `max_out_of_orderness`), while this answers "may *this* event
    /// extend the run?" — which the run's own deadline settles on its own, with
    /// no tolerance, because WITHIN is a bound on the events, not on arrivals.
    pub fn event_time_excludes(&self, event_ts: DateTime<Utc>) -> bool {
        self.event_time_deadline.is_some_and(|d| event_ts > d)
    }

    /// The earliest time an event can have and still be this run's: its start, or its
    /// `within` before that in an `and` that opens the pattern and that can take what is
    /// stamped before the event that opened the run (no `AndState::after`). Then what
    /// that time is in an `and` once it can. The least time for a run without a start.
    pub(crate) fn takes_from(&self) -> (DateTime<Utc>, DateTime<Utc>) {
        let least = DateTime::<Utc>::MIN_UTC;
        let Some(start) = self.event_time_started_at else {
            return (least, least);
        };
        let Some(and) = &self.and_state else {
            return (start, start);
        };
        let before = self.event_time_span().unwrap_or(TimeDelta::MAX);
        let from = start.checked_sub_signed(before).unwrap_or(least);
        (and.after.map_or(from, |_| start), from)
    }

    /// Check if run has timed out based on event-time watermark
    pub fn is_timed_out_event_time(&self, watermark: DateTime<Utc>) -> bool {
        if let Some(deadline) = self.event_time_deadline {
            watermark > deadline
        } else {
            false
        }
    }

    /// Whether the run is over once `clock`, that of what it waits for, has
    /// come this far: past its deadline, by as much as the latest of its
    /// events came late. What it still needs can come until then.
    #[inline]
    pub(crate) fn is_over_by(&self, clock: DateTime<Utc>) -> bool {
        self.event_time_deadline.is_some_and(|deadline| {
            clock > deadline
                && (self.late.is_zero() || clock > time_range::add_std(deadline, self.late))
        })
    }

    /// The state it waits in, its deadline, and how late it is.
    #[inline]
    pub(crate) const fn held(&self) -> Held {
        Held {
            state: self.current_state,
            deadline: self.event_time_deadline,
            late: self.late,
        }
    }

    /// Clone run for Kleene branching
    pub fn branch(&self) -> Self {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::Event;

    use super::*;
    use crate::clock::set_now;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + seconds, 0).expect("a time")
    }

    fn event(ty: &str, seconds: i64) -> SharedEvent {
        Arc::new(Event::new_at(ty, at(seconds)))
    }

    /// A run that waits for its trend, with something in each field a new
    /// run leaves empty.
    fn waiting() -> Run {
        let base = event("S", 1);
        Run {
            stack: vec![StackEntry {
                event: Arc::clone(&base),
                alias: Some("s".into()),
                timestamp: Timestamp::from_datetime(at(2)),
            }],
            captured: FxHashMap::from_iter([("s".to_string(), Arc::clone(&base))]),
            started_at: Timestamp::from_datetime(at(2)),
            deadline: Some(Timestamp::from_datetime(at(3))),
            event_time_started_at: Some(at(4)),
            event_time_deadline: Some(at(5)),
            event_time_within: Some(Duration::from_secs(6)),
            partition_key: Some(Value::Int(7)),
            invalidated: true,
            pending_negations: vec![NegationConstraint {
                forbidden_type: "N".into(),
                predicate: None,
                deadline: None,
                event_time_deadline: None,
                next_state: 8,
                until_next: true,
                asks_each: false,
                ends_the_closure: false,
            }],
            and_state: Some(Box::new(AndState::new())),
            kleene_capture: Some(Box::new(KleeneCapture::new())),
            seq: 0,
            or_families: vec![OrFamily {
                group: 9,
                family: 10,
                forked: vec![11],
                rank: 12,
                way: 0,
            }],
            latest_event_time: Some(at(13)),
            earliest_event_time: Some(at(14)),
            forbidden_let_pass: Some(at(15)),
            absences_from: Some(at(16)),
            late: Duration::from_secs(17),
            ..Run::new(7)
        }
    }

    /// Whatever a run takes, its group may be another: the next event that
    /// asks takes its fingerprint again.
    #[test]
    fn a_run_that_takes_an_event_forgets_its_fingerprint() {
        let taken = event("S", 50);
        let now = Arrival {
            now: Timestamp::from_datetime(at(50)),
            late: Duration::ZERO,
            place: 0,
        };
        let takes: [fn(&mut Run, SharedEvent, Arrival); 3] = [
            |run, event, _| run.push(event, None),
            |run, event, now| run.push_at(event, None, now),
            |run, event, now| run.anchor_again(event, None, now),
        ];
        for take in takes {
            let mut run = waiting();
            run.fingerprint = Fingerprint::of(std::iter::once(Some(&Value::Int(1))));
            take(&mut run, Arc::clone(&taken), now);
            assert_eq!(run.fingerprint, Fingerprint::default());
        }
    }

    /// A run that restarts at an event is the run the event opens, the last
    /// created: under the same alias or another, or under none, on either
    /// clock, with a `within` or without.
    #[test]
    fn a_run_that_restarts_is_a_new_run() {
        set_now(Some(at(100)));
        let taken = event("S", 50);
        for semantics in [TimeSemantics::ProcessingTime, TimeSemantics::EventTime] {
            for within in [None, Some(Duration::from_secs(5))] {
                for alias in [Some("s"), Some("r"), None] {
                    let mut new = Run::new(3);
                    new.starts(semantics, taken.timestamp, within);
                    new.push(Arc::clone(&taken), alias.map(Arc::from));
                    new.late = Duration::from_secs(3);

                    let mut run = waiting();
                    let late = Duration::from_secs(3);
                    run.restart(3, Arc::clone(&taken), alias, semantics, within, late);
                    assert!(run.seq > new.seq, "created last");
                    run.seq = new.seq;
                    assert_eq!(format!("{run:?}"), format!("{new:?}"));
                }
            }
        }
        set_now(None);
    }
}
