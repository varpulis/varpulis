//! What a pattern has read ahead of a source that lags.
//!
//! Each source is read in its own order, and one can be read behind another: the
//! event of a later step then comes before that of the earlier step it follows in
//! time. So the pattern holds it, until the clock of every other type that a step
//! before it takes has come to its time: no event of theirs can come before it
//! any more. For an operand of an `and`, which can follow any other, that is also
//! each type that the others take, and its own in one that opens the pattern: what
//! comes behind an event there opens a run that is to find it. It holds the events
//! that an absence at its end
//! forbids in the same way, and waits for their own type too: the clock of one
//! that comes behind its own events, as that of what a `merge()` gives, has not
//! come to the time of an event as that is read.
//!
//! A run that such an earlier step or operand opens, or moves on to the next
//! step, at an event stamped before some of those held, *reads on*
//! ([`ReadingOn`]): it is offered those stamped after it, in time order, as if
//! they came then. One that an absence forbids ends it there, before its deadline
//! is looked at. So what a rule finds does not depend on how far behind one
//! another its sources are read.
//!
//! An event in time order finds nothing held after it, and no run reads on.
//! An event is shared by all that hold it ([`SharedEvent`]). The patterns of an
//! engine have room for so many events between them ([`HeldAhead`]), and hold
//! none for a step, or an absence, that refuses it for what it carries alone.
//!
//! What an event is for is asked once the answer is needed, and not as it is
//! read: where the sources are in step, the clocks pass it before, and a rule
//! that waits for nothing reads no condition. What an event carries does not
//! change, so the answer is the same whenever it is asked, and the event keeps
//! its place among those read. Those that nothing has asked about take room as
//! the others do.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustc_hash::FxHasher;
use varpulis_core::PartitionKey;

use super::advance::{advance_run_shared, Effects, RunAdvanceResult};
use super::and_op::{AndConfig, WaitingEvent};
use super::event_parts::EventParts;
use super::kleene::KleeneLimits;
use super::nfa::{aliases_before, Nfa, Place};
use super::run::{Arrival, Run};
use super::run_index::{step_or_and, Equal, Lookup};
use super::steps::{position, StepClocks};
use super::types::{EmissionMode, SharedEvent, MAX_KLEENE_EVENTS};
use crate::ExprEvaluator;

/// How many events a pattern holds for one step, at most: past that, the
/// earliest goes.
const MOST: usize = 10_000;

/// How many the patterns of an engine hold between them, but for the
/// [few](FEW) of each list and of each pattern.
const SHARED: usize = 100_000;

/// A list with no more than these takes no part of the room, and a pattern can
/// keep fewer than these without having asked what they are for.
const FEW: usize = 16;

/// A list with more room than this gives it back once it is empty.
const ROOM: usize = 64;

/// A pattern keeps fewer events than this without having asked which steps take
/// them, or than an equal part of [`SHARED`] where its engine has more patterns
/// than there is room for ([`HeldAhead::asks`]).
///
/// It asks the clocks before a run reads on, and each time it has read a fifth of
/// that number: what they have passed goes then. So it can keep that many of no
/// more use, which costs less than to ask at each event. The patterns of an engine
/// do so in turn, and not all at one event.
///
/// It asks what those that they have not passed are for once the next question
/// would come too late: with 256 of them. Each condition then has the budget of
/// one evaluation, and takes nothing from the event at hand ([`apart`]): at the
/// longest, the call of an event that comes behind them asks 319 events of each
/// pattern, which would have paid for it one by one as they came.
const UNASKED: usize = 320;

/// What a pattern holds for the steps after its first, as a snapshot has it.
#[derive(Clone, Debug)]
pub struct ReadAhead<E> {
    /// Each event once, in the order that a run reads them. Those that a run has in its
    /// `and` are among them, whether a step holds them or not, where it holds one of
    /// their time.
    pub events: Vec<E>,
    /// For each step that can hold some, then for each absence that ends the
    /// pattern, those that it does, by their places in `events`, and the latest time
    /// of an event that it let go for want of room.
    pub steps: Vec<(Vec<usize>, Option<DateTime<Utc>>)>,
    /// Under `.latest()`, those that have completed a match, by their places in
    /// `events`, in order.
    pub given: Vec<usize>,
}

/// The room that the patterns of one engine share for what they have read ahead
/// of a source that lags.
///
/// 100,000 events between them, whether a step or an absence is known to read
/// them or not, and 10,000 for one of these.
///
/// Once they hold more, a step that has more than an equal part of it, one for each
/// step of a pattern that holds more than a few, lets its earliest events go when
/// it next holds one.
#[derive(Clone, Debug, Default)]
pub struct HeldAhead(Arc<Room>);

#[derive(Debug, Default)]
struct Room {
    /// How many events the patterns hold, as each of them last [said](Share::has).
    held: AtomicUsize,
    /// How many steps hold more than [`FEW`].
    parts: AtomicUsize,
    /// How many patterns share it.
    patterns: AtomicUsize,
}

impl HeldAhead {
    /// How many events a step holds at most.
    pub const A_STEP: usize = MOST;

    /// One more pattern shares it. It holds nothing.
    fn share(&self) -> Share {
        self.0.patterns.fetch_add(1, Ordering::Relaxed);
        Share {
            room: self.clone(),
            has: 0,
        }
    }

    /// How often a pattern asks the clocks, in events, and how many events it can
    /// keep without having asked what they are for: fewer than the second of these
    /// ([`UNASKED`]).
    fn asks(&self) -> (usize, usize) {
        let patterns = self.0.patterns.load(Ordering::Relaxed);
        let unasked = (SHARED / patterns.max(1)).clamp(FEW, UNASKED);
        (unasked / 5, unasked)
    }

    fn is_full(&self) -> bool {
        self.0.held.load(Ordering::Relaxed) > SHARED
    }

    /// How many events a step holds at most, that takes one now: a part that is
    /// equal for all once the room is full, with what its pattern keeps until it
    /// asks again.
    fn of_a_step(&self) -> usize {
        if !self.is_full() {
            return MOST;
        }
        let parts = self.0.parts.load(Ordering::Relaxed);
        let part = SHARED / parts.max(1);
        part.saturating_sub(self.asks().0).clamp(FEW, MOST)
    }

    fn part(&self) -> Part {
        self.0.parts.fetch_add(1, Ordering::Relaxed);
        Part(self.clone())
    }
}

/// What a pattern takes of that room, given back when it is dropped.
#[derive(Debug)]
struct Share {
    room: HeldAhead,
    has: usize,
}

impl Share {
    /// The pattern holds `events` events.
    fn has(&mut self, events: usize) {
        let held = &self.room.0.held;
        if events > self.has {
            held.fetch_add(events - self.has, Ordering::Relaxed);
        } else {
            held.fetch_sub(self.has - events, Ordering::Relaxed);
        }
        self.has = events;
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        self.has(0);
        self.room.0.patterns.fetch_sub(1, Ordering::Relaxed);
    }
}

/// That a step of a pattern holds more than a few, until it is dropped.
#[derive(Debug)]
struct Part(HeldAhead);

impl Drop for Part {
    fn drop(&mut self) {
        self.0 .0.parts.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The time of an event, then its place among those the pattern has read: the
/// order in which a run reads on.
pub(crate) type When = (DateTime<Utc>, u64);

/// What the pattern holds for the steps after its first, the absences that end
/// it among them.
#[derive(Debug)]
pub(crate) struct Ahead {
    /// The type that each step takes, and where, in their order, an `and` taking one
    /// for each of its options. But for those of a step, or of an `and`, that others
    /// come before and that ends the pattern: a run that takes one there reads nothing
    /// more.
    takes: Box<[(Arc<str>, Place)]>,
    /// In the order of the steps.
    steps: Box<[Awaited]>,
    /// What it takes of the room that it shares with the other patterns.
    share: Share,
    /// The latest events read, in the order they were, each with its place among
    /// all of them, as long as nothing has asked which steps take it
    /// ([`UNASKED`]).
    recent: Vec<(u64, SharedEvent)>,
    /// How many events it has read, with the one at hand.
    read: u64,
    /// It asks the clocks before it reads one more than so many.
    asks_at: u64,
    /// How many patterns shared the room before it: each asks an event before the
    /// next one does.
    turn: u64,
    /// No event that it holds is after this time: that of the latest that it held
    /// when a clock last moved, or has read since.
    latest: Option<DateTime<Utc>>,
    /// Whether some of it is after the event at hand: a run that takes that one
    /// reads on.
    reads_on: bool,
    /// Whether all of it that is after the event at hand is in the lists of its steps:
    /// a run that this one opens finds there what there is.
    sorted: bool,
    /// The `and` that opens the pattern, by its state.
    opens: Option<usize>,
    /// The times that a run has read on that may miss an event ([`Awaited::cut`]).
    runs_cut: Arc<LateRunsCut>,
}

/// How many times a run behind the clocks has gone on, or has ended, without all that
/// was to come to it, for want of room ([`crate::SaseEngine::late_runs_cut`]).
#[derive(Debug, Default)]
pub(crate) struct LateRunsCut(AtomicU64);

impl LateRunsCut {
    /// How many.
    pub(crate) fn runs(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Count `runs` more. The log says the first.
    #[cold]
    pub(crate) fn note(&self, runs: u64) {
        if self.0.fetch_add(runs, Ordering::Relaxed) == 0 {
            tracing::warn!(
                step = MOST,
                program = SHARED,
                "a run comes further behind than its pattern has room for: at most this many \
                 events stay for a step or an absence, and for a program, and as many open \
                 runs as its maximum. Past them the earliest leave: such a run counts in \
                 `late_runs_cut`, and may miss its match, or give one that an event still to \
                 come would have forbidden"
            );
        }
    }

    /// Count `runs` whose closure an event read late has ended, or can have: past the events
    /// that it lists, or where what it took after that event is in no run any more. The log
    /// says the first.
    #[cold]
    pub(crate) fn note_a_late_end(&self, runs: u64) {
        if self.0.fetch_add(runs, Ordering::Relaxed) == 0 {
            tracing::warn!(
                listed = MAX_KLEENE_EVENTS,
                "an event read late comes before some that a closure has taken, and ends it \
                 there. Of those past its list the closure knows the last alone, so its match may \
                 say too many of them, or be missing. And where an event that a run has taken opens \
                 no run, those that leave the closure are in none. The run counts in \
                 `late_runs_cut`"
            );
        }
    }
}

/// What it holds for one of them.
#[derive(Debug)]
struct Awaited {
    /// The state whose runs wait for the step, or for their deadline while they
    /// watch the absence. Those in an `and` wait at its own state too.
    from: usize,
    /// Where it is, and the type that it takes, or that it forbids.
    place: Place,
    ty: Arc<str>,
    /// The types that the steps before it take, and the other operands of its `and`,
    /// by position in those that the pattern asks the clock of ([`Ahead::new`]). Its
    /// own is not among them for a step, which takes the earliest event that it can as
    /// that comes. An operand of an `and` that opens the pattern waits for its own too:
    /// what comes behind an event that it takes opens a run, which goes on to that one.
    /// So does an absence where a step takes its type: what it forbids counts wherever
    /// it was read, and the clock of its type can stand behind its events.
    before: Box<[usize]>,
    /// How far the slowest clock of these had come when it was last asked.
    passed: Option<DateTime<Utc>>,
    /// In the order a run reads them.
    events: VecDeque<(When, SharedEvent)>,
    /// While it holds more than [`FEW`].
    part: Option<Part>,
    /// The latest time of an event that it let go for want of room, until these
    /// clocks have come to it: a run that reads on from before it may miss one.
    cut: Option<DateTime<Utc>>,
    /// How far these clocks had come at the most, whether one has gone back since or
    /// not: what is after it has left for want of room alone.
    gone: Option<DateTime<Utc>>,
    /// How a run finds its next one. `None` until one reads on, and again once
    /// nothing is held.
    filed: Option<Filed>,
    /// Those that have completed a match, asked or not, where each completes one at
    /// most ([`Ahead::completes_first`]). Of the last step alone.
    given: Given,
}

/// Events by their time, then by where they are, which is their own while they are
/// here.
type Given = BTreeMap<(DateTime<Utc>, usize), SharedEvent>;

/// The place of `event` among the [`Given`].
fn given_as(event: &SharedEvent) -> (DateTime<Utc>, usize) {
    (event.timestamp, Arc::as_ptr(event) as usize)
}

/// The events held for a step, by what its equalities compare, under the hash
/// of that and of the key of `partition by`. Those that would be under one hash
/// all alike are not filed.
#[derive(Debug)]
struct Filed {
    by: Lookup,
    /// The field of `partition by`.
    field: Option<String>,
    places: BTreeSet<(u64, When)>,
}

impl Filed {
    /// Where `event` is. `None` when no run can find it: it is not filed.
    fn place(&self, event: &SharedEvent) -> Option<u64> {
        let mut hasher = self.start(self.key_of(event)?.as_ref());
        match self.by.hash_event(event, &mut hasher) {
            Equal::Hashed => Some(hasher.finish()),
            Equal::ToNone => None,
            Equal::ToEach => Some(self.for_each(self.key_of(event)?.as_ref())),
        }
    }

    /// Where the events are that every run of the partition `key` reads.
    fn for_each(&self, key: Option<&PartitionKey>) -> u64 {
        let mut hasher = self.start(key);
        usize::MAX.hash(&mut hasher);
        hasher.finish()
    }

    fn start(&self, key: Option<&PartitionKey>) -> FxHasher {
        let mut hasher = FxHasher::default();
        key.hash(&mut hasher);
        hasher
    }

    /// The key of `event`, `None` when it is of no partition.
    #[allow(clippy::option_option)] // of no partition, or there is none
    fn key_of(&self, event: &SharedEvent) -> Option<Option<PartitionKey>> {
        match &self.field {
            Some(field) => PartitionKey::read(event, field).map(Some),
            None => Some(None),
        }
    }

    /// The first event after `after` that is at `place`.
    fn next_at(&self, place: u64, after: When) -> Option<When> {
        let from = (Excluded((place, after)), Unbounded);
        let next = self.places.range(from).next();
        next.filter(|(at, _)| *at == place).map(|&(_, when)| when)
    }
}

impl Awaited {
    /// What the step at `place`, which takes events of type `ty`, holds at first:
    /// nothing.
    fn new((from, place): (usize, Place), ty: Arc<str>, before: Box<[usize]>) -> Self {
        Self {
            from,
            place,
            ty,
            before,
            passed: None,
            events: VecDeque::new(),
            part: None,
            cut: None,
            gone: None,
            filed: None,
            given: BTreeMap::new(),
        }
    }

    /// How far the slowest clock of the steps before has come. A type with no
    /// clock yet has passed nothing.
    fn passed_by(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        self.before.iter().map(|&ty| clocks.of(ty)).min().flatten()
    }

    /// Whether `run` waits there for an event: for an operand of its `and` that has
    /// taken none.
    fn is_awaited(&self, run: &Run) -> bool {
        let Some(operand) = self.place.operand() else {
            return run.current_state == self.from;
        };
        let taken = run.and_state.as_ref();
        [self.from, self.place.state].contains(&run.current_state)
            && !taken.is_some_and(|and| and.is_branch_completed(operand))
    }

    /// Whether `event` is of its type, and after `passed`.
    fn waits_for(&self, event: &SharedEvent, passed: Option<DateTime<Utc>>) -> bool {
        Some(event.timestamp) > passed && self.ty == event.event_type
    }

    /// Whether it holds `event`, then: its condition does not refuse it
    /// (`may_take`, by place). It holds none placed at a guessed time, as what
    /// comes before that one is not known.
    fn holds(
        &self,
        event: &SharedEvent,
        passed: Option<DateTime<Utc>>,
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) -> bool {
        self.waits_for(event, passed) && may_take(self.place, event) && !event.time_unreadable()
    }

    /// What it would hold, and its [`cut`](Self::cut), were the clocks asked and
    /// the `recent` events sorted now. An equal part of a full room is not asked
    /// for here: the step gives way when it next holds an event.
    fn held<'a>(
        &'a self,
        recent: &'a [(u64, SharedEvent)],
        clocks: &StepClocks<'_>,
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) -> (Vec<(When, &'a SharedEvent)>, Option<DateTime<Utc>>) {
        let passed = self.passed_by(clocks);
        let first = self
            .events
            .partition_point(|(when, _)| Some(when.0) <= passed);
        let held = self.events.range(first..);
        let mut held: Vec<_> = held.map(|(when, event)| (*when, event)).collect();
        for (place, event) in recent {
            if self.holds(event, passed, may_take) {
                held.push(((event.timestamp, *place), event));
            }
        }
        held.sort_by_key(|(when, _)| *when);
        let gone = held.drain(..held.len().saturating_sub(MOST)).next_back();
        let cut = self.cut.max(gone.map(|(when, _)| when.0));
        (held, cut.filter(|cut| Some(*cut) > passed))
    }

    /// Let go of the events that every clock of the steps before has passed.
    /// Whether the slowest has moved since it was last asked: else there is none.
    fn let_go(&mut self, clocks: &StepClocks<'_>) -> bool {
        let passed = self.passed_by(clocks);
        if passed == self.passed {
            return false;
        }
        self.passed = passed;
        self.gone = self.gone.max(passed);
        while let Some((when, _)) = self.events.front() {
            if Some(when.0) > self.passed {
                break;
            }
            self.let_first_go();
        }
        if let Some(passed) = passed.filter(|_| !self.given.is_empty()) {
            self.given = self.given.split_off(&(passed, usize::MAX));
        }
        if self.events.len() <= FEW {
            self.part = None;
        }
        if self.cut <= self.passed {
            self.cut = None;
        }
        if self.events.is_empty() {
            self.filed = None;
            if self.events.capacity() > ROOM {
                self.events = VecDeque::new();
            }
        }
        true
    }

    /// The time of the latest that it holds.
    fn latest(&self) -> Option<DateTime<Utc>> {
        self.events.back().map(|(when, _)| when.0)
    }

    fn let_first_go(&mut self) {
        if let Some((when, event)) = self.events.pop_front() {
            self.given.remove(&given_as(&event));
            if let Some(filed) = &mut self.filed {
                if let Some(place) = filed.place(&event) {
                    filed.places.remove(&(place, when));
                }
            }
        }
    }

    /// Hold `event`, and no more than `most` of them.
    fn hold(&mut self, when: When, event: SharedEvent, most: usize, room: &HeldAhead) {
        if let Some(filed) = &mut self.filed {
            if let Some(place) = filed.place(&event) {
                filed.places.insert((place, when));
            }
        }
        if self.events.back().is_none_or(|(last, _)| *last < when) {
            self.events.push_back((when, event));
        } else {
            // It comes behind others of its type.
            let at = self.events.partition_point(|(w, _)| *w < when);
            self.events.insert(at, (when, event));
        }
        while self.events.len() > most {
            self.cut = self.cut.max(self.events.front().map(|(when, _)| when.0));
            self.let_first_go();
        }
        if self.events.len() > FEW {
            self.part.get_or_insert_with(|| room.part());
        } else {
            self.part = None;
        }
    }

    /// File what is held, for runs to find their next event.
    fn file(&mut self, nfa: &Nfa, field: Option<&str>, expressions: bool) {
        let by = Lookup::at(nfa, self.place, expressions, &aliases_before(nfa));
        let Some(by) = by.filter(|by| field.is_some() || !by.is_empty()) else {
            return;
        };
        let mut filed = Filed {
            by,
            field: field.map(str::to_string),
            places: BTreeSet::new(),
        };
        let places = self.events.iter();
        let places = places.filter_map(|(when, event)| Some((filed.place(event)?, *when)));
        filed.places = places.collect();
        self.filed = Some(filed);
    }

    /// Whether it holds the event read at `when`.
    fn has(&self, when: &When) -> bool {
        self.events
            .binary_search_by_key(when, |(at, _)| *at)
            .is_ok()
    }

    /// The next event that `run`, of the partition `key`, reads after `after`.
    fn next(
        &self,
        run: &Run,
        key: Option<&PartitionKey>,
        mut after: When,
    ) -> Option<&(When, SharedEvent)> {
        let first = self.events.partition_point(|(when, _)| *when <= after);
        let Some(filed) = &self.filed else {
            return self.events.get(first);
        };
        let of_its_key = |(_, event): &&(When, SharedEvent)| {
            let of = filed.key_of(event);
            of.is_some_and(|of| of.as_ref() == key)
        };
        let mut hasher = filed.start(key);
        if !filed.by.hash_taken(run, &mut hasher) {
            // What it compares with has no value: it reads each.
            return self.events.range(first..).find(of_its_key);
        }
        let places = [hasher.finish(), filed.for_each(key)];
        loop {
            let next = places.iter().filter_map(|&at| filed.next_at(at, after));
            after = next.min()?;
            let at = self.events.binary_search_by_key(&after, |(when, _)| *when);
            // Two keys can have one hash.
            let event = self.events.get(at.ok()?).filter(of_its_key);
            if event.is_some() {
                return event;
            }
        }
    }
}

impl Ahead {
    /// What a pattern of `nfa` is to hold, in the `room` it shares: for a sequence of
    /// steps that each take one event and of `and`s of such steps, and the absences
    /// that end it. The types whose clocks say how long go to `types`, where those of
    /// its runs are. `None` when it holds nothing: for any other form, for a step after
    /// `each` (a run reads on to one event for a step) or after `strict` (what comes
    /// next is what is read next), for an `and`
    /// whose operands take other events as the types come in another order
    /// ([`AndConfig::takes_alike_in_any_order`]), and for a type that opens runs taken
    /// at a later step, or by an `and` that opens the pattern, where an event that a
    /// run takes opens none (`takes_starts`, `.stnm()`). What such an event does
    /// depends on the runs that it finds. One that an absence forbids opens its run
    /// whatever it ends.
    ///
    /// Where no step before an absence takes another type than the one that it
    /// forbids, as in `A -> NOT A`, it holds only if that type can come behind
    /// its own events (`lags`): a clock that has come to each of them as it is
    /// read has nothing to wait for.
    pub(crate) fn new(
        nfa: &Nfa,
        takes_starts: bool,
        types: &mut Vec<Arc<str>>,
        room: &HeldAhead,
        lags: &dyn Fn(&str) -> bool,
    ) -> Option<Self> {
        let [first] = nfa.states[nfa.start_state].transitions[..] else {
            return None;
        };
        let and_at = |state: usize| nfa.states[state].and_config.as_ref();
        // Where a run goes on from, once past the step or the `and` at `state`.
        let past = |state: usize| and_at(state).map_or(state, |and| and.join_state);
        let after = |&(_, at): &(usize, usize)| Some((past(at), step_or_and(nfa, past(at))?));
        let steps = std::iter::successors(Some((nfa.start_state, first)), after);
        let steps: Vec<(usize, usize)> = steps.collect();
        if steps.iter().any(|&(_, at)| nfa.states[at].each) {
            return None;
        }
        let ands: Vec<&AndConfig> = steps.iter().filter_map(|&(_, at)| and_at(at)).collect();
        let mut end = past(steps[steps.len() - 1].1);
        let mut absences = Vec::new();
        for (state, info) in nfa.last_absences(end) {
            absences.push(state);
            end = info.continue_state;
        }
        // The start is no step. An `and` leads to a state of its own, and so does an
        // absence.
        let whole = 1 + steps.len() + ands.len() + 2 * absences.len() == nfa.states.len();
        if !whole || !nfa.states[end].transitions.is_empty() {
            return None;
        }
        if !ands.iter().all(|and| and.takes_alike_in_any_order()) {
            return None;
        }
        let type_at = |place: Place| Some(Arc::<str>::from(nfa.reads_at(place)?.0));
        let mut takes: Vec<(Arc<str>, Place)> = Vec::new();
        // Where a run waits for each, and how many are taken before it or beside it.
        let mut waits = Vec::new();
        let mut before_the_last = 0;
        for &(from, at) in &steps {
            before_the_last = takes.len();
            let places = match and_at(at) {
                Some(and) => and.options().map(|(of, _)| Place::option(at, of)).collect(),
                None => vec![Place::step(at)],
            };
            // The operands of a later `and` wait for one another too: where one takes the
            // type of a step before, that is what holds an event of it that is read
            // ahead of the one that opens the run.
            let all = before_the_last + places.len();
            for place in places {
                takes.push((type_at(place)?, place));
                waits.push((from, place, all));
            }
        }
        let opens_no_more = |(ty, _): &(Arc<str>, Place)| !nfa.opens_on(ty);
        if takes_starts && !takes[1..].iter().all(opens_no_more) {
            return None;
        }
        // It watches all the absences from the first.
        let steps_taken = takes.len();
        let watched = absences
            .iter()
            .map(|&at| (absences[0], Place::step(at), steps_taken));
        let mut held = Vec::new();
        for (n, (from, place, all)) in waits.into_iter().chain(watched).enumerate() {
            let ty = type_at(place)?;
            let others = takes[..all].iter().filter(|(other, _)| *other != ty);
            let mut before: Vec<_> = others.map(|(other, _)| position(types, other)).collect();
            // Only an absence comes after all the steps.
            let is_taken = n >= steps_taken && takes.iter().any(|(taken, _)| *taken == ty);
            let waits_for_its_own = match before[..] {
                [] => is_taken && lags(&ty),
                _ => is_taken || place.state == first,
            };
            if waits_for_its_own {
                before.push(position(types, &ty));
            }
            before.sort_unstable();
            before.dedup();
            if !before.is_empty() {
                held.push(Awaited::new((from, place), ty, before.into_boxed_slice()));
            }
        }
        if held.is_empty() {
            return None;
        }
        // A run that takes one of the last step reads nothing more. One that an `and`
        // opens and ends goes on to the events of its other operands.
        if absences.is_empty() && steps.len() > 1 {
            takes.truncate(before_the_last);
        }
        Some(Self {
            takes: takes.into_boxed_slice(),
            steps: held.into_boxed_slice(),
            turn: room.0.patterns.load(Ordering::Relaxed) as u64,
            share: room.share(),
            recent: Vec::new(),
            read: 0,
            asks_at: 0,
            latest: None,
            reads_on: false,
            sorted: true,
            opens: and_at(first).map(|_| first),
            runs_cut: Arc::default(),
        })
    }

    /// The runs that may miss an event count in `runs_cut`, with the other runs of the
    /// pattern that go on without all that was to come to them.
    pub(crate) fn count_in(&mut self, runs_cut: &Arc<LateRunsCut>) {
        self.runs_cut = Arc::clone(runs_cut);
    }

    /// The pattern is to read `event`, which no run reads on from as yet. Whether it
    /// asks something before ([`Self::ask`]): it can hold some after that one, as it
    /// does not in time order, for a run that takes it, or it has read as many as it
    /// does between two questions.
    #[inline]
    pub(crate) fn has_to_ask(&mut self, event: &SharedEvent) -> bool {
        self.reads_on = false;
        self.read += 1;
        let is_time = self.read > self.asks_at;
        let at = Some(event.timestamp);
        self.sorted = self.latest <= at;
        if self.latest > at {
            // A run reads on from an event that it takes for a step, the last one
            // where absences follow it.
            return is_time || self.takes.iter().any(|(ty, _)| *ty == event.event_type);
        }
        self.latest = at;
        is_time
    }

    /// The pattern is to read `event`. Let go of what `clocks` have passed, and ask
    /// which steps take the others (`may_take`, by place), where it is time to
    /// ([`UNASKED`]), and those that a run which takes `event` reads on.
    pub(crate) fn ask(
        &mut self,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
        nfa: &Nfa,
        field: Option<&str>,
        evaluator: Option<&dyn ExprEvaluator>,
        may_take: impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let at = Some(event.timestamp);
        if self.read > self.asks_at {
            self.sort_out(clocks, &may_take);
            self.latest = self.latest.max(at);
        }
        self.sorted = self.latest <= at;
        if self.latest > at {
            self.meet(event, clocks, nfa, field, evaluator, &may_take);
        }
    }

    /// The pattern is to read `event`, which comes behind some that it holds. A run
    /// that takes it for a step (`may_take`, by place), the last one where absences
    /// follow it, reads on: what the clocks have passed goes, and what is after the
    /// event is sorted by step, then by absence, and filed.
    fn meet(
        &mut self,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
        nfa: &Nfa,
        field: Option<&str>,
        evaluator: Option<&dyn ExprEvaluator>,
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let taken = |(ty, place): &(_, Place)| *ty == event.event_type && may_take(*place, event);
        if !self.takes.iter().any(taken) || event.time_unreadable() {
            return;
        }
        let at = Some(event.timestamp);
        let expressions = evaluator.is_some_and(ExprEvaluator::indexable_comparisons);
        self.let_go(clocks);
        // It is not held yet, and can be after all that is.
        self.latest = self.latest.max(at);
        self.sort(at, may_take);
        self.sorted = true;
        for step in &mut self.steps {
            if step.latest() > at {
                self.reads_on = true;
                if step.filed.is_none() {
                    step.file(nfa, field, expressions);
                }
            }
        }
    }

    /// Whether each step that `event` could be for has refused it already
    /// (`has_refused`, by place), as runs waited there.
    pub(crate) fn is_refused(
        &self,
        event: &SharedEvent,
        has_refused: impl Fn(Place) -> bool,
    ) -> bool {
        let mut steps = self.steps.iter();
        steps.all(|step| has_refused(step.place) || step.ty != event.event_type)
    }

    /// The pattern has read `event`: keep it while one of an earlier step can come
    /// before it.
    #[inline]
    pub(crate) fn note(&mut self, event: &SharedEvent) {
        debug_assert!(self.latest >= Some(event.timestamp));
        self.recent.push((self.read, Arc::clone(event)));
    }

    /// Under `.latest()`, whether `event`, which completes a match, has completed none
    /// before: the one at hand, or one that a run which comes behind went on to. It is
    /// noted for as long as a run can come behind it, wherever the last step of the
    /// pattern can take it: at each operand of its type in an `and`, of which one can
    /// let it go before another.
    pub(crate) fn completes_first(&mut self, event: &SharedEvent) -> bool {
        let mut is_first = true;
        if !event.time_unreadable() {
            for step in self.last_step() {
                if step.waits_for(event, step.passed) {
                    let noted = step.given.insert(given_as(event), Arc::clone(event));
                    is_first &= noted.is_none();
                }
            }
        }
        is_first
    }

    /// What it holds for the last step of the pattern: for each option of an `and`.
    fn last_step(&mut self) -> impl Iterator<Item = &mut Awaited> {
        let last = self.steps.last().map(|step| step.place.state);
        let steps = self.steps.iter_mut();
        steps.filter(move |step| Some(step.place.state) == last)
    }

    /// Let go of what `clocks` have passed, and ask which steps take the others
    /// (`may_take`, by place) where they would be too many before it asks again, or
    /// have no room as they are.
    fn sort_out(
        &mut self,
        clocks: &StepClocks<'_>,
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let (often, unasked) = self.share.room.asks();
        // Those before the one at hand.
        let read = self.read - 1;
        self.asks_at = read + often as u64 - (read + self.turn) % often as u64;
        self.let_go(clocks);
        self.share.has(self.len() + often);
        let recent = self.recent.len();
        if recent + often >= unasked || (recent > 0 && self.share.room.is_full()) {
            self.sort(None, may_take);
            self.share.has(self.len() + often);
        }
    }

    /// How many events it holds, each once for each step that does.
    fn len(&self) -> usize {
        let steps = self.steps.iter().map(|step| step.events.len());
        self.recent.len() + steps.sum::<usize>()
    }

    /// Let go of what `clocks` have passed, between two events.
    pub(crate) fn follow(&mut self, clocks: &StepClocks<'_>) {
        self.let_go(clocks);
        self.share.has(self.len() + self.share.room.asks().0);
    }

    /// Let go of what `clocks` have passed, before one of them goes back. How far they
    /// have come is not known then until it is asked again.
    pub(crate) fn before_a_clock_goes_back(&mut self, clocks: &StepClocks<'_>) {
        self.follow(clocks);
        for step in &mut self.steps {
            step.passed = None;
        }
    }

    /// Let go of the events that every clock of the steps before theirs has
    /// passed, and of those that are for no step. To do before a clock goes back
    /// ([`Self::before_a_clock_goes_back`]).
    fn let_go(&mut self, clocks: &StepClocks<'_>) {
        if self.len() == 0 {
            self.latest = None;
            return;
        }
        let mut moved = false;
        for step in &mut self.steps {
            moved |= step.let_go(clocks);
        }
        if !moved {
            return;
        }
        let mut latest = self.steps.iter().filter_map(Awaited::latest).max();
        self.recent.retain(|(_, event)| {
            let waits = self
                .steps
                .iter()
                .any(|step| step.waits_for(event, step.passed));
            if waits {
                latest = latest.max(Some(event.timestamp));
            }
            waits
        });
        self.latest = latest;
    }

    /// Hold each recent event after `after` for the steps that take it.
    fn sort(
        &mut self,
        after: Option<DateTime<Utc>>,
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let room = &self.share.room;
        let most = room.of_a_step();
        self.recent.retain(|(place, event)| {
            let at = event.timestamp;
            if Some(at) <= after {
                return true;
            }
            for step in &mut self.steps {
                if step.holds(event, step.passed, may_take) {
                    step.hold((at, *place), Arc::clone(event), most, room);
                }
            }
            false
        });
    }

    /// The type of each step, then of each absence, that can hold events, in the
    /// order of the pattern.
    pub(crate) fn types(&self) -> impl Iterator<Item = &str> {
        self.steps.iter().map(|step| &*step.ty)
    }

    /// What it holds, but for what `clocks` have passed and what a step refuses
    /// (`may_take`), whether it had asked them or not. `None` when that is
    /// nothing. `of_ands` are the events that the runs have in their `and`.
    pub(crate) fn held<'a>(
        &'a self,
        clocks: &StepClocks<'_>,
        of_ands: impl Iterator<Item = (When, &'a SharedEvent)>,
        may_take: impl Fn(Place, &SharedEvent) -> bool,
    ) -> Option<ReadAhead<&'a SharedEvent>> {
        let steps = self.steps.iter();
        let steps: Vec<_> = steps
            .map(|step| step.held(&self.recent, clocks, &may_take))
            .collect();
        // One that two steps hold has the same place in both.
        let mut events: Vec<_> = steps.iter().flat_map(|(held, _)| held).copied().collect();
        events.sort_by_key(|(when, _)| *when);
        events.dedup_by_key(|(when, _)| *when);
        if events.is_empty() {
            return None;
        }
        // Whether a run that goes on from its `and` reads one of these depends on which
        // of its own of that time were read before.
        let one_is_at = |at| {
            let first = events.partition_point(|(when, _)| when.0 < at);
            events.get(first).is_some_and(|(when, _)| when.0 == at)
        };
        let of_ands = of_ands.filter(|(_, event)| !event.time_unreadable());
        let beside: Vec<_> = of_ands.filter(|(when, _)| one_is_at(when.0)).collect();
        events.extend(beside);
        events.sort_by_key(|(when, _)| *when);
        events.dedup_by_key(|(when, _)| *when);
        let place = |held: &(When, _)| events.partition_point(|(when, _)| *when < held.0);
        let steps = steps.iter();
        let steps = steps.map(|(held, cut)| (held.iter().map(place).collect(), *cut));
        let given = |event| {
            let mut steps = self.steps.iter();
            steps.any(|step| step.given.contains_key(&given_as(event)))
        };
        let numbered = events.iter().enumerate();
        Some(ReadAhead {
            given: numbered
                .filter_map(|(at, (_, event))| given(event).then_some(at))
                .collect(),
            steps: steps.collect(),
            events: events.iter().map(|(_, event)| *event).collect(),
        })
    }

    /// Hold what a snapshot has, and nothing else, but for what a step refuses, by
    /// its type and by `may_take`: its condition may not be the one it had.
    pub(crate) fn hold_again(
        &mut self,
        held: Option<ReadAhead<SharedEvent>>,
        may_take: impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let held = held.map(|held| (held.events, held.steps, held.given));
        let (events, steps, given) = held.unwrap_or_default();
        self.recent.clear();
        self.read = events.len() as u64;
        self.asks_at = self.read;
        self.reads_on = false;
        let mut steps = steps.into_iter();
        for step in &mut self.steps {
            let (before, ty) = (std::mem::take(&mut step.before), Arc::clone(&step.ty));
            *step = Awaited::new((step.from, step.place), ty, before);
            let (places, cut) = steps.next().unwrap_or_default();
            step.cut = cut;
            for place in places {
                let event = &events[place];
                if *event.event_type == *step.ty && may_take(step.place, event) {
                    let when = (event.timestamp, place as u64);
                    step.events.push_back((when, Arc::clone(event)));
                }
            }
            step.part = (step.events.len() > FEW).then(|| self.share.room.part());
        }
        for step in self.last_step() {
            let given = given.iter().map(|&at| &events[at]);
            let given = given.filter(|event| event.event_type == step.ty);
            step.given = given.map(|e| (given_as(e), Arc::clone(e))).collect();
        }
        self.latest = self.steps.iter().filter_map(Awaited::latest).max();
        self.share.has(self.len() + self.share.room.asks().0);
    }

    /// After a restore: as many events have been read as the `places` that they have
    /// been given.
    pub(crate) fn goes_on_from(&mut self, places: u64) {
        self.read = places;
        self.asks_at = places;
    }

    /// The place of the event at hand among those that the pattern has read
    /// ([`Arrival::place`]). 0 for a pattern that holds none.
    #[inline]
    pub(crate) fn place_at_hand(ahead: &Option<Self>) -> u64 {
        ahead.as_ref().map_or(0, |ahead| ahead.read)
    }

    /// What the runs that take the event at hand read on.
    #[inline]
    pub(crate) fn after_the_event(ahead: &Option<Self>) -> Option<&Self> {
        ahead.as_ref().filter(|ahead| ahead.reads_on)
    }

    /// Whether `run`, which hides the event at hand ([`Run::hides`]), is to take it after
    /// all: in the `and` that opens the pattern, it does once an event that it has taken
    /// there is held no more, and hides nothing from then on. The run that the event at
    /// hand opens does not find that one: the clocks have passed it, as where a source
    /// is out of its own order, or it has left for want of room. As long as they are all
    /// held, that run finds them, and gives what this one would.
    pub(crate) fn hides_no_more(ahead: &Option<Self>, run: &mut Run) -> bool {
        let opened_there = |ahead: &&Self| ahead.opens == Some(run.current_state);
        let Some(ahead) = ahead.as_ref().filter(opened_there) else {
            return false;
        };
        let Some(and) = run.and_state.as_mut().filter(|_| ahead.sorted) else {
            return false;
        };
        let anchor = and.waiting_anchor().map(WaitingEvent::when);
        let is_held = |when| ahead.steps.iter().any(|step| step.has(when));
        if and.taken.iter().chain(&anchor).all(is_held) {
            return false;
        }
        and.after = None;
        true
    }

    /// Up to when an event that has opened a run in an `and` may be held no more, by
    /// `clocks` ([`Self::hides_no_more`]), and the state of that `and`. `None` for a
    /// pattern that no `and` opens.
    pub(crate) fn let_go_to(&self, clocks: &StepClocks<'_>) -> Option<(usize, DateTime<Utc>)> {
        let opens = self.opens?;
        let there = self.steps.iter().filter(|step| step.place.state == opens);
        let gone = there.map(|step| step.gone.max(step.cut).max(step.passed_by(clocks)));
        Some((opens, gone.max().flatten()?))
    }
}

/// Run `ask`, which reads conditions of events that a pattern has kept, at the
/// price of no event ([`ExprEvaluator::apart`]).
pub(crate) fn apart(evaluator: Option<&dyn ExprEvaluator>, ask: &mut dyn FnMut()) {
    match evaluator {
        Some(evaluator) => evaluator.apart(ask),
        None => ask(),
    }
}

/// Offer `event` to `run` ([`advance_run_shared`]), which reads on when it has
/// taken it, waits for another step, and `ahead` has some that comes after
/// ([`Ahead::meet`]). `key` is the partition of the run.
#[allow(clippy::inline_always)] // an event in time order costs no other call
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub(crate) fn offer(
    nfa: &Nfa,
    run: &mut Run,
    event: SharedEvent,
    limits: KleeneLimits,
    arrival: &Arrival,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    mode: EmissionMode,
    effects: &mut Effects,
    ahead: Option<&Ahead>,
    key: Option<&PartitionKey>,
) -> RunAdvanceResult {
    let advanced = advance_run_shared(
        nfa, run, event, limits, arrival, evaluator, parts, mode, effects,
    );
    match ahead {
        Some(ahead) if has_moved_on(&advanced, run) => ReadingOn {
            nfa,
            limits,
            arrival: Arrival {
                late: Duration::ZERO,
                ..*arrival
            },
            evaluator,
            parts,
            mode,
            ahead,
            key,
        }
        .read_on(run, effects),
        _ => advanced,
    }
}

/// Whether `run`, which was there before the event that it has taken, waits now for
/// events that it was not offered as they came. One that stays in its `and` was:
/// it has had all that was read since its first event.
#[inline]
fn has_moved_on(advanced: &RunAdvanceResult, run: &Run) -> bool {
    matches!(advanced, RunAdvanceResult::Continue) && run.and_state.is_none()
}

/// What a run that has just taken an event reads what `ahead` holds after it with.
pub(crate) struct ReadingOn<'a> {
    pub(crate) nfa: &'a Nfa,
    pub(crate) limits: KleeneLimits,
    /// None of these events comes behind another.
    pub(crate) arrival: Arrival,
    pub(crate) evaluator: Option<&'a dyn ExprEvaluator>,
    pub(crate) parts: &'a EventParts,
    pub(crate) mode: EmissionMode,
    pub(crate) ahead: &'a Ahead,
    /// The partition of the run.
    pub(crate) key: Option<&'a PartitionKey>,
}

impl ReadingOn<'_> {
    /// Offer `run` these events, in time order, those after the last that it has taken,
    /// until it has ended or there is no more. The event that it has just taken pays for
    /// none of them ([`apart`]).
    pub(crate) fn read_on(&self, run: &mut Run, effects: &mut Effects) -> RunAdvanceResult {
        let mut advanced = RunAdvanceResult::Continue;
        apart(self.evaluator, &mut || {
            advanced = self.read_each(run, effects);
        });
        advanced
    }

    fn read_each(&self, run: &mut Run, effects: &mut Effects) -> RunAdvanceResult {
        // The event that opened it waits in its `and`, where it has taken none.
        let opened = |run: &Run| Some((run.and_state.as_ref()?.after?, u64::MAX));
        let latest = run.latest_event_time.map(|at| (at, run.latest_event_place));
        let Some(mut after) = latest.or_else(|| opened(run)) else {
            return RunAdvanceResult::Continue;
        };
        let mut parts = self.parts.for_held();
        let mut cut = false;
        while let Some((from, (when, event))) = self.next(run, after, &mut cut) {
            if run.event_time_excludes(event.timestamp) {
                break;
            }
            after = *when;
            // Two operands can take events of one type.
            let holds = |(at, step): &(usize, &Awaited)| {
                *at == from || (step.is_awaited(run) && step.has(when))
            };
            let steps = self.ahead.steps.iter().enumerate();
            parts.hold(steps.filter(holds).map(|(_, step)| step.place));
            let arrival = Arrival {
                place: when.1,
                ..self.arrival
            };
            match advance_run_shared(
                self.nfa,
                run,
                Arc::clone(event),
                self.limits,
                &arrival,
                self.evaluator,
                &parts,
                self.mode,
                effects,
            ) {
                RunAdvanceResult::NoMatch | RunAdvanceResult::Held | RunAdvanceResult::Continue => {
                }
                ended => return ended,
            }
        }
        RunAdvanceResult::Continue
    }

    /// The first event after `after` of those held where `run` waits now, and for which
    /// step: for the operands of its `and` that are left, and for all the absences that
    /// it watches. Whether it may miss one is said once (`cut`).
    fn next(
        &self,
        run: &Run,
        after: When,
        cut: &mut bool,
    ) -> Option<(usize, &(When, SharedEvent))> {
        let mut first: Option<(usize, &(When, SharedEvent))> = None;
        for (at, step) in self.ahead.steps.iter().enumerate() {
            if !step.is_awaited(run) {
                continue;
            }
            if !*cut && step.cut > Some(after.0) {
                *cut = true;
                self.ahead.runs_cut.note(1);
            }
            let next = step.next(run, self.key, after);
            if let Some(next) = next.filter(|(when, _)| first.is_none_or(|(_, is)| *when < is.0)) {
                first = Some((at, next));
            }
        }
        first
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};

    use chrono::DateTime;
    use rustc_hash::FxHashMap;
    use varpulis_core::ast::{BinOp, Expr};
    use varpulis_core::{Event, Value};

    use super::*;
    use crate::nfa::NfaCompiler;
    use crate::types::{CompareOp, Predicate, SasePattern};
    use crate::SaseEngine;

    fn step(ty: &str, of: Option<&str>) -> SasePattern {
        let same_key = |of: &str| Predicate::CompareRef {
            field: "k".into(),
            op: CompareOp::Eq,
            ref_alias: of.into(),
            ref_field: "k".into(),
        };
        SasePattern::Event {
            event_type: ty.into(),
            predicate: of.map(same_key),
            alias: Some(ty.to_lowercase()),
        }
    }

    /// A step on a type, or an absence of it: `!B` for that of `B`.
    fn of_type(ty: &str) -> SasePattern {
        match ty.strip_prefix('!') {
            Some(ty) => SasePattern::Not(Box::new(step(ty, None))),
            None => step(ty, None),
        }
    }

    fn sequence(steps: Vec<SasePattern>) -> Nfa {
        NfaCompiler::new().compile(&SasePattern::Seq(steps))
    }

    /// What a pattern of `nfa` holds, alone in its engine.
    fn ahead_of(nfa: &Nfa) -> Ahead {
        Ahead::new(nfa, false, &mut Vec::new(), &HeldAhead::default(), &|_| {
            false
        })
        .unwrap()
    }

    fn event(ty: &str, k: i64, secs: i64) -> SharedEvent {
        let mut event = Event::new(ty).with_field("k", Value::Int(k));
        event.timestamp = DateTime::from_timestamp(secs, 0).unwrap();
        Arc::new(event)
    }

    fn key(event: &Event) -> i64 {
        event.get("k").and_then(Value::as_int).unwrap()
    }

    /// What the pattern would hold for each of its steps, by time and key, were
    /// the clocks of `A` and `B` these.
    fn held(ahead: &Ahead, clocks: [Option<i64>; 2]) -> Vec<Vec<(i64, i64)>> {
        let of = |ty: usize| clocks[ty].map(|secs| DateTime::from_timestamp(secs, 0).unwrap());
        let clocks = StepClocks::new(&of);
        let of = |step: &Awaited| {
            let (held, _) = step.held(&ahead.recent, &clocks, &|_, _| true);
            let shown = |(when, event): &(When, &SharedEvent)| (when.0.timestamp(), key(event));
            held.iter().map(shown).collect()
        };
        ahead.steps.iter().map(of).collect()
    }

    /// Read `event` with the clocks of `A` and `B`.
    fn read(
        ahead: &mut Ahead,
        pattern: (&Nfa, Option<&str>),
        event: &SharedEvent,
        clocks: [Option<i64>; 2],
    ) {
        read_if(ahead, pattern, event, clocks, &|_, _| true);
    }

    /// The same, where a step may refuse an event.
    fn read_if(
        ahead: &mut Ahead,
        (nfa, field): (&Nfa, Option<&str>),
        event: &SharedEvent,
        clocks: [Option<i64>; 2],
        may_take: &impl Fn(Place, &SharedEvent) -> bool,
    ) {
        let of = |ty: usize| DateTime::from_timestamp((*clocks.get(ty)?)?, 0);
        if ahead.has_to_ask(event) {
            ahead.ask(event, &StepClocks::new(&of), nfa, field, None, may_take);
        }
        ahead.note(event);
    }

    /// A run reads on what the clocks of all the earlier steps have not come to:
    /// an event of theirs can still come before it.
    #[test]
    fn a_run_reads_on_what_an_earlier_clock_has_not_come_to() {
        let nfa = sequence(vec![step("A", None), step("B", None), step("C", None)]);
        let mut types = Vec::new();
        let mut ahead =
            Ahead::new(&nfa, false, &mut types, &HeldAhead::default(), &|_| false).unwrap();
        assert_eq!(types.iter().map(|ty| &**ty).collect::<Vec<_>>(), ["A", "B"]);
        let mut reads_on = |ty, secs, clocks| {
            read(&mut ahead, (&nfa, None), &event(ty, 0, secs), clocks);
            (ahead.reads_on, held(&ahead, clocks))
        };
        let clocks = [None, None];
        assert_eq!(
            reads_on("C", 5, clocks),
            (false, vec![vec![], vec![(5, 0)]])
        );
        reads_on("C", 7, clocks);
        // The `A`s have no clock yet: one can come before both.
        let both = vec![(5, 0), (7, 0)];
        let clocks = [None, Some(3)];
        assert_eq!(
            reads_on("B", 3, clocks),
            (true, vec![vec![(3, 0)], both.clone()])
        );
        // No `A` can come before that `B`. The clock of the `B`s is behind.
        let clocks = [Some(6), Some(3)];
        assert_eq!(reads_on("A", 6, clocks), (true, vec![vec![], both]));
        // Both have come to 6, and a `B` comes late.
        let clocks = [Some(6), Some(6)];
        assert_eq!(reads_on("B", 4, clocks), (true, vec![vec![], vec![(7, 0)]]));
        // Nothing is held after this one.
        let clocks = [Some(8), Some(6)];
        assert_eq!(
            reads_on("A", 8, clocks),
            (false, vec![vec![], vec![(7, 0)]])
        );
    }

    /// An event that comes behind others, all of them over, is held as any other: a
    /// run that comes behind it reads on.
    #[test]
    fn an_event_behind_others_that_have_gone_is_found() {
        let types = ["A", "B", "C", "D"];
        let nfa = sequence(types.map(|ty| step(ty, None)).to_vec());
        let mut ahead = ahead_of(&nfa);
        let of_a = Some(7);
        read(&mut ahead, (&nfa, None), &event("A", 0, 7), [of_a, None]);
        read(&mut ahead, (&nfa, None), &event("C", 0, 4), [of_a, None]);
        assert!(!ahead.reads_on);
        read(&mut ahead, (&nfa, None), &event("B", 0, 3), [of_a, Some(3)]);
        assert!(ahead.reads_on);
        let of_the_third = ahead.steps[1].events.iter().map(|(when, _)| when.0);
        assert_eq!(
            of_the_third.map(|at| at.timestamp()).collect::<Vec<_>>(),
            [4]
        );
    }

    /// Where the sources of the earlier steps do not lag, a pattern holds a few
    /// events at most, whatever the number it reads.
    #[test]
    fn what_the_clocks_have_passed_does_not_pile_up() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for secs in 0..1_000 {
            let clocks = [Some(2_000), None];
            read(&mut ahead, (&nfa, None), &event("B", 0, secs), clocks);
            assert!(ahead.recent.len() < UNASKED);
        }
        assert!(ahead.steps[0].events.is_empty());
    }

    /// Under `.latest()`, an event completes one match for as long as a run can come
    /// behind it. The mark goes then, and with the event where there is no room.
    #[test]
    fn the_mark_of_an_event_that_has_completed_a_match_goes_with_it() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for secs in 1..=30 {
            let of_b = event("B", 0, secs);
            read(&mut ahead, (&nfa, None), &of_b, [Some(0), Some(secs)]);
            assert!(ahead.completes_first(&of_b));
            assert!(!ahead.completes_first(&of_b));
        }
        let mut marks = |of_a: i64| {
            let of = |ty: usize| DateTime::from_timestamp([of_a, 30][ty], 0);
            ahead.follow(&StepClocks::new(&of));
            ahead.steps[0].given.len()
        };
        assert_eq!([marks(0), marks(12), marks(30)], [30, 18, 0]);

        let room = HeldAhead::default();
        let mut step = Awaited::new((1, Place::step(2)), "B".into(), Box::new([0]));
        for place in 1..=3 {
            let of_b = event("B", 0, 5);
            step.given.insert(given_as(&of_b), Arc::clone(&of_b));
            step.hold((of_b.timestamp, place), of_b, 2, &room);
        }
        assert_eq!((step.events.len(), step.given.len()), (2, 2));
    }

    /// In an `and` that ends the pattern, each operand of the type of an event that has
    /// completed a match has its mark: one that lets the event go for want of room leaves
    /// the mark of the others. A step before the `and` has none.
    #[test]
    fn each_operand_of_a_last_and_has_the_mark_of_what_has_completed_a_match() {
        let and = all_of(["A", "A", "B"].map(of_type).to_vec());
        let nfa = sequence(vec![of_type("C"), of_type("A"), and]);
        let mut ahead = ahead_of(&nfa);
        let of_a = event("A", 0, 5);
        read(&mut ahead, (&nfa, None), &of_a, [None; 2]);
        assert!(ahead.completes_first(&of_a) && !ahead.completes_first(&of_a));
        let marks = |ahead: &Ahead| ahead.steps.iter().map(|step| step.given.len()).collect();
        let marked: Vec<usize> = marks(&ahead);
        assert_eq!(marked, [0, 1, 1, 0]);

        let (_, since) = snapshot(&ahead, 0).unwrap();
        let mut back = ahead_of(&nfa);
        back.hold_again(Some(since), |_, _| true);
        assert_eq!(marks(&back), marked);
        for (last, first) in [(1, false), (2, true)] {
            for step in &mut back.steps[1..=last] {
                step.given.clear();
            }
            assert_eq!(back.completes_first(&of_a), first);
        }
    }

    /// The clocks are asked as the pattern reads, whether what it reads is for a
    /// later step or not.
    #[test]
    fn events_for_no_later_step_let_go_of_what_the_clocks_have_passed() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for secs in 0..500 {
            read(&mut ahead, (&nfa, None), &event("B", 0, secs), [None, None]);
        }
        assert_eq!(ahead.len(), 500);
        // None of these is kept: a run that waits has refused them.
        for secs in 1_000..1_064 {
            let event = event("A", 0, secs);
            let clock = |_| Some(event.timestamp);
            if ahead.has_to_ask(&event) {
                let clocks = StepClocks::new(&clock);
                ahead.ask(&event, &clocks, &nfa, None, None, |_, _| true);
            }
        }
        assert_eq!(ahead.len(), 0);
    }

    /// A step is asked whether it takes an event when the answer is needed: not
    /// for one that the clocks pass before. The events it lets through are the
    /// same, in the same order, whether it is asked at the event that makes too
    /// many of them, at one that a run may read on from, for those after it, or
    /// for a snapshot, which leaves what is held as it was.
    #[test]
    fn a_step_is_asked_for_an_event_when_the_answer_is_needed() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let asked = RefCell::new(Vec::new());
        // It refuses the odd ones.
        let may_take = |_, event: &SharedEvent| {
            asked.borrow_mut().push(key(event));
            key(event) % 2 == 0
        };
        let read = |ahead: &mut Ahead, ty, k, secs, clock| {
            let event = event(ty, k, secs);
            read_if(ahead, (&nfa, None), &event, [clock, None], &may_take);
        };

        // The clock of the `A`s goes on every two hundred events.
        let mut in_step = ahead_of(&nfa);
        for secs in 0..2_000 {
            let of_a = secs - secs % 200;
            let ty = if secs == of_a { "A" } else { "B" };
            read(&mut in_step, ty, secs, secs, Some(of_a));
        }
        assert!(asked.take().is_empty());

        // Two at one time, and some behind the one before them.
        let times = [1, 5, 3, 7, 3, 9, 8];
        let few = || {
            let mut ahead = ahead_of(&nfa);
            for (k, secs) in (0..).zip(times) {
                read(&mut ahead, "B", k, secs, None);
            }
            ahead
        };
        let let_through = vec![(1, 0), (3, 2), (3, 4), (8, 6)];
        let shown = |ahead: &Ahead| {
            let of = ahead
                .held(&StepClocks::new(&|_| None), std::iter::empty(), may_take)
                .unwrap();
            let at = |event: &&SharedEvent| (event.timestamp.timestamp(), key(event));
            assert_eq!(of.steps, [((0..of.events.len()).collect(), None)]);
            of.events.iter().map(at).collect::<Vec<_>>()
        };
        let (snapshot, mut read_on, mut too_many) = (few(), few(), few());
        assert!(asked.take().is_empty());
        assert_eq!(shown(&snapshot), let_through);
        assert_eq!(asked.take(), [0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(snapshot.recent.len(), times.len());

        // An `A` that the first step refuses, one that comes after four of them,
        // and one before them all.
        read(&mut read_on, "A", 1, 4, None);
        assert_eq!(asked.take(), [1]);
        read(&mut read_on, "A", 0, 4, None);
        assert_eq!(asked.take(), [0, 1, 3, 5, 6]);
        assert_eq!(shown(&read_on), let_through);
        assert_eq!(asked.take(), [0, 2, 4]);
        read(&mut read_on, "A", 0, 0, None);
        assert_eq!(asked.take(), [0, 0, 2, 4]);
        assert_eq!(shown(&read_on), let_through);
        assert!(asked.take().is_empty());

        for k in times.len()..=256 {
            assert!(asked.take().is_empty());
            read(&mut too_many, "B", 2 * k as i64 + 1, 20, None);
        }
        assert_eq!(asked.take().len(), 256);
        assert_eq!(shown(&too_many), let_through);
        assert_eq!(asked.take(), [513]);
    }

    /// What a run has asked of an event is not asked again: the event is kept
    /// unless each step that it could be for has refused it.
    #[test]
    fn an_event_is_kept_unless_each_of_its_steps_has_refused_it() {
        let types = ["A", "B", "C", "B"];
        let ahead = ahead_of(&sequence(types.map(|ty| step(ty, None)).to_vec()));
        let [b, c, last] = [0, 1, 2].map(|at| ahead.steps[at].place);
        let is_refused =
            |ty, by: &[Place]| ahead.is_refused(&event(ty, 0, 1), |place| by.contains(&place));
        assert!(!is_refused("B", &[]) && !is_refused("B", &[b, c]) && is_refused("B", &[b, last]));
        assert!(!is_refused("C", &[b, last]) && is_refused("C", &[c]));
        assert!(is_refused("A", &[]));
    }

    /// Where a run takes what would open another, a later step that takes the
    /// type of the first is read as it comes: the pattern holds nothing. An absence
    /// that forbids it takes nothing.
    #[test]
    fn a_step_that_takes_the_first_type_again_holds_nothing_under_stnm() {
        let holds = |types: &[&str], takes_starts| {
            let nfa = sequence(types.iter().map(|ty| of_type(ty)).collect());
            Ahead::new(
                &nfa,
                takes_starts,
                &mut Vec::new(),
                &HeldAhead::default(),
                &|_| false,
            )
            .is_some()
        };
        for again in [&["A", "B", "A"][..], &["A", "A", "B"], &["A", "A", "!B"]] {
            assert!(holds(again, false) && !holds(again, true), "{again:?}");
        }
        assert!(holds(&["A", "B", "B"], true) && holds(&["A", "B", "!A"], true));
    }

    /// For each place where a pattern of `steps` holds events, their type and those
    /// whose clocks say how long; then the types that a run reads on from. As for
    /// [`Ahead::new`], `takes_starts`, and `lags` the types that can come behind their
    /// own events.
    fn waits(
        steps: Vec<SasePattern>,
        takes_starts: bool,
        lags: &[&str],
    ) -> (Vec<String>, Vec<String>) {
        let (nfa, mut types) = (sequence(steps), Vec::new());
        let (room, lags) = (HeldAhead::default(), |ty: &str| lags.contains(&ty));
        let Some(ahead) = Ahead::new(&nfa, takes_starts, &mut types, &room, &lags) else {
            return (Vec::new(), Vec::new());
        };
        let of = |step: &Awaited| {
            let mut before: Vec<_> = step.before.iter().map(|&ty| &*types[ty]).collect();
            before.sort_unstable();
            format!("{} after {}", step.ty, before.join(" "))
        };
        let from = ahead.takes.iter().map(|(ty, _)| ty.to_string());
        (ahead.steps.iter().map(of).collect(), from.collect())
    }

    /// The `and` of `operands`.
    fn all_of(operands: Vec<SasePattern>) -> SasePattern {
        let mut operands = operands.into_iter();
        let first = operands.next().unwrap();
        operands.fold(first, |all, one| {
            SasePattern::And(Box::new(all), Box::new(one))
        })
    }

    /// An operand of an `and` holds what it takes as long as an event of a step before
    /// or of another operand has not come, or one of its own type where the `and` opens
    /// the pattern, and a step after the `and`, or an absence, as
    /// long as one of its operands has not. A run reads on from each event but that of
    /// the last step: from those of an `and` that ends the pattern where it opens it too.
    /// Where a run takes what would open another, an `and` that opens the pattern holds
    /// nothing, nor one that takes the type of the first step.
    #[test]
    fn the_operands_of_an_and_wait_for_one_another() {
        let and = |types: &[&str]| all_of(types.iter().map(|ty| of_type(ty)).collect());
        let of = |ty: &str| of_type(ty);
        type Row<'a> = (Vec<SasePattern>, &'a [&'a str], &'a [&'a str], bool);
        let rows: [Row<'_>; 9] = [
            (
                vec![and(&["A", "B"])],
                &["A after A B", "B after A B"],
                &["A", "B"],
                false,
            ),
            (vec![and(&["A", "A"])], &[], &[], false),
            (
                vec![and(&["A", "A", "B"])],
                &["A after A B", "A after A B", "B after A B"],
                &["A", "A", "B"],
                false,
            ),
            (
                vec![of("C"), and(&["A", "B"])],
                &["A after B C", "B after A C"],
                &["C"],
                true,
            ),
            (
                vec![of("A"), and(&["A", "B"])],
                &["A after B", "B after A"],
                &["A"],
                false,
            ),
            (
                vec![and(&["A", "B"]), of("C")],
                &["A after A B", "B after A B", "C after A B"],
                &["A", "B"],
                false,
            ),
            (
                vec![of("C"), and(&["A", "B"]), of("D")],
                &["A after B C", "B after A C", "D after A B C"],
                &["C", "A", "B"],
                true,
            ),
            (
                vec![and(&["A", "B"]), of("!C"), of("!A")],
                &["A after A B", "B after A B", "C after A B", "A after A B"],
                &["A", "B"],
                false,
            ),
            (
                vec![and(&["A", "B"]), and(&["C", "A"])],
                &["A after A B", "B after A B", "C after A B", "A after B C"],
                &["A", "B"],
                false,
            ),
        ];
        for (steps, held, from, under_stnm) in rows {
            let told = format!("{steps:?}");
            let (holds, reads_on) = waits(steps.clone(), false, &[]);
            assert_eq!(
                (&holds[..], &reads_on[..]),
                (&to_text(held)[..], &to_text(from)[..]),
                "{told}"
            );
            assert_eq!(!waits(steps, true, &[]).0.is_empty(), under_stnm, "{told}");
        }
    }

    fn to_text(of: &[&str]) -> Vec<String> {
        of.iter().map(ToString::to_string).collect()
    }

    /// An `and` whose operands take other events when the types come in another order
    /// holds nothing: where one takes events of two types, or where of two options for
    /// one type the second can be judged before the first, or, in one operand, one before
    /// the other.
    #[test]
    fn an_and_that_depends_on_the_order_of_its_types_holds_nothing() {
        // `A.b`: one of `A` whose `k` is that of `b`.
        let of = |written: &str, alias: &str| {
            let (ty, of) = written
                .split_once('.')
                .map_or((written, None), |(ty, of)| (ty, Some(of)));
            match step(ty, of) {
                SasePattern::Event {
                    event_type,
                    predicate,
                    ..
                } => SasePattern::Event {
                    event_type,
                    predicate,
                    alias: Some(alias.into()),
                },
                other => other,
            }
        };
        let or = |one, other| SasePattern::Or(Box::new(one), Box::new(other));
        let rows = [
            (vec![or(of("A", "a"), of("C", "a")), of("B", "b")], false),
            (vec![or(of("A", "a"), of("A", "a")), of("B", "b")], true),
            (vec![or(of("A", "a"), of("A.b", "a")), of("B", "b")], false),
            (vec![or(of("A.b", "a"), of("A.b", "a")), of("B", "b")], true),
            (vec![of("A.b", "p"), of("A", "q"), of("B", "b")], false),
            (vec![of("A", "q"), of("A.b", "p"), of("B", "b")], true),
            (vec![of("A.b", "p"), of("A.b", "q"), of("B", "b")], true),
            // `p` is judged once `q` has its event.
            (vec![of("A.q", "p"), of("A", "q"), of("B", "b")], true),
            // `q` waits for `c`, which waits for `b`.
            (
                vec![of("A.b", "p"), of("A.c", "q"), of("B", "b"), of("C.b", "c")],
                true,
            ),
            (
                vec![of("A.b", "p"), of("A.c", "q"), of("B", "b"), of("C", "c")],
                false,
            ),
            // `c` waits for `b` whichever of its options takes its event.
            (
                vec![
                    of("A.b", "p"),
                    of("A.c", "q"),
                    of("B", "b"),
                    or(of("C.b", "c"), of("C.b", "c")),
                ],
                true,
            ),
        ];
        for (operands, holds) in rows {
            let told = format!("{operands:?}");
            let held = waits(vec![all_of(operands)], false, &[]).0;
            assert_eq!(!held.is_empty(), holds, "{told}");
        }
    }

    /// Each absence that ends the pattern holds what it forbids, as long as an event
    /// of any step before it has not come, its own type included where a step takes
    /// it. Where no step takes another, it holds only if that type can come behind
    /// its own events. One that a step follows holds nothing, nor does its pattern,
    /// nor one with a closure or an `or` anywhere.
    #[test]
    fn the_absences_at_the_end_hold_what_they_forbid() {
        let holds_if = |steps, lags: &[&str]| waits(steps, false, lags).0;
        let holds = |steps| holds_if(steps, &[]);
        let rows: [(&[&str], &[&str]); 9] = [
            (&["A", "!B"], &["B after A"]),
            (&["A", "B", "!C"], &["B after A", "C after A B"]),
            (&["A", "!B", "!C"], &["B after A", "C after A"]),
            (
                &["A", "B", "!A", "!C"],
                &["B after A", "A after A B", "C after A B"],
            ),
            (&["A", "A", "!A", "!B"], &["B after A"]),
            (&["A", "!A"], &[]),
            (&["A", "!B", "C"], &[]),
            (&["A", "B", "!C", "D", "!C"], &[]),
            (&["A"], &[]),
        ];
        let steps_of = |types: &[&str]| types.iter().map(|ty| of_type(ty)).collect();
        for (types, held) in rows {
            assert_eq!(holds(steps_of(types)), held, "{types:?}");
        }
        // Where the host says that `A` comes behind its own events.
        let rows: [(&[&str], &[&str]); 3] = [
            (&["A", "!A"], &["A after A"]),
            (&["A", "A", "!A", "!B"], &["A after A", "B after A"]),
            (&["A", "!B"], &["B after A"]),
        ];
        for (types, held) in rows {
            assert_eq!(holds_if(steps_of(types), &["A"]), held, "{types:?}");
        }
        let two = || (Box::new(of_type("B")), Box::new(of_type("C")));
        let all = SasePattern::KleenePlus(Box::new(of_type("B")));
        let or = SasePattern::Or(two().0, two().1);
        for one in [all, or] {
            for before in [vec![], vec![of_type("A")]] {
                let steps = [before, vec![one.clone(), of_type("!D")]].concat();
                assert_eq!(holds(steps.clone()), [""; 0], "{steps:?}");
            }
        }
    }

    /// A step holds 10,000 events while the patterns of its engine hold 100,000 in
    /// all. Once they hold more, one that has more than an equal part lets the
    /// earliest go as it holds its next.
    #[test]
    fn the_steps_of_an_engine_share_the_room_once_it_is_full() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let room = HeldAhead::default();
        let pattern = |_| Ahead::new(&nfa, false, &mut Vec::new(), &room, &|_| false).unwrap();
        let mut patterns: Vec<Ahead> = (0..25).map(pattern).collect();
        let mut secs = 0;
        // Read so many `B`s, a second apart: how many the step holds once asked.
        let mut hold = |ahead: &mut Ahead, events: usize| {
            for _ in 0..events {
                secs += 1;
                read(ahead, (&nfa, None), &event("B", 0, secs), [None, None]);
            }
            ahead.sort(None, &|_, _| true);
            ahead.steps[0].events.len()
        };
        assert_eq!(hold(&mut patterns[0], 10_100), 10_000);
        for ahead in &mut patterns[1..] {
            assert_eq!(hold(ahead, 3_900), 3_900);
        }
        // 103,600 of them: a part is 4,000, with those that a pattern keeps until it
        // asks.
        assert!(room.is_full());
        // A snapshot has all that the step still holds.
        let (keys, _) = snapshot(&patterns[0], 0).unwrap();
        assert_eq!(keys.len(), 10_000);
        assert!((4_000 - 64..=4_000).contains(&hold(&mut patterns[0], 65)));
        assert!(!room.is_full());
        // A pattern that goes gives its room back, and so does what the clocks have
        // passed.
        patterns.truncate(20);
        assert_eq!(hold(&mut patterns[0], 11_000), 10_000);
        let all = |_| DateTime::from_timestamp(1_000_000, 0);
        for ahead in &mut patterns[1..] {
            ahead.follow(&StepClocks::new(&all));
        }
        assert_eq!(room.0.parts.load(Ordering::Relaxed), 1);
        assert!(room.0.held.load(Ordering::Relaxed) <= 10_000 + UNASKED + 19 * 64);
        drop(patterns);
        for left in [&room.0.held, &room.0.parts, &room.0.patterns] {
            assert_eq!(left.load(Ordering::Relaxed), 0);
        }
    }

    /// Where an engine has more patterns than there is room for what each may keep
    /// unasked, each keeps an equal part of the events in all, whether it has asked
    /// what they are for or not, and asks the clocks the more often.
    #[test]
    fn the_events_that_nothing_has_asked_about_take_room_as_the_others_do() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        for (many, part) in [(2_000, 50), (10_000, 16)] {
            let room = HeldAhead::default();
            let pattern = |_| Ahead::new(&nfa, false, &mut Vec::new(), &room, &|_| false).unwrap();
            let mut patterns: Vec<Ahead> = (0..many).map(pattern).collect();
            // Those that hold a few take no part, and nor does what they keep unasked.
            let most = SHARED.max(many * 2 * FEW);
            for secs in 0..150 {
                let event = event("B", 0, secs);
                for ahead in &mut patterns {
                    read(ahead, (&nfa, None), &event, [None, None]);
                    assert!(ahead.recent.len() < part);
                }
                let all: usize = patterns.iter().map(Ahead::len).sum();
                assert!(all <= most, "{all} at {secs}");
            }
            // Each has the latest that it read.
            for ahead in &patterns {
                let has = held(ahead, [None, None]).remove(0);
                assert!(has.len() >= part * 4 / 5, "{}", has.len());
                let latest = 150 - has.len() as i64..150;
                assert!(has.into_iter().eq(latest.map(|secs| (secs, 0))));
            }
            // In step, a fifth of its part at most.
            for secs in 150..200 {
                let event = event("B", 0, secs);
                for ahead in &mut patterns {
                    read(ahead, (&nfa, None), &event, [Some(secs), None]);
                }
            }
            assert!(patterns.iter().all(|ahead| ahead.len() <= part / 5));
        }
    }

    /// No more than two of a hundred and twenty-eight patterns ask at one event
    /// what the events they have kept are for.
    #[test]
    fn the_patterns_of_an_engine_ask_in_turn() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let room = HeldAhead::default();
        let pattern = |_| Ahead::new(&nfa, false, &mut Vec::new(), &room, &|_| false).unwrap();
        let mut patterns: Vec<Ahead> = (0..128).map(pattern).collect();
        let asked = Cell::new(0);
        let may_take = |_, _: &SharedEvent| {
            asked.set(asked.get() + 1);
            true
        };
        let mut all = 0;
        for secs in 0..700 {
            let event = event("B", 0, secs);
            for ahead in &mut patterns {
                read_if(ahead, (&nfa, None), &event, [None, None], &may_take);
            }
            assert!(asked.get() < 2 * UNASKED);
            all += asked.take();
        }
        assert!(all > patterns.len() * (700 - UNASKED));
    }

    /// The keys of the events that a snapshot of `ahead` has, and the snapshot, the
    /// clock of the first step's type being at `clock`.
    fn snapshot(ahead: &Ahead, clock: i64) -> Option<(Vec<i64>, ReadAhead<SharedEvent>)> {
        let clock = |_| DateTime::from_timestamp(clock, 0);
        let held = ahead.held(&StepClocks::new(&clock), std::iter::empty(), |_, _| true)?;
        let keys = held.events.iter().map(|event| key(event)).collect();
        let held = ReadAhead {
            events: held.events.into_iter().cloned().collect(),
            steps: held.steps,
            given: held.given,
        };
        Some((keys, held))
    }

    /// A snapshot has each event once, whatever the number of steps that hold it,
    /// but for what the clocks have passed. What is put back is read in the same
    /// order, those of one time in the order they came, before what comes next.
    #[test]
    fn a_snapshot_has_each_event_once_in_the_order_it_is_read() {
        let nfa = sequence(vec![step("A", None), step("B", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for (k, secs) in [(1, 9), (2, 4), (3, 9), (4, 2)] {
            let of_b = event("B", k, secs);
            read(&mut ahead, (&nfa, None), &of_b, [None; 2]);
            // That one completes a match, under `.latest()`.
            assert!(k != 3 || ahead.completes_first(&of_b));
        }
        let of_each_step = |has: &ReadAhead<_>| -> Vec<Vec<usize>> {
            let steps = has.steps.iter();
            steps.map(|(places, _)| places.clone()).collect()
        };
        let (keys, all) = snapshot(&ahead, 1).unwrap();
        assert_eq!(keys, [4, 2, 1, 3]);
        assert_eq!(of_each_step(&all), [[0, 1, 2, 3], [0, 1, 2, 3]]);
        assert_eq!(all.given, [3]);
        let (keys, since) = snapshot(&ahead, 2).unwrap();
        assert_eq!(keys, [2, 1, 3]);
        assert_eq!(of_each_step(&since), [[0, 1, 2], [0, 1, 2]]);
        assert_eq!(since.given, [2]);
        let [_, first_of_nine, given] = &since.events.clone()[..] else {
            panic!("three events");
        };
        assert!(snapshot(&ahead, 9).is_none());

        // The second step refuses one of them now.
        let mut back = ahead_of(&nfa);
        read(&mut back, (&nfa, None), &event("B", 8, 5), [None; 2]);
        let first = back.steps[0].place;
        let may_take =
            |place, event: &SharedEvent| place == first || event.get("k") != Some(&Value::Int(1));
        back.hold_again(Some(since), may_take);
        assert!(back.completes_first(first_of_nine) && !back.completes_first(given));
        read(&mut back, (&nfa, None), &event("B", 5, 9), [None; 2]);
        let all = vec![(4, 2), (9, 1), (9, 3), (9, 5)];
        let of_the_second = vec![(4, 2), (9, 3), (9, 5)];
        assert_eq!(held(&back, [None; 2]), [all, of_the_second]);
        back.hold_again(None, |_, _| true);
        assert_eq!(held(&back, [None; 2]), [vec![], vec![]]);
    }

    /// A run finds its next event by the values that its step compares, among
    /// those held before it read on and since, in time order whatever the order
    /// they came in, and among those of its partition alone.
    #[test]
    fn a_run_finds_its_next_event_by_its_values_in_time_order() {
        for (of, field) in [(Some("a"), None), (None, Some("k")), (Some("a"), Some("k"))] {
            let nfa = sequence(vec![step("A", None), step("B", of)]);
            let mut ahead = ahead_of(&nfa);
            let read = |ahead: &mut Ahead, ty, k, secs, clock| {
                let event = event(ty, k, secs);
                read(ahead, (&nfa, field), &event, [clock, None]);
                event
            };
            for (k, secs) in [(1, 5), (2, 6), (1, 9)] {
                read(&mut ahead, "B", k, secs, None);
            }
            read(&mut ahead, "A", 1, 5, None);
            assert!(ahead.reads_on);
            read(&mut ahead, "B", 1, 7, None);
            read(&mut ahead, "B", 2, 7, None);
            assert!(!ahead.reads_on);
            let a = read(&mut ahead, "A", 1, 5, None);
            let of_b = [(5, 1), (6, 2), (7, 1), (7, 2), (9, 1)];
            assert_eq!(held(&ahead, [None; 2]), [of_b]);
            let mut run = Run::new(ahead.steps[0].from);
            run.push(Arc::clone(&a), Some("a".into()));
            let key = field.and_then(|field| PartitionKey::read(&a, field));
            let mut after = (a.timestamp, u64::MAX);
            let mut found = Vec::new();
            while let Some((when, event)) = ahead.steps[0].next(&run, key.as_ref(), after) {
                found.push(event.timestamp.timestamp());
                after = *when;
            }
            assert_eq!(found, [7, 9], "{of:?} {field:?}");
            // What the clock of `A` passes leaves both the list and its index.
            read(&mut ahead, "A", 3, 7, Some(7));
            assert_eq!(held(&ahead, [Some(7), None]), [[(9, 1)]]);
            assert_eq!(ahead.steps[0].filed.as_ref().unwrap().places.len(), 1);
            read(&mut ahead, "A", 3, 8, Some(9));
            assert!(ahead.steps[0].events.is_empty() && ahead.steps[0].filed.is_none());
        }
    }

    /// Reads `k == a.k`, and counts how many times it is asked with an event
    /// that a run has taken.
    #[derive(Default)]
    struct Counting(AtomicUsize);

    impl ExprEvaluator for Counting {
        fn eval(
            &self,
            _: &Expr,
            event: &Event,
            captured: &FxHashMap<String, SharedEvent>,
        ) -> Option<Value> {
            let taken = captured.get("a")?;
            self.0.fetch_add(1, Ordering::Relaxed);
            Some(Value::Bool(event.get("k") == taken.get("k")))
        }

        fn indexable_comparisons(&self) -> bool {
            true
        }
    }

    /// A late run of an absence asks the condition of the events held that carry
    /// its value, and of no other.
    #[test]
    fn a_late_run_of_an_absence_asks_the_events_of_its_value_alone() {
        let same_key = Predicate::Expr(Box::new(Expr::Binary {
            op: BinOp::Eq,
            left: Box::new(Expr::Ident("k".into())),
            right: Box::new(Expr::Member {
                expr: Box::new(Expr::Ident("a".into())),
                member: "k".into(),
            }),
        }));
        let ack = SasePattern::Event {
            event_type: "B".into(),
            predicate: Some(same_key),
            alias: None,
        };
        let absence = SasePattern::Seq(vec![of_type("A"), SasePattern::Not(Box::new(ack))]);
        let within = Duration::from_hours(1);
        let mut engine = SaseEngine::new(SasePattern::Within(Box::new(absence), within));
        let asked = Arc::new(Counting::default());
        engine.set_evaluator(Arc::clone(&asked) as Arc<dyn ExprEvaluator>);
        engine.follow_step_clocks(&HeldAhead::default());
        // No clock of the `A`s yet: each `B` is held.
        let none = |_: usize| None;
        let mut read = |event| {
            let matches = engine.process_shared_by(event, &StepClocks::new(&none));
            assert_eq!(matches.count(), 0);
        };
        for k in 1..=1000 {
            read(event("B", k, k));
        }
        asked.0.store(0, Ordering::Relaxed);
        read(event("A", 500, 0));
        let times = asked.0.load(Ordering::Relaxed);
        assert!((1..10).contains(&times), "{times}");
    }
}
