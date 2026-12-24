//! What a pattern has read ahead of a source that lags.
//!
//! Each source is read in its own order, and one can be read behind another:
//! the event of a later step then comes before that of the earlier step it
//! follows in time. So the pattern holds it, until the clock of every type
//! that a step before it takes has come to its time: no event of theirs can
//! come before it any more.
//!
//! A run that such an earlier step opens or moves on, at an event stamped
//! before some of those held, *reads on* ([`Offering`]): it is offered those
//! stamped after it, in time order, as if they came then. So what a rule finds
//! does not depend on how far behind one another its sources are read.
//!
//! An event in time order finds nothing held after it, and no run reads on.
//! An event is shared by all that hold it ([`SharedEvent`]). The patterns of an
//! engine have room for so many events between them ([`HeldAhead`]), and hold
//! none for a step that refuses it for what it carries alone. They ask that
//! once they need to know: where the sources are in step, the clocks pass an
//! event before then, and it costs a rule that waits for nothing no condition.
//! What an event carries does not change, so the answer is the same whenever it
//! is asked, and the event keeps its place among those read.

use std::collections::{BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rustc_hash::FxHasher;
use varpulis_core::PartitionKey;

use super::advance::{advance_run_shared, Effects, RunAdvanceResult};
use super::event_parts::EventParts;
use super::kleene::KleeneLimits;
use super::nfa::{aliases_before, Nfa};
use super::run::{Arrival, Run};
use super::run_index::{plain_step, Equal, Lookup};
use super::steps::{position, StepClocks};
use super::types::{EmissionMode, SelectionStrategy, SharedEvent};
use crate::ExprEvaluator;

/// How many events a pattern holds for one step, at most: past that, the
/// earliest goes.
const MOST: usize = 10_000;

/// How many the patterns of an engine hold between them, but for the
/// [few](FEW) of each list.
const SHARED: usize = 100_000;

/// A list with no more than these takes no part of the room.
const FEW: usize = 16;

/// A list with more room than this gives it back once it is empty.
const ROOM: usize = 64;

/// The clocks are asked before a run reads on, and at every so many events that
/// a step has read since: what they have passed goes then. So a list can keep
/// that many of no more use, which costs less than to ask at each event.
const OFTEN: usize = 64;

/// How many events a step keeps at most without having asked whether its
/// condition lets them through. It asks of them all then, at the price of the
/// event at hand. For eighty rules, that is 20,480 conditions of up to a dozen
/// steps where each compares a field or matches a short text, and an input event
/// may spend 128,000,000.
const UNJUDGED: usize = 256;

/// What a pattern holds for the steps after its first, as a snapshot has it.
#[derive(Clone, Debug)]
pub struct ReadAhead<E> {
    /// Each event once, in the order that a run reads them.
    pub events: Vec<E>,
    /// For each step that can hold some, those that it does, by their places in
    /// `events`, and the latest time of an event that it let go for want of room.
    pub steps: Vec<(Vec<usize>, Option<DateTime<Utc>>)>,
}

/// The room that the patterns of one engine share for what they have read ahead
/// of a source that lags.
///
/// It is for 100,000 events, in equal parts, one for each step of a pattern that
/// holds more than a few, and no step holds more than 10,000. A step that has
/// more than its part, as others have come to need one, lets its earliest events
/// go when it next holds one.
#[derive(Clone, Debug, Default)]
pub struct HeldAhead(Arc<AtomicUsize>);

/// One part of that room, given back when it is dropped.
#[derive(Debug)]
struct Part(HeldAhead);

impl HeldAhead {
    /// How many events a step holds at most.
    pub const A_STEP: usize = MOST;

    fn part(&self) -> Part {
        self.0.fetch_add(1, Ordering::Relaxed);
        Part(self.clone())
    }
}

impl Part {
    /// How many events it has room for: the few that count nowhere, at the least.
    fn room(&self) -> usize {
        let parts = self.0 .0.load(Ordering::Relaxed);
        (SHARED / parts).clamp(FEW, MOST)
    }
}

impl Drop for Part {
    fn drop(&mut self) {
        self.0 .0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The time of an event, then its place among those the pattern has read: the
/// order in which a run reads on.
type When = (DateTime<Utc>, u64);

/// What the pattern holds for the steps after its first.
#[derive(Debug)]
pub(crate) struct Ahead {
    /// The type that each step but the last takes, and its state, in their order.
    takes: Box<[(Arc<str>, usize)]>,
    /// In the order of the steps.
    steps: Box<[Awaited]>,
    /// The room that it shares with the other patterns.
    room: HeldAhead,
    /// The place of the event at hand among those read.
    read: u64,
    /// Whether some of it is after the event at hand: a run that takes that one
    /// reads on.
    reads_on: bool,
    /// How many times a run has read on that may miss an event
    /// ([`Awaited::cut`]), and whether the log says so.
    runs_cut: AtomicU64,
    told: Once,
}

/// What it holds for one of them.
#[derive(Debug)]
struct Awaited {
    /// The state whose runs wait for the step.
    from: usize,
    /// The state of the step, and the type that it takes.
    step: usize,
    ty: Arc<str>,
    /// How many steps are before it.
    after: usize,
    /// The types that the steps before it take, by position in those that the
    /// pattern asks the clock of ([`Ahead::new`]). Its own is not among them: its
    /// clock has come to the time of an event as that is read.
    before: Box<[usize]>,
    /// How far the slowest clock of these had come when it was last asked, and
    /// how many more events it holds before the next time.
    passed: Option<DateTime<Utc>>,
    asks_in: usize,
    /// The events of its type, in the order they were read, as long as nothing
    /// has asked whether its condition lets them through: at most [`UNJUDGED`].
    unjudged: Vec<(When, SharedEvent)>,
    /// Those that it lets through, in the order a run reads them.
    events: VecDeque<(When, SharedEvent)>,
    /// The time of the latest of both.
    latest: Option<DateTime<Utc>>,
    /// Its part of the room, while `events` has more than [`FEW`].
    part: Option<Part>,
    /// The latest time of an event that it let go for want of room, until these
    /// clocks have come to it: a run that reads on from before it may miss one.
    cut: Option<DateTime<Utc>>,
    /// How a run finds its next one. `None` until one reads on, and again once
    /// nothing is held.
    filed: Option<Filed>,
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
    /// What the step at `step`, which takes events of type `ty`, holds at first:
    /// nothing.
    fn new((from, step): (usize, usize), ty: Arc<str>, after: usize, before: Box<[usize]>) -> Self {
        Self {
            from,
            step,
            ty,
            after,
            before,
            passed: None,
            asks_in: OFTEN,
            unjudged: Vec::new(),
            events: VecDeque::new(),
            latest: None,
            part: None,
            cut: None,
            filed: None,
        }
    }

    /// How far the slowest clock of the steps before has come. A type with no
    /// clock yet has passed nothing.
    fn passed_by(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        self.before.iter().map(|&ty| clocks.of(ty)).min().flatten()
    }

    /// What it would hold, and its [`cut`](Self::cut), were the clocks asked and
    /// all of it judged now.
    fn held(
        &self,
        clocks: &StepClocks<'_>,
        may_take: &impl Fn(usize, &SharedEvent) -> bool,
    ) -> (Vec<&(When, SharedEvent)>, Option<DateTime<Utc>>) {
        let passed = self.passed_by(clocks);
        let after = |when: &When| Some(when.0) > passed;
        let unjudged = self.unjudged.iter().filter(|(when, _)| after(when));
        let let_through = unjudged.filter(|(_, event)| may_take(self.step, event));
        let first = self.events.partition_point(|(when, _)| !after(when));
        let mut held: Vec<_> = self.events.range(first..).chain(let_through).collect();
        held.sort_by_key(|(when, _)| *when);
        let room = self.part.as_ref().map_or(MOST, Part::room);
        let gone = held.drain(..held.len().saturating_sub(room)).next_back();
        let cut = self.cut.max(gone.map(|(when, _)| when.0));
        (held, cut.filter(|cut| Some(*cut) > passed))
    }

    /// Let go of the events that every clock of the steps before has passed.
    fn let_go(&mut self, clocks: &StepClocks<'_>) {
        self.passed = self.passed_by(clocks);
        if self.latest <= self.passed {
            self.latest = None;
            self.unjudged.clear();
        }
        self.unjudged.retain(|(when, _)| Some(when.0) > self.passed);
        while let Some((when, _)) = self.events.front() {
            if Some(when.0) > self.passed {
                break;
            }
            self.let_first_go();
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
    }

    /// Ask of each event after `after` that is not judged whether the step may
    /// take it: those that it refuses go.
    fn judge(
        &mut self,
        after: Option<DateTime<Utc>>,
        room: &HeldAhead,
        may_take: &impl Fn(usize, &SharedEvent) -> bool,
    ) {
        let mut unjudged = std::mem::take(&mut self.unjudged);
        unjudged.retain(|(when, event)| {
            let waits = Some(when.0) <= after;
            if !waits && may_take(self.step, event) {
                self.hold(*when, Arc::clone(event), room);
            }
            waits
        });
        let latest = unjudged.iter().map(|(when, _)| when.0).max();
        self.latest = latest.max(self.events.back().map(|(when, _)| when.0));
        self.unjudged = unjudged;
    }

    fn let_first_go(&mut self) {
        if let Some((when, event)) = self.events.pop_front() {
            if let Some(filed) = &mut self.filed {
                if let Some(place) = filed.place(&event) {
                    filed.places.remove(&(place, when));
                }
            }
        }
    }

    fn hold(&mut self, when: When, event: SharedEvent, room: &HeldAhead) {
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
        if self.events.len() > FEW {
            let most = self.part.get_or_insert_with(|| room.part()).room();
            while self.events.len() > most {
                self.cut = self.cut.max(self.events.front().map(|(when, _)| when.0));
                self.let_first_go();
            }
            if most == FEW {
                self.part = None;
            }
        }
    }

    /// File what is held, for runs to find their next event.
    fn file(&mut self, nfa: &Nfa, field: Option<&str>, expressions: bool) {
        let by = Lookup::of(nfa, self.from, expressions, &aliases_before(nfa));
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
        if !filed.by.hash_run(run, &mut hasher) {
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
    /// What a pattern of `nfa` is to hold, in the `room` it shares: for a
    /// sequence of steps that each take one event. The types whose clocks say how
    /// long go to `types`, where those of its runs are. `None` when it holds
    /// nothing: for any other form, and for a later step of the first one's type
    /// where an event that a run takes opens none (`takes_starts`, `.stnm()`).
    /// What such an event does depends on the runs that it finds.
    pub(crate) fn new(
        nfa: &Nfa,
        takes_starts: bool,
        types: &mut Vec<Arc<str>>,
        room: &HeldAhead,
    ) -> Option<Self> {
        let [first] = nfa.states[nfa.start_state].transitions[..] else {
            return None;
        };
        let mut from = first;
        let mut takes: Vec<(Arc<str>, usize)> = Vec::new();
        let mut steps = Vec::new();
        while let Some(step) = plain_step(nfa, from) {
            takes.push((nfa.states[from].event_type.as_deref()?.into(), from));
            let ty: Arc<str> = nfa.states[step].event_type.as_deref()?.into();
            if takes_starts && nfa.opens_on(&ty) {
                return None;
            }
            let others = takes.iter().filter(|(other, _)| *other != ty);
            let mut before: Vec<_> = others.map(|(other, _)| position(types, other)).collect();
            before.sort_unstable();
            before.dedup();
            if !before.is_empty() {
                let before = before.into_boxed_slice();
                steps.push(Awaited::new((from, step), ty, takes.len(), before));
            }
            from = step;
        }
        // The start and the last step are not among them.
        let whole = nfa.states[from].transitions.is_empty() && takes.len() + 2 == nfa.states.len();
        (whole && !steps.is_empty()).then(|| Self {
            takes: takes.into_boxed_slice(),
            steps: steps.into_boxed_slice(),
            room: room.clone(),
            read: 0,
            reads_on: false,
            runs_cut: AtomicU64::new(0),
            told: Once::new(),
        })
    }

    /// The pattern is to read `event`. Where a step holds something after its
    /// time, a run that takes it for a step before reads on: what the clocks have
    /// passed goes, and so does what a step refuses of what is after it
    /// (`may_take`, by state). The rest is filed.
    #[inline]
    pub(crate) fn meet(
        &mut self,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
        nfa: &Nfa,
        field: Option<&str>,
        evaluator: Option<&dyn ExprEvaluator>,
        may_take: impl Fn(usize, &SharedEvent) -> bool,
    ) {
        let at = Some(event.timestamp);
        self.read += 1;
        // In time order, no step does.
        let last = self.steps.iter().rev().find(|step| step.latest > at);
        self.reads_on = last.is_some_and(|step| {
            let mut before = self.takes[..step.after].iter();
            !event.time_unreadable()
                && before.any(|(ty, step)| **ty == *event.event_type && may_take(*step, event))
        });
        if self.reads_on {
            let expressions = evaluator.is_some_and(ExprEvaluator::indexable_comparisons);
            for step in &mut self.steps {
                step.let_go(clocks);
                step.judge(at, &self.room, &may_take);
                if step.filed.is_none() && !step.events.is_empty() {
                    step.file(nfa, field, expressions);
                }
            }
            self.reads_on = self.steps.iter().any(|step| step.latest > at);
        }
    }

    /// The pattern has read `event`: hold it for each step that it can be for
    /// while one of an earlier step can come before it. A step whose condition a
    /// run has read says whether it refuses it (`refused`, by state). Another is
    /// asked later, if at all (`may_take`).
    #[inline]
    pub(crate) fn note(
        &mut self,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
        refused: impl Fn(usize) -> bool,
        may_take: impl Fn(usize, &SharedEvent) -> bool,
    ) {
        let at = event.timestamp;
        for step in &mut self.steps {
            if step.ty != event.event_type || step.passed >= Some(at) || refused(step.step) {
                continue;
            }
            step.unjudged.push(((at, self.read), Arc::clone(event)));
            step.latest = step.latest.max(Some(at));
            step.asks_in -= 1;
            if step.asks_in == 0 {
                step.let_go(clocks);
                if step.unjudged.len() >= UNJUDGED {
                    step.judge(None, &self.room, &may_take);
                }
                step.asks_in = OFTEN.min(UNJUDGED - step.unjudged.len());
            }
        }
    }

    /// A clock of `clocks` is to go back: what they have passed goes first, as it
    /// would the next time that they were asked.
    pub(crate) fn before_the_clocks_go_back(&mut self, clocks: &StepClocks<'_>) {
        for step in &mut self.steps {
            step.let_go(clocks);
            step.passed = None;
        }
    }

    /// The type of each step that can hold events, in their order.
    pub(crate) fn types(&self) -> impl Iterator<Item = &str> {
        self.steps.iter().map(|step| &*step.ty)
    }

    /// What it holds, but for what `clocks` have passed and what a step refuses
    /// (`may_take`), whether it had asked them or not. `None` when that is
    /// nothing.
    pub(crate) fn held(
        &self,
        clocks: &StepClocks<'_>,
        may_take: impl Fn(usize, &SharedEvent) -> bool,
    ) -> Option<ReadAhead<&SharedEvent>> {
        let steps = self.steps.iter();
        let steps: Vec<_> = steps.map(|step| step.held(clocks, &may_take)).collect();
        // One that two steps hold has the same place in both.
        let mut events: Vec<_> = steps.iter().flat_map(|(held, _)| held).copied().collect();
        events.sort_by_key(|(when, _)| *when);
        events.dedup_by_key(|(when, _)| *when);
        if events.is_empty() {
            return None;
        }
        let place = |held: &&(When, SharedEvent)| events.partition_point(|(w, _)| *w < held.0);
        let steps = steps.iter();
        let steps = steps.map(|(held, cut)| (held.iter().map(place).collect(), *cut));
        Some(ReadAhead {
            steps: steps.collect(),
            events: events.iter().map(|(_, event)| event).collect(),
        })
    }

    /// Hold what a snapshot has, and nothing else, but for what a step refuses, by
    /// its type and by `may_take`: its condition may not be the one it had.
    pub(crate) fn hold_again(
        &mut self,
        held: Option<ReadAhead<SharedEvent>>,
        may_take: impl Fn(usize, &SharedEvent) -> bool,
    ) {
        let held = held.map(|held| (held.events, held.steps));
        let (events, steps) = held.unwrap_or_default();
        self.read = events.len() as u64;
        self.reads_on = false;
        let mut steps = steps.into_iter();
        for step in &mut self.steps {
            let (before, ty) = (std::mem::take(&mut step.before), Arc::clone(&step.ty));
            *step = Awaited::new((step.from, step.step), ty, step.after, before);
            let (places, cut) = steps.next().unwrap_or_default();
            step.cut = cut;
            for place in places {
                let event = &events[place];
                if *event.event_type == *step.ty && may_take(step.step, event) {
                    let when = (event.timestamp, place as u64);
                    step.events.push_back((when, Arc::clone(event)));
                }
            }
            step.part = (step.events.len() > FEW).then(|| self.room.part());
            step.latest = step.events.back().map(|(when, _)| when.0);
        }
    }

    /// What the runs that take the event at hand read on.
    #[inline]
    pub(crate) fn after_the_event(ahead: &Option<Self>) -> Option<&Self> {
        ahead.as_ref().filter(|ahead| ahead.reads_on)
    }

    /// How many times a run has read on from before what had gone for want of
    /// room.
    pub(crate) fn runs_cut(&self) -> u64 {
        self.runs_cut.load(Ordering::Relaxed)
    }

    /// Count one, and say it once in the log.
    fn note_cut(&self) {
        self.runs_cut.fetch_add(1, Ordering::Relaxed);
        self.told.call_once(|| {
            tracing::warn!(
                step = MOST,
                program = SHARED,
                "a run comes further behind than what its pattern has room to keep for it: at \
                 most this many events for a step and for a program. Past them the earliest \
                 leave: such a run counts in `late_runs_cut`, and may miss its match"
            );
        });
    }
}

/// What a pattern offers its runs an event with ([`advance_run_shared`]), and
/// what it holds after that event.
#[derive(Clone, Copy)]
pub(crate) struct Offering<'a> {
    pub(crate) nfa: &'a Nfa,
    pub(crate) strategy: SelectionStrategy,
    pub(crate) limits: KleeneLimits,
    pub(crate) arrival: Arrival,
    pub(crate) evaluator: Option<&'a dyn ExprEvaluator>,
    pub(crate) parts: &'a EventParts,
    pub(crate) mode: EmissionMode,
    /// What it holds, when some of it is after the event ([`Ahead::meet`]).
    pub(crate) ahead: Option<&'a Ahead>,
    /// The partition of the runs.
    pub(crate) key: Option<&'a PartitionKey>,
}

impl Offering<'_> {
    /// Offer `event` to `run`, which reads on when it has taken it.
    #[inline]
    pub(crate) fn offer(
        &self,
        run: &mut Run,
        event: &SharedEvent,
        effects: &mut Effects,
    ) -> RunAdvanceResult {
        let advanced = self.advance(run, event, &self.arrival, self.parts, effects);
        match self.ahead {
            Some(ahead) if matches!(advanced, RunAdvanceResult::Continue) => {
                self.read_on(ahead, run, effects)
            }
            _ => advanced,
        }
    }

    fn advance(
        &self,
        run: &mut Run,
        event: &SharedEvent,
        arrival: &Arrival,
        parts: &EventParts,
        effects: &mut Effects,
    ) -> RunAdvanceResult {
        advance_run_shared(
            self.nfa,
            self.strategy,
            run,
            Arc::clone(event),
            self.limits,
            arrival,
            self.evaluator,
            parts,
            self.mode,
            effects,
        )
    }

    /// Offer `run`, which has just taken an event, what the pattern holds after
    /// it, in time order, until it has ended or there is no more.
    pub(crate) fn read_on(
        &self,
        ahead: &Ahead,
        run: &mut Run,
        effects: &mut Effects,
    ) -> RunAdvanceResult {
        let goes_on = RunAdvanceResult::Continue;
        let Some(at) = run.latest_event_time else {
            return goes_on;
        };
        // One read before it at the same time is before it.
        let mut after = (at, u64::MAX);
        let arrival = Arrival {
            late: Duration::ZERO,
            ..self.arrival
        };
        let mut parts = self.parts.for_held();
        let mut cut = false;
        while let Some(step) = ahead.steps.iter().find(|s| s.from == run.current_state) {
            if !cut && step.cut > Some(after.0) {
                cut = true;
                ahead.note_cut();
            }
            let Some((when, event)) = step.next(run, self.key, after) else {
                break;
            };
            if run.event_time_excludes(event.timestamp) {
                break;
            }
            after = *when;
            if event.time_unreadable() {
                continue;
            }
            parts.hold(step.step);
            let advanced = self.advance(run, event, &arrival, &parts, effects);
            if !matches!(
                advanced,
                RunAdvanceResult::Continue | RunAdvanceResult::NoMatch
            ) {
                return advanced;
            }
        }
        goes_on
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use chrono::DateTime;
    use varpulis_core::{Event, Value};

    use super::*;
    use crate::nfa::NfaCompiler;
    use crate::types::{CompareOp, Predicate, SasePattern};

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

    fn sequence(steps: Vec<SasePattern>) -> Nfa {
        NfaCompiler::new().compile(&SasePattern::Seq(steps))
    }

    /// What a pattern of `nfa` holds, alone in its engine.
    fn ahead_of(nfa: &Nfa) -> Ahead {
        Ahead::new(nfa, false, &mut Vec::new(), &HeldAhead::default()).unwrap()
    }

    fn event(ty: &str, k: i64, secs: i64) -> SharedEvent {
        let mut event = Event::new(ty).with_field("k", Value::Int(k));
        event.timestamp = DateTime::from_timestamp(secs, 0).unwrap();
        Arc::new(event)
    }

    fn key(event: &Event) -> i64 {
        event.get("k").and_then(Value::as_int).unwrap()
    }

    /// What the pattern holds for each of its steps, judged or not, by time and
    /// key.
    fn held(ahead: &Ahead) -> Vec<Vec<(i64, i64)>> {
        let shown = |(_, event): &(When, SharedEvent)| (event.timestamp.timestamp(), key(event));
        let of = |step: &Awaited| {
            let mut all: Vec<_> = step.events.iter().chain(&step.unjudged).collect();
            all.sort_by_key(|(when, _)| *when);
            all.into_iter().map(shown).collect()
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
        may_take: &impl Fn(usize, &SharedEvent) -> bool,
    ) {
        let of = |ty: usize| clocks[ty].map(|secs| DateTime::from_timestamp(secs, 0).unwrap());
        let clocks = StepClocks::new(&of);
        ahead.meet(event, &clocks, nfa, field, None, may_take);
        ahead.note(event, &clocks, |_| false, may_take);
    }

    /// A run reads on what the clocks of all the earlier steps have not come to:
    /// an event of theirs can still come before it.
    #[test]
    fn a_run_reads_on_what_an_earlier_clock_has_not_come_to() {
        let nfa = sequence(vec![step("A", None), step("B", None), step("C", None)]);
        let mut types = Vec::new();
        let mut ahead = Ahead::new(&nfa, false, &mut types, &HeldAhead::default()).unwrap();
        assert_eq!(types.iter().map(|ty| &**ty).collect::<Vec<_>>(), ["A", "B"]);
        let mut reads_on = |ty, secs, clocks| {
            read(&mut ahead, (&nfa, None), &event(ty, 0, secs), clocks);
            (ahead.reads_on, held(&ahead))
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

    /// Where the sources of the earlier steps do not lag, a step holds a few
    /// events at most, whatever the number it reads.
    #[test]
    fn what_the_clocks_have_passed_does_not_pile_up() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for secs in 0..1_000 {
            let clocks = [Some(2_000), None];
            read(&mut ahead, (&nfa, None), &event("B", 0, secs), clocks);
            assert!(held(&ahead)[0].len() <= OFTEN);
        }
        // The clock is known by then.
        assert!(held(&ahead)[0].is_empty());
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
            assert!(held(&in_step)[0].len() < UNJUDGED);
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
            let of = ahead.held(&StepClocks::new(&|_| None), may_take).unwrap();
            let at = |event: &&SharedEvent| (event.timestamp.timestamp(), key(event));
            assert_eq!(of.steps, [((0..of.events.len()).collect(), None)]);
            of.events.iter().map(at).collect::<Vec<_>>()
        };
        let (snapshot, mut read_on, mut too_many) = (few(), few(), few());
        assert!(asked.take().is_empty());
        assert_eq!(shown(&snapshot), let_through);
        assert_eq!(asked.take(), [0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(held(&snapshot)[0].len(), times.len());

        // An `A` that the first step refuses, one that comes after four of them,
        // and one before them all.
        read(&mut read_on, "A", 1, 4, None);
        assert_eq!(asked.take(), [1]);
        read(&mut read_on, "A", 0, 4, None);
        assert_eq!(asked.take(), [0, 1, 3, 5, 6]);
        assert_eq!(held(&read_on)[0], [(1, 0), (3, 2), (3, 4), (8, 6)]);
        assert_eq!(shown(&read_on), let_through);
        assert_eq!(asked.take(), [0, 2, 4]);
        read(&mut read_on, "A", 0, 0, None);
        assert_eq!(asked.take(), [0, 0, 2, 4]);
        assert_eq!(held(&read_on)[0], let_through);
        assert_eq!(shown(&read_on), let_through);
        assert!(asked.take().is_empty());

        for k in times.len()..UNJUDGED {
            assert!(asked.take().is_empty());
            read(&mut too_many, "B", 2 * k as i64 + 1, 20, None);
        }
        assert_eq!(asked.take().len(), UNJUDGED);
        assert_eq!(held(&too_many)[0], let_through);
        assert_eq!(shown(&too_many), let_through);
    }

    /// Where a run takes what would open another, a later step that takes the
    /// type of the first is read as it comes: the pattern holds nothing.
    #[test]
    fn a_step_that_takes_the_first_type_again_holds_nothing_under_stnm() {
        let holds = |types: &[&str], takes_starts| {
            let nfa = sequence(types.iter().map(|ty| step(ty, None)).collect());
            Ahead::new(&nfa, takes_starts, &mut Vec::new(), &HeldAhead::default()).is_some()
        };
        for again in [&["A", "B", "A"][..], &["A", "A", "B"]] {
            assert!(holds(again, false) && !holds(again, true), "{again:?}");
        }
        assert!(holds(&["A", "B", "B"], true));
    }

    /// The patterns of an engine share the room in equal parts, one for each step
    /// that holds more than a few events. One that has more than its part lets
    /// the earliest go as it holds its next.
    #[test]
    fn the_steps_that_hold_more_than_a_few_events_share_the_room() {
        let nfa = sequence(vec![step("A", None), step("B", None)]);
        let room = HeldAhead::default();
        let pattern = |_| Ahead::new(&nfa, false, &mut Vec::new(), &room).unwrap();
        let mut patterns: Vec<Ahead> = (0..25).map(pattern).collect();
        let len = |ahead: &Ahead| held(ahead)[0].len();
        // Read a `B` at each of these seconds, and hold how many once all are
        // judged.
        let hold = |ahead: &mut Ahead, secs: std::ops::Range<i64>| {
            for secs in secs {
                read(ahead, (&nfa, None), &event("B", 0, secs), [None, None]);
            }
            ahead.steps[0].judge(None, &room, &|_, _| true);
            len(ahead)
        };
        assert_eq!(hold(&mut patterns[0], 0..10_100), 10_000);
        for ahead in &mut patterns[1..] {
            assert_eq!(hold(ahead, 0..16), 16);
        }
        assert_eq!(hold(&mut patterns[0], 10_100..10_101), 10_000);
        for ahead in &mut patterns[1..] {
            hold(ahead, 16..4_100);
        }
        assert_eq!(len(patterns.last().unwrap()), 4_000);
        assert_eq!(hold(&mut patterns[0], 10_101..10_102), 4_000);
        assert_eq!(held(&patterns[0])[0][0], (6_102, 0));
        // A pattern that goes gives its part back, and so does what the clocks
        // have passed.
        patterns.truncate(20);
        assert_eq!(hold(&mut patterns[0], 10_102..12_000), 5_000);
        for ahead in &mut patterns[1..] {
            read(ahead, (&nfa, None), &event("A", 0, 0), [Some(4_099), None]);
            assert_eq!(len(ahead), 0);
        }
        assert_eq!(hold(&mut patterns[0], 12_000..20_000), 10_000);
        drop(patterns);
        assert_eq!(room.0.load(Ordering::Relaxed), 0);
    }

    /// The keys of the events that a snapshot of `ahead` has, and the snapshot, the
    /// clock of the first step's type being at `clock`.
    fn snapshot(ahead: &Ahead, clock: i64) -> Option<(Vec<i64>, ReadAhead<SharedEvent>)> {
        let clock = |_| DateTime::from_timestamp(clock, 0);
        let ReadAhead { events, steps } = ahead.held(&StepClocks::new(&clock), |_, _| true)?;
        let keys = events.iter().map(|event| key(event)).collect();
        let events = events.into_iter().cloned().collect();
        Some((keys, ReadAhead { events, steps }))
    }

    /// A snapshot has each event once, whatever the number of steps that hold it,
    /// but for what the clocks have passed. What is put back is read in the same
    /// order, those of one time in the order they came, before what comes next.
    #[test]
    fn a_snapshot_has_each_event_once_in_the_order_it_is_read() {
        let nfa = sequence(vec![step("A", None), step("B", None), step("B", None)]);
        let mut ahead = ahead_of(&nfa);
        for (k, secs) in [(1, 9), (2, 4), (3, 9), (4, 2)] {
            read(&mut ahead, (&nfa, None), &event("B", k, secs), [None; 2]);
        }
        let of_each_step = |has: &ReadAhead<_>| -> Vec<Vec<usize>> {
            let steps = has.steps.iter();
            steps.map(|(places, _)| places.clone()).collect()
        };
        let (keys, all) = snapshot(&ahead, 1).unwrap();
        assert_eq!(keys, [4, 2, 1, 3]);
        assert_eq!(of_each_step(&all), [[0, 1, 2, 3], [0, 1, 2, 3]]);
        let (keys, since) = snapshot(&ahead, 2).unwrap();
        assert_eq!(keys, [2, 1, 3]);
        assert_eq!(of_each_step(&since), [[0, 1, 2], [0, 1, 2]]);
        assert!(snapshot(&ahead, 9).is_none());

        // The second step refuses one of them now.
        let mut back = ahead_of(&nfa);
        read(&mut back, (&nfa, None), &event("B", 8, 5), [None; 2]);
        let first = back.steps[0].step;
        let may_take =
            |step, event: &SharedEvent| step == first || event.get("k") != Some(&Value::Int(1));
        back.hold_again(Some(since), may_take);
        read(&mut back, (&nfa, None), &event("B", 5, 9), [None; 2]);
        let all = vec![(4, 2), (9, 1), (9, 3), (9, 5)];
        assert_eq!(held(&back), [all, vec![(4, 2), (9, 3), (9, 5)]]);
        back.hold_again(None, |_, _| true);
        assert_eq!(held(&back), [vec![], vec![]]);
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
            assert_eq!(held(&ahead), [[(5, 1), (6, 2), (7, 1), (7, 2), (9, 1)]]);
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
            assert_eq!(held(&ahead), [[(9, 1)]]);
            assert_eq!(ahead.steps[0].filed.as_ref().unwrap().places.len(), 1);
            read(&mut ahead, "A", 3, 8, Some(9));
            assert!(ahead.steps[0].events.is_empty() && ahead.steps[0].filed.is_none());
        }
    }
}
