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
//! An event is shared by all that hold it ([`SharedEvent`]), and is not held
//! for a step that refuses it for what it carries alone.

use std::collections::{BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use rustc_hash::FxHasher;
use varpulis_core::PartitionKey;

use super::advance::{advance_run_shared, Effects, RunAdvanceResult};
use super::event_parts::EventParts;
use super::kept::instant;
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

/// A list with more room than this gives it back once it is empty.
const ROOM: usize = 64;

/// The time of an event ([`instant`]), then its place among those the pattern
/// has held: the order in which a run reads them.
type When = (u64, u64);

/// What the pattern holds for the steps after its first.
#[derive(Debug)]
pub(crate) struct Ahead {
    /// In the order of the steps.
    steps: Box<[Awaited]>,
    /// How many events it has read that it could hold.
    held: u64,
    /// Whether some of it is after the event at hand: a run that takes that one
    /// reads on.
    reads_on: bool,
}

/// What it holds for one of them.
#[derive(Debug)]
struct Awaited {
    /// The state whose runs wait for the step.
    from: usize,
    /// The state of the step.
    step: usize,
    /// The types that the step before it takes, by position in those that the
    /// pattern asks the clock of ([`Ahead::new`]).
    before: Box<[usize]>,
    /// In the order a run reads them.
    events: VecDeque<(When, SharedEvent)>,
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
    /// Let go of the events that the slowest clock of the steps before has
    /// `passed`.
    #[inline]
    fn let_go(&mut self, passed: Option<u64>) {
        while let Some((when, _)) = self.events.front() {
            if Some(when.0) > passed {
                return;
            }
            self.let_first_go();
        }
        self.filed = None;
        if self.events.capacity() > ROOM {
            self.events = VecDeque::new();
        }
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

    fn hold(&mut self, when: When, event: &SharedEvent) {
        if self.events.len() >= MOST {
            self.let_first_go();
        }
        if let Some(filed) = &mut self.filed {
            if let Some(place) = filed.place(event) {
                filed.places.insert((place, when));
            }
        }
        // At the end, but for one that comes behind others of its type.
        let at = match self.events.back() {
            Some((last, _)) if *last > when => self.events.partition_point(|(w, _)| *w < when),
            _ => self.events.len(),
        };
        self.events.insert(at, (when, Arc::clone(event)));
    }

    /// Whether something is held after the time `at`.
    #[inline]
    fn goes_past(&self, at: u64) -> bool {
        self.events.back().is_some_and(|(when, _)| when.0 > at)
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
        after: When,
    ) -> Option<&(When, SharedEvent)> {
        let first = self.events.partition_point(|(when, _)| *when <= after);
        let Some(filed) = &self.filed else {
            return self.events.get(first);
        };
        let mut hasher = filed.start(key);
        if !filed.by.hash_run(run, &mut hasher) {
            // What it compares with has no value: it reads each.
            let mut rest = self.events.range(first..);
            return rest.find(|(_, event)| {
                let of = filed.key_of(event);
                of.is_some_and(|of| of.as_ref() == key)
            });
        }
        let one = filed.next_at(hasher.finish(), after);
        let other = filed.next_at(filed.for_each(key), after);
        let when = one.into_iter().chain(other).min()?;
        let at = self.events.binary_search_by_key(&when, |(w, _)| *w).ok()?;
        self.events.get(at)
    }
}

impl Ahead {
    /// What a pattern of `nfa` is to hold: for a sequence of steps that each
    /// take one event. The types whose clocks say how long go to `types`, where
    /// those of its runs are. `None` when it holds nothing.
    pub(crate) fn new(nfa: &Nfa, types: &mut Vec<Arc<str>>) -> Option<Self> {
        let [first] = nfa.states[nfa.start_state].transitions[..] else {
            return None;
        };
        let (mut from, mut steps) = (first, Vec::new());
        while let Some(step) = plain_step(nfa, from) {
            let before = nfa.states[from].event_type.as_deref()?;
            steps.push(Awaited {
                from,
                step,
                before: Box::new([position(types, before)]),
                events: VecDeque::new(),
                filed: None,
            });
            from = step;
        }
        let whole = nfa.states[from].transitions.is_empty() && steps.len() + 2 == nfa.states.len();
        (whole && !steps.is_empty()).then(|| Self {
            steps: steps.into_boxed_slice(),
            held: 0,
            reads_on: false,
        })
    }

    /// Let go of what no event of an earlier step can precede any more, now that
    /// the pattern has read `event`; and hold that one for each step it can be
    /// for (`may_take`, by state) while one still can.
    pub(crate) fn note(
        &mut self,
        event: &SharedEvent,
        clocks: &StepClocks<'_>,
        nfa: &Nfa,
        may_take: impl Fn(usize) -> bool,
    ) {
        let is_for = |step: &Awaited| {
            let ty = nfa.states[step.step].event_type.as_deref();
            ty == Some(&*event.event_type)
        };
        let last = |step: &Awaited| !step.events.is_empty() || is_for(step);
        let Some(last) = self.steps.iter().rposition(last) else {
            return;
        };
        let at = instant(event.timestamp);
        let mut passed = Some(u64::MAX);
        for step in &mut self.steps[..=last] {
            for &ty in &step.before {
                // A type with no clock yet has passed nothing.
                passed = passed.min(clocks.of(ty).map(instant));
            }
            step.let_go(passed);
            if passed < Some(at) && is_for(step) && may_take(step.step) {
                step.hold((at, self.held), event);
            }
        }
        self.held += 1;
    }

    /// The pattern is to read `event`: a run that takes it reads on when
    /// something is held after its time, which is filed then.
    pub(crate) fn meet(
        &mut self,
        event: &SharedEvent,
        nfa: &Nfa,
        field: Option<&str>,
        evaluator: Option<&dyn ExprEvaluator>,
    ) {
        let at = instant(event.timestamp);
        self.reads_on = !event.time_unreadable() && self.steps.iter().any(|s| s.goes_past(at));
        if self.reads_on {
            let expressions = evaluator.is_some_and(ExprEvaluator::indexable_comparisons);
            for step in &mut self.steps {
                if step.filed.is_none() && step.goes_past(at) {
                    step.file(nfa, field, expressions);
                }
            }
        }
    }

    /// What the runs that take the event at hand read on.
    #[inline]
    pub(crate) fn after_the_event(ahead: &Option<Self>) -> Option<&Self> {
        ahead.as_ref().filter(|ahead| ahead.reads_on)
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
        let advanced = self.advance(run, event, &self.arrival, effects);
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
            self.parts,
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
        let mut after = (instant(at), u64::MAX);
        let arrival = Arrival {
            late: Duration::ZERO,
            ..self.arrival
        };
        while let Some(step) = ahead.steps.iter().find(|s| s.from == run.current_state) {
            let Some((when, event)) = step.next(run, self.key, after) else {
                break;
            };
            if run.event_time_excludes(event.timestamp) {
                break;
            }
            after = *when;
            let offer = || self.advance(run, event, &arrival, effects);
            let advanced = self.parts.of_held(step.step, offer);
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
