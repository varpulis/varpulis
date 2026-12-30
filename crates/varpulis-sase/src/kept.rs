//! The runs a pattern keeps past their end, in a store of their own.
//!
//! The pattern's own clock, the latest time read of any type, passes the end
//! of a run before the clock of a type that lags does. A run that waits for
//! such a type is still of use ([`super::steps`]). It stays where it was for
//! a while, as most sources lag by little and it is soon over; then the
//! pattern *keeps* it. It leaves the list, the index and the partition it was
//! in for this store, so an event in time order visits few runs past their
//! end, however many are kept.
//!
//! What opens the store is an event stamped no later than the end of a run in
//! it, the run cap, a checkpoint, and a count of the events the pattern reads:
//! once a quarter as many have come as runs were left, those that are over are
//! sorted out.
//!
//! # What a late event finds
//!
//! The runs that wait for one plain step ([`super::run_index::plain_step`])
//! are found where they are: by the partition, the state, and the values the
//! step's equalities compare with, then by their end. Any other (a closure, a
//! trend, an `and`, a member of an `or` family, an absence in the middle) can
//! take part in more than that, so it goes back to the list its pattern
//! visits, until the clock next ends runs ([`KeptRuns::take_unfiled`]).
//!
//! It finds the runs left where they were by the same rules ([`Left`]): while
//! its budget lasts, what an event gives and counts does not depend on when a
//! run came here. What it spends can: it visits those among the runs in time.

use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};

use chrono::{DateTime, Utc};
use rustc_hash::{FxHashSet, FxHasher};
use varpulis_core::{Event, PartitionKey};

use super::advance::OrsLeft;
use super::interval_tree::Slot;
use super::nfa::Nfa;
use super::run::Run;
use super::run_index::{Equal, Lookup};
use super::steps::{StepClocks, Steps};

/// The kept runs are not sorted out more often than every this many events.
const FEW: usize = 8;

/// How many kept runs an event pays the visit of, at most, for what is over
/// to be sorted out.
const VISITS: usize = 4;

/// At a bound, one in this many of the runs past their end that are not awaited
/// makes room. A pattern is near its bound when this part of it is not free.
pub(crate) const PART: usize = 8;

/// How many entries tell the runs that made room apart ([`LetGo`]).
const ENTRIES: usize = 64;

/// A store with more room than this gives it back when few runs are left.
const ROOM: usize = 64;

/// The state of the runs found by their partition and their end alone.
const UNFILED: usize = usize::MAX;

/// The turn of no run ([`turn`]).
const NO_RUN: u128 = u128::MAX;

#[derive(Debug)]
struct Kept {
    run: Run,
    key: Option<PartitionKey>,
    /// Where it waits: an event moves the run on before it leaves.
    state: usize,
    /// Where it is in [`KeptRuns::order`].
    place: Place,
    filed: bool,
}

/// The hash of what finds a run, then its end: one number, which a walk down
/// a tree of them compares at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Place(u128);

impl Place {
    fn new(bucket: u64, at: DateTime<Utc>) -> Self {
        Self(u128::from(bucket) << 64 | u128::from(instant(at)))
    }

    const fn bucket(self) -> u64 {
        (self.0 >> 64) as u64
    }

    /// The end, as [`instant`] numbers it.
    const fn end(self) -> u64 {
        self.0 as u64
    }
}

/// `at` as one number, in the order of the instants, before 1970 too. One no
/// count of nanoseconds holds is numbered as the nearest that has one.
fn instant(at: DateTime<Utc>) -> u64 {
    let nanos = at.timestamp_nanos_opt().unwrap_or_else(|| {
        if at < DateTime::UNIX_EPOCH {
            i64::MIN
        } else {
            i64::MAX
        }
    });
    nanos.cast_unsigned() ^ (1 << 63)
}

/// The turn at which a run makes room, as one number: its end
/// ([`instant`]), then its place among the runs created.
const fn turn(end: u64, seq: u64) -> u128 {
    (end as u128) << 64 | seq as u128
}

/// The end of the run that has this `turn`.
const fn end_of(turn: u128) -> u64 {
    (turn >> 64) as u64
}

/// What needs a place at a bound.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RoomFor<'a> {
    /// A run that an event opens, or that goes into an alternative of an `or`: those that
    /// are not awaited make room for it, and those that wait for time past their deadline.
    Start,
    /// The copy that takes the event for a step after `each`: those that nothing can
    /// complete any more make room, and no other. With no room left the run itself takes
    /// the event, as it does without the word, so such a copy never costs a match that
    /// another run would give, nor gives one that an event read late can still forbid.
    Copy,
    /// Such a copy where runs leave for others, under `.latest()` and the evicting
    /// strategies: room is made as for a start, but by none of these, the runs that the
    /// event at hand was taken by and their copies.
    Evicting(&'a FxHashSet<u64>),
}

impl RoomFor<'_> {
    /// Whether the run numbered `seq` stays, awaited or not.
    pub(crate) fn spares(self, seq: u64) -> bool {
        matches!(self, Self::Evicting(taken) if taken.contains(&seq))
    }
}

/// Of the runs past their end, those that make room at a bound. The awaited ones
/// ([`Steps::awaited_from`]) are not among them. Of the others, those that are over
/// leave, then the first to end, an eighth of them all: a pass over them would else
/// come with each new run. For a step after `each`, those that are over leave alone
/// ([`RoomFor`]).
/// Under `.latest()`, runs that are not past their end make
/// room too, the first to have begun before the others ([`Room::began`]).
#[derive(Default)]
pub(crate) struct Room {
    /// Whether those that are over make room alone.
    over_alone: bool,
    /// Where those that are over are, as their holder numbers them.
    over: Vec<usize>,
    /// Where the others are, each after its [`turn`].
    others: Vec<(u128, usize)>,
}

impl Room {
    /// Room for `what_comes`.
    pub(crate) fn new(what_comes: RoomFor<'_>) -> Self {
        Self {
            over_alone: matches!(what_comes, RoomFor::Copy),
            ..Self::default()
        }
    }

    /// Count in `run`, which is at `at`.
    pub(crate) fn offer(&mut self, run: &Run, is_over: bool, at: usize) {
        if let Some(end) = run.event_time_deadline {
            self.count(turn(instant(end), run.seq), is_over, at);
        }
    }

    /// Count in `run`, which is at `at`: the first to begin leave first.
    pub(crate) fn began(&mut self, run: &Run, at: usize) {
        let began = run.earliest_event_time;
        let began = instant(began.unwrap_or(DateTime::<Utc>::MIN_UTC));
        self.count(turn(began, run.seq), false, at);
    }

    /// How many runs are counted in.
    pub(crate) const fn len(&self) -> usize {
        self.over.len() + self.others.len()
    }

    #[inline]
    fn count(&mut self, turn: u128, is_over: bool, at: usize) {
        if is_over {
            self.over.push(at);
        } else if !self.over_alone {
            self.others.push((turn, at));
        }
    }

    /// Where the runs that leave are, when `most` can stay: no more do, and one
    /// that is over does not.
    pub(crate) fn leave(self, most: usize) -> Vec<usize> {
        let (mut leave, mut others) = (self.over, self.others);
        let part = ((leave.len() + others.len()) / PART).max(1);
        let more = part.saturating_sub(leave.len());
        let first = more.max(others.len().saturating_sub(most));
        let first = first.min(others.len());
        if first > 0 {
            others.select_nth_unstable_by_key(first - 1, |&(turn, _)| turn);
            leave.extend(others[..first].iter().map(|&(_, at)| at));
        }
        leave
    }
}

/// The runs that made room at a bound while nothing said that their event was on
/// its way ([`Room`]), until it comes: they are lost then. Or until they are over.
#[derive(Debug, Default)]
pub(crate) struct LetGo(Vec<Gone>);

/// Those of one state that left together, or that nothing tells apart any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Gone {
    state: usize,
    /// None of them takes an event stamped before this ([`Run::takes_from`]).
    from: DateTime<Utc>,
    /// Nor before this, once an event that opened one of them in an `and` is held no
    /// more.
    then_from: DateTime<Utc>,
    /// None of them is over later, how late its events came counted in.
    to: DateTime<Utc>,
    runs: u64,
}

impl LetGo {
    pub(crate) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    /// Remember the runs that leave together, each by its state, the earliest times
    /// of its events ([`Run::takes_from`]) and by when it is over. Past [`ENTRIES`], the
    /// two oldest entries of one state become one.
    pub(crate) fn add(
        &mut self,
        runs: impl Iterator<Item = (usize, (DateTime<Utc>, DateTime<Utc>), DateTime<Utc>)>,
    ) {
        let first = self.0.len();
        for (state, (from, then_from), to) in runs {
            let one = Gone {
                state,
                from,
                then_from,
                to,
                runs: 1,
            };
            match self.0[first..].iter_mut().find(|gone| gone.state == state) {
                Some(gone) => gone.take_in(one),
                None => self.0.push(one),
            }
        }
        self.0[first..].sort_unstable_by_key(|gone| gone.state);
        while self.0.len() > ENTRIES {
            let twins = self.0.iter().enumerate().find_map(|(one, gone)| {
                let mut later = self.0.iter().skip(one + 1);
                let next = later.position(|later| later.state == gone.state)?;
                Some((one, one + 1 + next))
            });
            // One for each state: no more come.
            let Some((one, next)) = twins else { break };
            let next = self.0.remove(next);
            self.0[one].take_in(next);
        }
    }

    /// Those that are over by the clocks of their steps (`over`, for the runs of a
    /// state that are over by a time at the latest) go.
    pub(crate) fn sort_out(&mut self, over: impl Fn(usize, DateTime<Utc>) -> bool) {
        self.0.retain(|gone| !over(gone.state, gone.to));
    }

    /// How many are lost for an event stamped `at` that a run at one of these
    /// states waits for (`waits`). Those go. One whose time could not be read
    /// (`timed` not) was given a time: a run takes it whatever its start. `no_more`: in
    /// that `and`, an event that opened a run may be held no more, up to that time.
    pub(crate) fn lost(
        &mut self,
        at: DateTime<Utc>,
        timed: bool,
        no_more: Option<(usize, DateTime<Utc>)>,
        waits: impl Fn(usize) -> bool,
    ) -> u64 {
        let found = |gone: &mut Gone| {
            let is_held = no_more.is_none_or(|(and, to)| gone.state != and || gone.from > to);
            let from = if is_held { gone.from } else { gone.then_from };
            (!timed || from <= at) && at <= gone.to && waits(gone.state)
        };
        self.0.extract_if(.., found).map(|gone| gone.runs).sum()
    }
}

impl Gone {
    fn take_in(&mut self, other: Self) {
        self.from = self.from.min(other.from);
        self.then_from = self.then_from.min(other.then_from);
        self.to = self.to.max(other.to);
        self.runs += other.runs;
    }
}

/// A kept run a late event may be for ([`KeptRuns::wake`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Late {
    pub(crate) state: usize,
    pub(crate) seq: u64,
    pub(crate) slot: Slot,
}

/// Which runs an event can find past their end where they were ([`Left`]).
#[derive(Debug, Clone, Copy)]
pub(crate) enum PastEnd {
    /// Those that the pattern's own clock has passed, at this time, and that
    /// it left there.
    Left(DateTime<Utc>),
    /// Those at a step that are over, in a pattern that its host ends on
    /// another clock: they wait there for that one. None ends at this time or
    /// later.
    Over(DateTime<Utc>),
}

/// What an event finds of the runs past their end that its pattern has left
/// where they were ([`crate::SaseEngine::follow_step_clocks`]): those it would
/// find here.
#[derive(Clone, Copy)]
pub(crate) struct Left<'a> {
    event: &'a Event,
    past: PastEnd,
    kept: &'a KeptRuns,
    steps: &'a Steps,
    clocks: &'a StepClocks<'a>,
}

impl<'a> Left<'a> {
    /// `None` when there is none, `past`.
    #[inline]
    pub(crate) fn to(
        event: &'a Event,
        past: Option<PastEnd>,
        kept: &'a KeptRuns,
        steps: Option<&'a Steps>,
        clocks: &'a StepClocks<'a>,
    ) -> Option<Self> {
        let (past, steps) = past.zip(steps)?;
        Some(Self {
            event,
            past,
            kept,
            steps,
            clocks,
        })
    }

    /// Whether a run that ends at `end` is past it.
    #[inline]
    pub(crate) fn is_passed(&self, end: DateTime<Utc>) -> bool {
        let (PastEnd::Left(clock) | PastEnd::Over(clock)) = self.past;
        clock > end
    }

    /// Whether `run` is past its end, and not for the event: that one is past
    /// it too, the run waits for other values, or it is over. What its step
    /// reads of the event alone is not asked.
    #[inline]
    pub(crate) fn misses(&self, run: &Run) -> bool {
        self.skips(run, |_| false)
    }

    /// Whether the event misses `run`, or its step refuses the event for what
    /// it carries (`refuses`, by state): a pass over the list goes on to the
    /// next.
    #[inline]
    pub(crate) fn skips(&self, run: &Run, refuses: impl Fn(usize) -> bool) -> bool {
        // One that its host has not ended is open like any other: it is offered
        // the event for all it does there.
        let not_for_it = || {
            matches!(self.past, PastEnd::Left(_))
                && (run.event_time_excludes(self.event.timestamp)
                    || self.kept.turns_down(run, self.event, refuses))
        };
        run.event_time_deadline
            .is_some_and(|end| self.is_passed(end))
            && (not_for_it() || self.steps.is_over(run, self.clocks))
    }
}

/// The kept runs of a pattern, those of all its partitions together.
#[derive(Debug, Default)]
pub(crate) struct KeptRuns {
    /// By state, how a late event finds the runs that wait there for one
    /// plain step. `None` before the pattern keeps its first run.
    lookups: Option<Box<[Option<Lookup>]>>,
    slots: Vec<Option<Kept>>,
    /// By slot, the [`turn`] of its run, or [`NO_RUN`]: what a pass over the
    /// runs reads of each. It goes to the runs themselves for those that can
    /// be over.
    turns: Vec<u128>,
    free: Vec<Slot>,
    len: usize,
    /// How many of them are not filed by the values they compare with.
    unfiled: usize,
    /// Each run under the hash of what finds it, then by its end.
    order: BTreeSet<(Place, Slot)>,
    /// Each run under the state it waits at, then by its [`turn`], once room is
    /// asked for ([`Self::make_room`]): that is with each new run at a bound, and
    /// few of the runs it asks for are there.
    by_turn: Option<BTreeSet<(usize, u128, Slot)>>,
    /// Whether room has been asked for since the runs were last sorted out.
    asked: bool,
    /// The members of each `or` family.
    families: BTreeSet<(u64, Slot)>,
    /// No kept run ends after it.
    to: Option<DateTime<Utc>>,
    /// How many more events the pattern reads before those that are over are
    /// sorted out.
    due: usize,
}

impl KeptRuns {
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether an event stamped `at` can be for a kept run.
    #[inline]
    pub(crate) fn reaches(&self, at: DateTime<Utc>) -> bool {
        self.to.is_some_and(|to| at <= to)
    }

    /// Whether the store knows how a late event finds the runs of its
    /// pattern ([`Self::plan`]).
    pub(crate) const fn is_planned(&self) -> bool {
        self.lookups.is_some()
    }

    /// Read how a late event finds the runs of `nfa`: by their next step when
    /// `filed`, which a pattern where an event can end a run wherever it waits
    /// (`.not()`) does not allow. `expressions` as for the index
    /// ([`super::run_index::IndexPlan::new`]).
    pub(crate) fn plan(&mut self, nfa: &Nfa, expressions: bool, filed: bool) {
        debug_assert!(self.is_empty());
        let before = super::nfa::aliases_before(nfa);
        let lookup = |state| filed.then(|| Lookup::of(nfa, state, expressions, &before));
        let states = 0..nfa.states.len();
        self.lookups = Some(states.map(|state| lookup(state).flatten()).collect());
    }

    /// Keep `run`, of the partition `key`, past its end.
    pub(crate) fn insert(&mut self, run: Run, key: Option<PartitionKey>) {
        let Some(end) = run.event_time_deadline else {
            debug_assert!(false, "a run without an end is not past it");
            return;
        };
        if self.is_empty() {
            self.due = FEW;
        }
        let filed = self.filed_bucket(&run, key.as_ref());
        let bucket = filed.unwrap_or_else(|| start_of_bucket(key.as_ref(), UNFILED).finish());
        let slot = self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.turns.push(NO_RUN);
            Slot::try_from(self.slots.len() - 1).expect("more than u32::MAX kept runs")
        });
        let place = Place::new(bucket, end);
        self.order.insert((place, slot));
        for member in &run.or_families {
            self.families.insert((member.family, slot));
        }
        self.to = self.to.max(Some(end));
        self.len += 1;
        self.unfiled += usize::from(filed.is_none());
        let (state, turn) = (run.current_state, turn(instant(end), run.seq));
        self.turns[slot as usize] = turn;
        if let Some(by_turn) = &mut self.by_turn {
            by_turn.insert((state, turn, slot));
        }
        self.slots[slot as usize] = Some(Kept {
            run,
            key,
            state,
            place,
            filed: filed.is_some(),
        });
    }

    /// Where a late event of the type `run` waits for finds it, when the step
    /// alone decides whether the event moves it.
    fn filed_bucket(&self, run: &Run, key: Option<&PartitionKey>) -> Option<u64> {
        let lookup = self.lookups.as_ref()?[run.current_state].as_ref()?;
        let mut hasher = start_of_bucket(key, run.current_state);
        lookup.hash_run(run, &mut hasher).then(|| hasher.finish())
    }

    /// Whether `run` waits for one plain step, and this step refuses `event`,
    /// or the run would be filed here by its values, and `event` not find it
    /// there by its own ([`Self::wake`]).
    fn turns_down(&self, run: &Run, event: &Event, refuses: impl Fn(usize) -> bool) -> bool {
        let state = run.current_state;
        let lookup = self.lookups.as_ref().and_then(|by| by[state].as_ref());
        lookup.is_some_and(|lookup| refuses(state) || lookup.turns_down(run, event))
    }

    /// The runs under the hash `bucket` that do not end before `at`, the
    /// first to end first.
    fn in_bucket(&self, bucket: u64, at: DateTime<Utc>) -> impl Iterator<Item = Slot> + '_ {
        self.order
            .range((Place::new(bucket, at), 0)..)
            .take_while(move |(place, _)| place.bucket() == bucket)
            .map(|&(_, slot)| slot)
    }

    fn kept(&self, slot: Slot) -> &Kept {
        self.slots[slot as usize]
            .as_ref()
            .expect("a kept run's slot is empty")
    }

    /// The run at `slot`, judged where it is: one the event moves or ends
    /// leaves ([`Self::remove`]).
    pub(crate) fn run_mut(&mut self, slot: Slot) -> &mut Run {
        &mut self.slots[slot as usize]
            .as_mut()
            .expect("a kept run's slot is empty")
            .run
    }

    pub(crate) fn remove(&mut self, slot: Slot) -> Run {
        let kept = self.slots[slot as usize]
            .take()
            .expect("a kept run's slot is empty");
        let found = self.order.remove(&(kept.place, slot));
        debug_assert!(found, "a kept run is where it was filed");
        let turn = self.turns[slot as usize];
        debug_assert_eq!(turn as u64, kept.run.seq, "a kept run has its turn");
        if let Some(by_turn) = &mut self.by_turn {
            let found = by_turn.remove(&(kept.state, turn, slot));
            debug_assert!(found, "a kept run waits where it was kept");
        }
        for member in &kept.run.or_families {
            self.families.remove(&(member.family, slot));
        }
        self.len -= 1;
        self.unfiled -= usize::from(!kept.filed);
        if self.len == 0 {
            self.clear();
        } else {
            self.turns[slot as usize] = NO_RUN;
            self.free.push(slot);
        }
        kept.run
    }

    /// Whether the run numbered `seq` is at `slot`.
    pub(crate) fn is_at(&self, slot: Slot, seq: u64) -> bool {
        let turn = self
            .turns
            .get(slot as usize)
            .filter(|turn| **turn != NO_RUN);
        turn.is_some_and(|turn| *turn as u64 == seq)
    }

    /// Those of the runs numbered `seqs` that are here leave.
    pub(crate) fn take_numbered(&mut self, seqs: &FxHashSet<u64>) -> Vec<Run> {
        let turns = self.turns.iter().enumerate();
        let those = turns.filter(|(_, turn)| **turn != NO_RUN && seqs.contains(&(**turn as u64)));
        let those: Vec<Slot> = those.map(|(slot, _)| slot as Slot).collect();
        those.into_iter().map(|slot| self.remove(slot)).collect()
    }

    /// No run is kept any more. The room of a few stays.
    pub(crate) fn clear(&mut self) {
        self.slots.clear();
        self.slots.shrink_to(ROOM);
        self.turns.clear();
        self.turns.shrink_to(ROOM);
        self.free.clear();
        self.free.shrink_to(ROOM);
        self.order.clear();
        self.by_turn = None;
        self.families.clear();
        self.len = 0;
        self.unfiled = 0;
        self.to = None;
    }

    /// The runs of the partition `key` that wait for one plain step `event`
    /// can be: those that do not end before it, and that are not `over`. One
    /// that is over leaves.
    pub(crate) fn wake(
        &mut self,
        event: &Event,
        key: Option<&PartitionKey>,
        over: impl Fn(&Run) -> bool,
    ) -> Vec<Late> {
        let (mut late, mut gone) = (Vec::new(), Vec::new());
        let Some(lookups) = self.lookups.as_ref().filter(|_| self.unfiled < self.len) else {
            return late;
        };
        let at = event.timestamp;
        let mut finds = |state: usize, slot: Slot| {
            let kept = self.kept(slot);
            // Two hashes can be the same.
            if !kept.filed || kept.run.current_state != state || kept.key.as_ref() != key {
                return;
            }
            if over(&kept.run) {
                gone.push(slot);
            } else {
                let seq = kept.run.seq;
                late.push(Late { state, seq, slot });
            }
        };
        for (state, lookup) in lookups.iter().enumerate() {
            let Some(lookup) = lookup.as_ref().filter(|at| at.takes(&event.event_type)) else {
                continue;
            };
            let mut hasher = start_of_bucket(key, state);
            match lookup.hash_event(event, &mut hasher) {
                Equal::Hashed => {
                    self.in_bucket(hasher.finish(), at)
                        .for_each(|slot| finds(state, slot));
                }
                Equal::ToNone => {}
                Equal::ToEach => self
                    .order
                    .iter()
                    .filter(|(place, _)| place.end() >= instant(at))
                    .for_each(|&(_, slot)| finds(state, slot)),
            }
        }
        for slot in gone {
            self.remove(slot);
        }
        late
    }

    /// Take out the runs of the partition `key` that an event stamped `at`
    /// has to find in its pattern's list: those that do not end before it and
    /// do not wait for one plain step. One that is `over` leaves for good.
    pub(crate) fn take_unfiled(
        &mut self,
        at: DateTime<Utc>,
        key: Option<&PartitionKey>,
        over: impl Fn(&Run) -> bool,
    ) -> Vec<Run> {
        if self.unfiled == 0 {
            return Vec::new();
        }
        let bucket = start_of_bucket(key, UNFILED).finish();
        let slots: Vec<Slot> = self
            .in_bucket(bucket, at)
            .filter(|&slot| !self.kept(slot).filed && self.kept(slot).key.as_ref() == key)
            .collect();
        let runs = slots.into_iter().map(|slot| self.remove(slot));
        runs.filter(|run| !over(run)).collect()
    }

    /// Whether the runs are to be sorted out now, at one more event
    /// ([`Self::sort_out`]).
    #[inline]
    pub(crate) fn is_due(&mut self) -> bool {
        self.due = self.due.saturating_sub(1);
        self.due == 0
    }

    /// Sort the runs out at the next event: a restore keeps runs without the
    /// clocks that say which are over.
    pub(crate) const fn sort_out_next(&mut self) {
        self.due = 1;
    }

    /// Drop the runs that are `over`: all of them end before `before`, and
    /// without one there is none.
    pub(crate) fn sort_out(&mut self, before: Option<DateTime<Utc>>, over: impl Fn(&Run) -> bool) {
        if let Some(before) = before.map(instant) {
            let mut last = None;
            for slot in 0..self.turns.len() {
                // None is left once the last run has gone.
                let Some(&turn) = self.turns.get(slot).filter(|turn| **turn != NO_RUN) else {
                    continue;
                };
                let slot = slot as Slot;
                if end_of(turn) < before && over(&self.kept(slot).run) {
                    self.remove(slot);
                } else {
                    last = last.max(Some((turn, slot)));
                }
            }
            self.to = last.and_then(|(_, slot)| self.kept(slot).run.event_time_deadline);
        }
        if !std::mem::take(&mut self.asked) {
            self.by_turn = None;
        }
        self.sorted_out();
    }

    /// Make room for `what_comes` under a bound of `most` runs ([`Room`]). Those at a
    /// state that end at the time that `stay_from` gives for it or later stay, as those
    /// that it spares do; of the others, some are `over`. Returns the runs that left.
    pub(crate) fn make_room(
        &mut self,
        what_comes: RoomFor<'_>,
        stay_from: impl Fn(usize) -> DateTime<Utc>,
        over: impl Fn(&Run) -> bool,
        most: usize,
    ) -> Vec<Run> {
        self.asked = true;
        let by_turn = self.by_turn.take().unwrap_or_else(|| {
            let kept = self.slots.iter().zip(&self.turns).zip(0..);
            kept.filter_map(|((kept, &turn), slot)| Some((kept.as_ref()?.state, turn, slot)))
                .collect()
        });
        let mut room = Room::new(what_comes);
        let states = self.lookups.as_ref().map_or(0, |lookups| lookups.len());
        for state in 0..states {
            let stay = (state, turn(instant(stay_from(state)), 0), 0);
            for &(_, turn, slot) in by_turn.range((state, 0, 0)..stay) {
                if what_comes.spares(turn as u64) {
                    continue;
                }
                room.count(turn, over(&self.kept(slot).run), slot as usize);
            }
        }
        let stay = self.len - room.len();
        let leave = room.leave(most.saturating_sub(stay));
        self.by_turn = Some(by_turn);
        self.take_out(leave)
    }

    /// Of more runs than a bound of `most` allows, each of them awaited, leave
    /// seven eighths of it: those that end last leave. Returns them.
    pub(crate) fn cut(&mut self, most: usize) -> Vec<Run> {
        let runs = self.turns.iter().enumerate();
        let runs = runs.filter(|(_, turn)| **turn != NO_RUN);
        let mut runs: Vec<(u128, usize)> = runs.map(|(slot, turn)| (*turn, slot)).collect();
        let stay = most - most / PART;
        if stay >= runs.len() {
            return Vec::new();
        }
        runs.select_nth_unstable(stay);
        self.take_out(runs[stay..].iter().map(|&(_, slot)| slot).collect())
    }

    /// The runs at `slots` leave.
    fn take_out(&mut self, slots: Vec<usize>) -> Vec<Run> {
        let left: Vec<Run> = slots
            .into_iter()
            .map(|slot| self.remove(slot as Slot))
            .collect();
        if !left.is_empty() {
            self.sorted_out();
        }
        left
    }

    /// The runs left are sorted out again once a quarter as many events have
    /// come. So what the silence of a source leaves behind is soon gone when
    /// it comes back.
    pub(crate) fn sorted_out(&mut self) {
        // After a burst: few runs are left in the room of many.
        if self.slots.len() > ROOM && self.len * 8 < self.slots.len() {
            for (key, run) in self.take_all() {
                self.insert(run, key);
            }
        }
        self.due = (self.len / VISITS).max(FEW);
    }

    /// Settle the families of the `or`s of `left`, which another member has
    /// left ([`Run::others_left`]), and drop the runs that this ends.
    pub(crate) fn end_families(&mut self, nfa: &Nfa, left: &OrsLeft) {
        if self.families.is_empty() {
            return;
        }
        for family in left.families() {
            let members = self.families.range((family, 0)..=(family, Slot::MAX));
            let members: Vec<Slot> = members.map(|&(_, slot)| slot).collect();
            for slot in members {
                let kept = self.slots[slot as usize].as_mut();
                if kept.is_some_and(|kept| {
                    kept.run.others_left(nfa, left);
                    kept.run.invalidated
                }) {
                    self.remove(slot);
                }
            }
        }
    }

    /// The run with the least `key` among those that are not `spared`.
    pub(crate) fn min_by_key_except<K: Ord>(
        &self,
        key: impl Fn(&Run) -> K,
        spared: impl Fn(&Run) -> bool,
    ) -> Option<(K, Slot)> {
        let kept = self.slots.iter().zip(0..);
        let runs = kept.filter_map(|(kept, slot)| Some((&kept.as_ref()?.run, slot)));
        let runs = runs.filter(|(run, _)| !spared(run));
        let runs = runs.map(|(run, slot)| (key(run), slot));
        runs.min_by(|one, other| one.0.cmp(&other.0))
    }

    /// The kept runs, each with its partition, in no particular order.
    pub(crate) fn runs(&self) -> impl Iterator<Item = (Option<&PartitionKey>, &Run)> {
        let kept = self.slots.iter().flatten();
        kept.map(|kept| (kept.key.as_ref(), &kept.run))
    }

    /// Every run, each with its partition; none is kept any more.
    fn take_all(&mut self) -> Vec<(Option<PartitionKey>, Run)> {
        let kept = std::mem::take(&mut self.slots);
        self.clear();
        let kept = kept.into_iter().flatten();
        kept.map(|kept| (kept.key, kept.run)).collect()
    }

    /// Every run, each with its partition; how a late event finds the runs is
    /// read again before the next one is kept ([`Self::plan`]).
    pub(crate) fn dissolve(&mut self) -> Vec<(Option<PartitionKey>, Run)> {
        self.lookups = None;
        self.take_all()
    }
}

/// The hash of what finds a run, before the values its step compares with.
fn start_of_bucket(key: Option<&PartitionKey>, state: usize) -> FxHasher {
    let mut hasher = FxHasher::default();
    state.hash(&mut hasher);
    key.hash(&mut hasher);
    hasher
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use varpulis_core::Value;

    use super::*;
    use crate::advance::OrLeft;
    use crate::nfa::NfaCompiler;
    use crate::run::OrFamily;
    use crate::types::{CompareOp, Predicate, SasePattern};

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).unwrap()
    }

    fn step(ty: &str, predicate: Option<Predicate>) -> SasePattern {
        SasePattern::Event {
            event_type: ty.into(),
            predicate,
            alias: Some(ty.to_lowercase()),
        }
    }

    /// `A -> B where id == a.id -> C`.
    fn nfa() -> Nfa {
        let same_id = Predicate::CompareRef {
            field: "id".into(),
            op: CompareOp::Eq,
            ref_alias: "a".into(),
            ref_field: "id".into(),
        };
        NfaCompiler::new().compile(&SasePattern::Within(
            Box::new(SasePattern::Seq(vec![
                step("A", None),
                step("B", Some(same_id)),
                step("C", None),
            ])),
            Duration::from_secs(10),
        ))
    }

    fn store(nfa: &Nfa) -> KeptRuns {
        let mut kept = KeptRuns::default();
        kept.plan(nfa, true, true);
        kept
    }

    fn event(ty: &str, secs: i64, id: Option<i64>) -> Event {
        let mut event = Event::new(ty);
        event.timestamp = at(secs);
        if let Some(id) = id {
            event.data.insert("id".into(), Value::Int(id));
        }
        event
    }

    /// A run that waits for B after an A with `id`, and ends at `end`.
    fn waiting(nfa: &Nfa, id: i64, end: i64) -> Run {
        let state = nfa.states[nfa.start_state].transitions[0];
        let mut run = Run::new(state);
        let opened_by = Arc::new(event("A", end - 10, Some(id)));
        run.push(opened_by, Some("a".into()));
        run.event_time_deadline = Some(at(end));
        run
    }

    /// [`waiting`], in the `or` family `family`.
    fn member(nfa: &Nfa, family: u64, end: i64) -> Run {
        let mut run = waiting(nfa, 1, end);
        run.or_families.push(OrFamily {
            group: 0,
            family,
            forked: Vec::new(),
            rank: 0,
            way: 0,
        });
        run
    }

    fn key(name: &str) -> PartitionKey {
        PartitionKey::of(&Value::str(name))
    }

    const fn none(_: &Run) -> bool {
        false
    }

    /// No run is awaited: the time from which on they are, at any state.
    const fn never(_: usize) -> DateTime<Utc> {
        DateTime::<Utc>::MAX_UTC
    }

    fn end_of(run: &Run) -> i64 {
        run.event_time_deadline.unwrap().timestamp()
    }

    /// The ends of the runs found, in order.
    fn found(late: &[Late], kept: &KeptRuns) -> Vec<i64> {
        let mut ends: Vec<i64> = late
            .iter()
            .map(|late| end_of(&kept.kept(late.slot).run))
            .collect();
        ends.sort_unstable();
        ends
    }

    /// The ends of all the runs, in order.
    fn ends(kept: &KeptRuns) -> Vec<i64> {
        let mut ends: Vec<i64> = kept.runs().map(|(_, run)| end_of(run)).collect();
        ends.sort_unstable();
        ends
    }

    #[test]
    fn a_late_event_finds_the_runs_of_its_value_and_key_that_do_not_end_before_it() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for (id, end) in [(1, 10), (1, 20), (1, 30), (2, 20)] {
            kept.insert(waiting(&nfa, id, end), None);
            kept.insert(waiting(&nfa, id, end), Some(key("x")));
        }
        let late = kept.wake(&event("B", 20, Some(1)), None, none);
        assert_eq!(found(&late, &kept), [20, 30]);
        assert!(late.iter().all(|late| kept.kept(late.slot).key.is_none()));
        let x = key("x");
        let late = kept.wake(&event("B", 11, Some(2)), Some(&x), none);
        assert_eq!(found(&late, &kept), [20]);
        assert_eq!(kept.kept(late[0].slot).key.as_ref(), Some(&x));
        // Of another type, value or key.
        assert!(kept.wake(&event("C", 5, Some(1)), None, none).is_empty());
        assert!(kept.wake(&event("B", 5, Some(3)), None, none).is_empty());
        let y = key("y");
        assert!(kept
            .wake(&event("B", 5, Some(1)), Some(&y), none)
            .is_empty());
        assert!(kept.reaches(at(30)) && !kept.reaches(at(31)));
        assert_eq!(kept.len(), 8, "a run found stays where it is");
    }

    /// Without the value the step compares, the event is one no run there can
    /// judge: each of them reads it. A value no run can hold is read by none.
    #[test]
    fn an_event_without_the_value_finds_every_run_of_the_step() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for (id, end) in [(1, 10), (2, 20), (3, 30)] {
            kept.insert(waiting(&nfa, id, end), None);
        }
        let late = kept.wake(&event("B", 15, None), None, none);
        assert_eq!(found(&late, &kept), [20, 30]);
        let mut null = event("B", 15, None);
        null.data.insert("id".into(), Value::Null);
        assert!(kept.wake(&null, None, none).is_empty());
    }

    #[test]
    fn a_late_event_drops_the_runs_that_are_over() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for end in [10, 20, 30] {
            kept.insert(waiting(&nfa, 1, end), None);
        }
        let late = kept.wake(&event("B", 15, Some(1)), None, |run| end_of(run) < 25);
        assert_eq!(found(&late, &kept), [30]);
        assert_eq!(ends(&kept), [10, 30], "it does not look before its time");
    }

    /// A member of an `or` family takes part in more than its step: it goes
    /// back to the list, and the others stay.
    #[test]
    fn a_run_that_waits_for_more_than_a_step_goes_back_to_the_list() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        kept.insert(waiting(&nfa, 1, 20), None);
        kept.insert(member(&nfa, 7, 10), None);
        kept.insert(member(&nfa, 7, 20), None);
        kept.insert(member(&nfa, 7, 20), Some(key("x")));
        assert_eq!(kept.wake(&event("B", 5, Some(1)), None, none).len(), 1);
        let taken = kept.take_unfiled(at(15), None, none);
        assert_eq!(taken.iter().map(end_of).collect::<Vec<_>>(), [20]);
        assert_eq!(kept.len(), 3);
        // Over, it does not come back.
        assert!(kept.take_unfiled(at(5), None, |_| true).is_empty());
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn a_family_leaves_whole() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for (family, end) in [(3, 30), (4, 40), (4, 41), (5, 50)] {
            kept.insert(member(&nfa, family, end), None);
        }
        // Another way through the alternative that the one that leaves went through.
        let mut beside = member(&nfa, 4, 42);
        beside.or_families[0].way = 1;
        kept.insert(beside, None);
        let left = [4, 9].map(|family| OrLeft {
            family,
            group: 0,
            seq: 0,
            rank: 0,
            way: 0,
        });
        kept.end_families(&nfa, &OrsLeft::new(left.to_vec()));
        assert_eq!(ends(&kept), [30, 42, 50]);
    }

    /// For a copy of a run, those that are over make room, all of them, and no other does.
    #[test]
    fn a_copy_has_the_place_of_a_run_that_is_over_alone() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for end in 1..=8 {
            kept.insert(waiting(&nfa, 1, end), None);
        }
        let from = |end| move |_: usize| at(end);
        let odd = |run: &Run| end_of(run) % 2 == 1;
        assert!(kept.make_room(RoomFor::Copy, from(9), none, 2).is_empty());
        assert_eq!(kept.make_room(RoomFor::Copy, from(4), odd, 2).len(), 2);
        assert_eq!(ends(&kept), [2, 4, 5, 6, 7, 8]);
        assert_eq!(kept.make_room(RoomFor::Copy, from(9), odd, 2).len(), 2);
        assert_eq!(ends(&kept), [2, 4, 6, 8]);
    }

    /// The count to the next walk starts from the runs left, whichever way
    /// they were sorted out.
    #[test]
    fn the_runs_are_sorted_out_once_a_quarter_as_many_events_have_come() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        let to_the_next = |kept: &mut KeptRuns| (1..=1_000).find(|_| kept.is_due()).unwrap();
        for end in 0..100 {
            kept.insert(waiting(&nfa, 1, end), None);
        }
        assert_eq!(to_the_next(&mut kept), FEW);
        kept.sort_out(None, none);
        assert_eq!(to_the_next(&mut kept), 25);
        assert_eq!(kept.make_room(RoomFor::Start, never, none, 100).len(), 12);
        assert_eq!(kept.len(), 88);
        assert_eq!(to_the_next(&mut kept), 22);
        kept.sort_out(Some(at(99)), |run| end_of(run) < 99);
        assert_eq!(kept.len(), 1);
        assert_eq!(to_the_next(&mut kept), FEW);
        kept.sort_out(Some(at(100)), |_| true);
        assert!(kept.is_empty() && !kept.reaches(at(0)));
        kept.insert(waiting(&nfa, 1, 5), None);
        assert_eq!(to_the_next(&mut kept), FEW, "as for a new store");
    }

    /// Room is an eighth of the runs, none of them awaited: those that are over,
    /// then those that end first; of one end, those created first. No more stay
    /// than the cap holds.
    #[test]
    fn room_is_made_by_the_runs_that_are_over_then_by_those_that_end_first() {
        let nfa = nfa();
        let filled = |ends: &[i64]| {
            let mut kept = store(&nfa);
            for &end in ends {
                kept.insert(waiting(&nfa, end, end), None);
            }
            kept
        };
        let odd = |run: &Run| end_of(run) % 2 == 1;
        let mut kept = filled(&[8, 1, 4, 3, 6, 5, 2, 7]);
        assert_eq!(kept.make_room(RoomFor::Start, never, odd, 24).len(), 4);
        assert_eq!(ends(&kept), [2, 4, 6, 8], "four were over");
        assert_eq!(kept.make_room(RoomFor::Start, never, odd, 24).len(), 1);
        assert_eq!(ends(&kept), [4, 6, 8], "none was");
        let mut many = filled(&[24, 22, 20, 18, 17, 16, 14, 12, 10, 8, 6, 4, 2, 0, 26, 28]);
        assert_eq!(many.make_room(RoomFor::Start, never, odd, 24).len(), 2);
        assert_eq!(ends(&many)[..2], [2, 4], "one was, and one more leaves");
        assert_eq!(kept.make_room(RoomFor::Start, never, none, 1).len(), 2);
        assert_eq!(ends(&kept), [8], "the cap holds one");
        assert!(kept.reaches(at(8)) && !kept.reaches(at(9)));

        let mut kept = filled(&[5; 9]);
        let mut seqs: Vec<u64> = kept.runs().map(|(_, run)| run.seq).collect();
        seqs.sort_unstable();
        assert_eq!(kept.make_room(RoomFor::Start, never, none, 9).len(), 1);
        let mut left: Vec<u64> = kept.runs().map(|(_, run)| run.seq).collect();
        left.sort_unstable();
        assert_eq!(left, seqs[1..]);
        assert_eq!(kept.make_room(RoomFor::Start, never, none, 0).len(), 8);
        assert!(kept.is_empty() && kept.make_room(RoomFor::Start, never, none, 0).is_empty());
    }

    /// At each state the runs are awaited from an end of its own on. They stay:
    /// room is an eighth of the others, and there is none without one. An event
    /// that has moved a run on where it was kept changes nothing for the rest.
    #[test]
    fn the_awaited_runs_make_no_room() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        let for_b = nfa.states[nfa.start_state].transitions[0];
        let for_c = nfa.states[for_b].transitions[0];
        for end in 0..20 {
            kept.insert(waiting(&nfa, end, end), None);
            let mut next = waiting(&nfa, end, 100 + end);
            next.current_state = for_c;
            kept.insert(next, None);
        }
        let from = |b, c| move |state| at(if state == for_b { b } else { c });
        let left = |runs: Vec<Run>| {
            let mut ends: Vec<i64> = runs.iter().map(end_of).collect();
            ends.sort_unstable();
            ends
        };
        assert!(kept
            .make_room(RoomFor::Start, from(0, 100), none, 40)
            .is_empty());
        assert_eq!(
            left(kept.make_room(RoomFor::Start, from(16, 100), none, 40)),
            [0, 1]
        );
        assert_eq!(
            left(kept.make_room(RoomFor::Start, from(4, 103), none, 40)),
            [2]
        );
        let over = |run: &Run| end_of(run) > 99;
        assert_eq!(
            left(kept.make_room(RoomFor::Start, from(5, 103), over, 40)),
            [100, 101, 102]
        );
        assert_eq!(kept.len(), 34);

        let moved = kept.order.iter().map(|&(_, slot)| slot);
        let moved = moved
            .min_by_key(|slot| end_of(&kept.kept(*slot).run))
            .unwrap();
        kept.run_mut(moved).current_state = for_c;
        assert_eq!(end_of(&kept.remove(moved)), 3);
        kept.insert(waiting(&nfa, 1, 1), None);
        assert_eq!(
            left(kept.make_room(RoomFor::Start, from(5, 103), none, 40)),
            [1]
        );
        assert_eq!(
            left(kept.make_room(RoomFor::Start, from(5, 103), none, 32)),
            [4]
        );
        assert!(
            kept.make_room(RoomFor::Start, from(5, 103), none, 1)
                .is_empty(),
            "each is awaited"
        );
    }

    /// Where more runs are awaited than the cap holds, seven eighths of it stay:
    /// those that end first, whatever they wait for.
    #[test]
    fn more_awaited_runs_than_the_cap_holds_leave_from_the_last_end() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for end in [8, 1, 4, 3, 6, 5, 2, 7, 9] {
            kept.insert(waiting(&nfa, end, end), None);
        }
        assert_eq!(kept.cut(8).len(), 2);
        assert_eq!(ends(&kept), [1, 2, 3, 4, 5, 6, 7]);
        assert!(kept.cut(8).is_empty());
        assert_eq!(kept.cut(2).len(), 5, "an eighth of two is none");
        assert_eq!(kept.cut(0).len(), 2);
        assert!(kept.is_empty() && kept.cut(0).is_empty());
    }

    /// Runs that left, each with its state, its start and its end.
    fn from<const N: usize>(
        runs: [(usize, i64, i64); N],
    ) -> impl Iterator<Item = (usize, (DateTime<Utc>, DateTime<Utc>), DateTime<Utc>)> {
        let of = |(state, from, to)| (state, (at(from), at(from)), at(to));
        runs.into_iter().map(of)
    }

    /// Those that take no event stamped before second 0.
    fn from_the_first<const N: usize>(
        runs: [(usize, i64); N],
    ) -> impl Iterator<Item = (usize, (DateTime<Utc>, DateTime<Utc>), DateTime<Utc>)> {
        from(runs.map(|(state, to)| (state, 0, to)))
    }

    /// An event counts the runs it can have been for: none that left together
    /// with runs that all start after it, unless its time could not be read.
    #[test]
    fn an_event_counts_no_run_that_starts_after_it() {
        let mut gone = LetGo::default();
        gone.add(from([(1, 5, 15), (1, 3, 13)]));
        gone.add(from([(1, 20, 30)]));
        let mut lost = |secs, timed| gone.lost(at(secs), timed, None, |_| true);
        assert_eq!(lost(2, true), 0, "before every start");
        assert_eq!(lost(16, true), 0, "between the two passes");
        assert_eq!(lost(3, true), 2);
        assert_eq!(lost(19, true), 0);
        assert_eq!(lost(2, false), 1);
    }

    /// A run in the `and` that opened it takes what is stamped before its start once the
    /// event that opened it is held no more: such an event counts it from then on, up to
    /// the `within` before, and counts none in another state.
    #[test]
    fn an_event_counts_a_run_of_an_and_that_hides_it_no_more() {
        let mut gone = LetGo::default();
        let ten_before = |(state, from, to)| (state, (at(from), at(from - 10)), at(to));
        gone.add([(1, 20, 30), (2, 20, 30)].into_iter().map(ten_before));
        let held_from = |secs: i64| Some((1, at(secs - 1)));
        assert_eq!(gone.lost(at(15), true, None, |_| true), 0);
        assert_eq!(gone.lost(at(15), true, held_from(20), |_| true), 0);
        assert_eq!(gone.lost(at(9), true, held_from(21), |_| true), 0);
        assert_eq!(gone.lost(at(15), true, held_from(21), |_| true), 1);
        assert_eq!(gone.lost(at(20), true, held_from(21), |_| true), 1);
        assert!(gone.is_empty());
    }

    /// The runs that made room count once, when an event that one of them waited
    /// for comes: all of those that left with it, and none that is over by then.
    #[test]
    fn what_made_room_counts_when_its_event_comes() {
        let mut gone = LetGo::default();
        gone.add(from_the_first([(2, 5), (1, 9), (2, 7), (1, 3)]));
        gone.add(from_the_first([(1, 20)]));
        assert_eq!(
            gone.lost(at(10), true, None, |state| state == 2),
            0,
            "after the last end"
        );
        assert_eq!(
            gone.lost(at(1), true, None, |_| false),
            0,
            "none waits for it"
        );
        assert_eq!(gone.lost(at(7), true, None, |state| state == 2), 2);
        assert_eq!(
            gone.lost(at(7), true, None, |state| state == 2),
            0,
            "counted once"
        );
        gone.sort_out(|_, to| to < at(10));
        assert_eq!(
            gone.lost(at(1), true, None, |state| state == 1),
            1,
            "two were over"
        );
        assert!(gone.is_empty());
        gone.add(std::iter::empty());
        assert!(gone.is_empty());
    }

    /// Of more entries than are told apart, the two oldest of one state become
    /// one: no run is forgotten.
    #[test]
    fn the_oldest_of_what_made_room_are_told_apart_no_more() {
        let mut gone = LetGo::default();
        gone.add(from_the_first([(1, 1), (2, 1)]));
        for pass in 0..200 {
            gone.add(from_the_first([(1, 100 + pass), (1, 50)]));
            assert!(gone.0.len() <= ENTRIES);
        }
        let (state, from, to, runs) = (1, at(0), at(237), 1 + 138 * 2);
        let oldest = Gone {
            state,
            from,
            then_from: from,
            to,
            runs,
        };
        assert_eq!(gone.0[0], oldest);
        assert_eq!(gone.0[1].state, 2);
        assert_eq!(gone.lost(at(0), true, None, |_| true), 402);

        // One for each state: they all stay.
        gone.add(from_the_first::<100>(std::array::from_fn(|state| {
            (state, 1)
        })));
        assert_eq!(gone.0.len(), 100);
        gone.add(from_the_first::<100>(std::array::from_fn(|state| {
            (state, 2)
        })));
        assert_eq!(gone.0.len(), 100);
        assert_eq!(gone.lost(at(2), true, None, |_| true), 200);
    }

    /// The room of a burst is given back, and what stays is found as before.
    #[test]
    fn a_burst_gives_its_room_back() {
        let nfa = nfa();
        let mut kept = store(&nfa);
        for id in 0..1000 {
            kept.insert(waiting(&nfa, id, 100 + id), Some(key("x")));
        }
        kept.sort_out(Some(at(1095)), |run| end_of(run) < 1095);
        assert_eq!((kept.len(), kept.slots.len()), (5, 5));
        let late = kept.wake(&event("B", 50, Some(997)), Some(&key("x")), none);
        assert_eq!(found(&late, &kept), [1097]);
        for late in late {
            assert_eq!(end_of(&kept.remove(late.slot)), 1097);
        }
        assert_eq!(kept.len(), 4);
    }
}
