//! The event-time deadlines a pattern's runs hold, in order: the watermark
//! sweep visits the partitions holding a run it has made due, and reads the
//! list of a pattern without partitions only when it has made one due there,
//! instead of all of them on every event. The host asks for the earliest.

use std::borrow::Borrow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use varpulis_core::{time_range, PartitionKey};

use super::run::{Held, Run};

/// A `(deadline, partition)` pair of [`PartitionDeadlines`], looked up without a
/// copy of the partition's key.
trait DeadlinePair {
    fn pair(&self) -> (DateTime<Utc>, &PartitionKey);
}

impl DeadlinePair for (DateTime<Utc>, PartitionKey) {
    fn pair(&self) -> (DateTime<Utc>, &PartitionKey) {
        (self.0, &self.1)
    }
}

impl DeadlinePair for (DateTime<Utc>, &PartitionKey) {
    fn pair(&self) -> (DateTime<Utc>, &PartitionKey) {
        (self.0, self.1)
    }
}

impl<'a> Borrow<dyn DeadlinePair + 'a> for (DateTime<Utc>, PartitionKey) {
    fn borrow(&self) -> &(dyn DeadlinePair + 'a) {
        self
    }
}

impl PartialEq for dyn DeadlinePair + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.pair() == other.pair()
    }
}

impl Eq for dyn DeadlinePair + '_ {}

impl PartialOrd for dyn DeadlinePair + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for dyn DeadlinePair + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.pair().cmp(&other.pair())
    }
}

/// The deadlines, among those counted, of the runs that time completes, once a
/// host asks for the first of them ([`crate::SaseEngine::follow_waits`]).
#[derive(Debug, Default)]
struct Waits {
    /// By state, whether time completes a run there; empty until asked for.
    states: Arc<[bool]>,
    /// Each deadline, and how many of these runs hold it.
    held: BTreeMap<DateTime<Utc>, u32>,
}

impl Waits {
    /// The deadline a run is counted at here, if it is.
    #[inline]
    fn of(&self, run: Option<Held>) -> Option<DateTime<Utc>> {
        let run = run?;
        let waits = self.states.get(run.state).is_some_and(|waits| *waits);
        run.deadline.filter(|_| waits)
    }

    /// A run that was held as `was` is held as `is`: `None` before it is
    /// counted, and once it has left.
    #[inline]
    fn moved(&mut self, was: Option<Held>, is: Option<Held>) {
        let (was, is) = (self.of(was), self.of(is));
        if was == is {
            return;
        }
        if let Some(is) = is {
            *self.held.entry(is).or_insert(0) += 1;
        }
        if let Some(was) = was {
            match self.held.get_mut(&was) {
                Some(held) if *held > 1 => *held -= 1,
                held => {
                    debug_assert!(held.is_some(), "a run left a wait no run held");
                    self.held.remove(&was);
                }
            }
        }
    }

    fn first(&self) -> Option<DateTime<Utc>> {
        self.held.first_key_value().map(|(deadline, _)| *deadline)
    }

    /// Every run whose deadline is before `at` has left.
    #[inline]
    fn passed(&mut self, at: DateTime<Utc>) {
        if self.first().is_some_and(|first| first < at) {
            self.held = self.held.split_off(&at);
        }
    }

    /// None is counted yet.
    fn cleared(&self) -> Self {
        Self {
            states: Arc::clone(&self.states),
            held: BTreeMap::new(),
        }
    }
}

/// One more of `key`, or one less.
fn tally<K: Ord>(held: &mut BTreeMap<K, u32>, key: K, more: bool) {
    match held.entry(key) {
        Entry::Occupied(mut held) if more => *held.get_mut() += 1,
        Entry::Vacant(held) if more => {
            held.insert(1);
        }
        Entry::Occupied(mut held) if *held.get() > 1 => *held.get_mut() -= 1,
        Entry::Occupied(held) => {
            held.remove();
        }
        Entry::Vacant(_) => debug_assert!(false, "a late wait left that was not counted"),
    }
}

/// When a late wait is over, with its partition when runs have one.
type LateEnd = (DateTime<Utc>, Option<PartitionKey>);

/// The late waits: the runs that time completes and that are over later than
/// their deadline says ([`Run::is_over_by`]). They are counted here and nowhere
/// else until the pattern's clock has passed that time; then they are late no
/// more, and complete at their deadline as the others do
/// ([`crate::SaseEngine::end_lateness`]).
#[derive(Debug, Default)]
struct LateWaits {
    /// By state, whether time completes a run there. Empty when it does at
    /// each.
    states: Arc<[bool]>,
    /// When each is over, and how many are.
    ends: BTreeMap<LateEnd, u32>,
    /// Their deadlines, which their matches are dated at.
    deadlines: BTreeMap<DateTime<Utc>, u32>,
    /// An event has ended one, or moved it, since the clock was last asked to
    /// ([`Self::over_by`]).
    let_go: bool,
}

impl LateWaits {
    /// The deadline of a late wait, and when it is over. `None` for any other
    /// run.
    #[inline]
    fn of(&self, run: Held) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        if run.late.is_zero() {
            return None;
        }
        let waits = self.states.get(run.state).is_none_or(|waits| *waits);
        let deadline = run.deadline.filter(|_| waits)?;
        Some((deadline, time_range::add_std(deadline, run.late)))
    }

    /// Count in or out a late wait of the partition `key`.
    fn count(
        &mut self,
        (deadline, end): (DateTime<Utc>, DateTime<Utc>),
        key: Option<&PartitionKey>,
        more: bool,
    ) {
        tally(&mut self.ends, (end, key.cloned()), more);
        tally(&mut self.deadlines, deadline, more);
        self.let_go |= !more;
    }

    fn first_end(&self) -> Option<DateTime<Utc>> {
        self.ends.first_key_value().map(|((end, _), _)| *end)
    }

    fn first_deadline(&self) -> Option<DateTime<Utc>> {
        self.deadlines.first_key_value().map(|(at, _)| *at)
    }

    /// The first that `clock` has passed, with its partition and how many end
    /// there: they are counted out once each is found
    /// ([`Self::no_longer_late`]).
    #[inline]
    fn over_by(&mut self, clock: DateTime<Utc>) -> Option<(LateEnd, u32)> {
        self.let_go = false;
        let ((end, _), _) = self.ends.first_key_value()?;
        if *end >= clock {
            return None;
        }
        self.ends.pop_first()
    }

    /// Whether `run` is one of those over at `end` ([`Self::over_by`]): it is
    /// late no more, and its deadline is counted out.
    fn no_longer_late(&mut self, run: &mut Run, end: DateTime<Utc>) -> bool {
        let Some((deadline, _)) = self.of(run.held()).filter(|(_, own)| *own == end) else {
            return false;
        };
        tally(&mut self.deadlines, deadline, false);
        run.late = Duration::ZERO;
        true
    }

    /// None is counted yet.
    fn cleared(&self) -> Self {
        Self {
            states: Arc::clone(&self.states),
            ..Self::default()
        }
    }
}

/// The earlier of two times there may be.
#[inline]
fn earlier(one: Option<DateTime<Utc>>, other: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    match other {
        None => one,
        Some(_) => one.into_iter().chain(other).min(),
    }
}

/// The deadlines the partitioned runs hold, in order: a run is counted at its
/// own from the moment it is filed until it leaves, a late wait apart
/// ([`LateWaits`]).
#[derive(Debug, Default)]
pub(crate) struct PartitionDeadlines {
    /// Each deadline with its partition, and the number of runs of that
    /// partition that hold it.
    held: BTreeMap<(DateTime<Utc>, PartitionKey), u32>,
    /// How many runs hold one.
    runs: usize,
    /// How many of them hold one before a time, and that time
    /// ([`Self::more_passed_than`]).
    passed: (usize, Option<DateTime<Utc>>),
    waits: Waits,
    late: LateWaits,
}

impl PartitionDeadlines {
    /// The runs are `runs`, each with its partition, and no others.
    pub(crate) fn list<'a>(&mut self, runs: impl Iterator<Item = (&'a PartitionKey, &'a Run)>) {
        *self = Self {
            waits: self.waits.cleared(),
            late: self.late.cleared(),
            ..Self::default()
        };
        for (key, run) in runs {
            self.hold(run, key);
        }
    }

    /// Count apart the runs in the `states` that time completes: no run is
    /// held yet.
    pub(crate) fn follow_waits(&mut self, states: Arc<[bool]>) {
        self.waits.states = states;
    }

    /// Time completes the runs in these `states`: no run is held yet.
    pub(crate) fn time_completes(&mut self, states: Arc<[bool]>) {
        self.late.states = states;
    }

    /// A run of partition `key` is filed.
    pub(crate) fn hold(&mut self, run: &Run, key: &PartitionKey) {
        self.enter(run.held(), key);
    }

    fn enter(&mut self, run: Held, key: &PartitionKey) {
        if let Some(late) = self.late.of(run) {
            return self.late.count(late, Some(key), true);
        }
        self.waits.moved(None, Some(run));
        self.count(run.deadline, key);
    }

    /// A run of partition `key` leaves, however it ended.
    pub(crate) fn release(&mut self, run: &Run, key: &PartitionKey) {
        self.leave(run.held(), key);
    }

    fn leave(&mut self, run: Held, key: &PartitionKey) {
        if let Some(late) = self.late.of(run) {
            return self.late.count(late, Some(key), false);
        }
        self.waits.moved(Some(run), None);
        if let Some(deadline) = run.deadline {
            self.let_go(deadline, key);
        }
    }

    /// A run of partition `key` that was held as `was` took an event: it can
    /// wait for its deadline now, an `and` can move that, and the event can have
    /// come late.
    #[inline]
    pub(crate) fn moved(&mut self, was: Held, run: &Run, key: &PartitionKey) {
        if !run.late.is_zero() || !was.late.is_zero() {
            self.leave(was, key);
            return self.enter(run.held(), key);
        }
        self.waits.moved(Some(was), Some(run.held()));
        if run.event_time_deadline != was.deadline {
            if let Some(was) = was.deadline {
                self.let_go(was, key);
            }
            self.count(run.event_time_deadline, key);
        }
    }

    /// One run more holds `deadline`, if it has one.
    fn count(&mut self, deadline: Option<DateTime<Utc>>, key: &PartitionKey) {
        if let Some(deadline) = deadline {
            *self.held.entry((deadline, key.clone())).or_insert(0) += 1;
            self.runs += 1;
            self.passed.0 += usize::from(Some(deadline) < self.passed.1);
        }
    }

    /// One run less holds `deadline`: the pair goes when no run holds it.
    fn let_go(&mut self, deadline: DateTime<Utc>, key: &PartitionKey) {
        let pair: &dyn DeadlinePair = &(deadline, key);
        let Some((pair, held)) = self.held.remove_entry(pair) else {
            debug_assert!(false, "a run released a deadline no run held");
            return;
        };
        if held > 1 {
            // Another run of the partition holds it too.
            self.held.insert(pair, held - 1);
        }
        self.left(1, deadline);
    }

    /// The first deadline of a run that is not a late wait.
    fn first_held(&self) -> Option<DateTime<Utc>> {
        self.held
            .first_key_value()
            .map(|((deadline, _), _)| *deadline)
    }

    /// The first deadline held.
    pub(crate) fn first(&self) -> Option<DateTime<Utc>> {
        earlier(self.first_held(), self.late.first_deadline())
    }

    /// The first time the pattern's clock ends a run past: its deadline, and
    /// later for a late wait.
    pub(crate) fn first_end(&self) -> Option<DateTime<Utc>> {
        earlier(self.first_held(), self.late.first_end())
    }

    /// The first deadline of a run that time completes.
    pub(crate) fn first_wait(&self) -> Option<DateTime<Utc>> {
        earlier(self.waits.first(), self.late.first_deadline())
    }

    /// The first deadline held once those before `at` have left: at `at` or
    /// later, or that of a late wait.
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let held = self.held.range(first_pair(at)..).next();
        let held = held.map(|((deadline, _), _)| *deadline);
        earlier(held, self.late.first_deadline())
    }

    /// The next of the late waits that are over by `clock`: the time they are
    /// over at, their partition, and how many they are. The caller finds each
    /// ([`Self::no_longer_late`]).
    #[inline]
    pub(crate) fn late_over_by(
        &mut self,
        clock: DateTime<Utc>,
    ) -> Option<(DateTime<Utc>, PartitionKey, u32)> {
        let ((end, key), held) = self.late.over_by(clock)?;
        Some((end, key?, held))
    }

    /// Whether `run`, of partition `key`, is a late wait over at `end`: it
    /// counts for its deadline from now on.
    pub(crate) fn no_longer_late(
        &mut self,
        run: &mut Run,
        end: DateTime<Utc>,
        key: &PartitionKey,
    ) -> bool {
        let found = self.late.no_longer_late(run, end);
        if found {
            self.enter(run.held(), key);
        }
        found
    }

    /// Whether a wait is late.
    pub(crate) fn has_late(&self) -> bool {
        !self.late.ends.is_empty()
    }

    /// Whether an event has ended or moved a late wait since the clock last
    /// looked at them.
    pub(crate) fn let_a_late_one_go(&self) -> bool {
        self.late.let_go
    }

    /// `runs` runs less hold `deadline`.
    fn left(&mut self, runs: usize, deadline: DateTime<Utc>) {
        self.runs -= runs;
        if Some(deadline) < self.passed.1 {
            self.passed.0 -= runs;
        }
    }

    /// Whether more than `room` runs hold a deadline before `at`, a time that
    /// does not go back from one call to the next: each deadline is counted
    /// once.
    #[inline]
    pub(crate) fn more_passed_than(&mut self, room: usize, at: DateTime<Utc>) -> bool {
        self.runs > room && self.passed(at) > room
    }

    fn passed(&mut self, at: DateTime<Utc>) -> usize {
        let (runs, by) = &mut self.passed;
        if *by < Some(at) {
            let from = by.replace(at).map(first_pair);
            let from = from.map_or(Bound::Unbounded, Bound::Included);
            let since = self.held.range((from, Bound::Excluded(first_pair(at))));
            *runs += since.map(|(_, held)| *held as usize).sum::<usize>();
        }
        *runs
    }

    /// Take out the first deadline held, when it is before `at`: with its
    /// partition, and the number of runs that hold it. The runs of the one
    /// before have left.
    #[inline]
    pub(crate) fn take_passed(
        &mut self,
        at: DateTime<Utc>,
    ) -> Option<((DateTime<Utc>, PartitionKey), u32)> {
        if self.first_held().is_none_or(|first| first >= at) {
            self.waits.passed(at);
            return None;
        }
        let ((deadline, key), held) = self.held.pop_first()?;
        self.left(held as usize, deadline);
        Some(((deadline, key), held))
    }

    /// How many pairs of a deadline and a partition are held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.held.len()
    }

    /// The deadlines counted are those `runs` hold, checked at the end of
    /// each pass in a debug build.
    pub(crate) fn check<'a>(&self, runs: impl Iterator<Item = (&'a PartitionKey, &'a Run)>) {
        let mut held: BTreeMap<(DateTime<Utc>, &PartitionKey), u32> = BTreeMap::new();
        let (mut waits, mut late) = (self.waits.cleared(), self.late.cleared());
        for (key, run) in runs {
            if let Some(wait) = late.of(run.held()) {
                late.count(wait, Some(key), true);
                continue;
            }
            waits.moved(None, Some(run.held()));
            if let Some(deadline) = run.event_time_deadline {
                *held.entry((deadline, key)).or_insert(0) += 1;
            }
        }
        assert_eq!(self.waits.held, waits.held, "the waits of the runs");
        assert_eq!(self.late.ends, late.ends, "the late waits");
        assert_eq!(self.late.deadlines, late.deadlines, "the late waits");
        let counted = self
            .held
            .iter()
            .map(|((deadline, key), n)| ((*deadline, key), *n));
        assert!(
            counted.eq(held),
            "the deadlines counted are not those the runs hold"
        );
        let (mut runs, mut passed) = (0, 0);
        for ((deadline, _), held) in &self.held {
            runs += *held as usize;
            if Some(*deadline) < self.passed.1 {
                passed += *held as usize;
            }
        }
        assert_eq!((self.runs, self.passed.0), (runs, passed));
    }
}

/// The first pair there can be of the deadline `at`: no key comes before a
/// null.
fn first_pair(at: DateTime<Utc>) -> (DateTime<Utc>, PartitionKey) {
    (at, PartitionKey::of(&varpulis_core::Value::Null))
}

/// The deadlines the listed runs of a pattern without partitions hold, in
/// order, one for each run, from the moment it is listed until it leaves the
/// list. Its index keeps those of the other runs. An event visits the whole
/// list, so what a run that leaves shifts here is little beside it.
#[derive(Debug, Default)]
pub(crate) struct ListedDeadlines {
    held: VecDeque<DateTime<Utc>>,
    waits: Waits,
    late: LateWaits,
}

impl ListedDeadlines {
    /// The listed runs are `runs`, and no others.
    pub(crate) fn list(&mut self, runs: &[Run]) {
        self.held.clear();
        self.waits = self.waits.cleared();
        self.late = self.late.cleared();
        for run in runs.iter().map(Run::held) {
            if let Some(wait) = self.late.of(run) {
                self.late.count(wait, None, true);
            } else {
                self.waits.moved(None, Some(run));
                self.held.extend(run.deadline);
            }
        }
        self.held.make_contiguous().sort_unstable();
    }

    /// [`PartitionDeadlines::follow_waits`].
    pub(crate) fn follow_waits(&mut self, states: Arc<[bool]>) {
        self.waits.states = states;
    }

    /// [`PartitionDeadlines::time_completes`].
    pub(crate) fn time_completes(&mut self, states: Arc<[bool]>) {
        self.late.states = states;
    }

    /// A run is listed.
    pub(crate) fn hold(&mut self, run: &Run) {
        self.enter(run.held());
    }

    fn enter(&mut self, run: Held) {
        if let Some(late) = self.late.of(run) {
            return self.late.count(late, None, true);
        }
        self.waits.moved(None, Some(run));
        self.count(run.deadline);
    }

    /// A run leaves the list, however it does.
    pub(crate) fn release(&mut self, run: &Run) {
        self.leave(run.held());
    }

    fn leave(&mut self, run: Held) {
        if let Some(late) = self.late.of(run) {
            return self.late.count(late, None, false);
        }
        self.waits.moved(Some(run), None);
        if let Some(deadline) = run.deadline {
            self.let_go(deadline);
        }
    }

    /// [`PartitionDeadlines::moved`], for a listed run.
    #[inline]
    pub(crate) fn moved(&mut self, was: Held, run: &Run) {
        if !run.late.is_zero() || !was.late.is_zero() {
            self.leave(was);
            return self.enter(run.held());
        }
        self.waits.moved(Some(was), Some(run.held()));
        if run.event_time_deadline != was.deadline {
            if let Some(was) = was.deadline {
                self.let_go(was);
            }
            self.count(run.event_time_deadline);
        }
    }

    fn count(&mut self, deadline: Option<DateTime<Utc>>) {
        if let Some(deadline) = deadline {
            let at = self.held.partition_point(|held| *held <= deadline);
            self.held.insert(at, deadline);
        }
    }

    fn let_go(&mut self, deadline: DateTime<Utc>) {
        match self.held.binary_search(&deadline) {
            Ok(at) => {
                self.held.remove(at);
            }
            Err(_) => debug_assert!(false, "a run released a deadline no run held"),
        }
    }

    /// The first deadline held.
    pub(crate) fn first(&self) -> Option<DateTime<Utc>> {
        earlier(self.held.front().copied(), self.late.first_deadline())
    }

    /// [`PartitionDeadlines::first_end`].
    pub(crate) fn first_end(&self) -> Option<DateTime<Utc>> {
        earlier(self.held.front().copied(), self.late.first_end())
    }

    /// [`PartitionDeadlines::first_wait`].
    pub(crate) fn first_wait(&self) -> Option<DateTime<Utc>> {
        earlier(self.waits.first(), self.late.first_deadline())
    }

    /// [`PartitionDeadlines::first_from`].
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let held = self.held.get(self.before(at)).copied();
        earlier(held, self.late.first_deadline())
    }

    /// [`PartitionDeadlines::late_over_by`].
    #[inline]
    pub(crate) fn late_over_by(&mut self, clock: DateTime<Utc>) -> Option<(DateTime<Utc>, u32)> {
        let ((end, _), held) = self.late.over_by(clock)?;
        Some((end, held))
    }

    /// [`PartitionDeadlines::no_longer_late`].
    pub(crate) fn no_longer_late(&mut self, run: &mut Run, end: DateTime<Utc>) -> bool {
        let found = self.late.no_longer_late(run, end);
        if found {
            self.enter(run.held());
        }
        found
    }

    /// Whether a wait is late.
    pub(crate) fn has_late(&self) -> bool {
        !self.late.ends.is_empty()
    }

    /// Whether an event has ended or moved a late wait since the clock last
    /// looked at them.
    pub(crate) fn let_a_late_one_go(&self) -> bool {
        self.late.let_go
    }

    /// How many are before `at`.
    fn before(&self, at: DateTime<Utc>) -> usize {
        self.held.partition_point(|held| *held < at)
    }

    /// Take out those before `at`: how many runs hold them.
    #[inline]
    pub(crate) fn take_passed(&mut self, at: DateTime<Utc>) -> usize {
        if self.held.front().is_none_or(|first| *first >= at) {
            return 0;
        }
        let passed = self.before(at);
        self.held.drain(..passed);
        self.waits.passed(at);
        passed
    }

    /// [`PartitionDeadlines::check`], for the listed `runs`.
    pub(crate) fn check(&self, runs: &[Run]) {
        let mut of_runs = Self {
            waits: self.waits.cleared(),
            late: self.late.cleared(),
            ..Self::default()
        };
        of_runs.list(runs);
        assert_eq!(
            (&self.held, &self.waits.held, &self.late.ends),
            (&of_runs.held, &of_runs.waits.held, &of_runs.late.ends),
            "the deadlines counted are not those the runs hold"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs listed, moved, taken out and passed by the clock in any order, some
    /// of them late: the deadlines are those the runs hold, and the waits those
    /// of the runs at the state that time completes. A late one there is over
    /// once the clock has passed its deadline by its lateness, and counts for
    /// its deadline as the others do from then on.
    #[test]
    fn the_listed_deadlines_are_those_the_runs_hold() {
        let at = |secs: usize| DateTime::from_timestamp(secs as i64, 0).unwrap();
        let mut state = 1_u64;
        let mut draw = |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % below
        };
        let is_late = |run: &Run| run.current_state == 1 && !run.late.is_zero();
        let end = |run: &Run| {
            let late = if is_late(run) {
                run.late
            } else {
                Duration::ZERO
            };
            run.event_time_deadline.map(|deadline| deadline + late)
        };
        let mut deadlines = ListedDeadlines::default();
        deadlines.follow_waits([false, true].into());
        deadlines.time_completes([false, true].into());
        let mut runs: Vec<Run> = Vec::new();
        let mut late_ones = 0;
        for _ in 0..20_000 {
            let time = at(draw(30));
            let late = Duration::from_secs([0, 0, 0, 1, 9][draw(5)]);
            match draw(9) {
                0..=2 => {
                    let mut run = Run::new(draw(2));
                    // One run in ten has no deadline.
                    run.event_time_deadline = (draw(10) > 0).then_some(time);
                    run.late = late;
                    deadlines.hold(&run);
                    runs.push(run);
                }
                3 | 4 if !runs.is_empty() => {
                    deadlines.release(&runs.swap_remove(draw(runs.len())));
                }
                5 | 6 if !runs.is_empty() => {
                    let moved = draw(runs.len());
                    let was = runs[moved].held();
                    runs[moved].event_time_deadline = Some(time);
                    runs[moved].current_state = draw(2);
                    runs[moved].late = runs[moved].late.max(late);
                    deadlines.moved(was, &runs[moved]);
                }
                7 => {
                    let over = |run: &Run| is_late(run) && end(run).is_some_and(|end| end < time);
                    let mut left = runs.iter().filter(|run| over(run)).count();
                    late_ones += left;
                    while let Some((end, held)) = deadlines.late_over_by(time) {
                        let ends = |run: &mut Run| deadlines.no_longer_late(run, end);
                        let found = runs.iter_mut().map(ends).filter(|found| *found).count();
                        assert_eq!(found, held as usize);
                        left -= found;
                    }
                    assert_eq!((left, runs.iter().filter(|run| over(run)).count()), (0, 0));
                }
                _ => {
                    let open = runs.len();
                    let passed = |run: &Run| run.event_time_deadline.is_some_and(|end| end < time);
                    runs.retain(|run| is_late(run) || !passed(run));
                    assert_eq!(deadlines.take_passed(time), open - runs.len());
                }
            }
            deadlines.check(&runs);
            let held = || runs.iter().filter_map(|run| run.event_time_deadline);
            assert_eq!(deadlines.first(), held().min());
            assert_eq!(deadlines.first_end(), runs.iter().filter_map(end).min());
            assert_eq!(
                deadlines.has_late(),
                runs.iter()
                    .any(|run| { is_late(run) && run.event_time_deadline.is_some() })
            );
            // Every late one is still to come, whatever its deadline.
            let from = runs
                .iter()
                .filter(|run| is_late(run) || end(run) >= Some(time));
            let from = from.filter_map(|run| run.event_time_deadline).min();
            assert_eq!(deadlines.first_from(time), from);
            let waits = runs.iter().filter(|run| run.current_state == 1);
            let first = waits.filter_map(|run| run.event_time_deadline).min();
            assert_eq!(deadlines.first_wait(), first);
        }
        assert!(late_ones > 500, "{late_ones}");
    }
}
