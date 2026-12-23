//! The event-time deadlines a pattern's runs hold, in order: the watermark
//! sweep visits the partitions holding a run it has made due, and reads the
//! list of a pattern without partitions only when it has made one due there,
//! instead of all of them on every event. The host asks for the earliest.

use std::borrow::Borrow;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use varpulis_core::PartitionKey;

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

/// The deadlines the partitioned runs hold, in order: a run is counted at its
/// own from the moment it is filed until it leaves.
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
}

impl PartitionDeadlines {
    /// The runs are `runs`, each with its partition, and no others.
    pub(crate) fn list<'a>(&mut self, runs: impl Iterator<Item = (&'a PartitionKey, &'a Run)>) {
        *self = Self {
            waits: self.waits.cleared(),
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

    /// A run of partition `key` is filed.
    pub(crate) fn hold(&mut self, run: &Run, key: &PartitionKey) {
        self.waits.moved(None, Some(run.held()));
        self.count(run.event_time_deadline, key);
    }

    /// A run of partition `key` leaves, however it ended.
    pub(crate) fn release(&mut self, run: &Run, key: &PartitionKey) {
        self.waits.moved(Some(run.held()), None);
        if let Some(deadline) = run.event_time_deadline {
            self.let_go(deadline, key);
        }
    }

    /// A run of partition `key` that was held as `was` took an event: it can
    /// wait for its deadline now, and an `and` can move that.
    #[inline]
    pub(crate) fn moved(&mut self, was: Held, run: &Run, key: &PartitionKey) {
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

    /// The first deadline held.
    pub(crate) fn first(&self) -> Option<DateTime<Utc>> {
        self.held
            .first_key_value()
            .map(|((deadline, _), _)| *deadline)
    }

    /// The first deadline of a run that time completes.
    pub(crate) fn first_wait(&self) -> Option<DateTime<Utc>> {
        self.waits.first()
    }

    /// The first deadline held at `at` or later.
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let ((deadline, _), _) = self.held.range(first_pair(at)..).next()?;
        Some(*deadline)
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
        if self.first().is_none_or(|first| first >= at) {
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
        let mut waits = self.waits.cleared();
        for (key, run) in runs {
            waits.moved(None, Some(run.held()));
            if let Some(deadline) = run.event_time_deadline {
                *held.entry((deadline, key)).or_insert(0) += 1;
            }
        }
        assert_eq!(self.waits.held, waits.held, "the waits of the runs");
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
}

impl ListedDeadlines {
    /// The listed runs are `runs`, and no others.
    pub(crate) fn list(&mut self, runs: &[Run]) {
        self.held.clear();
        self.held
            .extend(runs.iter().filter_map(|run| run.event_time_deadline));
        self.held.make_contiguous().sort_unstable();
        self.waits = self.waits.cleared();
        for run in runs {
            self.waits.moved(None, Some(run.held()));
        }
    }

    /// [`PartitionDeadlines::follow_waits`].
    pub(crate) fn follow_waits(&mut self, states: Arc<[bool]>) {
        self.waits.states = states;
    }

    /// A run is listed.
    pub(crate) fn hold(&mut self, run: &Run) {
        self.waits.moved(None, Some(run.held()));
        self.count(run.event_time_deadline);
    }

    /// A run leaves the list, however it does.
    pub(crate) fn release(&mut self, run: &Run) {
        self.waits.moved(Some(run.held()), None);
        if let Some(deadline) = run.event_time_deadline {
            self.let_go(deadline);
        }
    }

    /// [`PartitionDeadlines::moved`], for a listed run.
    #[inline]
    pub(crate) fn moved(&mut self, was: Held, run: &Run) {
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
        self.held.front().copied()
    }

    /// [`PartitionDeadlines::first_wait`].
    pub(crate) fn first_wait(&self) -> Option<DateTime<Utc>> {
        self.waits.first()
    }

    /// The first deadline held at `at` or later.
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.held.get(self.before(at)).copied()
    }

    /// How many are before `at`.
    fn before(&self, at: DateTime<Utc>) -> usize {
        self.held.partition_point(|held| *held < at)
    }

    /// Take out those before `at`: how many runs hold them.
    #[inline]
    pub(crate) fn take_passed(&mut self, at: DateTime<Utc>) -> usize {
        if self.first().is_none_or(|first| first >= at) {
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
            ..Self::default()
        };
        of_runs.list(runs);
        assert_eq!(
            (&self.held, &self.waits.held),
            (&of_runs.held, &of_runs.waits.held),
            "the deadlines counted are not those the runs hold"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs listed, moved, taken out and passed by the clock in any order:
    /// the deadlines are those the runs hold, and the waits those of the runs
    /// at the state that time completes.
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
        let mut deadlines = ListedDeadlines::default();
        deadlines.follow_waits([false, true].into());
        let mut runs: Vec<Run> = Vec::new();
        for _ in 0..20_000 {
            let time = at(draw(30));
            match draw(8) {
                0..=2 => {
                    let mut run = Run::new(draw(2));
                    // One run in ten has no deadline.
                    run.event_time_deadline = (draw(10) > 0).then_some(time);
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
                    deadlines.moved(was, &runs[moved]);
                }
                _ => {
                    let open = runs.len();
                    runs.retain(|run| run.event_time_deadline.is_none_or(|end| end >= time));
                    assert_eq!(deadlines.take_passed(time), open - runs.len());
                }
            }
            deadlines.check(&runs);
            let held = || runs.iter().filter_map(|run| run.event_time_deadline);
            assert_eq!(deadlines.first(), held().min());
            let from = held().filter(|deadline| *deadline >= time).min();
            assert_eq!(deadlines.first_from(time), from);
            let waits = runs.iter().filter(|run| run.current_state == 1);
            let first = waits.filter_map(|run| run.event_time_deadline).min();
            assert_eq!(deadlines.first_wait(), first);
        }
    }
}
