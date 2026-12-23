//! The event-time deadlines a pattern's runs hold, in order: the watermark
//! sweep visits the partitions holding a run it has made due, and reads the
//! list of a pattern without partitions only when it has made one due there,
//! instead of all of them on every event. The host asks for the earliest.

use std::borrow::Borrow;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;

use chrono::{DateTime, Utc};
use varpulis_core::PartitionKey;

use super::run::Run;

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
}

impl PartitionDeadlines {
    /// A run of partition `key` is filed.
    pub(crate) fn hold(&mut self, run: &Run, key: &PartitionKey) {
        if let Some(deadline) = run.event_time_deadline {
            *self.held.entry((deadline, key.clone())).or_insert(0) += 1;
            self.runs += 1;
            self.passed.0 += usize::from(Some(deadline) < self.passed.1);
        }
    }

    /// A run of partition `key` leaves, however it ended.
    pub(crate) fn release(&mut self, run: &Run, key: &PartitionKey) {
        if let Some(deadline) = run.event_time_deadline {
            self.let_go(deadline, key);
        }
    }

    /// A run of partition `key` that held the deadline `was` took an event:
    /// an `and` can move it.
    #[inline]
    pub(crate) fn moved(&mut self, was: Option<DateTime<Utc>>, run: &Run, key: &PartitionKey) {
        if run.event_time_deadline != was {
            if let Some(was) = was {
                self.let_go(was, key);
            }
            self.hold(run, key);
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
    /// partition, and the number of runs that hold it.
    #[inline]
    pub(crate) fn take_passed(
        &mut self,
        at: DateTime<Utc>,
    ) -> Option<((DateTime<Utc>, PartitionKey), u32)> {
        if self.first()? >= at {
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
        for (key, run) in runs {
            if let Some(deadline) = run.event_time_deadline {
                *held.entry((deadline, key)).or_insert(0) += 1;
            }
        }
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
pub(crate) struct ListedDeadlines(VecDeque<DateTime<Utc>>);

impl ListedDeadlines {
    /// The listed runs are `runs`, and no others.
    pub(crate) fn list(&mut self, runs: &[Run]) {
        self.0.clear();
        self.0
            .extend(runs.iter().filter_map(|run| run.event_time_deadline));
        self.0.make_contiguous().sort_unstable();
    }

    /// A run is listed.
    pub(crate) fn hold(&mut self, run: &Run) {
        if let Some(deadline) = run.event_time_deadline {
            let at = self.0.partition_point(|held| *held <= deadline);
            self.0.insert(at, deadline);
        }
    }

    /// A run leaves the list, however it does.
    pub(crate) fn release(&mut self, run: &Run) {
        if let Some(deadline) = run.event_time_deadline {
            self.let_go(deadline);
        }
    }

    /// [`PartitionDeadlines::moved`], for a listed run.
    #[inline]
    pub(crate) fn moved(&mut self, was: Option<DateTime<Utc>>, run: &Run) {
        if run.event_time_deadline != was {
            if let Some(was) = was {
                self.let_go(was);
            }
            self.hold(run);
        }
    }

    fn let_go(&mut self, deadline: DateTime<Utc>) {
        match self.0.binary_search(&deadline) {
            Ok(at) => {
                self.0.remove(at);
            }
            Err(_) => debug_assert!(false, "a run released a deadline no run held"),
        }
    }

    /// The first deadline held.
    pub(crate) fn first(&self) -> Option<DateTime<Utc>> {
        self.0.front().copied()
    }

    /// The first deadline held at `at` or later.
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.0.get(self.before(at)).copied()
    }

    /// How many are before `at`.
    fn before(&self, at: DateTime<Utc>) -> usize {
        self.0.partition_point(|held| *held < at)
    }

    /// Take out those before `at`: how many runs hold them.
    #[inline]
    pub(crate) fn take_passed(&mut self, at: DateTime<Utc>) -> usize {
        if self.first().is_none_or(|first| first >= at) {
            return 0;
        }
        let passed = self.before(at);
        self.0.drain(..passed);
        passed
    }

    /// [`PartitionDeadlines::check`], for the listed `runs`.
    pub(crate) fn check(&self, runs: &[Run]) {
        let mut held = Self::default();
        held.list(runs);
        assert_eq!(
            self.0, held.0,
            "the deadlines counted are not those the runs hold"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs listed, moved, taken out and passed by the clock in any order:
    /// the deadlines are those the runs hold.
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
        let mut runs: Vec<Run> = Vec::new();
        for _ in 0..20_000 {
            let time = at(draw(30));
            match draw(8) {
                0..=2 => {
                    let mut run = Run::new(0);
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
                    let was = runs[moved].event_time_deadline.replace(time);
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
        }
    }
}
