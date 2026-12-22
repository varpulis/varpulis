//! The ends the runs of a partitioned pattern hold, each with its partition:
//! the watermark sweep visits the partitions holding a run it has made due,
//! instead of every partition on every event.

use std::borrow::Borrow;
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use varpulis_core::PartitionKey;

use super::run::Run;
use super::steps::Steps;

/// An `(end, partition)` pair of [`PartitionDeadlines`], looked up without a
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

/// The ends the partitioned runs hold, in order.
///
/// Exact between two events: a run is counted at its end from the moment it
/// is filed until it leaves, as a restore counts it. A run that waits for a
/// step is kept past its end ([`super::steps::Kept`]): the sweep that passes that
/// end takes it out of the count, and notes its partition.
#[derive(Debug, Default)]
pub(crate) struct PartitionDeadlines {
    /// Each end with its partition, and the number of runs of that partition
    /// that hold it.
    held: BTreeMap<(DateTime<Utc>, PartitionKey), u32>,
    /// The time the sweeps have reached.
    swept: Option<DateTime<Utc>>,
    /// The partitions with a run kept since they were last sorted out, one
    /// as often as it was noted.
    keeping: Vec<PartitionKey>,
    /// The runs kept, those that left since included.
    kept: usize,
}

impl PartitionDeadlines {
    /// No run yet, for a pattern whose clock has reached `swept`.
    pub(crate) fn from(swept: Option<DateTime<Utc>>) -> Self {
        Self {
            swept,
            ..Self::default()
        }
    }

    /// The end `run` is counted at: `None` for a run without one, and for a
    /// kept run.
    #[inline]
    pub(crate) fn end_of(&self, steps: Option<&Steps>, run: &Run) -> Option<DateTime<Utc>> {
        let end = run.end()?;
        let kept = self.swept.is_some_and(|swept| end < swept)
            && steps.is_some_and(|steps| steps.waits_for_a_step(run.current_state));
        (!kept).then_some(end)
    }

    /// A run of partition `key` is filed.
    pub(crate) fn hold(&mut self, steps: Option<&Steps>, run: &Run, key: &PartitionKey) {
        match self.end_of(steps, run) {
            Some(end) => *self.held.entry((end, key.clone())).or_insert(0) += 1,
            None if run.end().is_some() => self.keep(key.clone(), 1),
            None => {}
        }
    }

    /// A run of partition `key` leaves, however it ended.
    pub(crate) fn release(&mut self, steps: Option<&Steps>, run: &Run, key: &PartitionKey) {
        if let Some(end) = self.end_of(steps, run) {
            self.let_go(end, key);
        }
    }

    /// A run of partition `key`, counted at `was`, took an event: an `and`
    /// can move its end, and a kept run can come to wait for time.
    #[inline]
    pub(crate) fn moved(
        &mut self,
        was: Option<DateTime<Utc>>,
        steps: Option<&Steps>,
        run: &Run,
        key: &PartitionKey,
    ) {
        if self.end_of(steps, run) != was {
            if let Some(was) = was {
                self.let_go(was, key);
            }
            self.hold(steps, run, key);
        }
    }

    /// One run less holds `end`: the pair goes when no run holds it.
    fn let_go(&mut self, end: DateTime<Utc>, key: &PartitionKey) {
        let pair: &dyn DeadlinePair = &(end, key);
        match self.held.remove_entry(pair) {
            // Another run of the partition holds it too.
            Some((pair, held)) if held > 1 => {
                self.held.insert(pair, held - 1);
            }
            Some(_) => {}
            None => debug_assert!(false, "a run released a deadline no run held"),
        }
    }

    /// The first end counted.
    pub(crate) fn first(&self) -> Option<DateTime<Utc>> {
        self.held.first_key_value().map(|((end, _), _)| *end)
    }

    /// The first end counted at `at` or later.
    pub(crate) fn first_from(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        // No key comes before a null.
        let first = (at, PartitionKey::of(&varpulis_core::Value::Null));
        let ((end, _), _) = self.held.range(first..).next()?;
        Some(*end)
    }

    /// Take out the first end counted, when it is before `at`: with its
    /// partition, and the number of runs that hold it.
    #[inline]
    pub(crate) fn take_passed(
        &mut self,
        at: DateTime<Utc>,
    ) -> Option<((DateTime<Utc>, PartitionKey), u32)> {
        if self.first()? < at {
            self.held.pop_first()
        } else {
            None
        }
    }

    /// A sweep took out every end before `at`.
    pub(crate) fn swept_to(&mut self, at: DateTime<Utc>) {
        self.swept = self.swept.max(Some(at));
    }

    /// `runs` runs of partition `key` are kept past their end.
    pub(crate) fn keep(&mut self, key: PartitionKey, runs: usize) {
        self.keeping.push(key);
        self.kept += runs;
    }

    /// The runs kept, those that left since they were last sorted out
    /// included.
    pub(crate) const fn kept(&self) -> usize {
        self.kept
    }

    /// The partitions with kept runs, each once, taken to sort those out:
    /// [`Self::sorted_out`] then says what is left.
    pub(crate) fn take_keeping(&mut self) -> Vec<PartitionKey> {
        let mut keys = std::mem::take(&mut self.keeping);
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    /// `kept` runs stay, in the partitions `keys`.
    pub(crate) fn sorted_out(&mut self, keys: Vec<PartitionKey>, kept: usize) {
        self.keeping = keys;
        self.kept = kept;
    }

    /// How many pairs of an end and a partition are counted.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.held.len()
    }

    /// The ends counted are those `runs` hold, checked at the end of each
    /// pass in a debug build.
    pub(crate) fn check<'a>(
        &self,
        steps: Option<&Steps>,
        runs: impl Iterator<Item = (&'a PartitionKey, &'a Run)>,
    ) {
        let mut held: BTreeMap<(DateTime<Utc>, &PartitionKey), u32> = BTreeMap::new();
        for (key, run) in runs {
            if let Some(end) = self.end_of(steps, run) {
                *held.entry((end, key)).or_insert(0) += 1;
            }
        }
        let counted = self.held.iter().map(|((end, key), n)| ((*end, key), *n));
        assert!(
            counted.eq(held),
            "the deadlines counted are not those the runs hold"
        );
    }
}
