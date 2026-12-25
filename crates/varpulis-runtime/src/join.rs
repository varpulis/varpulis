//! Join buffer for correlating events from multiple streams
//!
//! The JoinBuffer maintains events from multiple source streams and correlates
//! those that share a join key and are within a time window of one another.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rustc_hash::FxHashMap;
use tracing::{debug, trace};
use varpulis_core::ast::JoinType;
use varpulis_core::beside::Time;
use varpulis_core::event_time::{self, EventTime};
use varpulis_core::parts::Part;
use varpulis_core::{time_range, PartitionKey, Value};

use crate::engine::evaluator::walks::key_of;
use crate::event::{Event, SharedEvent};
use crate::field_names::Prefix;

/// Each key's events of a source. Two events share a key when `==` calls
/// their key values equal ([`PartitionKey`]).
type KeyedEventBuffer = FxHashMap<PartitionKey, KeyEvents>;

/// Each key a source holds events of, once, at a time no later than the
/// lowest time the key holds: the time [`KeyEvents::filed`] keeps.
type ExpiryIndex = BTreeSet<(DateTime<Utc>, PartitionKey)>;

/// A name of a source, and what a result puts before the names of its fields:
/// `Order.`.
type Name = (Arc<str>, Prefix);

/// What the join looks for when an event comes, set as it is made: an event
/// costs an inner join nothing for the outer ones.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// An inner join of two sources.
    Two,
    /// An inner join of more.
    More,
    /// An outer join.
    Outer,
}

/// The events of a source an outer join keeps that are in no pair, by
/// [`place_of`] them: each comes out alone unless a match takes it first.
type Unmatched = BTreeMap<(DateTime<Utc>, usize), Waiting>;

/// Such an event.
#[derive(Debug)]
struct Waiting {
    /// How many had come to wait, with it: those of one instant come out in
    /// this order.
    number: u64,
    /// Its key, which files it among the events a match can take.
    key: PartitionKey,
    event: SharedEvent,
}

/// Where `event` is in [`Unmatched`]: at its time and its address, which no
/// other event has while it is held there.
fn place_of(event: &SharedEvent) -> (DateTime<Utc>, usize) {
    (event.timestamp, Arc::as_ptr(event).addr())
}

fn source_name(name: &str) -> Name {
    (name.into(), Prefix::new(format!("{name}.")))
}

/// One key's events of a source, in the order the join took them.
#[derive(Debug, Default)]
struct KeyEvents {
    events: VecDeque<(DateTime<Utc>, SharedEvent)>,
    /// `None` while the events are in time order: the first is then the
    /// lowest. Else the times of the events that no event taken after them
    /// is older than, in the order taken: the first is the lowest time
    /// held.
    lows: Option<VecDeque<DateTime<Utc>>>,
    /// The time the key is filed at in its source's [`ExpiryIndex`], while
    /// it holds events: no later than the lowest time it holds.
    filed: Option<DateTime<Utc>>,
}

impl KeyEvents {
    fn len(&self) -> usize {
        self.events.len()
    }

    /// The lowest time of the events held.
    fn lowest(&self) -> Option<DateTime<Utc>> {
        match &self.lows {
            None => self.events.front().map(|(ts, _)| *ts),
            Some(lows) => lows.front().copied(),
        }
    }

    /// Take an event, after the others.
    fn push(&mut self, at: DateTime<Utc>, event: SharedEvent) {
        if self.lows.is_none() && self.events.back().is_some_and(|(last, _)| at < *last) {
            self.lows = Some(self.events.iter().map(|(ts, _)| *ts).collect());
        }
        if let Some(lows) = &mut self.lows {
            push_low(lows, at);
        }
        self.events.push_back((at, event));
    }

    /// Let go of the first event taken.
    fn remove_first(&mut self) {
        let Some((first, _)) = self.events.pop_front() else {
            return;
        };
        if let Some(lows) = &mut self.lows {
            // The first event is among the lows when no event is older
            // than it, and is then the first of them. Else an older event
            // is held, and the first of the lows is older than it.
            if lows.front() == Some(&first) {
                lows.pop_front();
            }
            if lows.len() == self.events.len() {
                self.lows = None;
            }
        }
    }

    /// Let go of `event`, one of those held.
    fn remove(&mut self, event: &SharedEvent) {
        let held = |(_, held): &(DateTime<Utc>, SharedEvent)| Arc::ptr_eq(held, event);
        match self.events.iter().position(held) {
            Some(0) => self.remove_first(),
            Some(at) => {
                self.events.remove(at);
                if self.lows.is_some() {
                    self.find_lows();
                }
            }
            None => {}
        }
    }

    /// Let go of the events older than `bound`. Looks at none when the
    /// lowest time held is not older.
    fn drop_older(&mut self, bound: DateTime<Utc>) {
        if self.lowest().is_none_or(|lowest| lowest >= bound) {
            return;
        }
        if self.lows.is_none() {
            let old = self.events.partition_point(|(ts, _)| *ts < bound);
            self.events.drain(..old);
        } else {
            self.events.retain(|(ts, _)| *ts >= bound);
            self.find_lows();
        }
    }

    /// Let go of the first events taken until at most `n` remain. Returns
    /// how many it let go of.
    fn keep_last(&mut self, n: usize) -> usize {
        let over = self.events.len().saturating_sub(n);
        if over > 0 {
            self.events.drain(..over);
            if self.lows.is_some() {
                self.find_lows();
            }
        }
        over
    }

    /// The lows of the events held, none when they are in time order.
    fn find_lows(&mut self) {
        let mut lows = self.lows.take().unwrap_or_default();
        lows.clear();
        for (ts, _) in &self.events {
            push_low(&mut lows, *ts);
        }
        if lows.len() < self.events.len() {
            self.lows = Some(lows);
        }
    }

    /// Put the events in time order, those of one time in the order taken.
    fn sort_by_time(&mut self) {
        self.events.make_contiguous().sort_by_key(|(ts, _)| *ts);
        self.lows = None;
    }
}

/// A key map with room for more keys than this gives room back once its
/// keys fill less than a quarter of it ([`give_room_back`]).
const ROOM_KEPT: usize = 1024;

/// After a burst of keys: a source's key map with room for more than
/// [`ROOM_KEPT`] keys, whose keys fill less than a quarter of it, shrinks
/// to room for twice its keys, as the map rounds it.
fn give_room_back(source_buffer: &mut KeyedEventBuffer) {
    let room = source_buffer.capacity();
    if room > ROOM_KEPT && source_buffer.len() < room / 4 {
        source_buffer.shrink_to(source_buffer.len() * 2);
    }
}

/// Take `at` after `lows`: a time it is older than is no longer a low.
fn push_low(lows: &mut VecDeque<DateTime<Utc>>, at: DateTime<Utc>) {
    while lows.back().is_some_and(|low| at < *low) {
        lows.pop_back();
    }
    lows.push_back(at);
}

/// Buffer for join operations - stores events from each source and correlates them
///
/// Each source has a clock: the latest time of an event the join has taken
/// from it, none before its first. The newest clock is the latest of them.
/// The join holds an event of a source while it is not older than the
/// source's bound: the lowest clock among the other sources, never below
/// the newest clock less the lag, less the window. A source with no clock
/// counts at the newest clock less the lag. The lag is one window unless
/// [`Self::with_lag`] sets it, as `.window(1m, lag: 5m)` does.
///
/// Every clock is read the join's delay behind, there and where the join
/// judges an event late: none unless [`Self::with_delay`] sets it, as
/// `.watermark(out_of_order: 30s)` and `.allowed_lateness(30s)` do.
///
/// An outer join gives the pairs an inner join gives. An event of a side it
/// keeps that finds no match waits for one, apart from the events the join
/// holds for later matches, and comes out alone when the clocks of its host
/// say that none can come ([`Self::take_unmatched`]).
#[derive(Debug)]
pub struct JoinBuffer {
    /// Events by source name, keyed by join key value, each key's in the
    /// order the join took them.
    /// Structure: source_name -> (join_key_value -> Vec<(timestamp, event)>)
    buffers: FxHashMap<String, KeyedEventBuffer>,
    /// Names of the source streams being joined
    sources: Vec<String>,
    /// Join key field name for each source (extracted from .on() clause)
    /// Structure: source_name -> field_name
    join_keys: FxHashMap<String, String>,
    /// The kind of time that the value of each key is read by, if `.on()` is on
    /// times: [`varpulis_core::validate::join::key_time`].
    key_time: Option<Time>,
    /// Window duration for correlation
    window_duration: Duration,
    /// How far behind the newest clock a source's clock counts: one window
    /// unless set.
    lag: Duration,
    /// How far behind the clocks an event can be and still join: the
    /// window, and the join's delay.
    reach: Duration,
    /// What the join's `.allowed_lateness()` is of its delay.
    lateness: Duration,
    /// Maximum events to keep per source/key (prevents unbounded growth)
    max_events_per_key: usize,
    /// Per source, in the order of `sources`: each key the source holds
    /// events of, once, for collection.
    expiry: Vec<ExpiryIndex>,
    /// Per source, in the order of `sources`: its bound under the clocks as
    /// they stand. The first instant while no source has a clock.
    bounds: Vec<DateTime<Utc>>,
    /// Join type (Inner, Left, Right, Full)
    join_type: JoinType,
    kind: Kind,
    /// Per source, in the order of `sources`: its events in no pair, in an
    /// outer join that keeps its side.
    unmatched: Vec<Unmatched>,
    /// How many events have come to wait there.
    waited: u64,
    /// Events dropped for want of their join key field, and those a
    /// restore dropped as their field gave no key, nor the text a snapshot
    /// filed them under.
    without_key: u64,
    /// Those among them whose key was cut
    /// ([`LossCounters::calls_cut`](crate::LossCounters::calls_cut)).
    keys_cut: u64,
    /// Per source, in the order of `sources`, the names a result gives its
    /// fields under: its own, and its second one when it has one, the event
    /// type its stream reads, which `.on()` also takes for it
    /// ([`varpulis_core::validate::join::second_names`]).
    names: Vec<(Name, Option<Name>)>,
    /// Per source, in the order of `sources`, the names the other sources'
    /// events give fields under ([`Self::with_carried_names`]).
    carried_by_others: Vec<Vec<String>>,
    /// Per source, in the order of `sources`: the latest time of an event
    /// the join has taken from it.
    clocks: Vec<Option<DateTime<Utc>>>,
    /// Events dropped for coming too late.
    late_events: u64,
    /// Events let go of past the count a key holds.
    evicted: u64,
}

impl JoinBuffer {
    /// Create a new JoinBuffer for correlating events from multiple sources
    ///
    /// # Arguments
    /// * `sources` - Names of the source streams to join
    /// * `join_keys` - Map of source name to the field used as join key for that source
    /// * `window_duration` - How far apart in time two events may be and still join
    pub fn new(
        sources: Vec<String>,
        join_keys: FxHashMap<String, String>,
        window_duration: Duration,
    ) -> Self {
        let mut buffers = FxHashMap::default();
        for source in &sources {
            buffers.insert(source.clone(), FxHashMap::default());
        }

        let expiry = sources.iter().map(|_| BTreeSet::new()).collect();
        let unmatched = sources.iter().map(|_| BTreeMap::new()).collect();
        let kind = if sources.len() > 2 {
            Kind::More
        } else {
            Kind::Two
        };
        let bounds = vec![time_range::FIRST; sources.len()];
        let clocks = vec![None; sources.len()];
        let names = sources.iter().map(|name| (source_name(name), None));
        let names = names.collect();

        Self {
            buffers,
            sources,
            join_keys,
            key_time: None,
            window_duration,
            lag: window_duration,
            reach: window_duration,
            lateness: Duration::zero(),
            max_events_per_key: 1000, // Default limit
            expiry,
            bounds,
            join_type: JoinType::Inner,
            kind,
            unmatched,
            waited: 0,
            without_key: 0,
            keys_cut: 0,
            names,
            carried_by_others: Vec::new(),
            clocks,
            late_events: 0,
            evicted: 0,
        }
    }

    /// Set the join type (Inner, Left, Right, Full)
    pub const fn with_join_type(mut self, join_type: JoinType) -> Self {
        self.join_type = join_type;
        if !matches!(join_type, JoinType::Inner) {
            self.kind = Kind::Outer;
        }
        self
    }

    /// Name each source's fields in the result under its second name too:
    /// `source -> name`, `Payments -> Payment` for
    /// `stream Payments = Payment.where(...)`.
    pub fn with_second_names(mut self, second_names: FxHashMap<String, String>) -> Self {
        for ((name, _), second) in &mut self.names {
            *second = second_names.get(&**name).map(|name| source_name(name));
        }
        self
    }

    /// The names each source's events give fields under, in the order of the
    /// sources: `Order` and `Payment` for a source that passes on the
    /// matches of a join of the two, the steps of one that passes on a
    /// sequence's. In the result, those names read that source's events and
    /// no other's.
    pub(crate) fn with_carried_names(mut self, carried: &[BTreeSet<String>]) -> Self {
        self.carried_by_others = carried
            .iter()
            .map(|own| carried.iter().flatten().filter(|name| !own.contains(*name)))
            .map(|others| others.cloned().collect())
            .collect();
        self
    }

    /// Set the maximum number of events to keep per source/key
    /// combination, one at least.
    pub const fn with_max_events(mut self, max_events: usize) -> Self {
        self.max_events_per_key = if max_events == 0 { 1 } else { max_events };
        self
    }

    /// Set the lag: how far behind the newest clock a source's clock
    /// counts. One window unless set; below zero, zero. Set it before the
    /// join takes an event.
    pub fn with_lag(mut self, lag: Duration) -> Self {
        self.lag = lag.max(Duration::zero());
        self
    }

    /// Set the delay: how far behind the join reads its sources' clocks
    /// when it judges an event late and when it lets go of one. None
    /// unless set; below zero, zero. Set it before the join takes an event.
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.reach = self
            .window_duration
            .checked_add(&delay.max(Duration::zero()))
            .unwrap_or(Duration::MAX);
        self
    }

    /// Set how much of the delay is the join's `.allowed_lateness()`, which
    /// holds back no stream below a join but what an outer join gives alone.
    pub(crate) const fn with_lateness(mut self, lateness: Duration) -> Self {
        self.lateness = lateness;
        self
    }

    /// Set the kind of time that the keys are read by, before any event.
    pub(crate) const fn with_key_time(mut self, key_time: Option<Time>) -> Self {
        self.key_time = key_time;
        self
    }

    /// `key`, the value that an event has in its join field, as this join
    /// files it: the time that it writes, where the keys are read as times.
    fn filed_as(&self, key: PartitionKey) -> PartitionKey {
        let Some(time) = self.key_time else {
            return key;
        };
        match time.key_of(key.value()) {
            Some(time) => PartitionKey::from_value(time),
            None => key,
        }
    }

    /// Add an event from a source stream and attempt to correlate:
    /// [`Self::add_shared`], for an event nothing else holds.
    pub fn add_event(&mut self, source_name: &str, event: Event) -> Option<Event> {
        self.add_shared(source_name, Arc::new(event))
    }

    /// Add an event from a source stream and attempt to correlate
    ///
    /// # Arguments
    /// * `source_name` - Which source stream this event came from
    /// * `event` - The event to add
    ///
    /// # Returns
    /// The match the event completes, if any: with one event of its key from
    /// every other source. Without one, an event of a side an outer join
    /// keeps waits to come out alone ([`Self::take_unmatched`]).
    ///
    /// An event is late when it is older than its source's clock less the
    /// window, or than the newest clock less the lag less the window, each
    /// clock read the delay behind: it joins nothing, gives nothing in an
    /// outer join, is not held, moves no clock, and counts in
    /// [`Self::late_events`]. Any other event moves
    /// its source's clock to its time when later. It then joins, from each
    /// other source, the event of its key that source took last among
    /// those it holds that are at most a window before or after it; with
    /// three sources or more, where two of these are further apart, the
    /// events each took last in the latest span, one window long, that
    /// holds the event and one of each other source. It is held when it is
    /// not older than its source's bound.
    ///
    /// The join and the result share the event with whatever else holds it.
    #[doc(hidden)]
    pub fn add_shared(&mut self, source_name: &str, event: SharedEvent) -> Option<Event> {
        // The field `.on()` keys this source by: the engine resolves one for
        // every source when it loads the join, or refuses it (E016).
        let (Some(s), Some(join_key_field)) = (
            self.sources.iter().position(|source| source == source_name),
            self.join_keys.get(source_name),
        ) else {
            debug!("No join key for source '{}', skipping", source_name);
            self.without_key += 1;
            return None;
        };

        // Without its key, the event joins nothing: `.on()` has no value
        // for it.
        let Some(key_value) = key_of(&event, join_key_field) else {
            debug!(
                "Event missing join key field '{}', skipping",
                join_key_field
            );
            self.without_key += 1;
            self.keys_cut += u64::from(event.read(join_key_field).is_some());
            return None;
        };
        let key_value = self.filed_as(key_value);

        trace!(
            "JoinBuffer: Adding event from '{}' with key '{}' = '{}'",
            source_name,
            join_key_field,
            key_value
        );

        let at = event.timestamp;
        if self.is_late(s, at) {
            debug!(
                "JoinBuffer: event from '{}' at {} comes too late: dropped",
                source_name, at
            );
            self.late_events += 1;
            return None;
        }
        if self.clocks[s].is_none_or(|clock| clock < at) {
            self.clocks[s] = Some(at);
            self.collect();
        }

        let result = match self.kind {
            Kind::Two => self.correlate::<false>(s, &key_value, &event),
            Kind::More => self.correlate::<true>(s, &key_value, &event),
            Kind::Outer => self.pair_or_wait(s, &key_value, &event),
        };
        if at >= self.bounds[s] {
            self.hold(s, key_value, event);
        }
        result
    }

    /// The latest of the sources' clocks, none before the join's first
    /// event.
    fn newest(&self) -> Option<DateTime<Utc>> {
        self.clocks.iter().flatten().max().copied()
    }

    /// Whether an event of source `s` at `at` comes too late: older than
    /// the source's clock less the window, or than the newest clock less
    /// the lag less the window, each clock read the delay behind.
    fn is_late(&self, s: usize, at: DateTime<Utc>) -> bool {
        let own = self.clocks[s].is_some_and(|clock| at < time_range::sub(clock, self.reach));
        let behind = self.newest().is_some_and(|newest| {
            at < time_range::sub(time_range::sub(newest, self.lag), self.reach)
        });
        own || behind
    }

    /// The bound of source `r` when the newest clock is `newest`: the join
    /// holds the events of `r` not older. It is the lowest clock among the
    /// other sources, never below `newest` less the lag, less the window
    /// and the delay; a source with no clock counts at `newest` less the
    /// lag. Each clock and `newest` only move forward, so the bound does
    /// too.
    fn bound_of(&self, r: usize, newest: DateTime<Utc>) -> DateTime<Utc> {
        let floor = time_range::sub(newest, self.lag);
        let lowest = self
            .clocks
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != r)
            .map(|(_, clock)| clock.map_or(floor, |clock| clock.max(floor)))
            .min()
            .unwrap_or(floor);
        time_range::sub(lowest, self.reach)
    }

    /// The match an event of source `s` completes, if any.
    ///
    /// The event stands for its own source. Each other source gives the
    /// event of the key it took last among those it holds that are at most a
    /// window before or after the event: a match needs one from every source.
    ///
    /// Two sources need no more. With more (`MORE`), two of these events can
    /// be further apart than the window: each other source then gives the
    /// event it took last in the span [`Self::latest_span`] finds, if there is
    /// one.
    fn correlate<const MORE: bool>(
        &self,
        s: usize,
        key_value: &PartitionKey,
        event: &SharedEvent,
    ) -> Option<Event> {
        let at = event.timestamp;
        let earliest = time_range::sub(at, self.window_duration);
        let latest = time_range::add(at, self.window_duration);
        let mut events: Vec<Option<&SharedEvent>> = Vec::with_capacity(self.sources.len());

        for (r, source) in self.sources.iter().enumerate() {
            if r == s {
                events.push(Some(event));
                continue;
            }
            let partner = self.last_taken(r, key_value, earliest, latest);
            if partner.is_none() {
                trace!(
                    "JoinBuffer: No event from '{}' for key '{}' to join",
                    source,
                    key_value
                );
                return None;
            }
            events.push(partner);
        }

        if MORE {
            let times = events.iter().flatten().map(|event| event.timestamp);
            let (first, last) = (times.clone().min()?, times.max()?);
            if first < time_range::sub(last, self.window_duration) {
                let start = self.latest_span(s, key_value, at)?;
                let end = time_range::add(start, self.window_duration);
                for (r, partner) in events.iter_mut().enumerate() {
                    if r != s {
                        *partner = self.last_taken(r, key_value, start, end);
                    }
                }
            }
        }

        debug!(
            "JoinBuffer: {:?} join emitting for key '{}' from source '{}'",
            self.join_type, key_value, self.sources[s]
        );
        Some(self.result_of(&events))
    }

    /// [`Self::correlate`] in an outer join: the events of the match wait no
    /// more, and an event of a side the join keeps that finds none does.
    #[inline(never)]
    fn pair_or_wait(
        &mut self,
        s: usize,
        key_value: &PartitionKey,
        event: &SharedEvent,
    ) -> Option<Event> {
        let pair = self.correlate::<true>(s, key_value, event);
        if let Some(pair) = &pair {
            for (unmatched, part) in self.unmatched.iter_mut().zip(pair.parts()) {
                if let Some(event) = part.first() {
                    unmatched.remove(&place_of(event));
                }
            }
        } else if self.keeps(s) {
            self.wait(s, key_value.clone(), event);
        }
        pair
    }

    /// Whether the join gives the events of source `s` that are in no pair.
    pub(crate) fn keeps(&self, s: usize) -> bool {
        match self.join_type {
            JoinType::Inner => false,
            JoinType::Left => s == 0,
            JoinType::Right => s == 1,
            JoinType::Full => true,
        }
    }

    /// `event` of source `s`, in no pair, waits after the others.
    fn wait(&mut self, s: usize, key: PartitionKey, event: &SharedEvent) {
        self.waited += 1;
        let waiting = Waiting {
            number: self.waited,
            key,
            event: Arc::clone(event),
        };
        self.unmatched[s].insert(place_of(event), waiting);
    }

    /// The last instant a match of an event of source `s` could have, for the
    /// first of those that wait to come out alone.
    pub(crate) fn next_unmatched(&self, s: usize) -> Option<DateTime<Utc>> {
        let ((at, _), _) = self.unmatched.get(s)?.first_key_value()?;
        Some(self.last_instant(*at))
    }

    /// [`Self::next_unmatched`] of all the sources.
    pub(crate) fn earliest_unmatched(&self) -> Option<DateTime<Utc>> {
        let sources = 0..self.unmatched.len();
        sources.filter_map(|s| self.next_unmatched(s)).min()
    }

    /// How many events wait to come out alone.
    pub(crate) fn unmatched_len(&self) -> u64 {
        self.unmatched.iter().map(|side| side.len() as u64).sum()
    }

    /// The last instant a match of an event of the time `at` can have.
    fn last_instant(&self, at: DateTime<Utc>) -> DateTime<Utc> {
        time_range::add(at, self.window_duration)
    }

    /// The events of an outer join that come out alone, once no event of a
    /// time before `passed[s]` can match one of source `s`: each event of the
    /// source in no pair whose last instant, its own time plus the window, is
    /// before that time, with its source. They come in the order of that
    /// instant, then in the order the join took them. The join lets go of them:
    /// nothing matches them any more, and [`Self::alone`] makes the result of
    /// each.
    ///
    /// The clocks are those of the join's host: `passed` is where the events
    /// still to come from the other source start.
    pub fn take_unmatched(&mut self, passed: &[DateTime<Utc>]) -> Vec<(usize, SharedEvent)> {
        let mut alone = Vec::new();
        for (s, passed) in passed.iter().enumerate().take(self.unmatched.len()) {
            while self.next_unmatched(s).is_some_and(|at| at < *passed) {
                let Some((_, waiting)) = self.unmatched[s].pop_first() else {
                    break;
                };
                self.let_go_of(s, &waiting);
                alone.push((s, waiting));
            }
        }
        alone.sort_by_key(|(_, waiting)| (waiting.event.timestamp, waiting.number));
        let alone = alone.into_iter();
        alone.map(|(s, waiting)| (s, waiting.event)).collect()
    }

    /// The result an outer join gives of `event` of source `s` alone: with no
    /// event of the other sources, and dated at its last instant.
    pub fn alone(&self, s: usize, event: &SharedEvent) -> Event {
        let mut events = vec![None; self.sources.len()];
        events[s] = Some(event);
        let mut result = self.result_of(&events);
        result.timestamp = self.last_instant(event.timestamp);
        result
    }

    /// Let go of an event of source `s` that comes out alone, where the join
    /// still holds it for a match.
    fn let_go_of(&mut self, s: usize, waiting: &Waiting) {
        let Some(source_buffer) = self.buffers.get_mut(&self.sources[s]) else {
            return;
        };
        let Some(key_events) = source_buffer.get_mut(&waiting.key) else {
            return;
        };
        key_events.remove(&waiting.event);
        if key_events.len() > 0 {
            return;
        }
        if let Some(filed) = key_events.filed {
            self.expiry[s].remove(&(filed, waiting.key.clone()));
        }
        source_buffer.remove(&waiting.key);
        give_room_back(source_buffer);
    }

    /// The events of the key that source `r` holds.
    fn held(&self, r: usize, key_value: &PartitionKey) -> Option<&KeyEvents> {
        self.buffers.get(&self.sources[r])?.get(key_value)
    }

    /// The event of the key source `r` took last among those it holds from
    /// `from` to `to`, both included.
    fn last_taken(
        &self,
        r: usize,
        key_value: &PartitionKey,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Option<&SharedEvent> {
        let events = &self.held(r, key_value)?.events;
        let taken = events
            .iter()
            .rev()
            .find(|(ts, _)| *ts >= from && *ts <= to)?;
        Some(&taken.1)
    }

    /// The start of the latest span, one window long, that holds the time
    /// `at` of an event of source `s` and an event of its key from each
    /// other source; `None` when no span does.
    ///
    /// The span that starts at `at` is the latest there can be. While a
    /// source has no event in the span, it moves back to that source's last
    /// event before its end: no later span holds one.
    fn latest_span(
        &self,
        s: usize,
        key_value: &PartitionKey,
        at: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        let earliest = time_range::sub(at, self.window_duration);
        let mut others: Vec<Vec<DateTime<Utc>>> = Vec::with_capacity(self.sources.len());
        for r in (0..self.sources.len()).filter(|r| *r != s) {
            let events = self.held(r, key_value)?.events.iter();
            let mut times: Vec<_> = events.map(|(ts, _)| *ts).collect();
            times.retain(|ts| *ts >= earliest);
            times.sort_unstable();
            others.push(times);
        }
        let mut start = at;
        loop {
            let tried = start;
            let end = time_range::add(tried, self.window_duration);
            for times in &mut others {
                times.truncate(times.partition_point(|ts| *ts <= end));
                start = start.min(*times.last()?);
            }
            if start == tried {
                return Some(start);
            }
        }
    }

    /// Hold an event of source `s` not older than the source's bound. When
    /// its key holds the cap's count of the source's events, it first lets
    /// go of the first it took, which a match could still take
    /// ([`Self::events_evicted`]).
    ///
    /// The key's entry in the index stays no later than the lowest time the
    /// key holds: an event older than the entry moves it to the event's
    /// time, and what the cap lets go of leaves it where it is.
    fn hold(&mut self, s: usize, key_value: PartitionKey, event: SharedEvent) {
        let at = event.timestamp;
        let Some(source_buffer) = self.buffers.get_mut(&self.sources[s]) else {
            return;
        };
        let key_events = source_buffer.entry(key_value.clone()).or_default();
        while key_events.len() >= self.max_events_per_key {
            key_events.remove_first();
            self.evicted += 1;
        }
        key_events.push(at, event);
        let filed = key_events.filed;
        if filed.is_none_or(|filed| at < filed) {
            key_events.filed = Some(at);
            let index = &mut self.expiry[s];
            let mut entry = (at, key_value);
            if let Some(filed) = filed {
                entry.0 = filed;
                index.remove(&entry);
                entry.0 = at;
            }
            index.insert(entry);
        }
    }

    /// The result made of `events`: the event of each source, in the order
    /// of the sources, or none on the side an outer join has none for.
    ///
    /// It is dated at the latest of its events, and has no usable time when
    /// one of them has none. Each event's fields are fields of the result
    /// under the names of its source, `Order.id`, and under their own, from
    /// the first source that gives them so ([`Self::gives_bare`]); a side
    /// without an event has its key `Value::Null` and nothing else. What no
    /// field says of an event, `Order.timestamp`, is read from the event
    /// itself, which the result holds ([`varpulis_core::parts`]).
    fn result_of(&self, events: &[Option<&SharedEvent>]) -> Event {
        let given = || events.iter().copied().flatten();
        let at = given().map(|event| event.timestamp).max();
        // Room for each field under the source's name, its second name and
        // its own, for the key of a side without an event and for the mark
        // of the time.
        let bare: usize = given().map(|event| event.data.len()).sum();
        let sources = self.names.iter().zip(events);
        let named = sources.map(|((_, second), event)| {
            let names = if second.is_some() { 2 } else { 1 };
            names * event.map_or(1, |event| event.data.len())
        });
        let named: usize = named.sum();
        let fields = bare + named + 1;
        let mut result = Event::with_capacity_at("JoinedEvent", fields, at.unwrap_or_default());
        let mut parts = Vec::with_capacity(events.len());

        for (s, ((name, second), event)) in self.names.iter().zip(events).enumerate() {
            let second = second.as_ref();
            match event {
                Some(event) => {
                    let mut own = name.1.names(event);
                    let mut other = second.map(|(_, prefix)| prefix.names(event));
                    for (at, (field, value)) in event.data.iter().enumerate() {
                        // A field `timestamp` is shadowed by the event's time.
                        if event_time::is_reserved(field) || &**field == "timestamp" {
                            continue;
                        }
                        result.data.insert(own(at, field), value.clone());
                        if let Some(other) = &mut other {
                            result.data.insert(other(at, field), value.clone());
                        }
                        if self.gives_bare(s, field, value) {
                            let bare = result.data.entry(Arc::clone(field));
                            bare.or_insert_with(|| value.clone());
                        }
                    }
                }
                None => {
                    if let Some(key_field) = self.join_keys.get(&self.sources[s]) {
                        for (_, prefix) in std::iter::once(name).chain(second) {
                            result.data.insert(prefix.name(key_field), Value::Null);
                        }
                    }
                }
            }
            let second = second.map(|(name, _)| Arc::clone(name));
            parts.push(Part::source(Arc::clone(&name.0), second, event.cloned()));
        }

        if given().any(|event| event.time_unreadable()) {
            event_time::stamp(&mut result, EventTime::Unreadable);
        }
        result.made_of(parts)
    }

    /// Whether the result has the field `field` of an event of source `s`
    /// under that name too, `amount` beside `Order.amount`.
    ///
    /// `Payment.amount` is the payment's. So a field an event has under the
    /// name of a source, or under one another source's events give fields
    /// under, is there under its own source's name alone, as
    /// `Order.Payment`: a field `Payment.amount`, and an object `Payment`,
    /// whose `amount` `Payment.amount` would read. So is `@timestamp`, which
    /// would date the result where it is read back.
    fn gives_bare(&self, s: usize, field: &str, value: &Value) -> bool {
        if field == "@timestamp" {
            return false;
        }
        let name = match field.split_once('.') {
            Some((name, _)) => name,
            None if matches!(value, Value::Map(_)) => field,
            None => return true,
        };
        let others = self.carried_by_others.get(s);
        !self.is_source(name) && !others.is_some_and(|others| others.iter().any(|n| n == name))
    }

    /// Whether `name` names a source of the join: its own name, or its
    /// second.
    fn is_source(&self, name: &str) -> bool {
        self.names
            .iter()
            .any(|(own, second)| *own.0 == *name || second.as_ref().is_some_and(|s| *s.0 == *name))
    }

    /// Set each source's bound under the clocks as they stand, and let go
    /// of the events older than it. A key filed before its source's bound
    /// lets go of its events older than it, then is filed again at its
    /// lowest time while it holds events; a key filed at the bound or after
    /// holds none older. A key map left mostly empty gives room back
    /// ([`give_room_back`]).
    ///
    /// Runs each time a clock moves, as a bound moves with the clocks alone.
    /// So no source holds an event older than its bound: no match takes one,
    /// the cap counts none, and a snapshot holds none.
    fn collect(&mut self) {
        let Some(newest) = self.newest() else {
            return;
        };
        for r in 0..self.sources.len() {
            let bound = self.bound_of(r, newest);
            self.bounds[r] = bound;
            let index = &mut self.expiry[r];
            if index.first().is_none_or(|(filed, _)| *filed >= bound) {
                continue;
            }
            let Some(source_buffer) = self.buffers.get_mut(&self.sources[r]) else {
                continue;
            };
            // Filed again at its lowest time, not older than the bound, a
            // key is not taken twice.
            while index.first().is_some_and(|(filed, _)| *filed < bound) {
                let Some((_, key)) = index.pop_first() else {
                    break;
                };
                let Some(key_events) = source_buffer.get_mut(&key) else {
                    continue;
                };
                key_events.drop_older(bound);
                key_events.filed = key_events.lowest();
                match key_events.filed {
                    Some(lowest) => {
                        index.insert((lowest, key));
                    }
                    None => {
                        source_buffer.remove(&key);
                    }
                }
            }
            give_room_back(source_buffer);
        }
    }

    /// The window, the lag, and the delay ([`Self::with_delay`]).
    pub(crate) fn spans(&self) -> (Duration, Duration, Duration) {
        let delay = self.reach - self.window_duration;
        (self.window_duration, self.lag, delay)
    }

    /// Its `.allowed_lateness()`: how far behind the clocks, past its
    /// `.watermark()`, the events an outer join gives alone are dated.
    pub(crate) const fn lateness(&self) -> Duration {
        self.lateness
    }

    /// The names of the sources, in the order the join declares them.
    pub(crate) fn sources(&self) -> &[String] {
        &self.sources
    }

    /// Whether it is an outer join.
    pub(crate) const fn is_outer(&self) -> bool {
        matches!(self.kind, Kind::Outer)
    }

    /// Events dropped for coming too late: older, when they came, than
    /// their source's clock less the window, or than the newest clock less
    /// the lag less the window, each clock read the delay behind. Each
    /// joined nothing, gave nothing in an outer join, was not held and moved
    /// no clock.
    pub const fn late_events(&self) -> u64 {
        self.late_events
    }

    /// Events the join let go of while a match could still take them: the
    /// first a key took of a source, each time it holds as many of that
    /// source's events as it can and takes one more. An event older than its
    /// source's bound, which no match can take, is not one.
    pub const fn events_evicted(&self) -> u64 {
        self.evicted
    }

    /// The field each source is keyed by.
    pub(crate) const fn join_keys(&self) -> &FxHashMap<String, String> {
        &self.join_keys
    }

    /// The window and the lag.
    #[cfg(test)]
    pub(crate) const fn window_and_lag(&self) -> (Duration, Duration) {
        (self.window_duration, self.lag)
    }

    /// Events dropped for want of their join key field, and those
    /// [`Self::restore`] dropped as their field gave no key, nor the text a
    /// snapshot filed them under.
    pub const fn events_without_key(&self) -> u64 {
        self.without_key
    }

    /// Those of [`Self::events_without_key`] whose key was cut.
    pub(crate) const fn keys_cut(&self) -> u64 {
        self.keys_cut
    }

    /// Get statistics about the buffer state (for debugging)
    pub fn stats(&self) -> JoinBufferStats {
        let mut total_events = 0;
        let mut events_per_source = FxHashMap::default();

        for (source, buffer) in &self.buffers {
            let source_count: usize = buffer.values().map(|v| v.len()).sum();
            events_per_source.insert(source.clone(), source_count);
            total_events += source_count;
        }

        JoinBufferStats {
            total_events,
            events_per_source,
            sources: self.sources.clone(),
        }
    }
}

impl JoinBuffer {
    /// Create a checkpoint of the join buffer state: each source's clock,
    /// each key's events the join holds, in the order it took them, and those
    /// of an outer join that wait to come out alone.
    ///
    /// Its events are in `list`: one that waits to come out alone and that a
    /// match can still take is there once.
    pub fn checkpoint<'a>(
        &'a self,
        list: &mut crate::persistence::EventList<'a>,
    ) -> crate::persistence::JoinCheckpoint {
        use crate::persistence::{by_key_text, HeldEvent, UnmatchedCheckpoint};
        let mut buffers = HashMap::new();
        for source in &self.sources {
            let keyed = self.buffers.get(source).map(by_key_text);
            let keyed = keyed.into_iter().flatten().map(|(text, (_, events))| {
                let events = events.events.iter();
                let events = events
                    .map(|(ts, event)| (ts.timestamp_millis(), HeldEvent::At(list.place(event))));
                (text, events.collect())
            });
            buffers.insert(source.clone(), keyed.collect());
        }
        let unmatched = self.sources.iter().zip(&self.unmatched);
        let unmatched =
            unmatched.flat_map(|(source, unmatched)| unmatched.values().map(move |w| (source, w)));
        let mut unmatched: Vec<_> = unmatched.collect();
        unmatched.sort_by_key(|(_, waiting)| waiting.number);
        let unmatched = unmatched
            .into_iter()
            .map(|(source, waiting)| UnmatchedCheckpoint {
                source: source.clone(),
                event: list.place(&waiting.event),
            });
        let unmatched = unmatched.collect();

        crate::persistence::JoinCheckpoint {
            buffers,
            unmatched,
            sources: self.sources.clone(),
            join_keys: self
                .join_keys
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            window_duration_ms: self.window_duration.num_milliseconds(),
            source_latest_ns: self
                .sources
                .iter()
                .zip(&self.clocks)
                .filter_map(|(source, clock)| Some((source.clone(), time_range::nanos((*clock)?))))
                .collect(),
            // The engine's to say: it knows what its sources read.
            shape: None,
        }
    }

    /// How far apart in time two events may be and still join.
    pub(crate) const fn window(&self) -> Duration {
        self.window_duration
    }

    /// How far behind the clocks an event can be and still join.
    pub(crate) const fn reach(&self) -> Duration {
        self.reach
    }

    /// Which events it gives alone: the kind of join it is.
    pub(crate) const fn join_type(&self) -> JoinType {
        self.join_type
    }

    /// How far behind the newest clock a source's clock is taken to be.
    pub(crate) const fn lag(&self) -> Duration {
        self.lag
    }

    /// Restore join buffer state from a checkpoint, `list` being the events of
    /// the checkpoint's list.
    ///
    /// Each source takes back its clock, and each key the events the
    /// snapshot wrote, in the order the join took them, each at the time
    /// the event carries. A snapshot that gives a source no clock, as one
    /// written before the join kept them, gives it the latest time of the
    /// source's events it holds. A snapshot of an earlier version can file
    /// one key under two texts, `[7]` and `[7.0]`, or `7` and `7.0` when it was
    /// written before keys had a kind: that key holds its events in time
    /// order, those of one time in the order of the texts. The events of a
    /// source the join does not read are left out.
    ///
    /// The restored join then holds what the join holds after an event:
    /// each key lets go of its events older than its source's bound, then,
    /// past the cap, of the first it took, which count in
    /// [`Self::events_evicted`].
    ///
    /// The events of an outer join that wait to come out alone still do,
    /// where the join keeps their side. A snapshot written before they waited
    /// has none: the version that wrote it gave each as it came.
    pub fn restore(&mut self, cp: &crate::persistence::JoinCheckpoint, list: &[SharedEvent]) {
        self.buffers.clear();
        for index in &mut self.expiry {
            index.clear();
        }
        for unmatched in &mut self.unmatched {
            unmatched.clear();
        }
        self.waited = cp.unmatched.len() as u64;

        // Each event is filed under the key its own join field gives: a
        // snapshot written before keys had a kind filed `7` and `"7"` under
        // one text, and one of an earlier version can file `[7]` and `[7.0]`,
        // one key, under two.
        for (s, source) in self.sources.iter().enumerate() {
            let field = self.join_keys.get(source).cloned();
            let mut keyed_buffer: KeyedEventBuffer = FxHashMap::default();
            let mut held_latest: Option<DateTime<Utc>> = None;
            let mut texts: Vec<_> = cp.buffers.get(source).into_iter().flatten().collect();
            texts.sort_unstable_by(|a, b| a.0.cmp(b.0));
            let mut text_of: FxHashMap<PartitionKey, &str> = FxHashMap::default();
            let mut under_two: Vec<PartitionKey> = Vec::new();
            for (text, events) in texts {
                for (_, event) in events {
                    let event = event.of(list);
                    let ts = event.timestamp;
                    // `EngineCheckpoint::check_partition_texts` refuses a
                    // text naming a key nested too deep before a restore.
                    let Some(key) = field
                        .as_deref()
                        .and_then(|field| PartitionKey::read(&event, field))
                        .or_else(|| crate::persistence::partition_key_from_text(text).ok())
                        .map(|key| self.filed_as(key))
                    else {
                        // Counted as a live event without the key is.
                        self.without_key += 1;
                        continue;
                    };
                    held_latest = Some(held_latest.map_or(ts, |latest| latest.max(ts)));
                    match text_of.get(&key) {
                        None => {
                            text_of.insert(key.clone(), text.as_str());
                        }
                        Some(first) if *first != text.as_str() && !under_two.contains(&key) => {
                            under_two.push(key.clone());
                        }
                        Some(_) => {}
                    }
                    let events = keyed_buffer.entry(key).or_default();
                    events.push(ts, event);
                }
            }
            // A stable sort: one time keeps the order of the texts.
            for key in &under_two {
                if let Some(events) = keyed_buffer.get_mut(key) {
                    events.sort_by_time();
                }
            }
            self.clocks[s] = match cp.source_latest_ns.get(source) {
                Some(ns) => Some(DateTime::from_timestamp_nanos(*ns)),
                None => held_latest,
            };
            let kept = self.keeps(s);
            let waiting = (1..).zip(&cp.unmatched);
            let waiting = waiting.filter(|(_, waiting)| kept && waiting.source == *source);
            for (number, waiting) in waiting {
                let event = Arc::clone(&list[waiting.event]);
                let field = field.as_deref();
                let Some(key) = field.and_then(|field| PartitionKey::read(&event, field)) else {
                    self.without_key += 1;
                    continue;
                };
                let key = self.filed_as(key);
                let waiting = Waiting { number, key, event };
                self.unmatched[s].insert(place_of(&waiting.event), waiting);
            }
            self.buffers.insert(source.clone(), keyed_buffer);
        }
        // The clocks are back, and the bounds with them. Each key lets go
        // of its events older than its source's bound, then, past the cap,
        // of the first it took, as it does on an event. It is then filed at
        // its lowest time.
        self.bounds.fill(time_range::FIRST);
        let Some(newest) = self.newest() else {
            return;
        };
        let cap = self.max_events_per_key;
        for r in 0..self.sources.len() {
            let bound = self.bound_of(r, newest);
            self.bounds[r] = bound;
            let index = &mut self.expiry[r];
            let Some(keyed_buffer) = self.buffers.get_mut(&self.sources[r]) else {
                continue;
            };
            keyed_buffer.retain(|key, events| {
                events.drop_older(bound);
                self.evicted += events.keep_last(cap) as u64;
                events.filed = events.lowest();
                if let Some(lowest) = events.filed {
                    index.insert((lowest, key.clone()));
                }
                events.filed.is_some()
            });
            give_room_back(keyed_buffer);
        }
    }
}

/// Statistics about the JoinBuffer state
#[derive(Debug)]
pub struct JoinBufferStats {
    pub total_events: usize,
    pub events_per_source: FxHashMap<String, usize>,
    pub sources: Vec<String>,
}

#[cfg(test)]
mod tests {
    use varpulis_core::event::FxIndexMap;
    use varpulis_core::Value;

    use super::*;

    fn create_event(event_type: &str, symbol: &str, value: f64) -> Event {
        Event::new(event_type)
            .with_field("symbol", symbol)
            .with_field("value", value)
    }

    /// What `join` holds as a checkpoint has it, and the events of its list.
    fn saved(join: &JoinBuffer) -> (crate::persistence::JoinCheckpoint, Vec<SharedEvent>) {
        let mut list = crate::persistence::EventList::default();
        let cp = join.checkpoint(&mut list);
        (cp, crate::persistence::shared_events(list.into_events()))
    }

    /// Give `join` what `held` holds, by way of a checkpoint.
    fn put_back(join: &mut JoinBuffer, held: &JoinBuffer) {
        let (cp, events) = saved(held);
        join.restore(&cp, &events);
    }

    /// `event` as a checkpoint of v0.11.0 holds it.
    fn whole(event: &Event) -> crate::persistence::HeldEvent {
        crate::persistence::HeldEvent::Whole(Box::new(event.into()))
    }

    /// What `join` gives alone once no event before the times `passed` can come.
    fn let_out(join: &mut JoinBuffer, passed: &[DateTime<Utc>]) -> Vec<Event> {
        let taken = join.take_unmatched(passed).into_iter();
        taken.map(|(s, event)| join.alone(s, &event)).collect()
    }

    #[test]
    fn test_join_buffer_correlates_matching_events() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from source A
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(result.is_none(), "Should not correlate with just one event");

        // Add event from source B with same symbol
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate when both sources present"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_join_buffer_no_correlation_different_keys() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from source A with symbol "BTC"
        let event_a = create_event("A", "BTC", 100.0);
        buffer.add_event("A", event_a);

        // Add event from source B with different symbol "ETH"
        let event_b = create_event("B", "ETH", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(result.is_none(), "Should not correlate with different keys");
    }

    #[test]
    fn test_join_buffer_window_expiration() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::seconds(1));

        let base_time = Utc::now();

        // Add event from source A
        let event_a = Event::new("A")
            .with_timestamp(base_time)
            .with_field("symbol", "BTC")
            .with_field("value", 100.0f64);
        buffer.add_event("A", event_a);

        // Add event from source B much later (outside window)
        let event_b = Event::new("B")
            .with_timestamp(base_time + Duration::seconds(5))
            .with_field("symbol", "BTC")
            .with_field("value", 200.0f64);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_none(), "Should not correlate - event A expired");
    }

    #[test]
    fn test_join_buffer_stats() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "ETH", 150.0));
        buffer.add_event("B", create_event("B", "BTC", 200.0));

        let stats = buffer.stats();
        assert_eq!(stats.total_events, 3);
        assert_eq!(stats.events_per_source.get("A"), Some(&2));
        assert_eq!(stats.events_per_source.get("B"), Some(&1));
    }

    #[test]
    fn test_join_buffer_multiple_matches() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add multiple events from A for BTC
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "BTC", 110.0));

        // Add event from B - should correlate with most recent A event
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_some());
        let correlated = result.unwrap();
        // Should use the most recent event from A (value=110)
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(110.0)));
    }

    #[test]
    fn test_join_buffer_three_way_join() {
        let sources = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());
        join_keys.insert("C".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events from A and B
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(
            result.is_none(),
            "Should not correlate with just 2 of 3 sources"
        );

        // Add event from C - should now correlate
        let result = buffer.add_event("C", create_event("C", "BTC", 300.0));
        assert!(result.is_some(), "Should correlate with all 3 sources");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
        assert_eq!(correlated.get("C.value"), Some(&Value::Float(300.0)));
    }

    #[test]
    fn test_join_buffer_max_events_limit() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer =
            JoinBuffer::new(sources, join_keys, Duration::minutes(1)).with_max_events(3);

        // Add 5 events from A for same symbol
        for i in 0..5 {
            buffer.add_event("A", create_event("A", "BTC", i as f64));
        }

        // Should only keep 3 events (most recent)
        let stats = buffer.stats();
        assert_eq!(stats.events_per_source.get("A"), Some(&3));
    }

    #[test]
    fn test_join_buffer_missing_key_field() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add event from A
        buffer.add_event("A", create_event("A", "BTC", 100.0));

        // Add event from B without symbol field
        let event_b = Event::new("B").with_field("value", 200.0f64);
        let result = buffer.add_event("B", event_b);

        assert!(result.is_none(), "Should not correlate - missing key field");
    }

    /// Join keys were compared as text: `7` joined `"7"`. Two keys are one
    /// when `==` calls them equal, `7` and `7.0` included. An event without
    /// its key joins nothing and is counted.
    #[test]
    fn a_number_and_a_string_are_two_join_keys() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        let keyed = |ty: &str, k: Value| Event::new(ty).with_field("k", k);

        assert!(buffer.add_event("A", keyed("A", Value::Int(7))).is_none());
        assert!(buffer.add_event("B", keyed("B", Value::str("7"))).is_none());
        assert!(buffer
            .add_event("B", keyed("B", Value::Float(7.0)))
            .is_some());
        assert!(buffer.add_event("B", Event::new("B")).is_none());
        assert_eq!(buffer.events_without_key(), 1);
    }

    /// A snapshot written before keys had a kind filed `7` and `"7"` under
    /// one text: a restore files each event under its own key.
    #[test]
    fn a_snapshot_with_text_keys_is_restored_under_each_events_key() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));
        let keyed = |ty: &str, k: Value| Event::new(ty).with_field("k", k);
        buffer.add_event("A", keyed("A", Value::Int(7)));
        buffer.add_event("A", keyed("A", Value::str("7")));
        let (mut cp, events) = saved(&buffer);
        // As an older build wrote it: both events under "7".
        let side = cp.buffers.get_mut("A").unwrap();
        let mut merged: Vec<_> = side.drain().flat_map(|(_, events)| events).collect();
        merged.sort_by_key(|(ts, _)| *ts);
        side.insert("7".to_string(), merged);

        let mut restored = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        restored.restore(&cp, &events);
        let joined = restored
            .add_event("B", keyed("B", Value::str("7")))
            .expect("the string key joins");
        assert_eq!(joined.get("A.k"), Some(&Value::str("7")));
        let joined = restored
            .add_event("B", keyed("B", Value::Int(7)))
            .expect("the int key joins");
        assert_eq!(joined.get("A.k"), Some(&Value::Int(7)));
    }

    /// A state saved before the keys were read as times filed two writings of
    /// one date apart: a restore files their events under the one key, in the
    /// order of their times, those of an outer join that wait to come out too.
    #[test]
    fn a_snapshot_taken_before_keys_were_times_is_restored_under_them() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let join = || {
            JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1))
                .with_join_type(JoinType::Left)
        };
        let keyed = |ty: &str, k: &str, x: i64| {
            Event::new(ty)
                .with_timestamp(DateTime::from_timestamp(1_795_946_401 + x, 0).unwrap())
                .with_field("k", Value::str(k))
                .with_field("x", x)
        };
        let mut before = join();
        before.add_event("A", keyed("A", "2025-12-01T10:00:00.000Z", 1));
        before.add_event("A", keyed("A", "2025-12-01T10:00:00Z", 2));
        let (cp, events) = saved(&before);
        assert_eq!(cp.buffers["A"].len(), 2, "two keys then");

        let mut restored = join().with_key_time(Some(Time::Date));
        restored.restore(&cp, &events);
        let (again, listed) = saved(&restored);
        assert_eq!(again.buffers["A"].len(), 1, "one key");
        let held = again.buffers["A"].values().flatten();
        let xs = held.map(|(_, held)| held.of(&listed).get_int("x"));
        assert_eq!(xs.collect::<Vec<_>>(), [1, 2].map(Some));
        assert_eq!(again.unmatched.len(), 2);
        let joined = restored.add_event("B", keyed("B", "2025-12-01T11:00:00+01:00", 3));
        assert_eq!(joined.expect("they join").get("A.x"), Some(&Value::Int(2)));
        let (after, _) = saved(&restored);
        // The one that found a partner waits no more.
        assert_eq!(after.unmatched.len(), 1);
    }

    /// `[7]` and `[7.0]` are one key. A snapshot written when they were two
    /// holds their events under two texts: a restore files them all under the
    /// key, in the order of their times.
    #[test]
    fn a_key_that_a_snapshot_holds_under_two_texts_is_one() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));
        let keyed = |ty: &str, seven: Value, x: i64| {
            Event::new(ty)
                .with_timestamp(DateTime::from_timestamp(1_795_946_401 + x, 0).unwrap())
                .with_field("k", Value::array(vec![seven]))
                .with_field("x", x)
        };
        for x in [1, 3, 4] {
            buffer.add_event("A", keyed("A", Value::Int(7), x));
        }
        buffer.add_event("A", keyed("A", Value::Float(7.0), 2));
        let (mut cp, events) = saved(&buffer);
        let side = cp.buffers.get_mut("A").unwrap();
        assert_eq!(side.len(), 1, "one key, one entry");
        let (text, mut held) = side.drain().next().unwrap();
        let of_the_floats = held.remove(1);
        side.insert(text.replace("i7;", "f7.0;"), vec![of_the_floats]);
        side.insert(text, held);

        for seven in [Value::Int(7), Value::Float(7.0)] {
            let mut restored =
                JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));
            restored.restore(&cp, &events);
            let (again, listed) = saved(&restored);
            let xs = again.buffers["A"].values().next().unwrap().iter();
            let xs = xs.map(|(_, held)| held.of(&listed).get_int("x"));
            assert_eq!(xs.collect::<Vec<_>>(), [1, 2, 3, 4].map(Some));
            let joined = restored.add_event("B", keyed("B", seven.clone(), 5));
            let joined = joined.unwrap_or_else(|| panic!("{seven:?} joins"));
            assert_eq!(joined.get("A.x"), Some(&Value::Int(4)), "{seven:?}");
        }
    }

    /// An event a snapshot filed under a text that names a key nested past
    /// 64 levels: a restore files it under the key its own field gives,
    /// and drops one whose field gives none, counted with the events that
    /// came without their key field.
    #[test]
    fn a_restored_event_whose_key_nothing_gives_is_counted_without_its_key() {
        let typed = char::from(1u8);
        let text = format!("{typed}v{}i7;", "a1:".repeat(65));
        let without = Event::new("A").with_field("x", 1_i64);
        let with = Event::new("A")
            .with_field("x", 2_i64)
            .with_field("k", 7_i64);
        let ts = 1_795_946_401_000_i64;
        let cp = crate::persistence::JoinCheckpoint {
            buffers: std::iter::once((
                "A".to_string(),
                std::iter::once((text, vec![(ts, whole(&without)), (ts, whole(&with))])).collect(),
            ))
            .collect(),
            sources: vec!["A".to_string()],
            join_keys: std::iter::once(("A".to_string(), "k".to_string())).collect(),
            window_duration_ms: 3_600_000,
            unmatched: Vec::new(),
            source_latest_ns: HashMap::new(),
            shape: None,
        };
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        let mut buffer = JoinBuffer::new(vec!["A".to_string()], join_keys, Duration::hours(1));
        buffer.restore(&cp, &[]);
        assert_eq!(buffer.stats().total_events, 1);
        assert_eq!(buffer.events_without_key(), 1);
    }

    /// A source the join has no key for is never keyed by a field guessed
    /// from its events, as `symbol`, `key`, `id`, `user_id` or `order_id`
    /// (H34).
    #[test]
    fn a_source_with_no_key_is_not_keyed_by_a_guessed_field() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        let mut buffer = JoinBuffer::new(sources.clone(), join_keys, Duration::minutes(1));

        assert!(buffer
            .add_event("A", create_event("A", "BTC", 100.0))
            .is_none());
        // B carries `symbol` with A's value, and has no key: nothing joins.
        assert!(buffer
            .add_event("B", create_event("B", "BTC", 200.0))
            .is_none());
        assert_eq!(buffer.events_without_key(), 1);

        let mut unkeyed = JoinBuffer::new(sources, FxHashMap::default(), Duration::minutes(1));
        for (source, field) in [("A", "key"), ("B", "key"), ("A", "id"), ("B", "id")] {
            let event = Event::new(source).with_field(field, "k1");
            assert!(
                unkeyed.add_event(source, event).is_none(),
                "{source}.{field}"
            );
        }
        assert_eq!(unkeyed.events_without_key(), 4);
    }

    #[test]
    fn test_join_buffer_continuous_correlation() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // First correlation
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result1 = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result1.is_some());

        // New events should also correlate
        let result2 = buffer.add_event("A", create_event("A", "BTC", 150.0));
        assert!(
            result2.is_some(),
            "Should correlate again with existing B event"
        );

        let result3 = buffer.add_event("B", create_event("B", "BTC", 250.0));
        assert!(result3.is_some(), "Should correlate with recent A event");
    }

    #[test]
    fn test_join_buffer_multiple_symbols() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Add events for different symbols
        buffer.add_event("A", create_event("A", "BTC", 100.0));
        buffer.add_event("A", create_event("A", "ETH", 50.0));
        buffer.add_event("B", create_event("B", "ETH", 60.0)); // Should correlate with ETH

        let stats = buffer.stats();
        // After correlation, events are still in buffer
        assert!(stats.total_events >= 2);
    }

    #[test]
    fn test_join_buffer_checkpoint_restore() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));

        // Add event from source A
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Should not correlate with just one source"
        );

        // Checkpoint the buffer state
        let (cp, events) = saved(&buffer);

        // Create a new buffer with the same configuration
        let mut buffer2 = JoinBuffer::new(sources, join_keys, Duration::minutes(1));

        // Restore from the checkpoint
        buffer2.restore(&cp, &events);

        // Add event from source B with matching symbol to the restored buffer
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer2.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate after restoring source A event from checkpoint"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn test_join_buffer_checkpoint_empty() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let buffer = JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1));

        // Checkpoint with no events added
        let (cp, events) = saved(&buffer);

        // Verify the checkpoint has empty buffers
        for keyed in cp.buffers.values() {
            assert!(keyed.is_empty(), "Checkpoint buffers should be empty");
        }

        // Restore into a new buffer
        let mut buffer2 = JoinBuffer::new(sources, join_keys, Duration::minutes(1));
        buffer2.restore(&cp, &events);

        // Verify the restored buffer works normally
        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer2.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Should not correlate with just one source"
        );

        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer2.add_event("B", event_b);
        assert!(
            result.is_some(),
            "Should correlate normally after restoring from empty checkpoint"
        );

        let correlated = result.unwrap();
        assert_eq!(correlated.get("symbol"), Some(&Value::Str("BTC".into())));
    }

    // ==========================================================================
    // Outer Join Tests
    // ==========================================================================

    #[test]
    fn a_left_join_gives_a_left_event_alone_once_none_can_match_it() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        let event_a = create_event("A", "BTC", 100.0);
        let last_instant = event_a.timestamp + Duration::minutes(1);
        assert!(buffer.add_event("A", event_a).is_none(), "it waits");

        // At that instant an event of B can still match it.
        let never = DateTime::<Utc>::MIN_UTC;
        assert!(let_out(&mut buffer, &[last_instant, never]).is_empty());
        let past = last_instant + Duration::nanoseconds(1);
        let alone = let_out(&mut buffer, &[past, never]);
        assert_eq!(alone.len(), 1);
        assert_eq!(alone[0].timestamp, last_instant);
        assert_eq!(alone[0].get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(alone[0].get("B.symbol"), Some(&Value::Null));
        assert!(let_out(&mut buffer, &[past, never]).is_empty(), "once");
        assert_eq!(buffer.stats().total_events, 0, "the join lets go of it");
    }

    #[test]
    fn test_left_join_does_not_emit_on_right_alone() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        // Add event from right source B only — should NOT emit
        let event_b = create_event("B", "BTC", 200.0);
        let result = buffer.add_event("B", event_b);
        assert!(
            result.is_none(),
            "Left join should not emit on right-only event"
        );
    }

    #[test]
    fn test_left_join_full_match_emits() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Left);

        buffer.add_event("A", create_event("A", "BTC", 100.0));
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result.is_some(), "Left join should emit on full match");

        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));
    }

    #[test]
    fn a_right_join_gives_a_right_event_alone_once_none_can_match_it() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Right);

        let event_b = create_event("B", "BTC", 200.0);
        assert!(buffer.add_event("B", event_b).is_none(), "it waits");

        let ended = DateTime::<Utc>::MAX_UTC;
        let alone = let_out(&mut buffer, &[DateTime::<Utc>::MIN_UTC, ended]);
        assert_eq!(alone.len(), 1);
        assert_eq!(alone[0].get("B.value"), Some(&Value::Float(200.0)));
        assert_eq!(alone[0].get("A.symbol"), Some(&Value::Null));
    }

    #[test]
    fn test_right_join_does_not_emit_on_left_alone() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Right);

        let event_a = create_event("A", "BTC", 100.0);
        let result = buffer.add_event("A", event_a);
        assert!(
            result.is_none(),
            "Right join should not emit on left-only event"
        );
    }

    #[test]
    fn a_full_join_gives_the_events_of_a_match_once() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Full);

        // The event of the left source waits for a match.
        let result = buffer.add_event("A", create_event("A", "BTC", 100.0));
        assert!(result.is_none(), "it waits");

        // That of the right source makes one with it.
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        let correlated = result.unwrap();
        assert_eq!(correlated.get("A.value"), Some(&Value::Float(100.0)));
        assert_eq!(correlated.get("B.value"), Some(&Value::Float(200.0)));

        // Neither comes out alone; one that finds no match does.
        buffer.add_event("B", create_event("B", "ETH", 300.0));
        let ended = DateTime::<Utc>::MAX_UTC;
        let alone = let_out(&mut buffer, &[ended, ended]);
        assert_eq!(alone.len(), 1);
        assert_eq!(alone[0].get("B.symbol"), Some(&Value::Str("ETH".into())));
        assert_eq!(alone[0].get("A.symbol"), Some(&Value::Null));
    }

    #[test]
    fn test_inner_join_unchanged_behavior() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "symbol".to_string());
        join_keys.insert("B".to_string(), "symbol".to_string());

        let mut buffer = JoinBuffer::new(sources, join_keys, Duration::minutes(1))
            .with_join_type(JoinType::Inner);

        // Left alone should NOT emit
        let result = buffer.add_event("A", create_event("A", "BTC", 100.0));
        assert!(result.is_none(), "Inner join should not emit with one side");

        // Both sides should emit
        let result = buffer.add_event("B", create_event("B", "BTC", 200.0));
        assert!(result.is_some(), "Inner join should emit with both sides");
    }

    /// R1 of the recheck of #334: a source with no operator, `Pp = Payment`,
    /// gets its events under their type, and the result gave its fields
    /// under `Payment.` too, a name `.on()` refuses when `Pd` reads
    /// `Payment` as well. Its fields are under its own name, and under its
    /// second name when it has one.
    #[test]
    fn a_source_gives_its_fields_under_its_names_alone() {
        let sources = vec!["Pp".to_string(), "Pd".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("Pp".to_string(), "symbol".to_string());
        join_keys.insert("Pd".to_string(), "symbol".to_string());
        let joined = |second_names: FxHashMap<String, String>| {
            let mut buffer =
                JoinBuffer::new(sources.clone(), join_keys.clone(), Duration::minutes(1))
                    .with_second_names(second_names);
            assert!(buffer
                .add_event("Pp", create_event("Payment", "BTC", 1.0))
                .is_none());
            buffer
                .add_event("Pd", create_event("Pd", "BTC", 2.0))
                .expect("a match")
        };
        let ambiguous = joined(FxHashMap::default());
        assert_eq!(ambiguous.get("Pp.value"), Some(&Value::Float(1.0)));
        assert_eq!(ambiguous.get("Pd.value"), Some(&Value::Float(2.0)));
        assert_eq!(ambiguous.get("Payment.value"), None, "{ambiguous:?}");
        let mut second = FxHashMap::default();
        second.insert("Pp".to_string(), "Payment".to_string());
        let named = joined(second);
        assert_eq!(named.get("Payment.value"), Some(&Value::Float(1.0)));
    }

    /// A join keyed by `k` on `A` and `B`, with a window of a minute.
    fn keyed_join(max_events: usize) -> JoinBuffer {
        let sources = vec!["A".to_string(), "B".to_string()];
        let mut join_keys = FxHashMap::default();
        join_keys.insert("A".to_string(), "k".to_string());
        join_keys.insert("B".to_string(), "k".to_string());
        JoinBuffer::new(sources, join_keys, Duration::minutes(1)).with_max_events(max_events)
    }

    /// An event of `source` at `ms` past a fixed time, of key `k`.
    fn at(source: &str, ms: i64, k: Value, x: i64) -> Event {
        Event::new(source)
            .with_timestamp(DateTime::from_timestamp_millis(1_775_990_400_000 + ms).unwrap())
            .with_field("k", k)
            .with_field("x", x)
    }

    /// The `x` of the event `source` gave a result, if any.
    fn x_of(result: Option<Event>, source: &str) -> Option<Value> {
        result.and_then(|e| e.get(&format!("{source}.x")).cloned())
    }

    /// A join of three sources keyed by `k`.
    fn three_sources(window: Duration) -> (Vec<String>, JoinBuffer) {
        keyed_sources(3, window)
    }

    /// A join of `count` sources, of `A`, `B`, `C` and `D`, keyed by `k`.
    fn keyed_sources(count: usize, window: Duration) -> (Vec<String>, JoinBuffer) {
        let sources = ["A", "B", "C", "D"].iter().take(count);
        let sources: Vec<String> = sources.map(|s| s.to_string()).collect();
        let join_keys = sources
            .iter()
            .map(|s| (s.clone(), "k".to_string()))
            .collect();
        let join = JoinBuffer::new(sources.clone(), join_keys, window);
        (sources, join)
    }

    /// The cap lets go of the A at 70 s, the latest the join took from A:
    /// a restore keeps A's clock all the same, and an A at 9.5 s is older
    /// than that clock less the window, 10 s, before and after it.
    #[test]
    fn a_restore_keeps_the_clock_of_an_event_the_cap_let_go_of() {
        let mut join = keyed_join(3);
        for (s, x) in [(70, 0), (69, 1), (68, 2), (67, 3)] {
            assert!(join
                .add_event("A", at("A", s * 1000, Value::Int(1), x))
                .is_none());
        }
        let (cp, events) = saved(&join);
        assert_eq!(cp.buffers["A"].values().map(Vec::len).sum::<usize>(), 3);
        let mut restored = keyed_join(3);
        restored.restore(&cp, &events);
        for j in [&mut join, &mut restored] {
            assert!(j.add_event("A", at("A", 9_500, Value::Int(1), 9)).is_none());
            assert_eq!(j.late_events(), 1);
            let joined = j.add_event("B", at("B", 10_000, Value::Int(1), 9));
            assert_eq!(x_of(joined, "A"), Some(Value::Int(3)));
        }
    }

    /// Key 1 took its events at 10 s then at 5 s: a restore keeps that
    /// order, and a B joins the one taken last. A key that a snapshot of an
    /// earlier version files under two texts holds its events in time order:
    /// `[7]` and `[7.0]`, or, as here, `7` and `7.0` before keys had a kind.
    #[test]
    fn a_restore_keeps_the_order_the_join_took_each_keys_events_in() {
        let mut join = keyed_join(1000);
        join.add_event("A", at("A", 10_000, Value::Int(1), 1));
        join.add_event("A", at("A", 5_000, Value::Int(1), 2));
        let (mut cp, events) = saved(&join);
        let side = cp.buffers.get_mut("A").unwrap();
        for (text, ms, seven, x) in [
            ("7", 12_000, Value::Int(7), 1),
            ("7.0", 5_000, Value::Float(7.0), 2),
        ] {
            let event = at("A", ms, seven, x);
            side.insert(
                text.to_string(),
                vec![(event.timestamp.timestamp_millis(), whole(&event))],
            );
        }
        let mut restored = keyed_join(1000);
        restored.restore(&cp, &events);
        let joined =
            |j: &mut JoinBuffer, k: Value| x_of(j.add_event("B", at("B", 13_000, k, 0)), "A");
        assert_eq!(joined(&mut join, Value::Int(1)), Some(Value::Int(2)));
        assert_eq!(joined(&mut restored, Value::Int(1)), Some(Value::Int(2)));
        assert_eq!(joined(&mut restored, Value::Int(7)), Some(Value::Int(1)));
    }

    /// A snapshot that gives A no clock, as one written before the join
    /// kept them: the restore gives A the latest time of its events the
    /// snapshot holds, 61 s, and an A at 0.5 s is older than that less the
    /// window.
    #[test]
    fn a_snapshot_without_a_sources_clock_takes_the_latest_its_events_hold() {
        let mut join = keyed_join(1000);
        join.add_event("A", at("A", 61_000, Value::Int(1), 1));
        join.add_event("A", at("A", 30_000, Value::Int(1), 2));
        let (mut cp, events) = saved(&join);
        assert_eq!(cp.source_latest_ns.len(), 1);
        cp.source_latest_ns.clear();
        let mut restored = keyed_join(1000);
        restored.restore(&cp, &events);
        assert!(restored
            .add_event("A", at("A", 500, Value::Int(1), 0))
            .is_none());
        assert_eq!(restored.late_events(), 1);
        let joined = restored.add_event("B", at("B", 1_500, Value::Int(1), 0));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(2)));
    }

    /// Key 1 took its events at 45 s, 30 s and 35 s. A B at 100 s moves A's
    /// bound to 40 s, B's clock less the window: collection lets go of the
    /// events at 30 s and 35 s, and keeps the one at 45 s, which a B at
    /// 100 s joins.
    #[test]
    fn collection_lets_go_of_no_event_the_bound_holds() {
        let mut join = keyed_join(1000);
        for (s, x) in [(45, 1), (30, 2), (35, 3)] {
            assert!(join
                .add_event("A", at("A", s * 1000, Value::Int(1), x))
                .is_none());
        }
        assert!(join
            .add_event("B", at("B", 100_000, Value::Int(2), 4))
            .is_none());
        assert_eq!(join.stats().events_per_source["A"], 1);
        let joined = join.add_event("B", at("B", 100_000, Value::Int(1), 9));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(1)));
    }

    /// A's clock is at 130 s, B's at 70 s. A B at 65 s joins the A of its
    /// key at 100 s, within the window of it, and not the one at 130 s,
    /// past it. A's bound is 10 s, B's clock less the window: a B at 12 s
    /// joins the A at 40 s, and not the A at 5 s, though within its window.
    #[test]
    fn a_source_behind_the_other_joins_within_the_window() {
        let mut join = keyed_join(1000);
        for (ms, x) in [(5_000, 0), (40_000, 1), (100_000, 2), (130_000, 3)] {
            assert!(join.add_event("A", at("A", ms, Value::Int(1), x)).is_none());
        }
        assert!(join
            .add_event("B", at("B", 70_000, Value::Int(2), 0))
            .is_none());
        let joined = join.add_event("B", at("B", 65_000, Value::Int(1), 9));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(2)));
        let joined = join.add_event("B", at("B", 12_000, Value::Int(1), 9));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(1)));
        assert_eq!(join.late_events(), 0);
    }

    /// A's clock is at 130 s: a B at 9 s is older than that less the lag
    /// and the window, 10 s, and is late; a B at 10 s is not. A B at 75 s
    /// then moves B's clock: a B at 14 s is older than it less the window.
    #[test]
    fn an_event_too_far_behind_a_clock_is_late() {
        let mut join = keyed_join(1000);
        assert!(join
            .add_event("A", at("A", 130_000, Value::Int(1), 1))
            .is_none());
        assert!(join
            .add_event("B", at("B", 9_000, Value::Int(1), 2))
            .is_none());
        assert_eq!(join.late_events(), 1);
        assert!(join
            .add_event("B", at("B", 10_000, Value::Int(1), 3))
            .is_none());
        assert_eq!(join.late_events(), 1);
        let joined = join.add_event("B", at("B", 75_000, Value::Int(1), 4));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(1)));
        assert!(join
            .add_event("B", at("B", 14_000, Value::Int(1), 5))
            .is_none());
        assert_eq!(join.late_events(), 2);
    }

    /// B is silent: the join holds A's events not older than A's clock less
    /// the lag and the window, two minutes here, however long A runs.
    #[test]
    fn a_silent_source_lets_the_join_hold_no_more_than_the_lag_and_the_window() {
        let mut join = keyed_join(100_000);
        for s in 0..600 {
            assert!(join
                .add_event("A", at("A", s * 1000, Value::Int(s % 3), s))
                .is_none());
        }
        let held: usize = saved(&join).0.buffers["A"].values().map(Vec::len).sum();
        assert_eq!(held, 121, "the A from 479 s to 599 s");
        assert_eq!(join.stats().events_per_source["A"], 121);
    }

    /// Three sources, C silent: A's bound counts C at the newest clock less
    /// the lag. With B's clock at 90.5 s and the newest at 100 s, A's bound
    /// is 80 s, and C's first event, at 82 s, leaves it there: C joins the
    /// A at 80.5 s, held throughout, and the B at 90.5 s. Collection ran at
    /// each event after the first.
    #[test]
    fn a_silent_sources_first_event_moves_no_bound_back() {
        let (_, mut join) = three_sources(Duration::seconds(10));
        assert!(join
            .add_event("A", at("A", 80_500, Value::Int(1), 1))
            .is_none());
        assert!(join
            .add_event("B", at("B", 90_500, Value::Int(1), 3))
            .is_none());
        assert!(join
            .add_event("A", at("A", 100_000, Value::Int(2), 2))
            .is_none());
        let joined = join.add_event("C", at("C", 82_000, Value::Int(1), 4));
        assert!(joined.is_some(), "C joins A and B");
        assert_eq!(x_of(joined.clone(), "A"), Some(Value::Int(1)));
        assert_eq!(x_of(joined, "B"), Some(Value::Int(3)));
    }

    /// Made-up events of `sources`: forward by up to 0.3 s, now and then
    /// back by up to 1.5 s.
    fn made_up(sources: &[String], n: i64, mut seed: u64) -> Vec<(usize, Event)> {
        let mut next = |m: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % m
        };
        let mut t: i64 = 10_000;
        (0..n)
            .map(|x| {
                t = match next(10) {
                    0 => t - next(1_500) as i64,
                    _ => t + next(300) as i64,
                };
                let s = next(sources.len() as u64) as usize;
                let k = next(3) as i64;
                (s, at(&sources[s], t, Value::Int(k), x))
            })
            .collect()
    }

    /// What the other sources give an event at `t`, each its events of the
    /// key, `(time, x)`, in the order taken: the `x` of each one's event, by
    /// the page's rule, and whether the join had to look for a span. Each
    /// gives the event it took last within the window of `t`. When two of
    /// them are further apart than the window, each gives the event it took
    /// last in the latest span, one window long, that holds `t` and an event
    /// of each: every span that starts at an event is tried.
    fn by_the_rule(others: &[Vec<(i64, i64)>], t: i64, window: i64) -> Option<(Vec<i64>, bool)> {
        let last_in = |from: i64, to: i64| -> Option<Vec<(i64, i64)>> {
            let last = |events: &Vec<(i64, i64)>| {
                let mut taken = events.iter().rev();
                taken.find(|(ts, _)| (from..=to).contains(ts)).copied()
            };
            others.iter().map(last).collect()
        };
        let xs = |taken: Vec<(i64, i64)>| taken.into_iter().map(|(_, x)| x).collect();
        let taken = last_in(t - window, t + window)?;
        let times = || taken.iter().map(|(ts, _)| *ts).chain([t]);
        if times().max()? - times().min()? <= window {
            return Some((xs(taken), false));
        }
        let starts = others.iter().flatten().map(|(ts, _)| *ts).chain([t]);
        let start = starts
            .filter(|start| (*start..=start + window).contains(&t))
            .filter(|start| last_in(*start, start + window).is_some())
            .max()?;
        Some((xs(last_in(start, start + window)?), true))
    }

    /// With a lag of 0 the join has one clock, the latest time it has
    /// taken: an event older than it less the window is late, and any other
    /// joins, from each other source, an event of its key not older than
    /// that bound. A delay reads that clock so much further behind. Checked
    /// against that rule and [`by_the_rule`] over made-up events, out of
    /// order: an inner join of three sources and of four, which gives a
    /// result once each has an event that fits, and a full join of two, which
    /// gives the same and has the others left at the end, each once.
    #[test]
    fn with_a_lag_of_0_the_join_has_one_clock() {
        for (kind, count, delay) in [
            (JoinType::Inner, 3, 0),
            (JoinType::Inner, 4, 0),
            (JoinType::Full, 2, 0),
            (JoinType::Inner, 3, 400),
            (JoinType::Inner, 4, 400),
            (JoinType::Full, 2, 400),
        ] {
            let (sources, join) = keyed_sources(count, Duration::seconds(1));
            let mut join = join
                .with_lag(Duration::zero())
                .with_delay(Duration::milliseconds(delay))
                .with_join_type(kind);
            let mut latest: Option<i64> = None;
            let mut taken: FxHashMap<(usize, i64), Vec<(i64, i64)>> = FxHashMap::default();
            // The time and the number of each event in no pair, as they came.
            let mut alone: Vec<(i64, i64)> = Vec::new();
            let (mut late, mut results, mut looked_back) = (0, 0, 0);
            for (s, event) in made_up(&sources, 1_200, 0x9e37_79b9_7f4a_7c15) {
                let t = event.timestamp.timestamp_millis();
                let Some(Value::Int(k)) = event.get("k").cloned() else {
                    unreachable!()
                };
                let Some(Value::Int(x)) = event.get("x").cloned() else {
                    unreachable!()
                };
                let what = format!("{kind:?}, {delay} ms: {x}");
                let got = join.add_event(&sources[s], event);
                let newest = latest.map_or(t, |l| l.max(t));
                let bound = newest - delay - 1_000;
                if t < bound {
                    late += 1;
                    assert!(got.is_none(), "{what}: late");
                    assert_eq!(join.late_events(), late, "{what}");
                    continue;
                }
                latest = Some(newest);
                let others: Vec<usize> = (0..count).filter(|r| *r != s).collect();
                let held: Vec<Vec<(i64, i64)>> = others
                    .iter()
                    .map(|r| {
                        let events = taken.get(&(*r, k)).into_iter().flatten();
                        events.filter(|(ts, _)| *ts >= bound).copied().collect()
                    })
                    .collect();
                taken.entry((s, k)).or_default().push((t, x));
                let want = by_the_rule(&held, t, 1_000);
                let Some((xs, back)) = want else {
                    assert!(got.is_none(), "{what}: no event of each source fits");
                    if kind != JoinType::Inner {
                        alone.push((t, x));
                    }
                    continue;
                };
                results += 1;
                looked_back += u64::from(back);
                alone.retain(|(_, x)| !xs.contains(x));
                let got = got.unwrap_or_else(|| panic!("{what}: a result"));
                let x_of = |r: usize| got.get(&format!("{}.x", sources[r])).cloned();
                assert_eq!(x_of(s), Some(Value::Int(x)), "{what}");
                let given: Vec<_> = others.iter().map(|r| x_of(*r)).collect();
                let want: Vec<_> = xs.into_iter().map(|x| Some(Value::Int(x))).collect();
                assert_eq!(given, want, "{what}");
            }
            alone.sort_by_key(|(t, _)| *t);
            let left = let_out(&mut join, &vec![DateTime::<Utc>::MAX_UTC; count]);
            let left = left.iter().map(|event| {
                let mut x = sources.iter().filter_map(|s| event.get(&format!("{s}.x")));
                let x = x.next().and_then(Value::as_int).unwrap();
                (event.timestamp.timestamp_millis() - 1_000, x)
            });
            assert_eq!(left.collect::<Vec<_>>(), alone, "{kind:?}, {delay} ms");
            assert_eq!(alone.len() > 50, kind == JoinType::Full, "{}", alone.len());
            // With no delay, the events held are within one window: any of
            // them fit together.
            let looks_back = count > 2 && delay > 0;
            assert!(
                late > 5 && results > 100 && (looked_back > 5) == looks_back,
                "{kind:?} of {count}, {delay} ms: {late} late events, {results} results, \
                 {looked_back} of them from a span looked for"
            );
        }
    }

    /// Every order of `items`.
    fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
        if items.is_empty() {
            return vec![Vec::new()];
        }
        (0..items.len())
            .flat_map(|i| {
                let mut rest = items.to_vec();
                let first = rest.remove(i);
                orders(&rest).into_iter().map(move |mut order| {
                    order.insert(0, first.clone());
                    order
                })
            })
            .collect()
    }

    /// A join of `names`, in this order, keyed by `k`, with a window of 10
    /// minutes.
    fn named_join(names: &[&str]) -> JoinBuffer {
        let sources: Vec<String> = names.iter().map(|s| s.to_string()).collect();
        let keys = sources.iter().map(|s| (s.clone(), "k".to_string()));
        let keys = keys.collect();
        JoinBuffer::new(sources, keys, Duration::minutes(10))
    }

    /// Three events and four, one of each source: when the first and the
    /// last are at most a window apart, the one that comes last gives the
    /// match, whatever the order they come in and the order the join names
    /// its sources in; when they are a millisecond further apart, none does.
    #[test]
    fn the_events_of_a_match_are_within_the_window_of_one_another_in_every_order() {
        const WINDOW: i64 = 600_000;
        for (times, together) in [
            (vec![0, 1_000, 2_000], true),
            (vec![0, 0, WINDOW], true),
            (vec![0, 200_000, WINDOW], true),
            (vec![0, WINDOW, WINDOW], true),
            (vec![0, 200_000, WINDOW + 1], false),
            (vec![0, WINDOW, 2 * WINDOW], false),
            (vec![0, 1, WINDOW - 1, WINDOW], true),
            (vec![0, 1, WINDOW - 1, WINDOW + 1], false),
        ] {
            let names = &["A", "B", "C", "D"][..times.len()];
            let events: Vec<(&str, i64)> = names.iter().copied().zip(times).collect();
            for named in orders(names) {
                for order in orders(&events) {
                    let mut join = named_join(&named);
                    let what = format!("join({named:?}): {order:?}");
                    let (last, before) = order.split_last().unwrap();
                    for (source, ms) in before {
                        let given = join.add_event(source, at(source, *ms, Value::Int(1), *ms));
                        assert!(given.is_none(), "{what}: {source}");
                    }
                    let (source, ms) = *last;
                    let given = join.add_event(source, at(source, ms, Value::Int(1), ms));
                    assert_eq!(given.is_some(), together, "{what}");
                    for (source, ms) in given.iter().flat_map(|_| &events) {
                        let x = x_of(given.clone(), source);
                        assert_eq!(x, Some(Value::Int(*ms)), "{what}: {source}");
                    }
                }
            }
        }
    }

    /// A login at 9:00, a badge at 9:01, a second login at 9:12; the VPN's
    /// topic runs behind, and its session of 9:05 comes last. The login it
    /// would take, of 9:12, is 11 minutes from the badge: the match is the
    /// login of 9:00, the badge and the session. So it is in time order,
    /// where the second login comes after it, and finds the badge too far.
    #[test]
    fn a_source_behind_the_others_joins_the_latest_events_that_fit_together() {
        let minute = |source: &str, m: i64| at(source, m * 60_000, Value::Int(1), m);
        for named in orders(&["Login", "Badge", "Vpn"]) {
            for order in [
                [("Login", 0), ("Badge", 1), ("Login", 12), ("Vpn", 5)],
                [("Login", 0), ("Badge", 1), ("Vpn", 5), ("Login", 12)],
            ] {
                let mut join = named_join(&named);
                let given: Vec<Event> = order
                    .iter()
                    .filter_map(|(source, m)| join.add_event(source, minute(source, *m)))
                    .collect();
                let what = format!("join({named:?}): {order:?}");
                assert_eq!(given.len(), 1, "{what}");
                for (source, m) in [("Login", 0), ("Badge", 1), ("Vpn", 5)] {
                    let x = given[0].get(&format!("{source}.x"));
                    assert_eq!(x, Some(&Value::Int(m)), "{what}: {source}");
                }
                assert_eq!(given[0].timestamp, minute("Vpn", 5).timestamp, "{what}");
            }
        }
    }

    /// What the join counts as let go of while a match could take it: the
    /// first a key took, each time it is full and takes one more, and at a
    /// restore the first past the cap. Not an event its bound passes, nor
    /// one that comes older than it, which takes no other's place.
    #[test]
    fn an_event_let_go_of_past_the_cap_is_counted() {
        let one = |s: i64, x: i64| at("A", s * 1000, Value::Int(1), x);
        let mut join = keyed_join(3);
        for s in 1..=5 {
            assert!(join.add_event("A", one(s, s)).is_none());
        }
        assert_eq!(join.events_evicted(), 2, "the A of 1 s and of 2 s");
        // Another key has its own room.
        assert!(join
            .add_event("A", at("A", 5_000, Value::Int(2), 0))
            .is_none());
        assert_eq!(join.events_evicted(), 2);

        // A's bound is 70 s once B's clock is at 130 s: the A of 65 s is
        // older than it, and is not held.
        let mut join = keyed_join(1);
        assert!(join.add_event("A", one(60, 0)).is_none());
        assert!(join
            .add_event("B", at("B", 130_000, Value::Int(2), 0))
            .is_none());
        assert_eq!(join.stats().events_per_source["A"], 0);
        assert!(join.add_event("A", one(100, 1)).is_none());
        assert!(join.add_event("A", one(65, 2)).is_none());
        assert_eq!((join.events_evicted(), join.late_events()), (0, 0));
        let joined = join.add_event("B", at("B", 110_000, Value::Int(1), 3));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(1)));

        // Five held, two of them past the cap of the join that takes them
        // back; and none of the two its bound does not hold.
        let mut held = keyed_join(1000).with_lag(Duration::hours(1));
        for s in [120, 119, 118, 117, 121] {
            assert!(held.add_event("A", one(s, s)).is_none());
        }
        let mut restored = keyed_join(3);
        put_back(&mut restored, &held);
        assert_eq!(restored.events_evicted(), 2);
        let mut held = keyed_join(1000).with_lag(Duration::hours(1));
        for s in [120, 60, 61, 122] {
            assert!(held.add_event("A", one(s, s)).is_none());
        }
        let mut restored = keyed_join(3).with_lag(Duration::zero());
        put_back(&mut restored, &held);
        assert_eq!(restored.stats().events_per_source["A"], 2);
        assert_eq!(restored.events_evicted(), 0);
    }

    /// A source keyed by `timestamp` is keyed by the time of its events, in
    /// milliseconds, whatever a field of that name holds, before and after a
    /// restore. An event with no usable time has no key.
    #[test]
    fn a_source_keyed_by_timestamp_is_keyed_by_the_time_of_its_events() {
        let new = || {
            let sources = vec!["A".to_string(), "B".to_string()];
            let mut keys = FxHashMap::default();
            keys.insert("A".to_string(), "timestamp".to_string());
            keys.insert("B".to_string(), "ms".to_string());
            JoinBuffer::new(sources, keys, Duration::minutes(1))
        };
        let a = |s: i64, field: Value| {
            let time = DateTime::from_timestamp(s, 0).unwrap();
            let event = Event::new("A").with_timestamp(time);
            event.with_field("timestamp", field).with_field("x", s)
        };
        let b = |ms: i64| {
            let time = DateTime::from_timestamp(3, 0).unwrap();
            let event = Event::new("B").with_timestamp(time);
            event.with_field("ms", ms)
        };
        let mut join = new();
        assert!(join
            .add_event("A", a(1, Value::str("1970-01-01T00:00:01Z")))
            .is_none());
        assert!(join.add_event("A", a(2, Value::Int(2))).is_none());
        let mut unreadable = a(2, Value::str("yesterday"));
        event_time::stamp(&mut unreadable, EventTime::Unreadable);
        assert!(join.add_event("A", unreadable).is_none());
        assert_eq!(join.events_without_key(), 1);
        let mut restored = new();
        put_back(&mut restored, &join);
        assert_eq!(restored.events_without_key(), 0);
        for join in [&mut join, &mut restored] {
            for (ms, x) in [(1_000, Some(1)), (2_000, Some(2)), (2, None)] {
                let joined = join.add_event("B", b(ms));
                assert_eq!(x_of(joined, "A"), x.map(Value::Int), "{ms}");
            }
        }
    }

    /// A result holds the event of each source, which it shares with whatever
    /// gave it, under the source's names. A side without an event is there,
    /// with none, and so after a restore.
    #[test]
    fn a_result_holds_the_event_of_each_source() {
        let new = || {
            let mut second = FxHashMap::default();
            second.insert("B".to_string(), "Payment".to_string());
            let join = keyed_join(1000).with_join_type(JoinType::Left);
            join.with_second_names(second)
        };
        let [a, b] = [("A", 0), ("B", 5)].map(|(source, ms)| {
            let event = at(source, ms, Value::Int(1), 1);
            Arc::new(event.with_field("LEN", ms))
        });
        let held = || {
            let mut join = new();
            assert!(join.add_shared("A", Arc::clone(&a)).is_none());
            join
        };
        let restored = || {
            let mut restored = new();
            put_back(&mut restored, &held());
            restored
        };
        let paired = held().add_shared("B", Arc::clone(&b)).unwrap();
        let after = restored().add_shared("B", Arc::clone(&b)).unwrap();
        let alone = |mut join: JoinBuffer| {
            let mut alone = let_out(&mut join, &[DateTime::<Utc>::MAX_UTC; 2]);
            assert_eq!(alone.len(), 1);
            alone.remove(0)
        };
        let (left, left_after) = (alone(held()), alone(restored()));

        let ptr = |event: Option<&SharedEvent>| event.map(Arc::as_ptr);
        for (result, held) in [
            (&left, None),
            (&left_after, None),
            (&paired, Some(&b)),
            (&after, Some(&b)),
        ] {
            assert_eq!(result.parts().len(), 2);
            for name in ["B", "Payment"] {
                let part = result.part(name).unwrap();
                assert_eq!(ptr(part.last()), ptr(held), "{name}");
                let read = |member| result.member(name, member).map(|value| value.into_owned());
                let time = held.and_then(|b| b.time_millis());
                assert_eq!(read("timestamp"), time.map(Value::Int));
                assert_eq!(read("event_type"), held.map(|_| Value::str("B")));
                assert_eq!(read("LEN"), held.map(|_| Value::Int(5)));
                // Its key, which the match has where the side has no event.
                let key = held.map_or(Value::Null, |_| Value::Int(1));
                assert_eq!(read("k"), Some(key));
            }
        }
        for result in [&left, &paired] {
            assert_eq!(ptr(result.part("A").and_then(Part::last)), ptr(Some(&a)));
        }
        for result in [&left_after, &after] {
            let held = result.part("A").and_then(Part::last).unwrap();
            assert_eq!((held.timestamp, &held.data), (a.timestamp, &a.data));
        }
    }

    /// A field that would read as another source's keeps its own source's
    /// name in the result, and only that: one named `B.x`, and an object `B`;
    /// `B` being the name of a source, its second name, or one its events
    /// give fields under. Any other field is there under its own name too, a
    /// value `B` and a field `B_x` among them; and `@timestamp` never is.
    #[test]
    fn a_field_that_would_read_as_another_sources_has_its_own_sources_name() {
        let object = || {
            let mut fields = FxIndexMap::default();
            fields.insert("x".into(), Value::Int(9));
            Value::map(fields)
        };
        let result = |name: &str| {
            let mut second = FxHashMap::default();
            second.insert("B".to_string(), "Payment".to_string());
            let carried = [
                BTreeSet::from(["A".to_string(), "Own".to_string()]),
                BTreeSet::from(["B", "Payment", "Step"].map(str::to_string)),
            ];
            let mut join = keyed_join(1000)
                .with_join_type(JoinType::Left)
                .with_second_names(second)
                .with_carried_names(&carried);
            let event = at("A", 0, Value::Int(1), 1)
                .with_field(format!("{name}.x"), 9i64)
                .with_field(format!("{name}_x"), 8i64)
                .with_field("@timestamp", 7i64);
            let with_object = event.clone().with_field(name, object());
            let with_value = event.with_field(name, 6i64);
            [with_object, with_value].map(|event| {
                assert!(join.add_event("A", event).is_none());
                let_out(&mut join, &[DateTime::<Utc>::MAX_UTC; 2]).remove(0)
            })
        };
        for (name, bare) in [
            ("A", false),
            ("B", false),
            ("Payment", false),
            ("Step", false),
            // The source's own, and no source's.
            ("Own", true),
            ("Other", true),
        ] {
            let [with_object, with_value] = result(name);
            for given in [&with_object, &with_value] {
                let field = format!("{name}.x");
                let own = given.get(&format!("A.{field}"));
                assert!(own.is_some(), "A.{field}");
                // `A.x` is the field `x` of A's event.
                let there = given.get(&field).is_some_and(|v| Some(v) == own);
                assert_eq!(there, bare, "{field}: {given:?}");
                assert_eq!(given.get(&format!("{name}_x")), Some(&Value::Int(8)));
                assert_eq!(given.get("A.@timestamp"), Some(&Value::Int(7)));
                assert_eq!(given.get("@timestamp"), None);
                assert_eq!(given.get("x"), Some(&Value::Int(1)));
            }
            assert_eq!(with_object.get(&format!("A.{name}")), Some(&object()));
            assert_eq!(with_object.get(name).is_some(), bare, "{name}");
            assert_eq!(with_value.get(name), Some(&Value::Int(6)), "{name}");
        }
    }

    /// What each event gives a join: its result, every field shown, and
    /// the late events it adds.
    fn gives(
        join: &mut JoinBuffer,
        sources: &[String],
        (s, event): &(usize, Event),
    ) -> (String, u64) {
        let before = join.late_events();
        let result = join.add_event(&sources[*s], event.clone()).map(|e| {
            let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
            fields.sort();
            fields.join(" ")
        });
        (format!("{result:?}"), join.late_events() - before)
    }

    /// Made-up events, out of order, some late, under a cap of 4 events a
    /// key: a restore at every cut, into a new join or into the join itself
    /// after 5 more events, goes on as the join that never stopped. An inner
    /// join of three sources, and a left join, of two, that reads their
    /// clocks behind.
    #[test]
    fn a_restore_at_every_cut_goes_on_as_the_join_that_never_stopped() {
        let inner = || {
            let (_, join) = keyed_sources(3, Duration::seconds(1));
            join.with_max_events(4)
        };
        let left = || {
            let (_, join) = keyed_sources(2, Duration::seconds(1));
            join.with_max_events(4)
                .with_join_type(JoinType::Left)
                .with_delay(Duration::milliseconds(200))
        };
        let kinds: [(usize, &dyn Fn() -> JoinBuffer); 2] = [(3, &inner), (2, &left)];
        for (count, new) in kinds {
            let (sources, _) = keyed_sources(count, Duration::seconds(1));
            let events = made_up(&sources, 120, 0x2545_f491_4f6c_dd1d);
            for cut in 1..events.len() {
                let mut never = new();
                for e in &events[..cut] {
                    gives(&mut never, &sources, e);
                }
                let mut restored = new();
                put_back(&mut restored, &never);
                let mut back = new();
                for e in events.iter().take(cut + 5) {
                    gives(&mut back, &sources, e);
                }
                put_back(&mut back, &never);
                for e in &events[cut..] {
                    let want = gives(&mut never, &sources, e);
                    let at = format!("{count} sources, cut {cut}");
                    assert_eq!(gives(&mut restored, &sources, e), want, "{at}");
                    assert_eq!(gives(&mut back, &sources, e), want, "{at}, back");
                }
            }
        }
    }

    /// A key's lowest time, as events come in and out of time order, the
    /// first goes, those older than a bound go and the first go past a
    /// count: the lowest of those it holds. A key whose events are in time
    /// order keeps no lows.
    #[test]
    fn a_key_knows_its_lowest_time_as_its_events_come_and_go() {
        let mut held = KeyEvents::default();
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let time = |s: u64| DateTime::from_timestamp(s as i64, 0).unwrap();
        let (mut now, mut bound) = (1_000u64, 0u64);
        for i in 0..20_000i64 {
            match next(10) {
                0..=5 => {
                    now += next(3);
                    let back = if next(4) == 0 { next(50) } else { 0 };
                    let event = Event::new("A").with_field("x", i);
                    held.push(time(now - back), Arc::new(event));
                }
                6 | 7 => held.remove_first(),
                8 => {
                    bound = bound.max(now.saturating_sub(40 + next(40)));
                    held.drop_older(time(bound));
                }
                _ => {
                    held.keep_last(next(40) as usize);
                }
            }
            let times: Vec<_> = held.events.iter().map(|(ts, _)| *ts).collect();
            assert_eq!(held.lowest(), times.iter().min().copied(), "step {i}");
            assert_eq!(held.lows.is_none(), times.is_sorted(), "step {i}");
        }
    }

    /// Key 1 takes an event out of time order; key 2 keeps its events in
    /// time order, and no lows.
    #[test]
    fn a_key_out_of_order_leaves_the_others_in_order() {
        let mut join = keyed_join(1000);
        for (ms, k) in [(10_000, 1), (10_000, 2), (5_000, 1), (11_000, 2)] {
            assert!(join.add_event("A", at("A", ms, Value::Int(k), 0)).is_none());
        }
        let held = &join.buffers["A"];
        assert!(held[&PartitionKey::of(&Value::Int(1))].lows.is_some());
        assert!(held[&PartitionKey::of(&Value::Int(2))].lows.is_none());
    }

    /// The cap counts no event older than the bound. Key 1 of A takes an A
    /// at 120 s, then two at 60.01 s and 60.02 s. A B at 120.5 s raises A's
    /// bound to 60.5 s, and the join lets go of the two older than it: an A
    /// at 120.6 s finds the key under the cap of 3, and a B at 60.55 s
    /// joins the A at 120 s, the first the key took.
    #[test]
    fn the_cap_counts_no_event_older_than_the_bound() {
        let mut join = keyed_join(3);
        for (ms, x) in [(120_000, 0), (60_010, 1), (60_020, 2)] {
            assert!(join.add_event("A", at("A", ms, Value::Int(1), x)).is_none());
        }
        assert!(join
            .add_event("B", at("B", 120_500, Value::Int(2), 3))
            .is_none());
        assert!(join
            .add_event("A", at("A", 120_600, Value::Int(1), 4))
            .is_none());
        let joined = join.add_event("B", at("B", 60_550, Value::Int(1), 5));
        assert_eq!(x_of(joined, "A"), Some(Value::Int(0)));
        assert_eq!(join.late_events(), 0);
    }

    /// A B at 120.3 s raises A's bound to 60.3 s, past the A at 60 s: the
    /// join lets go of it at once, and a B at 90 s, within the window of
    /// the A, joins nothing.
    #[test]
    fn the_join_lets_go_of_an_event_once_its_bound_passes_it() {
        let mut join = keyed_join(1000);
        assert!(join
            .add_event("A", at("A", 60_000, Value::Int(1), 0))
            .is_none());
        assert!(join
            .add_event("B", at("B", 119_500, Value::Int(2), 1))
            .is_none());
        assert_eq!(join.stats().events_per_source["A"], 1);
        assert!(join
            .add_event("B", at("B", 120_300, Value::Int(2), 2))
            .is_none());
        assert_eq!(join.stats().events_per_source["A"], 0);
        let joined = join.add_event("B", at("B", 90_000, Value::Int(1), 3));
        assert_eq!(x_of(joined, "A"), None);
        assert_eq!(join.late_events(), 0);
    }

    /// A window of a microsecond, a lag of 0, B silent, and a new key of A
    /// every microsecond: after each event, A holds the events of the lag
    /// and the window behind the newest clock, two, and no more.
    #[test]
    fn the_join_holds_no_more_than_the_lag_and_the_window_behind_the_newest_clock() {
        let sources = vec!["A".to_string(), "B".to_string()];
        let join_keys = sources
            .iter()
            .map(|s| (s.clone(), "k".to_string()))
            .collect();
        let mut join = JoinBuffer::new(sources, join_keys, Duration::microseconds(1))
            .with_lag(Duration::zero());
        let start = DateTime::from_timestamp_millis(1_775_990_400_000).unwrap();
        let mut most = 0;
        for i in 0..30_000i64 {
            let event = Event::new("A")
                .with_timestamp(start + Duration::microseconds(i))
                .with_field("k", i)
                .with_field("x", i);
            assert!(join.add_event("A", event).is_none());
            most = most.max(join.stats().events_per_source["A"]);
        }
        assert_eq!(most, 2, "A held {most} events at once");
    }

    /// A snapshot written before keys had a kind can file one key under
    /// two texts, `7` and `7.0`, here with 1,000 events each. The restored
    /// key holds 2,000, then lets go of the first it took past the cap of
    /// 1,000: it keeps those from 500 ms on.
    #[test]
    fn a_restore_holds_no_more_than_the_cap_per_key() {
        let mut join = keyed_join(1000);
        for i in 0..1_000 {
            assert!(join.add_event("A", at("A", i, Value::Int(7), i)).is_none());
        }
        let (mut cp, events) = saved(&join);
        let texts = cp.buffers.get_mut("A").unwrap();
        assert_eq!(texts.len(), 1);
        let mut second = texts.values().next().unwrap().clone();
        for (_, event) in &mut second {
            let as_a_float = Event::clone(&event.of(&events)).with_field("k", 7.0);
            *event = whole(&as_a_float);
        }
        texts.insert("7.0".to_string(), second);
        let mut restored = keyed_join(1000);
        restored.restore(&cp, &events);
        let held = &restored.buffers["A"][&PartitionKey::of(&Value::Int(7))];
        assert_eq!(held.len(), 1_000);
        assert_eq!(
            held.lowest(),
            Some(at("A", 500, Value::Int(7), 0).timestamp)
        );
        assert_eq!(restored.expiry[0].len(), 1);
    }

    /// A restore lets a key go of its events older than the bound before
    /// the first it took, as the cap does on an event. A join with a lag of
    /// an hour and B silent holds key 1 of A at 120 s, 60.01 s, 60.02 s and
    /// 120.6 s, taken in this order. Restored into a join with a lag of 0
    /// and a cap of 3, A's bound is 60.6 s: the key lets go of the two
    /// older than it, and keeps the A at 120 s, the first it took.
    #[test]
    fn a_restore_lets_go_of_what_the_bound_does_not_hold_before_the_cap() {
        let mut join = keyed_join(1000).with_lag(Duration::hours(1));
        for (ms, x) in [(120_000, 0), (60_010, 1), (60_020, 2), (120_600, 3)] {
            assert!(join.add_event("A", at("A", ms, Value::Int(1), x)).is_none());
        }
        let mut restored = keyed_join(3).with_lag(Duration::zero());
        put_back(&mut restored, &join);
        let held = &restored.buffers["A"][&PartitionKey::of(&Value::Int(1))];
        let xs: Vec<_> = held
            .events
            .iter()
            .map(|(_, e)| e.get("x").cloned())
            .collect();
        assert_eq!(xs, [Some(Value::Int(0)), Some(Value::Int(3))]);
    }

    /// A snapshot of a join with a lag of an hour, A from 0 to 599 s and B
    /// silent, holds A's 600 events. Restored into the join with the lag of
    /// one window, A's bound is 479 s: the restored join holds the 121 not
    /// older, as the join that took them would.
    #[test]
    fn a_restore_holds_nothing_older_than_the_bound() {
        let mut join = keyed_join(1000).with_lag(Duration::hours(1));
        for s in 0..600 {
            assert!(join
                .add_event("A", at("A", s * 1000, Value::Int(s % 3), s))
                .is_none());
        }
        let (cp, events) = saved(&join);
        assert_eq!(cp.buffers["A"].values().map(Vec::len).sum::<usize>(), 600);
        let mut restored = keyed_join(1000);
        restored.restore(&cp, &events);
        assert_eq!(restored.stats().events_per_source["A"], 121);
        assert_eq!(restored.expiry[0].len(), 3);
    }

    /// A burst of 5,000 keys of A, B silent: once the newest clock is past
    /// them all, A's key map holds one key, and gives its room back. After
    /// a burst of 500, a map with room for 1,024 keys or fewer, it keeps
    /// its room. A burst of A that comes out alone gives it back too.
    #[test]
    fn a_key_map_gives_room_back_after_a_burst_of_keys() {
        for (keys, gives_back) in [(5_000, true), (500, false)] {
            let mut join = keyed_join(1000);
            for k in 0..keys {
                assert!(join.add_event("A", at("A", k, Value::Int(k), k)).is_none());
            }
            let room = join.buffers["A"].capacity();
            assert!(room >= keys as usize);
            assert!(join
                .add_event("A", at("A", 200_000, Value::Int(-1), 0))
                .is_none());
            let held = &join.buffers["A"];
            assert_eq!(held.len(), 1);
            if gives_back {
                assert!(held.capacity() <= 4, "room for {} keys", held.capacity());
            } else {
                assert_eq!(held.capacity(), room);
            }
        }
        let mut join = keyed_join(1000).with_join_type(JoinType::Left);
        for k in 0..5_000 {
            join.add_event("A", at("A", k, Value::Int(k), k));
        }
        let passed = at("B", 200_000, Value::Null, 0).timestamp;
        assert_eq!(join.take_unmatched(&[passed; 2]).len(), 5_000);
        let held = &join.buffers["A"];
        assert_eq!(held.len(), 0);
        assert!(held.capacity() <= ROOM_KEPT, "{}", held.capacity());
    }

    /// A lag below zero, given from Rust, is zero: with a lag of -2m and a
    /// window of a minute, a B at A's time is not late, and joins it.
    #[test]
    fn a_lag_below_zero_is_zero() {
        let mut join = keyed_join(1000).with_lag(Duration::minutes(-2));
        assert!(join.add_event("A", at("A", 0, Value::Int(1), 1)).is_none());
        let joined = join.add_event("B", at("B", 0, Value::Int(1), 2));
        assert_eq!(join.late_events(), 0);
        assert_eq!(x_of(joined, "A"), Some(Value::Int(1)));
    }

    /// Each key a source holds events of is filed once in the source's
    /// index, at a time no later than the lowest time the key holds, and
    /// the index files nothing else. Checked after each of 6,000 made-up
    /// events of three sources, out of order, with a lag of an hour and a
    /// cap of 4 per key. C is silent for the first 3,000: A and B then hold
    /// all they take, up to the cap. Once C speaks, collection lets go of
    /// what the bounds pass. Every 500 events, the join goes on restored
    /// from its snapshot. No key holds past the cap, or an event older than
    /// its source's bound. So too in a full join of two sources, which lets go
    /// of the events it gives alone.
    #[test]
    fn a_sources_index_files_each_key_it_holds_once() {
        index_files_each_key_once(JoinType::Inner, 3);
        index_files_each_key_once(JoinType::Full, 2);
    }

    fn index_files_each_key_once(kind: JoinType, count: usize) {
        let new = || {
            let join = keyed_sources(count, Duration::seconds(1)).1;
            let join = join.with_join_type(kind).with_lag(Duration::hours(1));
            join.with_max_events(4)
        };
        let (sources, _) = keyed_sources(count, Duration::seconds(1));
        let mut join = new();
        let events = made_up(&sources, 6_000, 0x5851_f42d_4c95_7f2d);
        for (i, (s, event)) in events.into_iter().enumerate() {
            if s == 2 && i < 3_000 {
                continue;
            }
            let now = event.timestamp;
            join.add_event(&sources[s], event);
            join.take_unmatched(&[now; 2]);
            if i % 500 == 499 {
                let (cp, events) = saved(&join);
                join = new();
                join.restore(&cp, &events);
            }
            for (s, index) in join.expiry.iter().enumerate() {
                let keys = &join.buffers[&sources[s]];
                assert_eq!(index.len(), keys.len(), "event {i}, {}", sources[s]);
                for (filed, key) in index {
                    let held = &keys[key];
                    assert_eq!(held.filed, Some(*filed), "event {i}");
                    assert!(
                        held.lowest().is_some_and(|lowest| *filed <= lowest),
                        "event {i}"
                    );
                    assert!(held.len() <= 4, "event {i}: past the cap");
                    assert!(
                        held.events.iter().all(|(ts, _)| *ts >= join.bounds[s]),
                        "event {i}: older than the bound"
                    );
                }
            }
        }
    }
}
