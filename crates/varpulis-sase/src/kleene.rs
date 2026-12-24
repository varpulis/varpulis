//! ZDD-Kleene: what the closures of a run took, compactly

use std::sync::Arc;

use varpulis_zdd::arena::ArenaIterator;
use varpulis_zdd::{ZddArena, ZddHandle};

use super::nfa::State;
use super::types::{
    EmissionMode, Predicate, SharedEvent, StackEntry, MAX_ENUMERATION_RESULTS, MAX_KLEENE_EVENTS,
};
use crate::clock::Timestamp;

/// What the closures of a run took, each closure on its own.
///
/// A closure lists the events it takes, up to the engine's cap
/// ([`MAX_KLEENE_EVENTS`] unless it is given another), and counts those it
/// takes past them. Its first event is always in the list.
///
/// `.subsets()` gives a match for each combination of the events listed,
/// 2^n - 1 of them for n events. A Zero-suppressed Decision Diagram holds
/// the combinations of one closure in n nodes, and they are read off it one
/// by one as the matches are made: a run is one run, whatever its closures
/// take.
#[derive(Debug, Clone)]
pub struct KleeneCapture {
    /// Holds the diagram of each closure (shared table and caches).
    arena: ZddArena,
    /// The closures that took an event, in the order they took their first.
    closures: Vec<Closure>,
    /// SIGMOD 2014: Deferred predicate for postponed evaluation during enumeration
    pub deferred_predicate: Option<Predicate>,
    /// PERF: When true, ZDD operations are needed (inconsistent predicate).
    /// When false, we skip expensive `product_with_optional` calls.
    pub(crate) needs_zdd: bool,
}

/// What one closure took.
#[derive(Debug, Clone)]
struct Closure {
    /// The name the run holds its events under: the closure's own, or the
    /// one the engine gives a closure written without.
    alias: Option<String>,
    /// The events it lists, in the order it took them.
    events: Vec<SharedEvent>,
    /// Every combination of them, as places in `events`.
    combinations: ZddHandle,
    /// How many events it took past those it lists.
    truncated: u32,
}

impl KleeneCapture {
    /// What a run that no closure has given an event holds.
    pub fn new() -> Self {
        Self {
            arena: ZddArena::new(),
            closures: Vec::new(),
            deferred_predicate: None,
            needs_zdd: false,
        }
    }

    /// What a run holds as it enters the closure of `state`, its first,
    /// before the closure takes the event.
    pub(crate) fn entering(state: &State, mode: EmissionMode) -> Self {
        Self {
            deferred_predicate: state.postponed_predicate.clone(),
            needs_zdd: state.postponed_predicate.is_some() || mode == EmissionMode::Subsets,
            ..Self::new()
        }
    }

    /// The closure `alias` takes `event`: into its list, or past it when the
    /// list holds `most` events. Returns whether the event is in the list.
    pub(crate) fn take(&mut self, event: &SharedEvent, alias: Option<&str>, most: u32) -> bool {
        let at = self.position(alias);
        if let Some(closure) = at.map(|at| &mut self.closures[at]) {
            if closure.events.len() >= most as usize {
                closure.truncated = closure.truncated.saturating_add(1);
                if closure.truncated == 1 {
                    tracing::warn!(
                        cap = most,
                        alias = alias.unwrap_or("<unnamed>"),
                        "Kleene closure reached its event cap; the events it takes from here on \
                         are not in its list, and the emitted match carries \
                         `_kleene_truncated` with their number"
                    );
                }
                return false;
            }
        }
        self.list(at, Arc::clone(event), alias, self.needs_zdd);
        true
    }

    /// The closure `alias` takes `event` into its list. Each combination of
    /// the events before it can now take it or leave it, for O(nodes of the
    /// diagram) work rather than O(2^n).
    pub fn extend(&mut self, event: SharedEvent, alias: Option<String>) {
        let alias = alias.as_deref();
        self.list(self.position(alias), event, alias, true);
    }

    /// The closure `alias` of a run put back from a checkpoint: `events` go to
    /// the end of its list, their combinations left out ([`Self::combine`]),
    /// and it took `past` more past them.
    #[doc(hidden)]
    pub fn put_back(
        &mut self,
        alias: Option<&str>,
        events: impl IntoIterator<Item = SharedEvent>,
        past: u32,
    ) {
        let at = self.position(alias).unwrap_or_else(|| self.open(alias));
        let closure = &mut self.closures[at];
        closure.events.extend(events);
        closure.truncated = closure.truncated.saturating_add(past);
    }

    /// Every combination of the events each closure lists. From the last
    /// event to the first: the node of each goes above those after it, so
    /// that a list costs as many as it holds.
    pub(crate) fn combine(&mut self) {
        for closure in &mut self.closures {
            closure.combinations = (0..closure.events.len() as u32)
                .rev()
                .fold(self.arena.base(), |combinations, place| {
                    self.arena.product_with_optional(combinations, place)
                });
        }
    }

    /// The closure `alias` takes its first event: its place.
    fn open(&mut self, alias: Option<&str>) -> usize {
        self.closures.push(Closure {
            alias: alias.map(str::to_string),
            events: Vec::new(),
            combinations: self.arena.base(), // {∅}
            truncated: 0,
        });
        self.closures.len() - 1
    }

    /// Put `event` at the end of the list of the closure at `at`, or of
    /// `alias`, which takes its first.
    fn list(&mut self, at: Option<usize>, event: SharedEvent, alias: Option<&str>, combine: bool) {
        let at = at.unwrap_or_else(|| self.open(alias));
        let closure = &mut self.closures[at];
        if combine {
            // S × {∅, {place}} = S ∪ {s ∪ {place} | s ∈ S}
            let place = closure.events.len() as u32;
            closure.combinations = self
                .arena
                .product_with_optional(closure.combinations, place);
        }
        closure.events.push(event);
    }

    /// The place of the closure `alias` among those that took an event. The
    /// one a run is at is the last.
    fn position(&self, alias: Option<&str>) -> Option<usize> {
        self.closures
            .iter()
            .rposition(|closure| closure.alias.as_deref() == alias)
    }

    /// How many events the closures took past those they list, which the
    /// match carries as `_kleene_truncated`.
    pub fn truncated(&self) -> u32 {
        self.closures
            .iter()
            .fold(0, |sum, closure| sum.saturating_add(closure.truncated))
    }

    /// The closures, in the order they took their first event: the alias of
    /// each, the events it lists, and how many it took past them.
    pub fn by_closure(&self) -> impl Iterator<Item = (Option<&str>, &[SharedEvent], u32)> {
        self.closures.iter().map(|closure| {
            let alias = closure.alias.as_deref();
            (alias, closure.events.as_slice(), closure.truncated)
        })
    }

    /// The closure `alias`, which lists one event or more, took `n` past
    /// them, as a checkpoint kept it.
    pub fn with_truncated(mut self, alias: Option<&str>, n: u32) -> Self {
        if let Some(at) = self.position(alias) {
            self.closures[at].truncated = n;
        }
        self
    }

    /// The events the closures list, one closure after the other, each in the
    /// order it took them.
    pub fn events(&self) -> impl Iterator<Item = &SharedEvent> {
        self.closures.iter().flat_map(|closure| &closure.events)
    }

    /// Number of valid combinations (computed in O(|nodes|), not O(2^n)),
    /// those that leave a closure out included.
    pub fn combination_count(&mut self) -> usize {
        self.closures.iter().fold(1, |product: usize, closure| {
            product.saturating_mul(self.arena.count(closure.combinations))
        })
    }

    /// Number of events the closures list.
    pub fn event_count(&self) -> usize {
        self.closures
            .iter()
            .map(|closure| closure.events.len())
            .sum()
    }

    /// Number of ZDD nodes (for metrics)
    pub fn node_count(&self) -> usize {
        self.arena.node_count()
    }

    /// Whether no closure took an event (only {∅}).
    pub fn is_empty(&self) -> bool {
        self.closures.is_empty()
    }

    /// Every combination of the events listed, those that leave a closure
    /// out included, as the entries of a run's stack.
    pub fn iter_combinations(&self) -> impl Iterator<Item = Vec<StackEntry>> + '_ {
        self.walk(false).map(move |places| {
            self.taken(&places)
                .map(|(closure, event)| StackEntry {
                    event: Arc::clone(event),
                    alias: closure.map(Arc::from),
                    timestamp: Timestamp::now(),
                })
                .collect()
        })
    }

    /// The combinations a match can hold: one event or more of each closure
    /// that took one. `A -> all B -> all C` has the product of the subsets
    /// of the B's and of those of the C's.
    pub(crate) fn matches(&self) -> impl Iterator<Item = Combination> + '_ {
        let none = self.is_empty();
        self.walk(true).filter(move |_| !none)
    }

    fn walk(&self, of_each: bool) -> Combinations<'_> {
        Combinations {
            capture: self,
            of_each,
            at: Vec::new(),
            begun: false,
        }
    }

    /// The events of `combination`, in the order the closures took them,
    /// each with the alias of its closure.
    pub(crate) fn taken<'c>(
        &'c self,
        combination: &'c Combination,
    ) -> impl Iterator<Item = (Option<&'c str>, &'c SharedEvent)> {
        let closures = self.closures.iter().zip(combination);
        closures.flat_map(|(closure, places)| {
            let event = |place: &u32| &closure.events[*place as usize];
            let taken = move |place| (closure.alias.as_deref(), event(place));
            places.iter().map(taken)
        })
    }

    /// The alias of the closure that took its first event first.
    pub(crate) fn first_alias(&self) -> Option<&str> {
        self.closures.first()?.alias.as_deref()
    }

    /// Where `event` is, when a closure lists it: the closure, and the place
    /// in its list. The stack of a run and its closures hold the same `Arc`.
    pub(crate) fn place_of(&self, event: &SharedEvent) -> Option<(usize, u32)> {
        self.closures.iter().enumerate().find_map(|(at, closure)| {
            let place = closure.events.iter().position(|e| Arc::ptr_eq(e, event))?;
            Some((at, place as u32))
        })
    }
}

impl Default for KleeneCapture {
    fn default() -> Self {
        Self::new()
    }
}

/// For each closure, in the order of [`KleeneCapture`], the places in its
/// list of the events a combination takes, in ascending order.
pub(crate) type Combination = Vec<Vec<u32>>;

/// The combinations of the events of several closures, read off their
/// diagrams one at a time: the last closure's change first.
struct Combinations<'c> {
    capture: &'c KleeneCapture,
    /// Whether a combination takes an event or more of each closure.
    of_each: bool,
    /// For each closure, the places it is at and the walk that goes on from
    /// them.
    at: Vec<(Vec<u32>, ArenaIterator<'c>)>,
    begun: bool,
}

impl<'c> Combinations<'c> {
    /// The places `walk` goes to next.
    fn next_of(walk: &mut ArenaIterator<'c>, of_each: bool) -> Option<Vec<u32>> {
        walk.find(|places| !(of_each && places.is_empty()))
    }
}

impl Iterator for Combinations<'_> {
    type Item = Combination;

    fn next(&mut self) -> Option<Combination> {
        let of_each = self.of_each;
        // The last closure that has places left goes on to them, and those
        // after it start again.
        let from = if self.begun {
            let moved = self.at.iter_mut().rposition(|(places, walk)| {
                let next = Self::next_of(walk, of_each);
                let moves = next.is_some();
                if let Some(next) = next {
                    *places = next;
                }
                moves
            });
            moved? + 1
        } else {
            self.begun = true;
            0
        };
        self.at.truncate(from);
        for closure in &self.capture.closures[from..] {
            let mut walk = self.capture.arena.iter(closure.combinations);
            let first = Self::next_of(&mut walk, of_each)?;
            self.at.push((first, walk));
        }
        Some(self.at.iter().map(|(places, _)| places.clone()).collect())
    }
}

/// Configurable limits for Kleene closure accumulation and enumeration.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KleeneLimits {
    /// How many events one closure lists, and how many wait in one `and`.
    pub(crate) max_events: u32,
    /// How many matches one run gives under `.subsets()`, whatever the
    /// number of its closures.
    pub(crate) max_results: usize,
}

impl Default for KleeneLimits {
    fn default() -> Self {
        Self {
            max_events: MAX_KLEENE_EVENTS,
            max_results: MAX_ENUMERATION_RESULTS,
        }
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::Event;

    use super::*;

    fn events(n: usize) -> Vec<SharedEvent> {
        (0..n).map(|_| Arc::new(Event::new("E"))).collect()
    }

    /// Each closure lists as many events as the bound says, its first
    /// whatever the bound, and counts its own past them.
    #[test]
    fn a_closure_lists_and_counts_its_own_events() {
        for (most, listed) in [(0, 1), (1, 1), (3, 3), (9, 7)] {
            let mut capture = KleeneCapture::new();
            for (at, alias) in ["b", "c"].into_iter().enumerate() {
                for (i, event) in events(7).iter().enumerate() {
                    let is_listed = capture.take(event, Some(alias), most);
                    assert_eq!(is_listed, i < listed, "event {i}, at most {most}");
                    let place = is_listed.then_some((at, i as u32));
                    assert_eq!(capture.place_of(event), place);
                }
            }
            let past = 7 - listed as u32;
            let closures = capture.by_closure();
            let closures: Vec<_> = closures
                .map(|(alias, e, past)| (alias, e.len(), past))
                .collect();
            assert_eq!(
                closures,
                [(Some("b"), listed, past), (Some("c"), listed, past)]
            );
            assert_eq!(capture.truncated(), 2 * past);
            assert_eq!(capture.event_count(), 2 * listed);
        }
    }

    /// A closure put back has the combinations it had as it took its events
    /// one by one, in the same order, and a list costs as many nodes as it
    /// holds, however long.
    #[test]
    fn a_closure_put_back_has_every_combination_of_its_events() {
        let shown = |capture: &KleeneCapture| {
            let walked = capture.iter_combinations().map(|taken| {
                let entry = |e: &StackEntry| (e.alias.clone(), Arc::as_ptr(&e.event));
                taken.iter().map(entry).collect::<Vec<_>>()
            });
            walked.collect::<Vec<_>>()
        };
        let (bs, cs) = (events(4), events(3));
        let mut live = KleeneCapture::new();
        for (alias, events) in [("b", &bs), ("c", &cs)] {
            for event in events {
                live.extend(Arc::clone(event), Some(alias.into()));
            }
        }
        let mut restored = KleeneCapture::new();
        restored.put_back(Some("b"), bs[..2].iter().cloned(), 0);
        restored.put_back(Some("b"), bs[2..].iter().cloned(), 0);
        restored.put_back(Some("c"), cs, 5);
        restored.combine();
        assert_eq!(shown(&restored), shown(&live));
        assert_eq!(restored.truncated(), 5);

        let mut long = KleeneCapture::new();
        long.put_back(Some("b"), events(5_000), 0);
        long.combine();
        assert!(long.node_count() <= 5_002, "{} nodes", long.node_count());
    }

    /// The combinations of two closures are the product of theirs, counted
    /// and walked alike.
    #[test]
    fn the_combinations_of_two_closures_are_a_product() {
        let mut capture = KleeneCapture::new();
        for (alias, n) in [("b", 3), ("c", 2)] {
            for event in events(n) {
                capture.extend(event, Some(alias.into()));
            }
        }
        assert_eq!(capture.combination_count(), 8 * 4);
        assert_eq!(capture.iter_combinations().count(), 8 * 4);
        assert_eq!(capture.matches().count(), 7 * 3);
        assert_eq!(KleeneCapture::new().matches().count(), 0);
        assert_eq!(KleeneCapture::new().iter_combinations().count(), 1);
    }
}
