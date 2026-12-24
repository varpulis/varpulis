//! What the closures of a run took, and the subsets a match holds of it

use std::sync::Arc;

use rustc_hash::FxHashMap;

use super::types::{SharedEvent, StackEntry, MAX_ENUMERATION_RESULTS, MAX_KLEENE_EVENTS};

/// What the closures of a run took, each closure on its own.
///
/// A closure lists the events it takes, up to the engine's cap
/// ([`MAX_KLEENE_EVENTS`] unless it is given another), and counts those it
/// takes past them. Its first event is always in the list.
///
/// `.subsets()` gives a match for each subset of the events listed, 2^n - 1
/// of them for n events. They are counted off one by one as the matches are
/// made, and a run holds none of them.
#[derive(Debug, Clone, Default)]
pub struct KleeneCapture {
    /// The closures that took an event, in the order they took their first.
    closures: Vec<Closure>,
}

/// What one closure took.
#[derive(Debug, Clone)]
struct Closure {
    /// The name the run holds its events under: the closure's own, or the
    /// one the engine gives a closure written without.
    alias: Option<String>,
    /// The events it lists, in the order it took them.
    events: Vec<SharedEvent>,
    /// How many events it took past those it lists.
    truncated: u32,
    /// The places in the list of the events that wait no more for what comes
    /// after the closure ([`KleeneCapture::ask`]), in order. They give no match,
    /// and stay in those of the events after them.
    gone: Vec<u32>,
}

impl Closure {
    /// The events that wait, each with its place in the list.
    fn waiting(&self) -> impl Iterator<Item = (u32, &SharedEvent)> {
        let listed = (0..).zip(&self.events);
        listed.filter(|(place, _)| !self.gone.contains(place))
    }
}

/// What the events of a closure that wait say to one question.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Answers {
    /// The places of those that say yes, in order.
    pub(crate) yes: Vec<u32>,
    /// Whether another says no.
    pub(crate) others: bool,
}

impl KleeneCapture {
    /// What a run that no closure has given an event holds.
    pub fn new() -> Self {
        Self::default()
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
        self.list(at, Arc::clone(event), alias);
        true
    }

    /// The closure `alias` takes `event` into its list.
    pub fn extend(&mut self, event: SharedEvent, alias: Option<String>) {
        let alias = alias.as_deref();
        self.list(self.position(alias), event, alias);
    }

    /// The closure `alias` of a run put back from a checkpoint: `events` go to
    /// the end of its list, and it took `past` more past them.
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

    /// The events at `gone` in the list of the closure `alias` of a run put back
    /// from a checkpoint wait no more ([`Self::gone`]).
    #[doc(hidden)]
    pub fn put_back_gone(&mut self, alias: Option<&str>, gone: &[u32]) {
        if let Some(at) = self.position(alias) {
            let closure = &mut self.closures[at];
            closure.gone.extend(gone);
        }
    }

    /// The closure `alias` takes its first event: its place.
    fn open(&mut self, alias: Option<&str>) -> usize {
        self.closures.push(Closure {
            alias: alias.map(str::to_string),
            events: Vec::new(),
            truncated: 0,
            gone: Vec::new(),
        });
        self.closures.len() - 1
    }

    /// Put `event` at the end of the list of the closure at `at`, or of
    /// `alias`, which takes its first.
    fn list(&mut self, at: Option<usize>, event: SharedEvent, alias: Option<&str>) {
        let at = at.unwrap_or_else(|| self.open(alias));
        self.closures[at].events.push(event);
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

    /// The places, in the list of the closure `alias`, of its events that wait no
    /// more for what comes after it: they give no match.
    pub fn gone(&self, alias: Option<&str>) -> &[u32] {
        self.position(alias)
            .map_or(&[], |at| &self.closures[at].gone)
    }

    /// The closure `alias`.
    fn named(&self, alias: &str) -> Option<&Closure> {
        self.position(Some(alias)).map(|at| &self.closures[at])
    }

    /// Ask `holds` of each event of the closure `alias` that waits, with that
    /// event under the alias in `captured`, where the closure's last is put back
    /// after. `None` when the run went through no such closure.
    pub(crate) fn ask(
        &self,
        alias: &str,
        captured: &mut FxHashMap<String, SharedEvent>,
        mut holds: impl FnMut(&SharedEvent, &FxHashMap<String, SharedEvent>) -> bool,
    ) -> Option<Answers> {
        let closure = self.named(alias)?;
        let last = Arc::clone(captured.get(alias)?);
        let mut answers = Answers::default();
        for (place, event) in closure.waiting() {
            if let Some(held) = captured.get_mut(alias) {
                *held = Arc::clone(event);
            }
            if holds(event, captured) {
                answers.yes.push(place);
            } else {
                answers.others = true;
            }
        }
        if let Some(held) = captured.get_mut(alias) {
            *held = last;
        }
        Some(answers)
    }

    /// Whether `holds` says yes of an event of the closure `alias` that waits.
    pub(crate) fn one_waiting<'r>(
        &'r self,
        alias: &str,
        mut holds: impl FnMut(&'r SharedEvent) -> bool,
    ) -> bool {
        let closure = self.named(alias);
        closure.is_some_and(|closure| closure.waiting().any(|(_, event)| holds(event)))
    }

    /// The last event of the closure `alias` that waits. `None` too when the
    /// run went through no such closure.
    pub(crate) fn last_waiting(&self, alias: &str) -> Option<&SharedEvent> {
        let closure = self.named(alias)?;
        let mut listed = closure.events.iter().enumerate().rev();
        let last = listed.find(|(place, _)| !closure.gone.contains(&(*place as u32)))?;
        Some(last.1)
    }

    /// How many events the closure `alias` took past those it lists.
    pub(crate) fn past(&self, alias: &str) -> u32 {
        self.named(alias).map_or(0, |closure| closure.truncated)
    }

    /// Take out of the list of the closure `alias` the events that wait no more: `all`
    /// of them, or those after the last that waits, unless the closure took others
    /// past its list. Returns those taken out.
    pub(crate) fn take_out_gone(&mut self, alias: &str, all: bool) -> Vec<SharedEvent> {
        let Some(closure) = self.position(Some(alias)).map(|at| &mut self.closures[at]) else {
            return Vec::new();
        };
        if closure.gone.is_empty() || (!all && closure.truncated > 0) {
            return Vec::new();
        }
        let last = closure.waiting().last().map(|(place, _)| place);
        let goes = |place: u32| all || last.is_none_or(|last| place > last);
        let gone = std::mem::take(&mut closure.gone);
        let (out, stay): (Vec<u32>, Vec<u32>) = gone.into_iter().partition(|&place| goes(place));
        closure.gone = stay;
        let mut left_out = Vec::with_capacity(out.len());
        let mut place = 0;
        closure.events.retain(|event| {
            let goes = out.contains(&place);
            place += 1;
            if goes {
                left_out.push(Arc::clone(event));
            }
            !goes
        });
        left_out
    }

    /// Whether the run went through the closure `alias`.
    pub(crate) fn lists(&self, alias: &str) -> bool {
        self.position(Some(alias)).is_some()
    }

    /// The place of `event` in the list of the closure `alias`, when it is the
    /// last there.
    pub(crate) fn place_of(&self, alias: Option<&str>, event: &SharedEvent) -> Option<u32> {
        let events = &self.closures[self.position(alias)?].events;
        events.last().filter(|last| Arc::ptr_eq(last, event))?;
        u32::try_from(events.len() - 1).ok()
    }

    /// The events that the closure `alias` lists.
    pub(crate) fn listed(&self, alias: &str) -> &[SharedEvent] {
        self.named(alias).map_or(&[], |closure| &closure.events)
    }

    /// The places of those that wait, in the list of the closure `alias`.
    pub(crate) fn waiting_places(&self, alias: &str) -> Vec<u32> {
        let waiting = self.named(alias).into_iter().flat_map(Closure::waiting);
        waiting.map(|(place, _)| place).collect()
    }

    /// How many events the closure `alias` lists.
    pub(crate) fn len_of(&self, alias: &str) -> u32 {
        self.named(alias)
            .map_or(0, |closure| closure.events.len() as u32)
    }

    /// How many events of the closure `alias` wait.
    pub(crate) fn how_many_wait(&self, alias: &str) -> usize {
        self.named(alias)
            .map_or(0, |closure| closure.events.len() - closure.gone.len())
    }

    /// The events at `places` in the list of the closure `alias` wait no more.
    pub(crate) fn let_go(&mut self, alias: &str, places: &[u32]) {
        if let Some(at) = self.position(Some(alias)) {
            let gone = &mut self.closures[at].gone;
            gone.extend(places);
            gone.sort_unstable();
            gone.dedup();
        }
    }

    /// No event of the closure `alias` waits any more but those at `places`,
    /// which wait.
    pub(crate) fn let_the_others_go(&mut self, alias: &str, places: &[u32]) {
        if let Some(closure) = self.named(alias) {
            let waiting = closure.waiting().map(|(place, _)| place);
            let others: Vec<u32> = waiting.filter(|place| !places.contains(place)).collect();
            self.let_go(alias, &others);
        }
    }

    /// The closure `alias`, which lists one event or more, took `n` past
    /// them, as a checkpoint kept it.
    pub fn with_truncated(mut self, alias: Option<&str>, n: u32) -> Self {
        if let Some(at) = self.position(alias) {
            self.closures[at].truncated = n;
        }
        self
    }

    /// The closures of a run put back from a checkpoint, each with the events
    /// of `stack`, that of the run, that it lists: all of those under its
    /// alias when it came without any, else those that say what its own say,
    /// in their order, for a checkpoint writes an event once for the stack and
    /// once for the closure. `None` when one is not there, or when a closure
    /// has no alias, as in a checkpoint that does not say whose its events are.
    pub(crate) fn listed_in(&self, stack: &[StackEntry]) -> Option<Self> {
        let mut listed = Self::new();
        for closure in &self.closures {
            let alias = Some(closure.alias.as_deref()?);
            let named = stack.iter().filter(|entry| entry.alias.as_deref() == alias);
            let mut named = named.map(|entry| &entry.event).peekable();
            named.peek()?;
            if closure.events.is_empty() {
                listed.put_back(alias, named.cloned(), closure.truncated);
                listed.put_back_gone(alias, &closure.gone);
                continue;
            }
            for event in &closure.events {
                let same = named.find(|other| {
                    (&other.event_type, other.timestamp, &other.data)
                        == (&event.event_type, event.timestamp, &event.data)
                });
                listed.put_back(alias, Some(Arc::clone(same?)), 0);
            }
            listed.put_back(alias, None, closure.truncated);
            listed.put_back_gone(alias, &closure.gone);
        }
        Some(listed)
    }

    /// The events the closures list, one closure after the other, each in the
    /// order it took them.
    pub fn events(&self) -> impl Iterator<Item = &SharedEvent> {
        self.closures.iter().flat_map(|closure| &closure.events)
    }

    /// Whether no closure took an event.
    pub fn is_empty(&self) -> bool {
        self.closures.is_empty()
    }

    /// The subsets of the events listed that a match can hold, at the first.
    pub(crate) fn subsets(&self) -> Subsets {
        let listed = |closure: &Closure| (closure.events.len() as u32, 1);
        Subsets {
            of: self.closures.iter().map(listed).collect(),
        }
    }

    /// Where a closure lists the event of each entry of `stack`, that of the
    /// run: the closure, and the place in its list. The stack has the events of
    /// a closure under its alias, the same `Arc`s, in the order of its list.
    pub(crate) fn places(&self, stack: &[StackEntry]) -> Vec<Option<(usize, u32)>> {
        let mut next = vec![0; self.closures.len()];
        let place = |entry: &StackEntry| {
            let at = self.position(entry.alias.as_deref())?;
            let listed = self.closures[at].events.get(next[at])?;
            Arc::ptr_eq(listed, &entry.event).then(|| {
                next[at] += 1;
                (at, next[at] as u32 - 1)
            })
        };
        stack.iter().map(place).collect()
    }
}

/// A subset of what the closures of a run list that takes one event or more
/// of each, and the way to the next: `A -> all B -> all C` has the product of
/// the subsets of the B's and of those of the C's.
///
/// A number says which events of a closure the subset takes, the last it lists
/// in the lowest bit. Counted up from 1, that of the last closure first, the
/// numbers give every subset once. The events before the last 64 of a list
/// have no bit: 2^64 subsets come before the first that takes one.
#[derive(Debug, Clone)]
pub(crate) struct Subsets {
    /// For each closure, how many events it lists, and its number.
    of: Vec<(u32, u64)>,
}

impl Subsets {
    /// How many there are, from the first, or the most a number can say.
    pub(crate) fn count(&self) -> usize {
        let of_one = |listed| {
            1usize
                .checked_shl(listed)
                .map_or(usize::MAX, |n| (n - 1).max(1))
        };
        self.of.iter().fold(1, |product: usize, (listed, _)| {
            product.saturating_mul(of_one(*listed))
        })
    }

    /// Whether this one takes the event at `place` in the list of the closure
    /// at `closure`.
    pub(crate) fn takes(&self, closure: usize, place: u32) -> bool {
        let (listed, number) = self.of[closure];
        number
            .checked_shr(listed - 1 - place)
            .is_some_and(|from| from & 1 == 1)
    }

    /// Go on to the next: the last closure that has another goes on to it, and
    /// those after it start again. `false` when there is none.
    pub(crate) fn advance(&mut self) -> bool {
        for (listed, number) in self.of.iter_mut().rev() {
            let next = number.checked_add(1);
            let next = next.filter(|next| next.checked_shr(*listed).is_none_or(|past| past == 0));
            *number = next.unwrap_or(1);
            if next.is_some() {
                return true;
            }
        }
        false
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
    use crate::clock::Timestamp;

    fn events(n: usize) -> Vec<SharedEvent> {
        (0..n).map(|_| Arc::new(Event::new("E"))).collect()
    }

    /// Each closure lists as many events as the bound says, its first
    /// whatever the bound, and counts its own past them.
    #[test]
    fn a_closure_lists_and_counts_its_own_events() {
        for (most, listed) in [(0, 1), (1, 1), (3, 3), (9, 7)] {
            let mut capture = KleeneCapture::new();
            let (mut stack, mut places) = (Vec::new(), Vec::new());
            for (at, alias) in ["b", "c"].into_iter().enumerate() {
                for (i, event) in events(7).into_iter().enumerate() {
                    let is_listed = capture.take(&event, Some(alias), most);
                    assert_eq!(is_listed, i < listed, "event {i}, at most {most}");
                    places.push(is_listed.then_some((at, i as u32)));
                    stack.push(StackEntry {
                        event,
                        alias: Some(alias.into()),
                        timestamp: Timestamp::now(),
                    });
                }
            }
            assert_eq!(capture.places(&stack), places);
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
            assert_eq!(capture.events().count(), 2 * listed);
        }
    }

    /// A closure put back lists the very events of the run's stack: all those
    /// under its alias when it came without any, and, where a step has the
    /// alias too, those that say what its own say.
    #[test]
    fn a_closure_put_back_lists_events_of_the_stack() {
        // An event of the closure is another one than that of the stack, and
        // says the same.
        let at = Event::new("E").timestamp;
        let numbered = |i: i64| Arc::new(Event::new_at("E", at).with_field("i", i));
        let entry = |alias: &str, i| StackEntry {
            event: numbered(i),
            alias: Some(alias.into()),
            timestamp: Timestamp::now(),
        };
        // A step before the closure `b` and one after it have its alias.
        let stack = [("b", 0), ("b", 1), ("b", 2), ("b", 3), ("c", 4), ("c", 5)];
        let stack = stack.map(|(alias, i)| entry(alias, i));
        let put_back = |closures: &[(Option<&str>, &[i64], u32)]| {
            let mut kept = KleeneCapture::new();
            for (alias, events, past) in closures {
                kept.put_back(*alias, events.iter().map(|i| numbered(*i)), *past);
            }
            let listed = kept.listed_in(&stack)?;
            let at = |event| stack.iter().position(|e| Arc::ptr_eq(&e.event, event));
            let closures = listed.by_closure().map(|(alias, events, past)| {
                let places: Option<Vec<_>> = events.iter().map(at).collect();
                (alias.unwrap().to_string(), places.unwrap(), past)
            });
            Some(closures.collect::<Vec<_>>())
        };
        let b = |places: &[usize], past| ("b".to_string(), places.to_vec(), past);
        let c = |places: &[usize], past| ("c".to_string(), places.to_vec(), past);
        assert_eq!(
            put_back(&[(Some("b"), &[1, 2], 7), (Some("c"), &[], 0)]),
            Some(vec![b(&[1, 2], 7), c(&[4, 5], 0)])
        );
        // An event that is not there, a name that is not, and no name.
        assert_eq!(put_back(&[(Some("b"), &[1, 9], 0)]), None);
        assert_eq!(put_back(&[(Some("d"), &[], 0)]), None);
        assert_eq!(put_back(&[(None, &[1, 2], 0)]), None);
    }

    /// A run whose closures list as many events as `listed` says.
    fn listing(listed: &[usize]) -> KleeneCapture {
        let mut capture = KleeneCapture::new();
        for (at, n) in listed.iter().enumerate() {
            for event in events(*n) {
                capture.extend(event, Some(format!("k{at}")));
            }
        }
        capture
    }

    /// The places each subset takes, from the first to the last or to the
    /// `most`th.
    fn walked(listed: &[usize], most: usize) -> Vec<Vec<Vec<u32>>> {
        let mut subsets = listing(listed).subsets();
        let taken = |subsets: &Subsets| {
            let places = listed.iter().enumerate();
            let of = |(at, n): (usize, &usize)| {
                (0..*n as u32).filter(|p| subsets.takes(at, *p)).collect()
            };
            places.map(of).collect()
        };
        let mut walked = vec![taken(&subsets)];
        while walked.len() < most && subsets.advance() {
            walked.push(taken(&subsets));
        }
        walked
    }

    /// Every subset of the places from `from` to `listed`, each place left
    /// before it is taken.
    fn every(from: u32, listed: u32) -> Vec<Vec<u32>> {
        if from == listed {
            return vec![Vec::new()];
        }
        let without = every(from + 1, listed);
        let with = without.iter().map(|places| [&[from], &places[..]].concat());
        let with: Vec<_> = with.collect();
        [without, with].concat()
    }

    /// The subsets of one closure come as a walk that leaves each event before
    /// it takes it gives them, but for the one that takes nothing; those of
    /// several closures are the product of theirs, the last one's changing
    /// first. They are as many as they are said to be.
    #[test]
    fn the_subsets_of_closures_are_a_product_in_one_order() {
        for listed in [&[1][..], &[4], &[7], &[3, 2], &[1, 5], &[5, 1], &[2, 3, 2]] {
            let mut expected: Vec<Vec<Vec<u32>>> = vec![Vec::new()];
            for n in listed {
                let of_one = every(0, *n as u32).split_off(1);
                let with = |before: &Vec<Vec<u32>>| {
                    let of_one = of_one.iter();
                    let with: Vec<_> = of_one
                        .map(|of| [&before[..], std::slice::from_ref(of)].concat())
                        .collect();
                    with
                };
                expected = expected.iter().flat_map(with).collect();
            }
            assert_eq!(walked(listed, usize::MAX), expected, "{listed:?}");
            assert_eq!(listing(listed).subsets().count(), expected.len());
        }
    }

    /// A list longer than a number has bits gives the subsets of its last
    /// events first, as a short one does, and says that it has more than can
    /// be counted.
    #[test]
    fn a_long_list_gives_the_subsets_of_its_last_events_first() {
        for listed in [20, 63, 64, 65, 200] {
            let shift = |places: &Vec<u32>| places.iter().map(|p| p + listed as u32 - 12).collect();
            let expected: Vec<Vec<u32>> = every(0, 12)[1..].iter().map(shift).collect();
            let given = walked(&[listed], 4095).concat();
            assert_eq!(given, expected, "{listed} events");
            let count = listing(&[listed]).subsets().count();
            assert_eq!(count == usize::MAX, listed >= 64);
            assert_eq!(
                listing(&[listed, listed]).subsets().count() == usize::MAX,
                listed > 32
            );
        }
    }
}
