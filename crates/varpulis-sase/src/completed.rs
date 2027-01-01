//! The matches of the runs that complete, made one at a time.
//!
//! An event, or a deadline, completes any number of runs, and a run gives any
//! number of matches: under `.each()` one per event its closure lists, under
//! `.subsets()` one per subset of what its closures list. The engine first
//! settles all it holds: the runs that end and those that open, the `or`s they
//! leave, what it counts. It then hands on what the completed runs held, as
//! [`Matches`], and the next match is all that is made of them: who takes them
//! can stop between two, and nothing is left to put right.

use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;

use super::kleene::{KleeneCapture, Subsets};
use super::run::Run;
use super::types::{MatchResult, SharedEvent, StackEntry};

/// The matches that one event, or the time that passed, completes: the next
/// one ([`Self::first`]), which [`Self::advance`] turns into the one after it.
///
/// They come in the order of the runs that give them: by the deadline that
/// completed them, then by key, then as the engine created them. Those of one
/// run come in the order of its events, or of its subsets.
///
/// As an iterator, it gives each whole, a copy when its run has others left.
#[derive(Debug, Default)]
pub struct Matches(VecDeque<Completed>);

impl Matches {
    /// The next match.
    pub fn first(&self) -> Option<&MatchResult> {
        self.0.front().map(|run| &run.ready)
    }

    /// Go on to the match after the next one.
    pub fn advance(&mut self) {
        self.0.pop_front_if(|run| !run.advance());
    }

    /// How many are left.
    pub fn len(&self) -> usize {
        let left = self.0.iter().map(|run| run.left);
        left.fold(0, usize::saturating_add)
    }

    /// Whether none is left.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Take out the next match and those completed at the same deadline
    /// ([`MatchResult::completed_at`]), the later ones left. `None` when none is
    /// left.
    pub fn of_next_deadline(&mut self) -> Option<Self> {
        let deadline = self.first()?.completed_at;
        let mut of_it = VecDeque::new();
        let is_of_it = |run: &mut Completed| run.ready.completed_at == deadline;
        while let Some(run) = self.0.pop_front_if(is_of_it) {
            of_it.push_back(run);
        }
        Some(Self(of_it))
    }
}

impl Iterator for Matches {
    type Item = MatchResult;

    fn next(&mut self) -> Option<MatchResult> {
        if let Some(run) = self.0.pop_front_if(|run| run.left == 1) {
            return Some(run.ready);
        }
        let next = self.first()?.clone();
        self.advance();
        Some(next)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len(), Some(self.len()))
    }
}

impl From<Vec<Completed>> for Matches {
    fn from(runs: Vec<Completed>) -> Self {
        Self(runs.into())
    }
}

/// A run that completed: its next match, and what makes the one after it. It
/// has all that the run held.
#[derive(Debug)]
pub(crate) struct Completed {
    /// The run's [`Run::seq`].
    seq: u64,
    /// The time of the earliest event of the run ([`Run::earliest_event_time`]). `None`
    /// where the one that opened it has no usable time: the run stands before the others.
    from: Option<DateTime<Utc>>,
    ready: MatchResult,
    /// How many matches it has left, the next one among them.
    left: usize,
    /// `None` when that one is the last.
    then: Option<Box<Then>>,
}

/// How a match becomes the one after it.
#[derive(Debug)]
enum Then {
    /// It takes a closure further, up to the next of its events that gives a
    /// match: those left, the next one last.
    Longer(Vec<Later>),
    /// It holds the next subset of what the closures list.
    Subset(Walk),
}

/// An event of a closure that the matches from one on hold.
#[derive(Debug)]
struct Later {
    /// Its place in the stack.
    at: usize,
    entry: StackEntry,
    /// Whether that match is its own: it waited until the run completed.
    gives: bool,
}

/// The subsets of what the closures of a run list.
#[derive(Debug)]
struct Walk {
    closures: KleeneCapture,
    /// The one in the next match.
    subset: Subsets,
    /// All the events of the run, and where a closure lists each: the closure,
    /// and the place in its list.
    stack: Vec<(StackEntry, Option<(usize, u32)>)>,
}

impl Completed {
    /// The one match of `run`, of all that it took.
    pub(crate) fn whole(run: &mut Run) -> Self {
        let captured = std::mem::take(&mut run.captured);
        let stack = std::mem::take(&mut run.stack);
        Self::of(run, captured, stack)
    }

    /// Leave out of `run` the events of the closure `alias` that wait no more
    /// ([`KleeneCapture::gone`]), which it holds under `.longest()` or `.subsets()` when
    /// a restore brought it back from under `.each()`. The match of `.longest()` ends
    /// with the last that waits, and no subset has another (`all`). `false` when none
    /// waits: the run gives nothing.
    pub(crate) fn leave_out_gone(run: &mut Run, alias: Option<&str>, all: bool) -> bool {
        let Some((taken, alias)) = run.kleene_capture.as_deref_mut().zip(alias) else {
            return true;
        };
        let gone = taken.take_out_gone(alias, all);
        if gone.is_empty() {
            return true;
        }
        let one_waits = taken.len_of(alias) > 0;
        let is_gone = |entry: &StackEntry| gone.iter().any(|gone| Arc::ptr_eq(gone, &entry.event));
        run.stack.retain(|entry| !is_gone(entry));
        let mut stack = run.stack.iter().rev();
        let last = stack.find(|entry| entry.alias.as_deref() == Some(alias));
        if let Some((named, last)) = run.captured.get_mut(alias).zip(last) {
            *named = Arc::clone(&last.event);
        }
        one_waits
    }

    /// The match of `run` as it stands, which goes on.
    pub(crate) fn so_far(run: &Run) -> Self {
        Self::of(run, run.captured.clone(), run.stack.clone())
    }

    /// The one match of `run`, whose events are `captured` and `stack`.
    fn of(run: &Run, captured: FxHashMap<String, SharedEvent>, stack: Vec<StackEntry>) -> Self {
        let first = stack.first();
        let untimed = first.is_some_and(|first| first.event.time_unreadable());
        Self {
            seq: run.seq,
            from: run.earliest_event_time.filter(|_| !untimed),
            ready: MatchResult {
                captured,
                stack,
                duration: run.started_at.elapsed(),
                kleene_truncated: run.past_the_lists(),
                unlisted: run.past_the_lists(),
                enumeration_truncated: false,
                completed_at: None,
            },
            left: 1,
            then: None,
        }
    }

    /// `.each()` for a closure that a step follows, or an absence that ends the
    /// pattern: a match for each event that the closure `alias` lists and that
    /// waits ([`KleeneCapture::ask`]), with the closure as it stood at that event
    /// and all the other events of the run. One match when the run took none
    /// there, and none when none of them waits.
    pub(crate) fn each(run: &mut Run, alias: Option<&str>) -> Option<Self> {
        let mut all = Self::whole(run);
        let closures = run.kleene_capture.iter().flat_map(|of| of.by_closure());
        let mut named = closures.filter(|(of, ..)| of.is_some() && *of == alias);
        let Some((alias, listed, past)) = named.next() else {
            return Some(all);
        };
        let gone = run.kleene_capture.as_deref().map(|of| of.gone(alias));
        let gone = gone.unwrap_or_default();
        let waits = |place: usize| !gone.contains(&(place as u32));
        let first = (0..listed.len()).find(|&place| waits(place))?;
        // Each match has the other closures whole.
        all.ready.unlisted -= past;
        let mut later = Vec::with_capacity(listed.len() - first - 1);
        for (place, event) in listed.iter().enumerate().skip(first + 1).rev() {
            let stack = &mut all.ready.stack;
            let is_it = |entry: &StackEntry| {
                entry.alias.as_deref() == alias && Arc::ptr_eq(&entry.event, event)
            };
            let gives = waits(place);
            if let Some(at) = stack.iter().rposition(is_it) {
                let entry = stack.remove(at);
                // One after the last that waits is in no match.
                if gives || !later.is_empty() {
                    all.left += usize::from(gives);
                    later.push(Later { at, entry, gives });
                }
            }
        }
        all.then = (!later.is_empty()).then(|| Box::new(Then::Longer(later)));
        note_last(&mut all.ready, alias);
        Some(all)
    }

    /// `.subsets()`: a match for each subset of what the closures of `run` list
    /// that takes one event or more of each, with all the other events of the
    /// run, `most` matches at most, and one at least. When there are more
    /// subsets, each match says that some were left out.
    pub(crate) fn subsets(run: &mut Run, most: usize) -> Self {
        let mut all = Self::whole(run);
        let Some(closures) = run.kleene_capture.take() else {
            return all;
        };
        let subset = closures.subsets();
        let subsets = subset.count();
        all.left = subsets.min(most.max(1));
        all.ready.enumeration_truncated = subsets > all.left;
        all.ready.unlisted = 0;
        let stack = std::mem::take(&mut all.ready.stack);
        let places = closures.places(&stack);
        let walk = Walk {
            stack: stack.into_iter().zip(places).collect(),
            subset,
            closures: *closures,
        };
        walk.put_in(&mut all.ready);
        all.then = (all.left > 1).then(|| Box::new(Then::Subset(walk)));
        all
    }

    /// Of its matches, in their order, leave those that `stays` says: the event of the closure
    /// that each other is for is in those of the events after it. `false` when none is left.
    pub(crate) fn keep(&mut self, mut stays: impl Iterator<Item = bool>) -> bool {
        let mut stays = || stays.next().unwrap_or(false);
        let first = stays();
        if let Some(Then::Longer(later)) = self.then.as_deref_mut() {
            for later in later.iter_mut().rev().filter(|later| later.gives) {
                later.gives = stays();
                self.left -= usize::from(!later.gives);
            }
            // One after the last that gives is in no match.
            let after = later.iter().take_while(|later| !later.gives).count();
            later.drain(..after);
        }
        first || self.advance()
    }

    /// When the engine created the run, among the others.
    pub(crate) const fn seq(&self) -> u64 {
        self.seq
    }

    /// When the run began: by its earliest event, then as the engine created it.
    pub(crate) const fn began(&self) -> (Option<DateTime<Utc>>, u64) {
        (self.from, self.seq)
    }

    /// The latest of its events, which completes it in time order: `event`, the one at
    /// hand, among those of its time. One with no usable time completes it only where it
    /// is the one at hand. `None` for a match that time completes.
    pub(crate) fn end(&self, event: &SharedEvent) -> Option<&SharedEvent> {
        let taken = self.ready.stack.iter().map(|entry| &entry.event);
        let latest = taken.max_by_key(|taken| {
            let (timed, at_hand) = (!taken.time_unreadable(), Arc::ptr_eq(taken, event));
            (at_hand && !timed, timed, taken.timestamp, at_hand)
        });
        latest.filter(|_| self.ready.completed_at.is_none())
    }

    /// Its matches come in the place of those of the run of this number.
    pub(crate) const fn comes_with(&mut self, seq: u64) {
        self.seq = seq;
    }

    /// Completed by time, at `deadline`, which each of its matches says.
    pub(crate) fn at(mut self, deadline: Option<DateTime<Utc>>) -> Self {
        self.ready.completed_at = deadline;
        self
    }

    /// The deadline that completed it, when time did.
    pub(crate) const fn completed_at(&self) -> Option<DateTime<Utc>> {
        self.ready.completed_at
    }

    /// Turn the next match into the one after it. `false` when there is none.
    fn advance(&mut self) -> bool {
        self.left -= 1;
        if self.left == 0 {
            return false;
        }
        match self.then.as_deref_mut() {
            Some(Then::Longer(later)) => {
                while let Some(Later { at, entry, gives }) = later.pop() {
                    let alias = entry.alias.clone();
                    self.ready.stack.insert(at, entry);
                    if gives {
                        note_last(&mut self.ready, alias.as_deref());
                        break;
                    }
                }
            }
            Some(Then::Subset(walk)) => {
                walk.subset.advance();
                walk.put_in(&mut self.ready);
            }
            None => {}
        }
        true
    }
}

impl Walk {
    /// Put the subset in `ready`, in place of another.
    fn put_in(&self, ready: &mut MatchResult) {
        let taken = |place: &Option<(usize, u32)>| {
            place.is_none_or(|(closure, place)| self.subset.takes(closure, place))
        };
        let taken = self.stack.iter().filter(|(_, place)| taken(place));
        ready.stack.clear();
        ready.stack.extend(taken.map(|(entry, _)| entry.clone()));
        for (alias, ..) in self.closures.by_closure() {
            note_last(ready, alias);
        }
    }
}

/// `ready` says which event the steps named `alias` took last: the last one of
/// its stack.
fn note_last(ready: &mut MatchResult, alias: Option<&str>) {
    let named = |entry: &&StackEntry| entry.alias.as_deref() == alias;
    let last = ready.stack.iter().rfind(named);
    let noted = alias.and_then(|alias| ready.captured.get_mut(alias));
    if let Some((noted, last)) = noted.zip(last) {
        *noted = Arc::clone(&last.event);
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::{Event, Value};

    use super::*;

    fn ev(i: i64) -> SharedEvent {
        Arc::new(Event::new("E").with_field("i", Value::Int(i)))
    }

    fn i_of(event: &SharedEvent) -> i64 {
        event.get("i").and_then(Value::as_int).unwrap()
    }

    /// A run that took each event of `steps`, under the alias before it: `*b` for
    /// a closure `b`.
    fn run_of(steps: &[(&str, i64)]) -> Run {
        let mut run = Run::new(0);
        let mut closures = KleeneCapture::new();
        for (alias, i) in steps {
            let (event, name) = (ev(*i), alias.trim_start_matches('*'));
            run.push(Arc::clone(&event), Some(name.into()));
            if name != *alias {
                closures.extend(event, Some(name.into()));
            }
        }
        run.kleene_capture = (!closures.is_empty()).then(|| Box::new(closures));
        run
    }

    /// The matches `run` gives, each with the events of its stack.
    fn given(run: Completed) -> Vec<(Vec<i64>, MatchResult)> {
        let events = |m: &MatchResult| m.stack.iter().map(|e| i_of(&e.event)).collect();
        let matches = Matches::from(vec![run]);
        let left = matches.len();
        let given: Vec<_> = matches.map(|m| (events(&m), m)).collect();
        assert_eq!(given.len(), left, "as many as it said");
        given
    }

    /// What `run`, one of whose events of the closure `alias` waits, gives.
    fn each(mut run: Run, alias: &str) -> Completed {
        Completed::each(&mut run, Some(alias)).unwrap()
    }

    fn held(run: Completed) -> Vec<Vec<i64>> {
        given(run).into_iter().map(|(events, _)| events).collect()
    }

    /// Each match of `.each()` has the closure up to one of its events, wherever
    /// they are among the others, and the last event of each step under its
    /// alias.
    #[test]
    fn a_match_for_each_event_of_a_closure_has_it_up_to_that_event() {
        // `a -> all b -> (c and all d) -> e`: d is the closure a step follows.
        let steps = [
            ("a", 0),
            ("*b", 1),
            ("*b", 2),
            ("*d", 3),
            ("c", 4),
            ("*d", 5),
            ("*d", 6),
            ("e", 7),
        ];
        let matches = given(each(run_of(&steps), "d"));
        let events: Vec<_> = matches.iter().map(|(events, _)| &events[..]).collect();
        assert_eq!(
            events,
            [
                &[0, 1, 2, 3, 4, 7][..],
                &[0, 1, 2, 3, 4, 5, 7],
                &[0, 1, 2, 3, 4, 5, 6, 7]
            ]
        );
        for ((_, m), last) in matches.iter().zip([3, 5, 6]) {
            let last_of = |alias: &str| i_of(&m.captured[alias]);
            assert_eq!(["a", "b", "c", "d", "e"].map(last_of), [0, 2, 4, last, 7]);
        }
        // The run took nothing in the closure: one match.
        let whole = held(each(run_of(&steps), "x"));
        assert_eq!(whole, [[0, 1, 2, 3, 4, 5, 6, 7]]);
    }

    /// The events of a closure are those it lists: a step before or after it
    /// that has its name keeps its own event in every match, and the name reads
    /// the last event of the two.
    #[test]
    fn a_step_of_the_same_name_is_no_event_of_the_closure() {
        for (steps, last) in [
            ([("a", 0), ("*a", 1), ("*a", 2), ("b", 3)], [1, 2]),
            ([("z", 0), ("*a", 1), ("*a", 2), ("a", 3)], [3, 3]),
        ] {
            let each = given(each(run_of(&steps), "a"));
            let events: Vec<_> = each.iter().map(|(events, _)| &events[..]).collect();
            assert_eq!(events, [&[0, 1, 3][..], &[0, 1, 2, 3]], "{steps:?}");
            let read = |(_, m): &(_, MatchResult)| i_of(&m.captured["a"]);
            assert_eq!(each.iter().map(read).collect::<Vec<_>>(), last);
            let subsets = given(Completed::subsets(&mut run_of(&steps), 10));
            let events: Vec<_> = subsets.iter().map(|(events, _)| &events[..]).collect();
            assert_eq!(events, [&[0, 2, 3][..], &[0, 1, 3], &[0, 1, 2, 3]]);
            let of_subsets = if last == [3, 3] { [3; 3] } else { [2, 1, 2] };
            assert_eq!(subsets.iter().map(read).collect::<Vec<_>>(), of_subsets);
        }
    }

    /// The same event may be fed twice, as one `Arc`: a step after the closure
    /// keeps the event it took in every match, and each place of the closure's
    /// list has its own.
    #[test]
    fn an_event_taken_twice_is_at_two_places() {
        // `a -> all b -> c`: b takes event 2 twice, and c takes it too.
        let run = || {
            let mut run = run_of(&[("a", 0), ("*b", 1), ("*b", 2)]);
            let again = Arc::clone(&run.stack[2].event);
            let closures = run.kleene_capture.as_mut().unwrap();
            closures.extend(Arc::clone(&again), Some("b".into()));
            run.push(Arc::clone(&again), Some("b".into()));
            run.push(again, Some("c".into()));
            run
        };
        let shown = |run: Completed| -> Vec<String> {
            let entry =
                |e: &StackEntry| format!("{}{}", e.alias.as_deref().unwrap(), i_of(&e.event));
            let entries = |m: MatchResult| m.stack.iter().map(entry).collect::<Vec<_>>().join(" ");
            given(run).into_iter().map(|(_, m)| entries(m)).collect()
        };
        let each = shown(each(run(), "b"));
        assert_eq!(each, ["a0 b1 c2", "a0 b1 b2 c2", "a0 b1 b2 b2 c2"]);
        let subsets = shown(Completed::subsets(&mut run(), 10));
        assert_eq!(
            subsets,
            [
                "a0 b2 c2",
                "a0 b2 c2",
                "a0 b2 b2 c2",
                "a0 b1 c2",
                "a0 b1 b2 c2",
                "a0 b1 b2 c2",
                "a0 b1 b2 b2 c2",
            ]
        );
    }

    /// With two closures, `a -> all b -> all c`, a match takes a non-empty
    /// subset of each: the matches are the product of their subsets, those
    /// of the last closure changing first, each closure's in the order they
    /// come alone. A subset that takes nothing from one closure is none.
    /// Each closure's alias is the last event of its own subset.
    #[test]
    fn a_match_takes_a_subset_of_each_closure() {
        let (b, c) = ([("*b", 1), ("*b", 2)], [("*c", 11), ("*c", 12), ("*c", 13)]);
        let subsets = |of: &[&[(&str, i64)]]| {
            let steps = [&[("a", 100)][..], &of.concat()].concat();
            given(Completed::subsets(&mut run_of(&steps), 100))
        };
        let (of_b, of_c) = (subsets(&[&b]), subsets(&[&c]));
        assert_eq!((of_b.len(), of_c.len()), (3, 7));
        let of_both = of_b.iter().flat_map(|(of_b, _)| {
            let both = |(of_c, _): &(Vec<i64>, _)| [&of_b[..], &of_c[1..]].concat();
            of_c.iter().map(both)
        });
        let matches = subsets(&[&b, &c]);
        assert!(matches.iter().map(|(events, _)| events.clone()).eq(of_both));
        for (events, m) in &matches {
            let of_b = events.iter().rfind(|i| **i < 11);
            assert_eq!(Some(&i_of(&m.captured["b"])), of_b);
            assert_eq!(Some(&i_of(&m.captured["c"])), events.last());
        }
    }

    /// Two closures of twenty events have 2^40 subsets, of which the matches
    /// are the first: each is made from the one before it.
    #[test]
    fn the_first_matches_of_two_full_closures_take_no_walk() {
        let twenty = |alias| (0..20).map(move |i| (alias, i));
        let steps: Vec<_> = twenty("*b").chain(twenty("*c")).collect();
        let matches = given(Completed::subsets(&mut run_of(&steps), 10_000));
        assert_eq!(matches.len(), 10_000);
        assert!(matches.iter().all(|(_, m)| m.enumeration_truncated));
    }

    /// Every match says whether some were left out: not when the last one is
    /// that at the cap.
    #[test]
    fn each_match_says_whether_the_cap_left_some_out() {
        let of = |n: i64| (0..n).map(|i| ("*k", i)).collect::<Vec<_>>();
        for (events, most, given, left_out) in [
            (6, 5, 5, true),
            (3, 7, 7, false),
            (3, 6, 6, true),
            (3, 10_000, 7, false),
            (1, 1, 1, false),
            (2, 0, 1, true),
        ] {
            let run = Completed::subsets(&mut run_of(&of(events)), most);
            let matches: Vec<_> = Matches::from(vec![run]).collect();
            assert_eq!(matches.len(), given, "{events} events, at most {most}");
            assert!(matches.iter().all(|m| m.enumeration_truncated == left_out));
        }
        // Two closures of one event have one subset.
        let mut run = run_of(&[("*b", 1), ("*c", 11)]);
        let matches: Vec<_> = Matches::from(vec![Completed::subsets(&mut run, 1)]).collect();
        assert_eq!(matches.len(), 1);
        assert!(!matches[0].enumeration_truncated);
    }

    /// The matches of several runs come run by run, those of one deadline can
    /// be taken apart from those of the next, and one can stop anywhere: what
    /// is left is counted.
    #[test]
    fn the_matches_of_a_deadline_come_apart() {
        let at = |secs| DateTime::from_timestamp(secs, 0);
        let run = |first: i64, deadline| {
            let steps = [("*a", first), ("*a", first + 1), ("b", first + 2)];
            each(run_of(&steps), "a").at(deadline)
        };
        let mut all = Matches::from(vec![run(0, at(5)), run(10, at(5)), run(20, at(6))]);
        assert_eq!(all.len(), 6);
        let mut of_5 = all.of_next_deadline().unwrap();
        assert_eq!((of_5.len(), all.len()), (4, 2));
        let mut events = Vec::new();
        while let Some(next) = of_5.first().filter(|_| of_5.len() > 1) {
            assert_eq!(next.completed_at, at(5));
            events.push(
                next.stack
                    .iter()
                    .map(|e| i_of(&e.event))
                    .collect::<Vec<_>>(),
            );
            of_5.advance();
        }
        assert_eq!(events, [&[0, 2][..], &[0, 1, 2], &[10, 12]]);
        assert_eq!(all.of_next_deadline().unwrap().len(), 2);
        assert!(all.is_empty() && all.of_next_deadline().is_none());
    }
}
