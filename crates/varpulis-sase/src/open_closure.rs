//! A closure that goes on beside the `and` after it.
//!
//! In `all B -> (E as e and D where v == e.v)`, a D that comes before an E waits for it: no
//! operand has taken it, so the `and` has not begun and the closure is not over. The run is at
//! the `and` from the first event that waits there, and takes the events of the closure there
//! too, for as long as the `and` only holds events ([`open_closure`]).
//!
//! The closure holds the events that came before the first of those that the operands have.
//! One that waited came before some of the closure's: each time an operand takes an event,
//! those of the closure that came after it leave ([`end_closure_at`]). The `and` had begun when
//! they came: they wait there, for the operands that may take them, as those that come next do
//! ([`AndState::wait_since`]).

use varpulis_core::validate::match_conditions::Tied;
use varpulis_core::Event;

use super::and_op::{AndState, WaitingEvent};
use super::nfa::{Nfa, State, StateType};
use super::run::Run;
use super::run_index::reads_only;
use super::types::{GlobalNegation, Predicate, SharedEvent};

/// What a closure had taken as an event was read.
#[derive(Debug, Clone)]
pub struct HadTaken {
    /// How many events, those past its list among them.
    pub count: u32,
    /// The last of them, where it is past the list, which does not hold it.
    pub past: Option<SharedEvent>,
}

impl Nfa {
    /// Say which closure goes on while the `and` right after it only holds events
    /// ([`State::closure`]). Only an `and` with an operand that reads a sibling holds any.
    ///
    /// A trend does not, nor a closure that the first event it does not take ends: an event
    /// that waits ends them. Nor does a closure of which something reads the last event for
    /// them all, an operand of the `and` or a `.not()`: which one is the last is known once
    /// the `and` has begun. `tied` are the fields that have one value in the events of the
    /// pattern's last closure, and `key` those that do in the events of any.
    pub(crate) fn leave_closures_open(
        &mut self,
        key: &Tied,
        tied: &Tied,
        clauses: &[GlobalNegation],
    ) {
        for state in &mut self.states {
            state.closure = None;
        }
        let is_closure = |state: &State| state.state_type == StateType::Kleene && state.self_loop;
        let last = self.states.iter().rposition(is_closure);
        for at in 0..self.states.len() {
            let closure = &self.states[at];
            let ends_at_once = closure.is_greedy || closure.unbroken || closure.strict;
            let Some(alias) = closure.alias.as_deref() else {
                continue;
            };
            if !is_closure(closure) || ends_at_once {
                continue;
            }
            let is_last = Some(at) == last;
            let tied = if is_last { tied } else { key };
            let reads_the_last =
                |read: Option<&Predicate>| read.is_some_and(|read| !reads_only(read, alias, tied));
            if clauses.iter().any(|clause| {
                !(is_last && clause.asks_each) && reads_the_last(clause.predicate.as_ref())
            }) {
                continue;
            }
            let holds_events = |step: &usize| {
                let and = self.states[*step].and_config.as_ref();
                let options = || and.into_iter().flat_map(|and| and.options());
                options().any(|(_, option)| !option.sibling_refs.is_empty())
                    && !options().any(|(_, option)| reads_the_last(option.predicate.as_ref()))
            };
            let steps = self.steps_after(at).into_iter();
            for and in steps.filter(holds_events).collect::<Vec<_>>() {
                self.states[and].closure = Some(at);
            }
        }
    }
}

/// The closure that goes on in `run`, at an `and` that only holds events. `None` too once an
/// event has come that an absence between the two forbids: what can still begin the `and` came
/// before it ([`AndState::before_forbidden`]).
pub(crate) fn open_closure<'n>(nfa: &'n Nfa, run: &Run) -> Option<&'n State> {
    let closure = nfa.states[run.current_state].closure?;
    let and = run.and_state.as_deref()?;
    let over = and.closure_is_over || !and.only_holds() || and.before_forbidden.is_some();
    (!over).then(|| &nfa.states[closure])
}

/// Say of `run`, back from a snapshot, what the closure that goes on beside its `and` had taken
/// as each event that waits was read, where the snapshot does not: all that it has.
pub(crate) fn resume_beside_the_closure(nfa: &Nfa, run: &mut Run) {
    let Some(closure) = open_closure(nfa, run) else {
        return;
    };
    let had = had_taken(closure, run).filter(|_| is_right_before(closure, run, 0));
    let Some(and) = run.and_state.as_deref_mut() else {
        return;
    };
    // A run that has taken no event in the closure came by another way.
    and.closure_is_over = had.is_none();
    for waiting in &mut and.waiting {
        waiting.had_taken = waiting.had_taken.take().or_else(|| had.clone());
    }
}

/// Events of the closure `alias` have been let go, and each that still waits is to find an
/// `and` of its own. What waits in the `and` of `run` and came before them all is for none of
/// them: it leaves, and the `and` takes nothing stamped before the first of them
/// ([`AndState::after`]). Where nothing is left there, a closure that goes on has the run back.
/// A run in an alternative of an `or` stays at its `and`, where the closure goes on: the `and`
/// takes nothing until an event of the closure waits again.
pub(crate) fn wait_from_the_first(nfa: &Nfa, run: &mut Run, alias: &str) {
    let goes_on = open_closure(nfa, run).filter(|_| run.or_families.is_empty());
    let under_event_time = run.event_time_started_at.is_some();
    let by_time = |event: &Event| under_event_time && !event.time_unreadable();
    let and = run.and_state.as_deref_mut();
    let Some((and, taken)) = and.zip(run.kleene_capture.as_deref_mut()) else {
        return;
    };
    let first = taken.first_waiting(alias);
    let is_for_none = |its: &WaitingEvent| {
        let (event, by_time) = (&its.event, by_time(&its.event));
        let had = its.had_taken.as_ref();
        let end = End {
            event,
            by_time,
            had,
        };
        first.is_none_or(|(place, first)| !end.comes_after(place, first))
    };
    while let Some(at) = and.waiting.iter().position(is_for_none) {
        and.leaves(at, false);
    }
    if let Some((_, first)) = first.filter(|(_, first)| by_time(first)) {
        and.after = and.after.max(Some(first.timestamp));
    }
    // The absence before the `and` had not ended for them as an event came that it forbids.
    if and.before_forbidden == Some(0) {
        taken.let_the_others_go(alias, &[]);
    }
    if let Some(closure) = goes_on.filter(|_| and.waiting.is_empty()) {
        run.current_state = closure.id;
        run.and_state = None;
    }
}

/// Whether `run` took its last event in `closure`, but for those that `in_and` operands have.
fn is_right_before(closure: &State, run: &Run, in_and: usize) -> bool {
    let last = run.stack.iter().rev().nth(in_and);
    let taken = run.kleene_capture.as_deref();
    last.zip(taken).is_some_and(|(last, taken)| {
        last.alias == closure.alias
            && (taken.place_of(closure.alias.as_deref(), &last.event)).is_some()
    })
}

/// Whether `event` is stamped before the last event that `run` took, in the order that its
/// closure takes them ([`Run::hides`]).
pub(crate) fn comes_too_late(run: &Run, event: &Event) -> bool {
    in_time(run, event) && (run.latest_event_time).is_some_and(|last| event.timestamp < last)
}

/// Whether the time of `event` says when it came: under event time, where it was read.
pub(crate) fn in_time(run: &Run, event: &Event) -> bool {
    run.event_time_started_at.is_some() && !event.time_unreadable()
}

/// What `closure` has taken in `run`, as an event comes that the `and` after it holds.
pub(crate) fn had_taken(closure: &State, run: &Run) -> Option<HadTaken> {
    let alias = closure.alias.as_deref()?;
    let taken = run.kleene_capture.as_deref()?;
    let past = taken.past(alias);
    Some(HadTaken {
        count: taken.len_of(alias) + past,
        past: run.captured.get(alias).filter(|_| past > 0).cloned(),
    })
}

impl Run {
    /// What the closure right before its `and` had taken as each event that waits there was
    /// read, for the first of them, those that others of the closure came after: it had taken
    /// all that it has as the rest were.
    #[doc(hidden)]
    pub fn had_taken(&self) -> impl Iterator<Item = &HadTaken> {
        let and = self.and_state.as_deref();
        let before = and.and_then(|and| self.stack.iter().rev().nth(and.how_many_matched()));
        let alias = before.and_then(|entry| entry.alias.as_deref());
        let taken = self.kleene_capture.as_deref().zip(alias);
        let all = taken.map_or(0, |(taken, alias)| taken.len_of(alias) + taken.past(alias));
        let waiting = and.into_iter().flat_map(|and| &and.waiting);
        let had = waiting.map_while(|waiting| waiting.had_taken.as_ref());
        had.take_while(move |had| had.count < all)
    }
}

/// What has left a closure, in the order that it took them.
pub(crate) struct Left {
    /// The events that it listed.
    pub(crate) events: Vec<SharedEvent>,
    /// The place of the first of them in its list.
    pub(crate) first: u32,
    /// How many came past its list, which nothing holds.
    pub(crate) past: u32,
    /// Whether something can come of the run: where the events of the closure each wait for
    /// their own, one of those that it still has waits.
    pub(crate) goes_on: bool,
}

/// An operand of the `and` at `and_id` has taken `event`, which ends the stack: the closure
/// before the `and` holds what came before it. `had`: what the closure had taken as the event
/// was read, where it waited. Returns what has left the closure, `None` when nothing has.
pub(crate) fn end_closure_at(
    nfa: &Nfa,
    and_id: usize,
    run: &mut Run,
    and_state: &AndState,
    event: &SharedEvent,
    had: Option<&HadTaken>,
) -> Option<Left> {
    let closure = &nfa.states[nfa.states[and_id].closure?];
    let in_and = and_state.how_many_matched();
    let alias = closure.alias.as_deref().unwrap_or_default();
    if !is_right_before(closure, run, in_and) {
        return None;
    }
    // An operand can take the alias of the closure again.
    let of_the_and = &run.stack[run.stack.len() - in_and..];
    let is_named = of_the_and.iter().all(|entry| entry.alias != closure.alias);
    let end = End {
        event,
        by_time: in_time(run, event),
        had,
    };
    let taken = run.kleene_capture.as_deref_mut()?;
    let last = run.captured.get(alias).filter(|_| is_named);
    let past = taken.past(alias);
    let leaves = end.leaves(taken.listed(alias), past, last, and_state)?;
    taken.leave_out(alias, leaves.listed, leaves.still_past);
    let first = taken.len_of(alias);
    let last = leaves.last.or_else(|| taken.last_waiting(alias).cloned());
    let named = run.captured.get_mut(alias).filter(|_| is_named);
    if let Some((named, last)) = named.zip(last) {
        *named = last;
    }
    let before = run.stack.len() - in_and;
    let entries = run.stack.drain(before - leaves.listed..before);
    let events = entries.map(|entry| entry.event).collect();
    run.read_its_latest_time();
    let waited = nfa.waited_in(run);
    Some(Left {
        events,
        first,
        past: past - leaves.still_past,
        goes_on: waited.is_none_or(|waited| waited.one_waits(run)),
    })
}

/// Where a closure ends: at `event`, which an operand of the `and` after it takes.
struct End<'a> {
    event: &'a SharedEvent,
    /// Whether the time of the event says when it came.
    by_time: bool,
    /// What the closure had taken as the event was read, where it waited.
    had: Option<&'a HadTaken>,
}

/// What leaves a closure that has ended.
struct Leaves {
    /// How many of the events that it lists, the last ones.
    listed: usize,
    /// How many it still has past its list.
    still_past: u32,
    /// The last of these, where it is known.
    last: Option<SharedEvent>,
}

impl End<'_> {
    /// Whether it comes after `its`, the event that the closure took at `place`: by their times,
    /// and at one time as they were read.
    fn comes_after(&self, place: u32, its: &Event) -> bool {
        if self.by_time && !its.time_unreadable() && its.timestamp != self.event.timestamp {
            its.timestamp < self.event.timestamp
        } else {
            self.had.is_none_or(|had| place < had.count)
        }
    }

    /// What leaves a closure that lists `listed` and took `past` events more, `last` being the
    /// last of them. `None` when nothing does.
    ///
    /// Of the events past the list, that one alone is known. Where it leaves, those stay that
    /// the closure had taken as the event was read, or, for one that comes late, as the last
    /// of those that wait and came before it was.
    fn leaves(
        &self,
        listed: &[SharedEvent],
        past: u32,
        last: Option<&SharedEvent>,
        and_state: &AndState,
    ) -> Option<Leaves> {
        let count = listed.len() as u32;
        let from_the_last = (0..count).zip(listed).rev();
        let after = from_the_last.take_while(|(place, its)| !self.comes_after(*place, its));
        let after = after.count();
        if after > 0 {
            return Some(Leaves {
                listed: after,
                still_past: 0,
                last: None,
            });
        }
        if past == 0 || last.is_none_or(|last| self.comes_after(count + past - 1, last)) {
            return None;
        }
        let waiting = &and_state.waiting;
        let came_before = |its: &&WaitingEvent| its.event.timestamp <= self.event.timestamp;
        let before = || waiting.iter().rev().find(came_before).or(waiting.first());
        let had = self.had.or_else(|| before()?.had_taken.as_ref());
        let still_past = had.map_or(0, |had| had.count.saturating_sub(count));
        Some(Leaves {
            listed: 0,
            still_past: still_past.min(past - 1),
            last: had.and_then(|had| had.past.clone()),
        })
    }
}
