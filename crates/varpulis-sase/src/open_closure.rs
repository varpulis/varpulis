//! A closure that goes on beside the `and` after it.
//!
//! In `all B -> (E as e and D where v == e.v)`, a D that comes before an E waits for it: no
//! operand has taken it, so the `and` has not begun and the closure is not over. The run is at
//! the `and` from the first event that waits there, and the closure takes its events there too,
//! for as long as the `and` only holds events ([`open_closure`]). The `and` makes of each event
//! what it would without the closure: one that fits an operand to come waits there as well.
//!
//! The closure holds the events that came before the first of those that the operands have.
//! One that waited came before some of the closure's: each time an operand takes an event, the
//! closure ends there ([`end_closure_at`]).
//!
//! An event read late can come before some of those that a closure took, wherever the run is in
//! it ([`later_than`]). They leave ([`take_out`]) where it is the one that ends the closure
//! ([`ends_late`]).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use varpulis_core::validate::match_conditions::Tied;
use varpulis_core::Event;

use super::and_op::{AndState, WaitingEvent};
use super::each::note_cut;
use super::event_parts::EventParts;
use super::nfa::{Nfa, State};
use super::run::Run;
use super::run_index::reads_only;
use super::types::{GlobalNegation, Predicate, SharedEvent, StackEntry};
use crate::ExprEvaluator;

/// What a closure had taken as an event was read.
#[derive(Debug, Clone)]
pub struct HadTaken {
    /// How many events, those past its list among them.
    pub count: u32,
    /// The last of them, where it is past the list, which does not hold it.
    pub past: Option<SharedEvent>,
}

impl Nfa {
    /// The fields that have one value in the events of the closure at `at`: those of `tied` in
    /// the pattern's last closure, those of `key` in any.
    pub(crate) fn tied_at<'t>(&self, at: usize, key: &'t Tied, tied: &'t Tied) -> &'t Tied {
        if self.states.iter().rposition(State::is_closure) == Some(at) {
            tied
        } else {
            key
        }
    }

    /// Say which closure goes on while the `and` right after it only holds events
    /// ([`State::closure`]). Only an `and` with an operand that reads a sibling holds any.
    ///
    /// A trend does not, nor a closure that the first event it does not take ends: an event
    /// that waits ends them. Nor does a closure whose events can each have another answer to
    /// what is asked of them before the `and` is over, by an operand, by an absence between the
    /// two or by a `.not()`: which of them it holds is known once the `and` has begun. `tied`
    /// are the fields that have one value in the events of the pattern's last closure, and
    /// `key` those that do in the events of any.
    pub(crate) fn leave_closures_open(
        &mut self,
        key: &Tied,
        tied: &Tied,
        clauses: &[GlobalNegation],
    ) {
        for state in &mut self.states {
            state.closure = None;
        }
        for at in 0..self.states.len() {
            let closure = &self.states[at];
            let ends_at_once = closure.is_greedy || closure.unbroken || closure.strict;
            let Some(alias) = closure.alias.as_deref() else {
                continue;
            };
            if !closure.is_closure() || ends_at_once {
                continue;
            }
            let tied = self.tied_at(at, key, tied);
            let asks_each =
                |read: Option<&Predicate>| read.is_some_and(|read| !reads_only(read, alias, tied));
            if clauses
                .iter()
                .any(|clause| asks_each(clause.predicate.as_ref()))
            {
                continue;
            }
            let goes_on = |step: &usize| {
                let and = self.states[*step].and_config.as_ref();
                let options = || and.into_iter().flat_map(|and| and.options());
                // The states come in the order of the pattern.
                let absences = self.states[at..*step].iter();
                let mut absences = absences.filter_map(|state| state.negation_info.as_ref());
                options().any(|(_, option)| !option.sibling_refs.is_empty())
                    && !options().any(|(_, option)| asks_each(option.predicate.as_ref()))
                    && !absences.any(|absence| asks_each(absence.predicate.as_ref()))
            };
            let steps = self.steps_after(at).into_iter();
            for and in steps.filter(goes_on).collect::<Vec<_>>() {
                self.states[and].closure = Some(at);
            }
        }
    }
}

/// The closure that goes on in `run`, at an `and` that only holds events.
pub(crate) fn open_closure<'n>(nfa: &'n Nfa, run: &Run) -> Option<&'n State> {
    let closure = &nfa.states[nfa.states[run.current_state].closure?];
    let and = run.and_state.as_deref()?;
    if !and.only_holds() || and.closure_is_over {
        return None;
    }
    // A run back from a snapshot of another program may not have gone through it.
    let taken = run.kleene_capture.as_deref()?;
    taken.lists(closure.alias.as_deref()?).then_some(closure)
}

/// Say of `run`, back from a snapshot, what the closure that goes on beside its `and` had taken
/// as each event that waits was read, where the snapshot does not: all that it has.
pub(crate) fn resume_beside_the_closure(nfa: &Nfa, run: &mut Run) {
    let Some(had) = open_closure(nfa, run).and_then(|closure| had_taken(closure, run)) else {
        return;
    };
    let waiting = run.and_state.iter_mut().flat_map(|and| &mut and.waiting);
    for waiting in waiting.filter(|waiting| waiting.had_taken.is_none()) {
        waiting.had_taken = Some(had.clone());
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
fn in_time(run: &Run, event: &Event) -> bool {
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
    /// How many events the closure right before its `and` has taken: none where the run took
    /// the last before the `and` in another step.
    fn taken_right_before(&self) -> u32 {
        let and = self.and_state.as_deref();
        let before = and.and_then(|and| self.stack.iter().rev().nth(and.how_many_matched()));
        let alias = before.and_then(|entry| entry.alias.as_deref());
        let taken = self.kleene_capture.as_deref().zip(alias);
        taken.map_or(0, |(taken, alias)| taken.len_of(alias) + taken.past(alias))
    }

    /// What the closure right before its `and` had taken as each event that waits there was
    /// read, or by the time of one read late: for the first of them, up to the last that others
    /// of the closure came after. It had taken all that it has as the rest were read, and as
    /// those of the first that it ended before. Each is a [`HadTaken`], its event lent.
    #[doc(hidden)]
    pub fn had_taken(&self) -> impl Iterator<Item = (u32, Option<&SharedEvent>)> {
        let all = self.taken_right_before();
        let waiting = self.and_state.iter().flat_map(|and| &and.waiting);
        let had = waiting.map_while(|waiting| waiting.had_taken.as_ref());
        let had: Vec<&HadTaken> = had.collect();
        // One read late had seen less than those that waited before it.
        let last = had.iter().rposition(|had| had.count < all);
        let first = had.into_iter().take(last.map_or(0, |last| last + 1));
        first.map(move |had| {
            let past = had.past.as_ref();
            (had.count.min(all), past.filter(|_| had.count <= all))
        })
    }

    /// Whether the closure right before its `and` is over while the `and` only holds events
    /// ([`AndState::closure_is_over`]).
    #[doc(hidden)]
    pub fn closure_is_over(&self) -> bool {
        let and = self.and_state.as_deref();
        and.is_some_and(|and| and.closure_is_over && and.only_holds())
            && self.taken_right_before() > 0
    }
}

/// An operand of the `and` after `closure` has taken `event`, which ends the stack: the closure
/// holds what came before it. `had`: what the closure had taken as the event was read, where it
/// waited.
#[inline(never)]
pub(crate) fn end_closure_at(
    closure: &State,
    run: &mut Run,
    and_state: &AndState,
    event: &SharedEvent,
    had: Option<&HadTaken>,
) {
    let in_and = and_state.how_many_matched();
    let alias = closure.alias.as_deref().unwrap_or_default();
    if !is_right_before(closure, run, in_and) {
        return;
    }
    // An operand can take the alias of the closure again.
    let of_the_and = &run.stack[run.stack.len() - in_and..];
    let is_named = of_the_and.iter().all(|entry| entry.alias != closure.alias);
    let end = End {
        event,
        by_time: in_time(run, event),
        had,
    };
    let Some(taken) = run.kleene_capture.as_deref_mut() else {
        return;
    };
    let last = run.captured.get(alias).filter(|_| is_named);
    let left = end.leaves(taken.listed(alias), taken.past(alias), last, and_state);
    let Some(leaves) = left else {
        return;
    };
    taken.leave_out(alias, leaves.listed, leaves.still_past);
    if leaves.unsure {
        note_cut();
    }
    let last = leaves.last.or_else(|| taken.last_waiting(alias).cloned());
    let named = run.captured.get_mut(alias).filter(|_| is_named);
    if let Some((named, last)) = named.zip(last) {
        *named = last;
    }
    let before = run.stack.len() - in_and;
    run.stack.drain(before - leaves.listed..before);
    run.read_its_latest_time();
}

/// What has left a closure for an event read late ([`take_out`]).
pub(crate) struct Later {
    /// Those that it listed, in the order that it took them.
    events: Vec<StackEntry>,
    /// The places of those that waited no more, among these.
    gone: Vec<u32>,
    /// How many of those past its list.
    past: u32,
    /// The one that its alias named, the last that it took.
    named: Option<SharedEvent>,
    /// The time of the latest event that the run had taken.
    latest: Option<DateTime<Utc>>,
    /// The bound of its `and` ([`AndState::after`]).
    bound: Option<DateTime<Utc>>,
}

impl Later {
    /// `run` has not taken the event: it is as it was before they left `closure`.
    pub(crate) fn undo(&self, closure: &State, run: &mut Run) {
        self.give_back(closure, run);
        if let Some(and) = run.and_state.as_deref_mut() {
            and.after = self.bound;
        }
    }

    /// `run` has them back in `closure`, which goes on past the event. So has a copy made of it
    /// since. Its `and` still takes what comes before them, which ends the closure there
    /// ([`end_closure_at`]).
    pub(crate) fn give_back(&self, closure: &State, run: &mut Run) {
        let alias = closure.alias.as_deref();
        if let Some(taken) = run.kleene_capture.as_deref_mut() {
            let stay = alias.map_or(0, |alias| taken.len_of(alias));
            let events = self.events.iter().map(|entry| Arc::clone(&entry.event));
            taken.put_back(alias, events, self.past);
            let gone: Vec<u32> = self.gone.iter().map(|place| stay + place).collect();
            taken.put_back_gone(alias, &gone);
        }
        run.stack.extend_from_slice(&self.events);
        let named = alias.and_then(|alias| run.captured.get_mut(alias));
        if let Some((named, was)) = named.zip(self.named.as_ref()) {
            *named = Arc::clone(was);
        }
        run.latest_event_time = self.latest;
    }
}

/// What `closure` took after `event`, which is read late, in `run`, which is in the closure or at
/// the `and` beside which it goes on: what leaves it where the event ends it, and the last event
/// that stays ([`Leaves::last`]). `None` where nothing leaves, or where the run had not come to
/// the closure by then: nothing would stay, or `event` comes before what the run took until the
/// closure.
pub(crate) fn later_than(closure: &State, run: &Run, event: &SharedEvent) -> Option<Leaves> {
    let end = End {
        event,
        by_time: in_time(run, event),
        had: None,
    };
    let alias = closure.alias.as_deref()?;
    let taken = run.kleene_capture.as_deref()?;
    if !is_right_before(closure, run, 0) {
        return None;
    }
    let (listed, past) = (taken.listed(alias), taken.past(alias));
    let count = listed.len();
    let mut before = run.stack.iter().take(run.stack.len().checked_sub(count)?);
    if !before.all(|entry| end.comes_after(0, &entry.event)) {
        return None;
    }
    // Those after one that leaves came after it, whatever their times say.
    let mut places = (0..).zip(listed);
    let stay = places.position(|(place, its)| !end.comes_after(place, its));
    let mut leaves = match stay {
        Some(0) => return None,
        Some(stay) => Leaves {
            listed: count - stay,
            still_past: 0,
            last: None,
            unsure: false,
        },
        None => {
            let and = run.and_state.as_deref();
            let waiting = and.map_or(&[][..], |and| &and.waiting);
            end.leaves_past(count as u32, past, run.captured.get(alias), waiting)?
        }
    };
    let stay = count - leaves.listed;
    (leaves.last).get_or_insert_with(|| Arc::clone(&listed[stay - 1]));
    Some(leaves)
}

/// `leaves` leaves `closure` ([`later_than`]): `run` is as it was at the time of the event read
/// late, and the alias of the closure names the last that stays.
pub(crate) fn take_out(closure: &State, run: &mut Run, leaves: Leaves) -> Option<Later> {
    let alias = closure.alias.as_deref()?;
    let taken = run.kleene_capture.as_deref_mut()?;
    let stay = taken.listed(alias).len() - leaves.listed;
    let past = taken.past(alias) - leaves.still_past;
    let gone = taken.gone(Some(alias)).iter();
    let gone = gone.filter_map(|place| place.checked_sub(stay as u32));
    let gone = gone.collect();
    taken.leave_out(alias, leaves.listed, leaves.still_past);
    let named = run.captured.get_mut(alias).zip(leaves.last);
    let named = named.map(|(named, last)| std::mem::replace(named, last));
    let events = run.stack.split_off(run.stack.len() - leaves.listed);
    let latest = run.latest_event_time;
    run.read_its_latest_time();
    let bound = run.and_state.as_deref().and_then(|and| and.after);
    if let Some(and) = run.and_state.as_deref_mut() {
        // The `and` takes what comes after the last that stays, and hides no more than that.
        and.after = bound.min(run.latest_event_time);
    }
    Some(Later {
        events,
        gone,
        past,
        named,
        latest,
        bound,
    })
}

/// The answer of `run` to `question`, where the alias of `closure` names `event`.
pub(crate) fn ask_with<R>(
    closure: &State,
    run: &mut Run,
    event: SharedEvent,
    question: impl FnOnce(&Run) -> R,
) -> R {
    let alias = closure.alias.as_deref().unwrap_or_default();
    let named = run.captured.get_mut(alias);
    let was = named.map(|named| std::mem::replace(named, event));
    let answer = question(run);
    if let Some((named, was)) = run.captured.get_mut(alias).zip(was) {
        *named = was;
    }
    answer
}

/// Whether `event`, which `run` hides ([`Run::hides`]), ends the closure where the run is, or
/// that goes on beside its `and`, at its own time: the closure has such an event for its end
/// ([`State::until`]), and had taken one by then. What it took after has left it, and the run
/// hides the event no more: it goes on as where the event was read in time.
///
/// A closure that is over by then has no other end.
#[inline(never)]
pub(crate) fn ends_late(
    nfa: &Nfa,
    run: &mut Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    let at = &nfa.states[run.current_state];
    let closure = if at.self_loop {
        Some(at)
    } else {
        open_closure(nfa, run)
    };
    let Some(closure) = closure.filter(|closure| closure.ends_at_type(&event.event_type)) else {
        return false;
    };
    let Some(leaves) = later_than(closure, run, event) else {
        return false;
    };
    let ends = |run: &Run| closure.ends_at(event, &run.captured, evaluator, parts, true);
    let ends = match &leaves.last {
        Some(last) => ask_with(closure, run, Arc::clone(last), ends),
        None => ends(run),
    };
    // What its condition read of the closure was the last event that is known. And what leaves
    // can be in no run.
    let unsure = leaves.unsure && (ends || closure.end_reads_it());
    if unsure || (ends && closure.end_loses_the_later()) {
        note_cut();
    }
    ends && take_out(closure, run, leaves).is_some()
}

/// Where a closure ends: at `event`, which an operand of the `and` after it takes, or which is
/// read late.
struct End<'a> {
    event: &'a SharedEvent,
    /// Whether the time of the event says when it came.
    by_time: bool,
    /// What the closure had taken as the event was read, where it waited.
    had: Option<&'a HadTaken>,
}

/// What leaves a closure that has ended.
pub(crate) struct Leaves {
    /// How many of the events that it lists, the last ones.
    pub(crate) listed: usize,
    /// How many it still has past its list, at the most where `unsure`.
    still_past: u32,
    /// The last of these, where it is known. For an event read late, the last that stays, listed
    /// or not ([`later_than`]).
    pub(crate) last: Option<SharedEvent>,
    /// Whether others of them can have come after the event: of those past its list a closure
    /// knows the last alone, and none here says which was the last before it.
    pub(crate) unsure: bool,
}

impl Leaves {
    /// The event of `closure` that a step after it reads in `run` once they have left, for an
    /// event read late: the last that stays or, where some of these wait no more, the last listed
    /// that waits ([`Waited::name_the_last`]). `None` where none does.
    ///
    /// [`Waited::name_the_last`]: super::each::Waited::name_the_last
    pub(crate) fn last_for_a_step(&self, closure: &State, run: &Run) -> Option<SharedEvent> {
        let alias = closure.alias.as_deref()?;
        let taken = run.kleene_capture.as_deref()?;
        let listed = taken.listed(alias);
        let stay = listed.len() - self.listed;
        let gone = taken.gone(Some(alias));
        if gone.iter().all(|&place| place as usize >= stay) {
            return self.last.clone();
        }
        let waits = |place: &usize| !gone.contains(&(*place as u32));
        let last = (0..stay).rev().find(waits)?;
        Some(Arc::clone(&listed[last]))
    }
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
    /// Of the events past the list, that one alone is known, and those that were the last as an
    /// event that waits was read. Where it leaves, those stay that the closure had taken as the
    /// event was read. One that did not wait comes late, behind the last: the others stay.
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
                unsure: false,
            });
        }
        self.leaves_past(count, past, last, &and_state.waiting)
    }

    /// What leaves of the `past` events that the closure took past the `count` that it lists,
    /// which all stay: as [`Self::leaves`]. `waiting`: what waits in the `and` after it.
    fn leaves_past(
        &self,
        count: u32,
        past: u32,
        last: Option<&SharedEvent>,
        waiting: &[WaitingEvent],
    ) -> Option<Leaves> {
        if past == 0 || last.is_none_or(|last| self.comes_after(count + past - 1, last)) {
            return None;
        }
        let known = waiting.iter().filter_map(|its| its.had_taken.as_ref());
        let known = known.chain(self.had).filter(|had| {
            let last = had.past.as_ref();
            last.is_some_and(|last| self.comes_after(had.count - 1, last))
        });
        let known = known.max_by_key(|had| had.count);
        let most = past - 1;
        let still_past = self
            .had
            .map_or(most, |had| most.min(had.count.saturating_sub(count)));
        Some(Leaves {
            listed: 0,
            still_past,
            last: known.and_then(|had| had.past.clone()),
            unsure: still_past > 0 && known.is_none_or(|had| had.count < count + still_past),
        })
    }
}
