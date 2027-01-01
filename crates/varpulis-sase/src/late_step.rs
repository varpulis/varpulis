//! A step read late, after a closure that has gone on without it.
//!
//! In `A -> all B -> C`, the log of `C` can come behind that of `B`: as a `C` is read, the
//! closure has taken `B`s stamped after it, and the run hides it ([`Run::hides`]). The run is
//! offered it as it was at that time, without them ([`back_to_its_time`]): a step that takes it
//! ends the closure there, as where the events are read in time order. A run that stays in its
//! closure, or a copy of it that does, has them back ([`TakenAfter::goes_on`]).
//!
//! A step that is to take the next event hides it still: none knows what was read between the
//! last event that stays and it. So does a closure that is over, and so does a trend.

use super::advance::{a_step_could_take, waits_at, Fork, Waiting};
use super::each::note_cut;
use super::event_parts::EventParts;
use super::nfa::{Nfa, State};
use super::open_closure::{open_closure, take_out_after, Later};
use super::run::Run;
use super::types::SharedEvent;
use crate::ExprEvaluator;

/// What a closure took after an event read late, which a step after it takes.
pub(crate) struct TakenAfter<'n> {
    closure: &'n State,
    later: Later,
}

/// Have `run`, which hides `event` ([`Run::hides`]), as it was at the time of `event`, where a
/// step after its closure takes it then: what the closure took later has left, and the run hides
/// the event no more. The closure is the one where the run is, or that goes on beside its `and`.
/// `None`, and the run is as it was, where no step takes the event.
#[inline(never)]
pub(crate) fn back_to_its_time<'n>(
    nfa: &'n Nfa,
    run: &mut Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> Option<TakenAfter<'n>> {
    let at = &nfa.states[run.current_state];
    let closure = if at.self_loop {
        at
    } else {
        open_closure(nfa, run)?
    };
    if closure.is_greedy || at.strict || !a_step_awaits(nfa, run, closure, event) {
        return None;
    }
    let later = take_out_after(closure, run, event)?;
    if !a_step_could_take(nfa, run, event, evaluator, parts) {
        later.give_back(closure, run);
        return None;
    }
    if later.unsure {
        note_cut();
    }
    Some(TakenAfter { closure, later })
}

/// Whether a step after `closure` is for the type of `event`, for `run`, which has taken none of
/// them yet.
fn a_step_awaits(nfa: &Nfa, run: &Run, closure: &State, event: &SharedEvent) -> bool {
    let mut awaits = false;
    waits_at(nfa, run, &event.event_type, &mut |waiting| {
        awaits |= match waiting {
            Waiting::Step(step) => step != closure.id,
            Waiting::Option(..) => true,
            Waiting::Absence(_) | Waiting::Until(_) => false,
        };
    });
    awaits
}

impl TakenAfter<'_> {
    /// `run` has been offered the event, and `copies` are those made of it then: each that is
    /// in the closure still has what left it back.
    pub(crate) fn goes_on(&self, nfa: &Nfa, run: &mut Run, copies: &mut [Fork]) {
        let copies = copies.iter_mut().map(|copy| &mut copy.run);
        for run in std::iter::once(run).chain(copies) {
            if self.is_in_it(nfa, run) {
                self.later.give_back(self.closure, run);
            }
        }
    }

    /// Whether `run` is in the closure, or at an `and` beside which the closure goes on.
    fn is_in_it(&self, nfa: &Nfa, run: &Run) -> bool {
        run.current_state == self.closure.id
            || open_closure(nfa, run).is_some_and(|open| open.id == self.closure.id)
    }
}
