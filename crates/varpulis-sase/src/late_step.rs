//! A step read late, after a closure that has gone on without it.
//!
//! In `A -> all B -> C`, the log of `C` can come behind that of `B`: as a `C` is read, the
//! closure has taken `B`s stamped after it, and the run hides it ([`Run::hides`]). The run is
//! offered it as it was at that time, without them ([`back_to_its_time`]): a step that takes it
//! ends the closure there, as where the events are read in time order. A run that stays in its
//! closure, or a copy of it that does, has them back ([`TakenAfter::goes_on`]).
//!
//! Not every step does ([`Nfa::let_steps_end_late`]), and a closure that is over hides it still.

use super::advance::{a_step_could_take, Fork};
use super::each::note_cut;
use super::event_parts::EventParts;
use super::nfa::{Nfa, State};
use super::open_closure::{open_closure, take_out_after, Later};
use super::run::Run;
use super::types::SharedEvent;
use crate::ExprEvaluator;

impl Nfa {
    /// Say what ends each closure at its own time where it is read late ([`State::late_ends`]).
    pub(crate) fn let_steps_end_late(&mut self) {
        for at in 0..self.states.len() {
            self.states[at].late_ends = self.late_ends_of(at).unwrap_or_default();
        }
    }

    /// The types of the steps right after the closure at `at`, whose events end it late.
    ///
    /// None do at a trend. Nor do they before a step that is to take the next event: none knows
    /// what was read between the last event that stays and it. Nor where the pattern reads the
    /// type of the closure again past these steps, to take it, to forbid it or to end another
    /// closure: the events that leave would be for it, and they are not read again.
    fn late_ends_of(&self, at: usize) -> Option<Box<[String]>> {
        let closure = &self.states[at];
        let own = closure.event_type.as_deref()?;
        if !closure.self_loop || closure.is_greedy || closure.strict {
            return None;
        }
        let steps = self.steps_after(at);
        if self.reads_past(&steps, own) {
            return None;
        }
        let types = steps.iter().flat_map(|&step| self.states[step].takes());
        Some(types.map(str::to_string).collect())
    }

    /// Whether the pattern reads events of type `ty` once one of `steps` has taken its first:
    /// in another operand, where that step is an `and`.
    fn reads_past(&self, steps: &[usize], ty: &str) -> bool {
        let mut from = steps.to_vec();
        let mut past = Vec::new();
        while let Some(at) = from.pop() {
            for next in self.states[at].leads_to() {
                if !past.contains(&next) {
                    past.push(next);
                    from.push(next);
                }
            }
        }
        let reads = |&at: &usize| {
            let state = &self.states[at];
            let another = past.contains(&at) || state.and_config.is_some();
            state.ends_at_type(ty) || (another && state.reads_type(ty))
        };
        steps.iter().chain(&past).any(reads)
    }
}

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
    if !closure.late_ends.iter().any(|ty| *ty == *event.event_type) {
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
