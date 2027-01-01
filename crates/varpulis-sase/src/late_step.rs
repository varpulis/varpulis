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
use super::each::{note_cut, Asks};
use super::event_parts::EventParts;
use super::nfa::{LateStep, Nfa, State};
use super::open_closure::{open_closure, take_out_after, Later};
use super::predicate::predicate_references_alias;
use super::run::Run;
use super::types::SharedEvent;
use crate::ExprEvaluator;

impl Nfa {
    /// Say what an event of each step after a closure does where it is read late
    /// ([`State::late_steps`]).
    ///
    /// `once`: an event that a run has taken opens none, as under `.stnm()`. Where one of the
    /// closure's type could, what leaves the closure is in no run: no step ends it late, and the
    /// event of its `until` counts where it does ([`State::end_loses_the_later`]).
    pub(crate) fn let_steps_end_late(&mut self, once: bool) {
        for at in 0..self.states.len() {
            let own = self.states[at].event_type.as_deref();
            let opens = own.is_some_and(|own| self.opens_on(own));
            let loses = opens && (once || self.is_kleene_final_from_start());
            let steps = self.late_steps_of(at, loses);
            let closure = &mut self.states[at];
            closure.late_steps = steps.unwrap_or_default();
            if let Some(until) = closure.until.as_deref_mut() {
                until.loses_the_later = loses;
            }
        }
    }

    /// The events of the steps right after the closure at `at`.
    ///
    /// None ends a trend, nor a closure that loses what leaves it (`loses`). Nor does that of a
    /// step that is to take the next event: none knows what was read between the last event that
    /// stays and it. Nor where the pattern reads the type of the closure again past these steps,
    /// to take it, to forbid it or to end another closure: the events that leave would be for
    /// it, and they are not read again.
    fn late_steps_of(&self, at: usize, loses: bool) -> Option<Box<[LateStep]>> {
        let closure = &self.states[at];
        let own = closure
            .event_type
            .as_deref()
            .filter(|_| closure.self_loop)?;
        let alias = closure.alias.as_deref()?;
        let after = self.steps_after(at);
        let hides = loses || closure.is_greedy || closure.strict || self.reads_past(&after, own);
        let steps = after.iter().flat_map(|&step| {
            let step = &self.states[step];
            // One that asks each event of the closure reads those that it lists.
            let reads = |of: &_| step.asks != Asks::Each && predicate_references_alias(of, alias);
            step.takes_where().map(move |(ty, condition)| LateStep {
                event_type: ty.to_string(),
                ends_it: !hides,
                reads_it: condition.is_some_and(reads),
            })
        });
        Some(steps.collect())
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
/// `None`, and the run is as it was, where no step takes the event, or where it stays hidden
/// ([`LateStep::ends_it`]): `hidden` then says whether one would have taken it.
#[inline(never)]
pub(crate) fn back_to_its_time<'n>(
    nfa: &'n Nfa,
    run: &mut Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    hidden: &mut bool,
) -> Option<TakenAfter<'n>> {
    let at = &nfa.states[run.current_state];
    let closure = if at.self_loop {
        at
    } else {
        open_closure(nfa, run)?
    };
    let steps = closure.late_steps.iter();
    let mut steps = steps.filter(|step| *step.event_type == *event.event_type);
    let step = steps.next()?;
    if !step.ends_it && *hidden {
        return None;
    }
    let later = take_out_after(closure, run, event)?;
    let takes = a_step_could_take(nfa, run, event, evaluator, parts);
    // What a step read of the closure was the last event that is known.
    let unsure = later.unsure && (takes || step.reads_it || steps.any(|step| step.reads_it));
    if !step.ends_it {
        *hidden = takes || unsure;
    } else if unsure {
        note_cut();
    }
    if takes && step.ends_it {
        return Some(TakenAfter { closure, later });
    }
    later.undo(closure, run);
    None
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
