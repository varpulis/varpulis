//! A step read late, after a closure that has gone on without it.
//!
//! In `A -> all B -> C`, the log of `C` can come behind that of `B`: as a `C` is read, the
//! closure has taken `B`s stamped after it, and the run hides it ([`Run::hides`]). The run is
//! offered it as it was at that time, without them ([`back_to_its_time`]): a step that takes it
//! ends the closure there, as where the events are read in time order. A run that stays in its
//! closure, or a copy of it that does, has them back ([`TakenAfter::goes_on`]).
//!
//! What was read meanwhile is not read again. A step does not end the closure late where the
//! pattern has made, or would make, something of it ([`Nfa::misses_what_came_between`]), and a
//! closure that is over hides it still.

use varpulis_core::validate::match_conditions::Tied;

use super::advance::{a_step_could_take, Fork};
use super::each::{note_cut, Asks};
use super::event_parts::EventParts;
use super::nfa::{aliases_bound, LateStep, Nfa, State};
use super::open_closure::{ask_with, later_than, open_closure, take_out, Later};
use super::predicate::predicate_references_alias;
use super::run::Run;
use super::run_index::reads_only;
use super::types::{GlobalNegation, Predicate, SharedEvent};
use crate::ExprEvaluator;

impl Nfa {
    /// Say what an event of each step after a closure does where it is read late
    /// ([`State::late_steps`]).
    ///
    /// `once`: an event that a run has taken opens none, as under `.stnm()`. Where one of the
    /// closure's type could, what leaves the closure is in no run: no step ends it late, and the
    /// event of its `until` counts where it does ([`State::end_loses_the_later`]). `key` and
    /// `tied` are the fields that have one value in the events of a closure
    /// ([`Self::tied_at`]), and `clauses` what the `.not()`s forbid.
    pub(crate) fn let_steps_end_late(
        &mut self,
        once: bool,
        key: &Tied,
        tied: &Tied,
        clauses: &[GlobalNegation],
    ) {
        for at in 0..self.states.len() {
            let own = self.states[at].event_type.as_deref();
            let opens = own.is_some_and(|own| self.opens_on(own));
            let loses = opens && (once || self.is_kleene_final_from_start());
            let tied = self.tied_at(at, key, tied);
            let steps = self.late_steps_of(at, loses, tied, clauses);
            let closure = &mut self.states[at];
            closure.late_steps = steps.unwrap_or_default();
            if let Some(until) = closure.until.as_deref_mut() {
                until.loses_the_later = loses;
            }
        }
    }

    /// The events of the steps right after the closure at `at`. None ends a trend, nor a closure
    /// that loses what leaves it (`loses`), nor one where the pattern would miss what came
    /// between ([`Self::misses_what_came_between`]).
    fn late_steps_of(
        &self,
        at: usize,
        loses: bool,
        tied: &Tied,
        clauses: &[GlobalNegation],
    ) -> Option<Box<[LateStep]>> {
        let closure = &self.states[at];
        let own = closure.event_type.as_deref();
        let own = own.filter(|_| closure.self_loop)?;
        let alias = closure.alias.as_deref()?;
        let after = self.steps_after(at);
        let hides = loses
            || closure.is_greedy
            || self.misses_what_came_between(at, &after, (own, alias), tied, clauses);
        let steps = after.iter().flat_map(|&at| {
            let step = &self.states[at];
            // One that asks each event of the closure reads those that it lists.
            let reads = |of: &_| step.asks != Asks::Each && predicate_references_alias(of, alias);
            step.takes_where().map(move |(ty, condition)| LateStep {
                at,
                event_type: ty.to_string(),
                ends_it: !hides,
                reads_it: condition.is_some_and(reads),
            })
        });
        Some(steps.collect())
    }

    /// Whether the pattern makes something of what was read between the last event that stays in
    /// the closure at `at` and an event of one of `steps`, those right after it, read late. The
    /// run read it before it was at that step, and does not read it again. It can be for
    ///
    /// - a step that is to take the next event, or a closure that an event which it does not take
    ///   ends, from the closure on;
    /// - an absence past the step, or the event that ends a closure there;
    /// - a step that takes events of the type of the closure, `own`, past this one: those that
    ///   leave would be for it. Or this one, where it is for more than one event;
    /// - an absence before the step, or a `.not()`, that reads the closure's event, `alias`: it
    ///   was asked of the last that the closure had then. One that asks each of them has asked
    ///   those that stay;
    /// - a `.not()` that reads what the step takes, or one past it.
    fn misses_what_came_between(
        &self,
        at: usize,
        steps: &[usize],
        (own, alias): (&str, &str),
        tied: &Tied,
        clauses: &[GlobalNegation],
    ) -> bool {
        let Some(&first) = steps.iter().min() else {
            return false;
        };
        // The states come in the order of the pattern.
        let before = self.states.get(at + 1..first).unwrap_or_default();
        let from_there = &self.states[first..];

        let takes_the_next = |state: &State| state.strict || state.unbroken;
        let watches = |state: &State| state.negation_info.is_some() || state.until.is_some();
        let step = &self.states[first];
        let for_one =
            !(steps.len() > 1 || step.each || step.self_loop || step.and_config.is_some());
        let takes_them =
            |state: &State| state.takes().any(|ty| ty == own) && !(for_one && state.id == first);

        let asks_each = (self.waited.as_ref()).is_some_and(|waited| waited.closure == at);
        let reads_the_last = |condition: Option<&Predicate>, each: bool| {
            !(each && asks_each) && condition.is_some_and(|read| !reads_only(read, alias, tied))
        };
        let mut absences = (before.iter()).filter_map(|state| state.negation_info.as_ref());
        let reads_past = |condition: &Predicate| {
            let mut taken = from_there.iter().flat_map(aliases_bound);
            taken.any(|taken| predicate_references_alias(condition, taken))
        };

        self.states[at].strict
            || before.iter().chain(from_there).any(takes_the_next)
            || from_there.iter().any(watches)
            || from_there.iter().any(takes_them)
            || absences.any(|info| reads_the_last(info.predicate.as_ref(), info.asks_each))
            || clauses.iter().any(|clause| {
                let condition = clause.predicate.as_ref();
                reads_the_last(condition, clause.asks_each) || condition.is_some_and(reads_past)
            })
    }
}

/// What a closure took after an event read late, which a step after it takes.
pub(crate) struct TakenAfter<'n> {
    closure: &'n State,
    later: Later,
}

/// What an event that a run hides is to the steps after its closure ([`back_to_its_time`]).
pub(crate) enum AtItsTime<'n> {
    /// One takes it: the run is as it was then, and hides it no more.
    Takes(TakenAfter<'n>),
    /// None would have taken it, or it stays hidden ([`LateStep::ends_it`]).
    Asked,
    /// It is for none of them, or the run had not come to its closure by then.
    NotAsked,
}

/// Have `run`, which hides `event` ([`Run::hides`]), as it was at the time of `event`, where a
/// step after its closure takes it then: what the closure took later has left, and the run hides
/// the event no more. The closure is the one where the run is, or that goes on beside its `and`.
///
/// Otherwise the run is as it was. Where the event stays hidden, `hidden` says whether a step
/// would have taken it.
#[inline(never)]
pub(crate) fn back_to_its_time<'n>(
    nfa: &'n Nfa,
    run: &mut Run,
    event: &SharedEvent,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
    hidden: &mut bool,
) -> AtItsTime<'n> {
    let at = &nfa.states[run.current_state];
    let closure = if at.self_loop {
        Some(at)
    } else {
        open_closure(nfa, run)
    };
    let Some(closure) = closure else {
        return AtItsTime::NotAsked;
    };
    let of_its_type = |step: &&LateStep| *step.event_type == *event.event_type;
    let steps = || closure.late_steps.iter().filter(of_its_type);
    let Some(ends_it) = steps().next().map(|step| step.ends_it) else {
        return AtItsTime::NotAsked;
    };
    if !ends_it && *hidden {
        return AtItsTime::Asked;
    }
    let Some(leaves) = later_than(closure, run, event) else {
        return AtItsTime::NotAsked;
    };

    // Most runs that the event comes to are not for it. A step is asked before anything leaves,
    // of the last event that stays. One that asks each event is asked again once the others have
    // left, and so is a trend, for which the run has another last event then.
    let could_take = |run: &Run| a_step_could_take(nfa, run, event, evaluator, parts);
    let asks = |ask: fn(&State) -> bool| steps().any(|step| ask(&nfa.states[step.at]));
    let trend = asks(|step| step.is_greedy);
    let again = trend || asks(|step| step.asks == Asks::Each);
    let unsure = leaves.unsure;
    let last = leaves.last_for_a_step(nfa, closure, run);
    let may_take = last.is_some_and(|last| trend || ask_with(closure, run, last, could_take));
    let later = may_take.then(|| take_out(closure, run, leaves)).flatten();
    let takes = later.is_some() && (!again || could_take(run));

    // What a step read of the closure was the last event that is known.
    let unsure = unsure && (takes || steps().any(|step| step.reads_it));
    if !ends_it {
        *hidden = takes || unsure;
    } else if unsure {
        note_cut();
    }
    if let Some(later) = later {
        if takes && ends_it {
            return AtItsTime::Takes(TakenAfter { closure, later });
        }
        later.undo(closure, run);
    }
    // The closure would have taken one of its own type.
    if closure.event_type.as_deref() == Some(&*event.event_type) {
        AtItsTime::NotAsked
    } else {
        AtItsTime::Asked
    }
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
