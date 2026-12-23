//! What a run at a step waits for, and until when.
//!
//! A run that waits for a step is of no use once no event it still needs can
//! come inside its `within`: once the clock of a type it waits for has
//! passed its end. It is *over* then. A pattern does not know those clocks,
//! its host does ([`crate::SaseEngine::follow_step_clocks`]).
//!
//! They are asked where the answer counts, once for all the runs an event
//! asks for: where the pattern's own clock ends runs, those that are over end
//! and the others are kept ([`super::kept`]); an event behind that clock
//! finds the kept runs that are not over; and the kept runs are sorted out
//! now and then, and when a new run needs room. A run that an event opens or
//! moves on past its end is judged where the pattern's clock next ends runs:
//! it is there until then for what else comes with that event.
//!
//! The clock of a type grows, but for once: a type that streams make, or
//! that the host's own clock moved while it was quiet, goes by its own
//! events from the first that comes from outside. The runs it had passed
//! end just before ([`crate::SaseEngine::end_runs_over`]).

use std::cell::OnceCell;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use super::advance::{absence_follows_closure, negation_ends_pattern};
use super::nfa::{Nfa, State, StateType};
use super::run::Run;

/// What the clocks end in a pattern of this many states at most is worked
/// out with nothing allocated ([`Passed`]).
const FEW_STATES: usize = 8;

/// The clock of each type a pattern's steps wait for, as its host has them
/// when the pattern reads an event.
///
/// The host is asked for that of the `n`th of
/// [`crate::SaseEngine::step_types`], and gives `None` for one that has none
/// yet, which ends no run. Nothing is asked before an answer is needed.
pub struct StepClocks<'a> {
    of: Option<&'a dyn Fn(usize) -> Option<DateTime<Utc>>>,
    /// [`Steps::passed`], worked out once.
    passed: OnceCell<Passed>,
}

/// By state, the time by which no run there can complete any more.
#[derive(Debug)]
enum Passed {
    Few([Option<DateTime<Utc>>; FEW_STATES]),
    Many(Box<[Option<DateTime<Utc>>]>),
}

impl Passed {
    /// No time yet at any of `states` states.
    fn none(states: usize) -> Self {
        if states <= FEW_STATES {
            Self::Few([None; FEW_STATES])
        } else {
            Self::Many(vec![None; states].into_boxed_slice())
        }
    }

    fn by_state(&self) -> &[Option<DateTime<Utc>>] {
        match self {
            Self::Few(times) => times,
            Self::Many(times) => times,
        }
    }

    fn by_state_mut(&mut self) -> &mut [Option<DateTime<Utc>>] {
        match self {
            Self::Few(times) => times,
            Self::Many(times) => times,
        }
    }
}

impl<'a> StepClocks<'a> {
    /// The clocks `of` gives.
    pub fn new(of: &'a dyn Fn(usize) -> Option<DateTime<Utc>>) -> Self {
        Self {
            of: Some(of),
            passed: OnceCell::new(),
        }
    }

    /// No clock but the pattern's own: a run is over once that has passed it.
    pub const fn own() -> Self {
        Self {
            of: None,
            passed: OnceCell::new(),
        }
    }

    /// Whether a host gives them.
    pub(crate) const fn are_known(&self) -> bool {
        self.of.is_some()
    }
}

impl std::fmt::Debug for StepClocks<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepClocks")
            .field("passed", &self.passed)
            .finish_non_exhaustive()
    }
}

/// A step a run can take next.
#[derive(Debug)]
struct Next {
    /// The events it takes, each as the types that can bring it, by position
    /// in [`Steps::types`]: one event, but one per operand for an `and`.
    events: Box<[Box<[usize]>]>,
    /// The state it leaves the run at, which can wait for more.
    then: usize,
}

/// What the runs of a pattern wait for, read once from its states.
#[derive(Debug)]
pub(crate) struct Steps {
    /// The types of the events that can do something to an open run: those
    /// the steps after the first take, which the runs wait for, then the
    /// others (of an absence, of a closure that starts the pattern).
    reads: Box<[Arc<str>]>,
    /// How many of them, from the first, the runs wait for.
    waited: usize,
    /// By state, the steps a run there can take next. Empty where time
    /// completes the run (a wait), and where no run stays.
    next: Box<[Box<[Next]>]>,
    /// The states with a next step, each after those its steps lead to.
    order: Box<[usize]>,
    /// Whether time completes runs of the pattern somewhere.
    pub(crate) has_waits: bool,
    /// Whether a host ends the runs of the pattern as its clocks pass their
    /// deadlines ([`crate::SaseEngine::completes_on_time`]): one with an
    /// absence in the middle too, where time completes nothing.
    pub(crate) on_time: bool,
}

/// Whether time completes a run at `state`: an absence that ends the
/// pattern, the closure it follows, and a closure that ends the pattern when
/// `closure_waits` (`.longest()`, `.subsets()`).
pub(crate) fn is_wait(nfa: &Nfa, state: &State, closure_waits: bool) -> bool {
    match (&state.state_type, &state.negation_info) {
        (StateType::Negation, Some(info)) => negation_ends_pattern(nfa, info),
        (StateType::Kleene, _) => {
            (closure_waits && state.self_loop && state.has_epsilon_to_accept)
                || absence_follows_closure(nfa, state)
        }
        _ => false,
    }
}

impl Steps {
    /// `None` when no run waits for a step: each step after the first is an
    /// absence that ends the pattern, say.
    pub(crate) fn new(nfa: &Nfa, closure_waits: bool) -> Option<Self> {
        let mut types: Vec<Arc<str>> = Vec::new();
        let mut has_waits = false;
        let next: Box<[Box<[Next]>]> = nfa
            .states
            .iter()
            .map(|state| {
                if is_wait(nfa, state, closure_waits) {
                    has_waits = true;
                    return Box::default();
                }
                match state.state_type {
                    StateType::Start | StateType::Accept => Box::default(),
                    _ => next_of(nfa, state, &mut types),
                }
            })
            .collect();
        if next.iter().all(|steps| steps.is_empty()) {
            return None;
        }
        let waited = types.len();
        for state in &nfa.states {
            let forbidden = state.negation_info.as_ref();
            let forbidden = forbidden.map(|absence| absence.forbidden_type.as_str());
            let again = state.event_type.as_deref().filter(|_| state.self_loop);
            for ty in forbidden.into_iter().chain(again) {
                position(&mut types, ty);
            }
        }
        let mut order = Vec::new();
        let mut seen = vec![false; next.len()];
        for state in 0..next.len() {
            in_order(&next, state, &mut seen, &mut order);
        }
        Some(Self {
            reads: types.into_boxed_slice(),
            waited,
            next,
            order: order.into_boxed_slice(),
            has_waits,
            on_time: nfa.has_negation() || (closure_waits && nfa.has_final_kleene()),
        })
    }

    /// The types the runs wait for: those the steps after the first take.
    pub(crate) fn types(&self) -> &[Arc<str>] {
        &self.reads[..self.waited]
    }

    /// Whether an event of type `ty` can do something to an open run.
    #[inline]
    pub(crate) fn reads(&self, ty: &str) -> bool {
        self.reads.iter().any(|known| **known == *ty)
    }

    /// Whether a run at `state` waits for a step.
    #[inline]
    pub(crate) fn waits_for_a_step(&self, state: usize) -> bool {
        !self.next[state].is_empty()
    }

    /// Whether no event `run`, which waits for a step, still needs can come
    /// before its end.
    #[inline]
    pub(crate) fn is_over(&self, run: &Run, clocks: &StepClocks<'_>) -> bool {
        let Some(of) = clocks.of else {
            return true;
        };
        let passed = clocks.passed.get_or_init(|| self.passed(of));
        run.event_time_deadline
            .zip(passed.by_state()[run.current_state])
            .is_some_and(|(end, passed)| passed > end)
    }

    /// Whether `run`, past its end, is still of use: it waits for a step
    /// whose events can still come.
    #[inline]
    pub(crate) fn is_of_use(&self, run: &Run, clocks: &StepClocks<'_>) -> bool {
        self.waits_for_a_step(run.current_state) && !self.is_over(run, clocks)
    }

    /// By state, the time by which no run there can complete any more. It
    /// goes on by one of its next steps, the slowest of them decides; and
    /// through a step it needs that step's events and what comes after: the
    /// first of those clocks to pass its end is enough.
    fn passed(&self, of: &dyn Fn(usize) -> Option<DateTime<Utc>>) -> Passed {
        let mut passed = Passed::none(self.next.len());
        let by_state = passed.by_state_mut();
        for &state in &self.order {
            by_state[state] = self.next[state]
                .iter()
                .map(|step| {
                    step.events
                        .iter()
                        .map(|types| types.iter().map(|&ty| of(ty)).min().flatten())
                        .chain([by_state[step.then]])
                        .max()
                        .flatten()
                })
                .min()
                .flatten();
        }
        passed
    }
}

/// The steps a run at `state` can take next. In the middle of an `and`, it
/// waits for one operand or another: which one is not asked.
fn next_of(nfa: &Nfa, state: &State, types: &mut Vec<Arc<str>>) -> Box<[Next]> {
    if let Some(and) = &state.and_config {
        return operands(state, types)
            .into_iter()
            .map(|operand| Next {
                events: Box::new([operand]),
                then: and.join_state,
            })
            .collect();
    }
    let mut steps = nfa.steps_after(state.id);
    steps.retain(|&step| step != state.id);
    if steps.is_empty() && state.self_loop {
        // A closure that ends the pattern under `.each()`: one more event.
        steps.push(state.id);
    }
    steps
        .into_iter()
        .map(|step| {
            let taken = &nfa.states[step];
            match &taken.and_config {
                Some(and) => Next {
                    events: operands(taken, types).into_boxed_slice(),
                    then: and.join_state,
                },
                None => Next {
                    events: Box::new([taken
                        .event_type
                        .iter()
                        .map(|ty| position(types, ty))
                        .collect()]),
                    then: step,
                },
            }
        })
        .collect()
}

/// The types each operand of the `and` at `state` takes.
fn operands(state: &State, types: &mut Vec<Arc<str>>) -> Vec<Box<[usize]>> {
    state
        .and_config
        .iter()
        .flat_map(|and| &and.branches)
        .map(|branch| {
            branch
                .options
                .iter()
                .map(|option| position(types, &option.event_type))
                .collect()
        })
        .collect()
}

/// The position of `ty` in `types`, added when it is new.
fn position(types: &mut Vec<Arc<str>>, ty: &str) -> usize {
    types
        .iter()
        .position(|known| &**known == ty)
        .unwrap_or_else(|| {
            types.push(Arc::from(ty));
            types.len() - 1
        })
}

/// Add `state` to `order` after the states its steps lead to. A step back
/// into a closure of several steps is left aside.
fn in_order(next: &[Box<[Next]>], state: usize, seen: &mut [bool], order: &mut Vec<usize>) {
    if std::mem::replace(&mut seen[state], true) || next[state].is_empty() {
        return;
    }
    for step in &next[state] {
        in_order(next, step.then, seen, order);
    }
    order.push(state);
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::nfa::NfaCompiler;
    use crate::types::SasePattern;

    fn step(ty: &str) -> SasePattern {
        SasePattern::Event {
            event_type: ty.into(),
            predicate: None,
            alias: Some(ty.to_lowercase()),
        }
    }

    fn within(steps: Vec<SasePattern>) -> Nfa {
        NfaCompiler::new().compile(&SasePattern::Within(
            Box::new(SasePattern::Seq(steps)),
            Duration::from_secs(10),
        ))
    }

    /// The time, in seconds, by which no run waiting for a step completes
    /// any more, at each state with a step to wait for, in the order of the
    /// states, for the clocks given by type.
    fn over_by(nfa: &Nfa, closure_waits: bool, clocks: &[(&str, i64)]) -> Vec<Option<i64>> {
        let steps = Steps::new(nfa, closure_waits).unwrap();
        let of = |ty: usize| {
            clocks
                .iter()
                .find(|(name, _)| *name == &*steps.types()[ty])
                .map(|(_, secs)| DateTime::from_timestamp(*secs, 0).unwrap())
        };
        let passed = steps.passed(&of);
        (0..nfa.states.len())
            .filter(|&state| steps.waits_for_a_step(state))
            .map(|state| passed.by_state()[state].map(|by| by.timestamp()))
            .collect()
    }

    fn all(ty: &str) -> SasePattern {
        SasePattern::KleenePlus(Box::new(step(ty)))
    }

    fn not(ty: &str) -> SasePattern {
        SasePattern::Not(Box::new(step(ty)))
    }

    /// Every step left is needed: the first clock past the end is enough.
    #[test]
    fn a_run_is_over_once_the_clock_of_one_type_it_needs_has_passed() {
        let nfa = within(vec![step("A"), step("B"), step("C")]);
        assert_eq!(
            over_by(&nfa, false, &[("B", 3), ("C", 5)]),
            [Some(5), Some(5)]
        );
        assert_eq!(
            over_by(&nfa, false, &[("B", 7), ("C", 5)]),
            [Some(7), Some(5)]
        );
        // The first type is not waited for, and one not read ends nothing.
        assert_eq!(
            over_by(&nfa, false, &[("A", 99), ("B", 7)]),
            [Some(7), None]
        );
        assert_eq!(over_by(&nfa, false, &[("A", 99)]), [None, None]);
    }

    /// One alternative is enough: both clocks have to pass.
    #[test]
    fn a_run_before_an_or_is_over_once_every_alternative_is() {
        let either = SasePattern::Or(Box::new(step("B")), Box::new(step("C")));
        let nfa = within(vec![step("A"), either, step("D")]);
        // After A, after B, after C.
        assert_eq!(
            over_by(&nfa, false, &[("B", 3), ("C", 5), ("D", 1)]),
            [Some(3), Some(1), Some(1)]
        );
        assert_eq!(
            over_by(&nfa, false, &[("B", 3), ("D", 1)]),
            [Some(1), Some(1), Some(1)]
        );
    }

    /// Both operands are needed; in the middle, one or the other.
    #[test]
    fn a_run_before_an_and_needs_both_operands() {
        let both = SasePattern::And(Box::new(step("B")), Box::new(step("C")));
        let nfa = within(vec![step("A"), both]);
        assert_eq!(
            over_by(&nfa, false, &[("B", 3), ("C", 5)]),
            [Some(5), Some(3)]
        );
        assert_eq!(over_by(&nfa, false, &[("C", 5)]), [Some(5), None]);
    }

    /// Time completes a run at an absence that ends the pattern, at the
    /// closure before it, and at a final closure that gives its match at the
    /// end: those wait for no step.
    #[test]
    fn a_wait_is_no_step() {
        assert!(Steps::new(&within(vec![step("A"), not("B")]), false).is_none());
        assert!(Steps::new(&within(vec![step("A")]), false).is_none());
        let nfa = within(vec![step("A"), step("C"), not("B")]);
        assert_eq!(over_by(&nfa, false, &[("B", 9), ("C", 5)]), [Some(5)]);
        // Before the closure; the closure waits with the absence.
        let nfa = within(vec![step("A"), all("C"), not("B")]);
        assert_eq!(over_by(&nfa, false, &[("B", 9), ("C", 5)]), [Some(5)]);
        let nfa = within(vec![step("A"), all("C")]);
        assert_eq!(over_by(&nfa, true, &[("C", 5)]), [Some(5)]);
        // Under `.each()` it takes one more event, of its own type.
        assert_eq!(over_by(&nfa, false, &[("C", 5)]), [Some(5), Some(5)]);
    }

    /// A closure or an absence in the middle is passed over: the run needs
    /// the step after it.
    #[test]
    fn past_a_closure_or_an_absence_the_run_needs_the_step_after_it() {
        let nfa = within(vec![step("A"), all("B"), step("C")]);
        // After A, in the closure, and past it.
        assert_eq!(
            over_by(&nfa, false, &[("B", 9), ("C", 5)]),
            [Some(9), Some(5), Some(5)]
        );
        let nfa = within(vec![step("A"), not("B"), step("C")]);
        let over = over_by(&nfa, false, &[("B", 9), ("C", 5)]);
        assert!(over.iter().all(|by| *by == Some(5)), "{over:?}");
    }

    /// The events an open run reads: those its steps wait for, asked of the
    /// host, then those of an absence and of a closure that starts the
    /// pattern. One that only starts a run is none of them.
    #[test]
    fn an_open_run_reads_what_its_steps_closures_and_absences_take() {
        let read = |nfa: &Nfa| {
            let steps = Steps::new(nfa, false).unwrap();
            let reads: Vec<String> = steps.reads.iter().map(ToString::to_string).collect();
            assert!(reads.iter().all(|ty| steps.reads(ty)));
            (reads.join(" "), steps.types().len())
        };
        let nfa = within(vec![step("A"), not("N"), step("B")]);
        assert_eq!(read(&nfa), ("B N".into(), 1));
        let nfa = within(vec![all("A"), step("B"), not("N")]);
        assert_eq!(read(&nfa), ("B A N".into(), 1));
        let nfa = within(vec![step("A"), all("B"), step("A")]);
        assert_eq!(read(&nfa), ("B A".into(), 2));
        assert!(!Steps::new(&within(vec![step("A"), step("B")]), false)
            .unwrap()
            .reads("A"));
    }
}
