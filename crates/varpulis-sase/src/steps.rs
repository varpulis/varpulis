//! What a run at a step waits for, and until when.
//!
//! A run that waits for a step is of no use once no event it still needs can
//! come inside its `within`: once the clock of a type it waits for has
//! passed its end. It is *over* then. A pattern does not know those clocks,
//! its host does ([`crate::SaseEngine::follow_step_clocks`]).
//!
//! They are asked where the answer counts, once for all the runs an event
//! asks for: every few events, for the runs that are over to end; where an
//! event behind the pattern's own clock meets one that clock has passed; and
//! when a new run needs room. In a pattern that time completes, the runs are
//! judged where the pattern's clock ends them: one that an event opens or
//! moves on past its end is there until then for what else comes with that
//! event.
//!
//! An event that comes behind the others of its type gives its run that much
//! longer: what else the run needs can lag as much, so its end is its deadline
//! and how late the latest of its events came ([`Run::is_over_by`]).
//!
//! The clock of a type grows, but for once: a type that streams make, or
//! that the host's own clock moved while it was quiet, goes by its own
//! events from the first that comes from outside. The runs it had passed
//! end just before ([`crate::SaseEngine::end_runs_over`]).
//!
//! # Which runs are awaited
//!
//! A run past its end that waits for a type that lags is *awaited*: its event is
//! on its way. One that waits for a type that is silent, or that comes in time
//! and seldom, is likely to wait for nothing. So is one whose type, though it
//! lags, has been read over half of the `within` already: what follows a first
//! event mostly comes soon after it. They part where a pattern holds as many runs
//! as it may ([`super::kept::Room`]), by how far behind the pattern's clock the
//! type was as its own was last seen to move ([`Steps::look`]).

use std::cell::OnceCell;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::advance::absence_follows_closure;
use super::nfa::{Nfa, State, StateType};
use super::run::Run;

/// What the clocks end in a pattern of this many states at most is worked
/// out with nothing allocated ([`Passed`]).
const FEW_STATES: usize = 8;

/// The clock of each type a pattern's steps wait for, as its host has them
/// when the pattern reads an event.
///
/// The host is asked for that of the `n`th of
/// [`crate::SaseEngine::asked_types`], and gives `None` for one that has none
/// yet, which ends no run. Nothing is asked before an answer is needed.
pub struct StepClocks<'a> {
    of: Option<&'a dyn Fn(usize) -> Option<DateTime<Utc>>>,
    /// [`Self::late_by`].
    late: Duration,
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
            late: Duration::ZERO,
            passed: OnceCell::new(),
        }
    }

    /// The input event at hand came this far behind the clock of its own
    /// type, or what the pattern reads is made of one that did: the clock as
    /// it stood before the event, less the event's time. Zero, as without
    /// this, for the latest of its type, for the first, for one whose time
    /// could not be read, and for what a clock gives.
    #[must_use]
    pub const fn late_by(mut self, late: Duration) -> Self {
        self.late = late;
        self
    }

    pub(crate) const fn late(&self) -> Duration {
        self.late
    }

    /// The clock of the `n`th type the pattern asks for
    /// ([`crate::SaseEngine::asked_types`]).
    #[inline]
    pub(crate) fn of(&self, n: usize) -> Option<DateTime<Utc>> {
        self.of?(n)
    }

    /// No clock but the pattern's own: a run is over once that has passed it.
    pub const fn own() -> Self {
        Self {
            of: None,
            late: Duration::ZERO,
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

/// How far behind the pattern's clock a type comes, as it was last seen to
/// ([`Steps::look`]).
#[derive(Clone, Copy, Debug, Default)]
struct Pace {
    /// The clock of the type at the last look.
    clock: Option<DateTime<Utc>>,
    behind: Duration,
}

/// What the runs of a pattern wait for, read once from its states, and how far
/// behind it comes.
#[derive(Debug)]
pub(crate) struct Steps {
    /// The types of the events the runs wait for ([`Self::types`]).
    types: Box<[Arc<str>]>,
    /// That of each of these types. In no snapshot, nor is `looked`.
    paces: Box<[Pace]>,
    /// The pattern's clock at the last look.
    looked: Option<DateTime<Utc>>,
    /// By state, the steps a run there can take next. Empty where time
    /// completes the run (a wait), and where no run stays.
    next: Box<[Box<[Next]>]>,
    /// The states with a next step, each after those its steps lead to.
    order: Box<[usize]>,
    /// Whether a host ends the runs of the pattern as its clocks pass their
    /// deadlines ([`crate::SaseEngine::completes_on_time`]): one with an
    /// absence in the middle too, where time completes nothing.
    pub(crate) on_time: bool,
    /// Whether the pattern holds what it reads ahead of a type that lags
    /// ([`super::ahead`]): the events a run needs after its next step can have
    /// been read, so their clocks do not say that it is over.
    pub(crate) holds: bool,
    /// The `within` of the pattern.
    within: Duration,
}

/// Whether time completes a run at `state`: an absence that ends the
/// pattern, the closure it follows, and a closure that ends the pattern when
/// `closure_waits` (`.longest()`, `.subsets()`).
pub(crate) fn is_wait(nfa: &Nfa, state: &State, closure_waits: bool) -> bool {
    match (&state.state_type, &state.negation_info) {
        (StateType::Negation, Some(info)) => info.ends_pattern,
        (StateType::Kleene, _) => {
            (closure_waits && state.self_loop && state.has_epsilon_to_accept)
                || absence_follows_closure(nfa, state)
        }
        _ => false,
    }
}

impl Steps {
    /// `None` when no run waits for a step: each step after the first is an
    /// absence that ends the pattern, say. `takes_starts`: an event that a run
    /// takes opens none (`.stnm()`), so a run in a closure whose events open
    /// runs waits for them too.
    pub(crate) fn new(nfa: &Nfa, closure_waits: bool, takes_starts: bool) -> Option<Self> {
        let mut types: Vec<Arc<str>> = Vec::new();
        let next: Box<[Box<[Next]>]> = nfa
            .states
            .iter()
            .map(|state| {
                if is_wait(nfa, state, closure_waits) {
                    return Box::default();
                }
                match state.state_type {
                    StateType::Start | StateType::Accept => Box::default(),
                    _ => next_of(nfa, state, takes_starts, &mut types),
                }
            })
            .collect();
        if next.iter().all(|steps| steps.is_empty()) {
            return None;
        }
        let mut order = Vec::new();
        let mut seen = vec![false; next.len()];
        for state in 0..next.len() {
            in_order(&next, state, &mut seen, &mut order);
        }
        let within = nfa.states.iter().filter_map(|state| state.timeout).max();
        Some(Self {
            paces: vec![Pace::default(); types.len()].into_boxed_slice(),
            looked: None,
            types: types.into_boxed_slice(),
            next,
            order: order.into_boxed_slice(),
            on_time: nfa.has_negation() || (closure_waits && nfa.has_final_kleene()),
            holds: false,
            within: within.unwrap_or_default(),
        })
    }

    /// The types the runs wait for: those the steps after the first take, and
    /// that of a first closure under `.stnm()`.
    pub(crate) fn types(&self) -> &[Arc<str>] {
        &self.types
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
        let Some(passed) = self.passed_by(clocks) else {
            return true;
        };
        passed[run.current_state].is_some_and(|clock| run.is_over_by(clock))
    }

    /// Whether how late its events came is all that keeps `run` open, which
    /// waits for a step: the clock of the step has passed its deadline, and its
    /// match can still come. One that gives its place at the bound counts as lost.
    pub(crate) fn late_alone_keeps(&self, run: &Run, clocks: &StepClocks<'_>) -> bool {
        let passed = || self.passed_by(clocks)?[run.current_state];
        !run.late.is_zero()
            && passed()
                .is_some_and(|clock| run.is_timed_out_event_time(clock) && !run.is_over_by(clock))
    }

    /// Look at `clocks` near a bound, that of the pattern at `own`.
    ///
    /// A type whose clock has moved since the last look comes as far behind as it
    /// is now. It counts as in time when it has come past that look: what the
    /// pattern has read since is no lag of it. And when that look was longer ago
    /// than a run [stays](Self::stays): nothing says when it moved. One whose clock
    /// stands still keeps its pace.
    pub(crate) fn look(&mut self, own: DateTime<Utc>, clocks: &StepClocks<'_>) {
        let last = self.looked.replace(own);
        let last = last.filter(|&last| (own - last).to_std().is_ok_and(|ago| ago <= self.stays()));
        for (ty, pace) in self.paces.iter_mut().enumerate() {
            let clock = clocks.of(ty);
            if clock != pace.clock {
                let lags = clock.filter(|_| clock < last);
                let behind = lags.and_then(|clock| (own - clock).to_std().ok());
                let behind = behind.unwrap_or_default();
                *pace = Pace { clock, behind };
            }
        }
    }

    /// How long past its end a run of use stays where it is, at the least
    /// ([`crate::SaseEngine::follow_step_clocks`]).
    pub(crate) fn stays(&self) -> Duration {
        self.within / 8
    }

    /// Forget what the looks have seen.
    pub(crate) fn forget_paces(&mut self) {
        self.paces.fill(Pace::default());
        self.looked = None;
    }

    /// The end from which on a run at `state` is awaited, once the pattern's
    /// clock, at `own`, has passed it. One that ends before is over, or how late its
    /// events came is all that keeps it ([`Self::late_alone_keeps`]), or each type it
    /// can take next, as far behind as it comes, has been read over half of the
    /// `within`.
    pub(crate) fn awaited_from(
        &self,
        state: usize,
        own: DateTime<Utc>,
        clocks: &StepClocks<'_>,
    ) -> DateTime<Utc> {
        let Some(passed) = self.passed_by(clocks) else {
            return DateTime::<Utc>::MAX_UTC;
        };
        let behind = self.next_types(state).map(|ty| self.paces[ty].behind);
        let past = (behind.max().unwrap_or_default()).saturating_sub(self.within / 2);
        let from = varpulis_core::time_range::sub_std(own, past);
        passed[state].map_or(from, |passed| passed.max(from))
    }

    /// The types a run at `state` can take next, by position in [`Self::types`].
    fn next_types(&self, state: usize) -> impl Iterator<Item = usize> + '_ {
        let events = self.next[state].iter().flat_map(|step| &step.events);
        events.flatten().copied()
    }

    /// Whether a run at `state` can take an event of the type `ty` next.
    pub(crate) fn waits_for(&self, state: usize, ty: &str) -> bool {
        self.next_types(state).any(|n| *self.types[n] == *ty)
    }

    /// Whether the runs at `state` that end by `to`, how late their events came
    /// in it, are over by `clocks`.
    pub(crate) fn over_by(&self, state: usize, to: DateTime<Utc>, clocks: &StepClocks<'_>) -> bool {
        let passed = self.passed_by(clocks);
        passed.is_none_or(|passed| passed[state] > Some(to))
    }

    /// No run that waits for a step and whose deadline is at this time or later
    /// is over by `clocks`: a late one is over later than its deadline says.
    /// `None` when none is at all, before a type it needs has come.
    pub(crate) fn over_before(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        match self.passed_by(clocks) {
            Some(passed) => passed.iter().copied().flatten().max(),
            None => Some(DateTime::<Utc>::MAX_UTC),
        }
    }

    /// The time by which every run that waits for a step is over, whichever
    /// step it is. `None` while there is one that needs a type with no clock.
    pub(crate) fn all_over_by(&self, clocks: &StepClocks<'_>) -> Option<DateTime<Utc>> {
        let passed = self.passed_by(clocks)?;
        let waited = self.order.iter().map(|&state| passed[state]);
        waited.min().flatten()
    }

    /// [`Self::passed`] by `clocks`. `None` when no host gives them.
    fn passed_by<'c>(&self, clocks: &'c StepClocks<'_>) -> Option<&'c [Option<DateTime<Utc>>]> {
        let of = clocks.of?;
        let passed = clocks.passed.get_or_init(|| self.passed(of));
        Some(passed.by_state())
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
    /// first of those clocks to pass its end is enough, but for the clocks of
    /// what the pattern [holds](Self::holds).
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
                        .chain((!self.holds).then(|| by_state[step.then]))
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
/// waits for one operand or another: which one is not asked. `takes_starts`: as
/// for [`Steps::new`].
fn next_of(nfa: &Nfa, state: &State, takes_starts: bool, types: &mut Vec<Arc<str>>) -> Box<[Next]> {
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
    let takes_starts = takes_starts && state.takes().any(|ty| nfa.opens_on(ty));
    if state.self_loop && (steps.is_empty() || takes_starts) {
        // One more event of the closure: it ends the pattern under `.each()`,
        // or the event would open a run if this one had ended.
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
pub(crate) fn position(types: &mut Vec<Arc<str>>, ty: &str) -> usize {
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
        over_when(nfa, closure_waits, false, clocks)
    }

    /// [`over_by`], where an event that a run takes opens none when
    /// `takes_starts`.
    fn over_when(
        nfa: &Nfa,
        closure_waits: bool,
        takes_starts: bool,
        clocks: &[(&str, i64)],
    ) -> Vec<Option<i64>> {
        let steps = Steps::new(nfa, closure_waits, takes_starts).unwrap();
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

    /// Under `.stnm()`, a run in a closure whose events open runs is over once
    /// those have come as far too; one in another closure waits for its next
    /// step alone.
    #[test]
    fn a_run_that_takes_what_would_open_others_waits_for_it() {
        let clocks = [("A", 3), ("B", 8), ("C", 5)];
        let first = within(vec![all("A"), step("B")]);
        // In the closure, and past it.
        let over = |takes_starts, clocks| over_when(&first, false, takes_starts, clocks);
        assert_eq!(over(false, &clocks), [Some(8), Some(8)]);
        assert_eq!(over(true, &clocks), [Some(3), Some(8)]);
        assert_eq!(over(true, &clocks[1..]), [None, Some(8)]);
        let later = within(vec![step("A"), all("B"), step("C")]);
        let either = over_when(&later, false, false, &clocks);
        assert_eq!(over_when(&later, false, true, &clocks), either);
    }

    /// All the runs are over by the time that ends the last of them, by none
    /// while the clock of one is not there, and by none without a host.
    #[test]
    fn all_are_over_once_the_last_of_them_is() {
        let nfa = within(vec![step("A"), step("B"), step("C")]);
        let steps = Steps::new(&nfa, false, false).unwrap();
        let by = |clocks: &[(&str, i64)]| {
            let of = |ty: usize| {
                let of = clocks.iter().find(|(name, _)| *name == &*steps.types()[ty]);
                of.map(|(_, secs)| DateTime::from_timestamp(*secs, 0).unwrap())
            };
            let by = steps.all_over_by(&StepClocks::new(&of));
            by.map(|by| by.timestamp())
        };
        assert_eq!(by(&[("B", 7), ("C", 5)]), Some(5));
        assert_eq!(by(&[("B", 3), ("C", 5)]), Some(5));
        assert_eq!(by(&[("B", 7)]), None);
        assert_eq!(steps.all_over_by(&StepClocks::own()), None);
        assert_eq!(steps.stays(), Duration::from_millis(1_250));
    }

    /// A run past its end is awaited for as long as its next type lags, less half of
    /// the `within`. How far a type lags is seen as its clock moves, where the look
    /// before is not long ago: not after a silence, nor where it comes in time.
    #[test]
    fn a_run_is_awaited_until_its_type_has_been_read_over_half_of_the_within() {
        let nfa = within(vec![step("A"), step("B")]);
        let mut steps = Steps::new(&nfa, false, false).unwrap();
        let state = steps.next.iter().position(|next| !next.is_empty()).unwrap();
        let at = |secs| DateTime::from_timestamp(secs, 0).unwrap();
        // The pattern's clock at a look, that of `B`, and the end from which on a run
        // within ten seconds is awaited.
        for (own, of_b, from) in [
            (100, None, 100),
            // Twenty seconds behind, seven, four, and nothing new.
            (101, Some(81), 86),
            (102, Some(95), 100),
            (103, Some(99), 103),
            (104, Some(99), 104),
            // After a silence, then 32 seconds behind, then in time.
            (200, Some(150), 200),
            (201, Some(150), 201),
            (202, Some(170), 175),
            (203, Some(202), 203),
        ] {
            let of = |_: usize| of_b.map(at);
            let clocks = StepClocks::new(&of);
            steps.look(at(own), &clocks);
            assert_eq!(
                steps.awaited_from(state, at(own), &clocks),
                at(from),
                "{own}"
            );
        }
        // Without a host that gives these clocks, none is.
        let none = StepClocks::own();
        assert_eq!(
            steps.awaited_from(state, at(203), &none),
            DateTime::<Utc>::MAX_UTC
        );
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
        assert!(Steps::new(&within(vec![step("A"), not("B")]), false, false).is_none());
        assert!(Steps::new(&within(vec![step("A")]), false, false).is_none());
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
}
