//! Under `.each()`, each event of the last closure waits for its own.
//!
//! `Login as l -> all Purchase as p -> Refund where order == p.order as r` gives a
//! match for each purchase, at the first refund of its order. One run stands for
//! all the events that its closure lists. What comes after the closure is asked
//! of each of them that waits, with that event under the alias of the closure
//! ([`KleeneCapture::ask`]):
//!
//! - a step takes an event for those that it fits, and a copy of the run waits on
//!   for the others;
//! - an absence, or a `.not()`, ends the wait of those that it fits.
//!
//! An event that waits no more gives no match, and stays in the list of the
//! closure, in the matches of the events after it.
//!
//! The matches of one event, and those of one deadline, come in the order the runs
//! started, by their numbers ([`Run::seq`]). A run takes as many numbers as its
//! closure lists events ([`Nfa::numbers_a_run`]). Those that are cut from it share its
//! events out, so each has one of them: the copy that waits on comes as many places
//! after the run it is cut from as that run keeps events.
//!
//! Which conditions are asked so is known as the pattern loads
//! ([`Nfa::let_each_wait`]). One whose answer is the same for all the events of a
//! closure is asked once for the run, as in the other emission modes:
//! `all LoginFailed as f where user == first.user -> LoginOk where user == f.user`.

use std::cell::Cell;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_core::beside::Time;
use varpulis_core::validate::match_conditions::Tied;
use varpulis_core::{Event, Value};

use super::advance::Listed;
use super::kleene::{Answers, KleeneCapture};
use super::nfa::{aliases_before, aliases_bound, all_aliases, Nfa, State, StateType};
use super::open_closure::open_closure;
use super::predicate::{compare_at_once, compare_times_at_once, takes};
use super::run::{OrFamily, Run};
use super::run_index::{compared_first, compares_only, reads_only, CapturedRef, Earlier};
use super::types::{CompareOp, GlobalNegation, Predicate, SharedEvent};
use crate::ExprEvaluator;

/// What a step asks of the events of the closure before it that wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Asks {
    /// Nothing: they all wait, and all give the same answer.
    #[default]
    Nothing,
    /// Whether one waits: without one, the step takes no event.
    Any,
    /// Its condition, of each.
    Each,
}

/// The closure whose events each wait for their own.
#[derive(Debug, Clone)]
pub(crate) struct Waited {
    /// Under `.each()`. In another mode, this is for the runs that a restore brings
    /// back from it, with events that wait no more.
    pub(crate) each: bool,
    /// Whether something after the closure asks each of its events.
    asks_each: bool,
    /// Whether one of its events can wait no more while others do.
    pub(crate) some_go: bool,
    pub(crate) closure: usize,
    pub(crate) alias: Arc<str>,
    /// Where a run waits once the closure is over ([`Nfa::after_closure`]).
    pub(crate) after: usize,
    /// By state, the look at a run before its step asks each.
    steps: Vec<Look>,
    /// By the state that an absence leads to, the look before it asks each.
    absences: Vec<Look>,
    /// By `.not()`, in the order they were added, the look before it asks each.
    clauses: Vec<Look>,
}

/// A look at a run before a condition is asked of each event that waits: the plain
/// comparisons with earlier events that it reads first. Most runs that an event
/// comes to are not for it, and one of these says so, with nothing named, cloned or
/// counted.
#[derive(Debug, Clone, Default)]
pub(crate) struct Look {
    /// Those read before the first that reads the event of the closure.
    once: Vec<Compared>,
    /// From that one on, [`Look::MOST`] at most.
    each: Vec<Compared>,
}

/// A field of the event at hand, compared with one of an earlier event.
#[derive(Debug, Clone)]
struct Compared {
    field: String,
    op: CompareOp,
    with: CapturedRef,
    /// The time that each side is declared to hold.
    declared: [Option<Time>; 2],
    /// Whether one of them is.
    of_a_time: bool,
    /// Whether the earlier event is the one of the closure.
    of_the_closure: bool,
}

impl Compared {
    /// Whether it holds between `own`, the field of the event at hand, and `base`, that
    /// of the earlier event. `None` when the condition has to be read to know: a value
    /// is missing, which it counts, or the two take a walk, which it pays for.
    #[allow(clippy::inline_always)] // it costs each event that waits no call
    #[inline(always)]
    fn holds(&self, own: Option<&Value>, base: Option<&Value>) -> Option<bool> {
        let (own, base) = (own?, base?);
        if self.with.is_the_field() {
            self.is_so(own, base)
        } else {
            self.is_so(own, &*self.with.from(base)?)
        }
    }

    #[allow(clippy::inline_always)] // as `holds`
    #[inline(always)]
    fn is_so(&self, own: &Value, base: &Value) -> Option<bool> {
        // Of a field declared to hold a time, a text alone is read.
        let is_text = |value: &Value| matches!(value, Value::Str(_));
        if self.of_a_time && (is_text(own) || is_text(base)) {
            return compare_times_at_once((own, base), self.op, self.declared);
        }
        compare_at_once(own, base, self.op)
    }

    /// The field of the earlier event, which `run` holds under its alias.
    fn base<'r>(&self, run: &'r Run) -> Option<&'r Value> {
        run.captured.get(&self.with.alias)?.get(&self.with.field)
    }
}

impl Look {
    const MOST: usize = 4;

    /// The look before `condition`, read by a step or an absence that finds earlier
    /// events under the names `before`, `alias` being the closure's. `expressions` as
    /// for [`super::run_index::IndexPlan::new`].
    fn of(
        condition: Option<&Predicate>,
        alias: &str,
        before: &[String],
        expressions: bool,
    ) -> Self {
        let compared = condition.map_or_else(Vec::new, |condition| {
            compared_first(condition, Earlier { before }, expressions)
        });
        let compared = compared.into_iter().map(|compared| Compared {
            field: compared.field.to_owned(),
            op: compared.op,
            declared: compared.declared,
            of_a_time: compared.declared != [None, None],
            of_the_closure: compared.captured.alias == alias,
            with: compared.captured,
        });
        let mut once: Vec<Compared> = compared.collect();
        let first = once.iter().position(|one| one.of_the_closure);
        let mut each = once.split_off(first.unwrap_or(once.len()));
        each.truncate(Self::MOST);
        Self { once, each }
    }

    /// Whether the condition can hold only with an event under the alias of the
    /// closure.
    pub(crate) const fn reads_the_closure(&self) -> bool {
        !self.each.is_empty()
    }

    /// Whether the condition may fit `event` for one of the events of the closure
    /// `waited` that wait in `run`. `false` only where asking each of them would say
    /// no and count nothing.
    pub(crate) fn may_fit(&self, waited: &Waited, run: &Run, event: &Event) -> bool {
        for one in &self.once {
            match one.holds(event.get(&one.field), one.base(run)) {
                Some(true) => {}
                Some(false) => return false,
                None => return true,
            }
        }
        if self.each.is_empty() {
            return true;
        }
        // The field of the event at hand, and where that of the last one asked was.
        let mut own = [(None, (usize::MAX, "")); Self::MOST];
        for ((own, _), one) in own.iter_mut().zip(&self.each) {
            *own = event.get(&one.field);
        }
        let Some(taken) = run.kleene_capture.as_deref() else {
            return false;
        };
        taken.one_waiting(&waited.alias, |of_the_closure| {
            for (one, (own, last)) in self.each.iter().zip(&mut own) {
                let base = if one.of_the_closure {
                    one.with.field_of_the_next(of_the_closure, last)
                } else {
                    one.base(run)
                };
                match one.holds(*own, base) {
                    Some(true) => {}
                    Some(false) => return false,
                    None => return true,
                }
            }
            true
        })
    }
}

/// What is noted, while an event is processed, of the closures past the events that they list.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct PastTheList {
    /// Whether a closure whose events are each asked took the event there
    /// (`SaseEngine::total_closure_events_unasked`).
    pub unasked: bool,
    /// How many runs the event, read late, left at a loss ([`note_cut`],
    /// `SaseEngine::late_runs_cut`).
    pub cut: u32,
}

thread_local! {
    /// Of the event being processed on this thread. The engine reads and clears it once per
    /// event.
    static PAST_THE_LIST: Cell<PastTheList> = const {
        Cell::new(PastTheList {
            unasked: false,
            cut: 0,
        })
    };
}

/// What has been noted since the last call, and clear it.
pub(crate) fn take_past_the_list() -> PastTheList {
    PAST_THE_LIST.take()
}

/// The event, read late, ended a closure of a run, or was refused there, without the closure
/// knowing all that came after it. Or what left the closure for it is in no run.
pub(crate) fn note_cut() {
    let noted = PAST_THE_LIST.get();
    let cut = noted.cut.saturating_add(1);
    PAST_THE_LIST.set(PastTheList { cut, ..noted });
}

impl Nfa {
    /// The closure whose events can each wait for their own, by the shape of the
    /// pattern alone: its state, its alias, and where a run waits for them once it is
    /// over ([`Self::after_closure`]). `None` when no closure is followed by a step, or when
    /// another before it has its alias.
    pub(crate) fn waits_apart(&self) -> Option<(usize, &Arc<str>, usize)> {
        if self.has_final_kleene() {
            return None;
        }
        let is_closure = |state: &&State| state.state_type == StateType::Kleene && state.self_loop;
        let mut closures = self.states.iter().filter(is_closure);
        let last = closures.next_back()?;
        let alias = last.alias.as_ref()?;
        if closures.any(|state| takes_the_alias(state, alias)) {
            return None;
        }
        Some((last.id, alias, self.after_closure(last)?))
    }

    /// Say what each step, each absence and each of `clauses`, the `.not()`s of the
    /// pattern, asks of the events of the last closure: under `.each()` (`each`),
    /// when no closure ends the pattern. The fields `tied` say one thing of all the events
    /// of the closure, and `expressions` is as for [`super::run_index::IndexPlan::new`].
    /// Where runs came back from a restore with events that wait no more
    /// (`some_are_gone`), the steps after the closure ask for one that waits in every
    /// mode.
    ///
    /// A condition that reads the alias of the closure asks each event, unless
    /// what it reads there is the same in all of them (`tied`). An absence
    /// or a `.not()` that says one thing of them all ends the run, whatever the form
    /// of its condition: the closure takes no event after it. In an
    /// `and` or an `or` it is read with the last event that waits, and so is the
    /// one of a step past another that takes the same alias.
    pub(crate) fn let_each_wait(
        &mut self,
        each: bool,
        some_are_gone: bool,
        tied: &Tied,
        expressions: bool,
        clauses: &mut [GlobalNegation],
    ) {
        for state in &mut self.states {
            state.asks = Asks::Nothing;
            if let Some(info) = &mut state.negation_info {
                info.asks_each = false;
            }
        }
        for clause in clauses.iter_mut() {
            clause.asks_each = false;
        }
        self.waited = None;
        if each {
            let last = self.states.iter().filter(|state| state.is_final_kleene());
            for alias in last.filter_map(|state| state.alias.as_deref()) {
                for clause in clauses.iter_mut() {
                    let condition = clause.predicate.as_ref();
                    clause.asks_each |= condition.is_some_and(|c| !reads_only(c, alias, tied));
                }
            }
        }
        if !each && !some_are_gone {
            return;
        }
        let Some((closure, alias, after)) = self.waits_apart() else {
            return;
        };
        let alias = Arc::clone(alias);
        let last = &self.states[closure];

        let before = aliases_before(self);
        let asks_each = |condition: Option<&Predicate>| {
            each && condition.is_some_and(|condition| !compares_only(condition, &alias, tied))
        };
        let forbids_each = |condition: Option<&Predicate>| {
            each && condition.is_some_and(|condition| !reads_only(condition, &alias, tied))
        };
        // The states come in the order of the pattern.
        let later = &self.states[closure + 1..];
        let mut taken_again = later.iter().filter(|state| takes_the_alias(state, &alias));
        let taken_again = taken_again.next().map(|state| state.id);
        let apart = |at: usize| {
            taken_again.is_some_and(|by| at > by)
                || (self.or_groups.iter()).any(|group| group.inside.contains(&at))
        };
        let absences: Vec<usize> = later
            .iter()
            .filter(|state| !apart(state.id))
            .filter(|state| {
                let info = state.negation_info.as_ref();
                info.is_some_and(|info| forbids_each(info.predicate.as_ref()))
            })
            .map(|state| state.id)
            .collect();
        let steps: Vec<usize> = later
            .iter()
            .filter(|state| !apart(state.id) && asks_each(state.predicate.as_ref()))
            .map(|state| state.id)
            .collect();
        let mut some_stop = some_are_gone || !absences.is_empty() || last.gives.is_some();
        if taken_again.is_none() {
            for clause in clauses.iter_mut() {
                clause.asks_each = forbids_each(clause.predicate.as_ref());
                some_stop |= clause.asks_each;
            }
        }
        if !some_stop && steps.is_empty() {
            return;
        }

        let look = |condition: Option<&Predicate>, before: &[String]| {
            Look::of(condition, &alias, before, expressions)
        };
        let mut before_steps = vec![Look::default(); self.states.len()];
        for &step in &steps {
            before_steps[step] = look(self.states[step].predicate.as_ref(), &before[step]);
        }
        let mut before_absences = vec![Look::default(); self.states.len()];
        for &absence in &absences {
            if let Some(info) = &self.states[absence].negation_info {
                if let Some(slot) = before_absences.get_mut(info.continue_state) {
                    *slot = look(info.predicate.as_ref(), &before[absence]);
                }
            }
        }
        let all = all_aliases(self);
        let before_clauses = clauses.iter();
        let before_clauses = before_clauses.map(|clause| look(clause.predicate.as_ref(), &all));
        let before_clauses = before_clauses.collect();
        let of_a_clause = clauses.iter().any(|clause| clause.asks_each);
        let gives = last.gives.is_some();
        let asks_each = each && (!steps.is_empty() || !absences.is_empty() || of_a_clause || gives);
        self.waited = Some(Box::new(Waited {
            each,
            asks_each,
            some_go: asks_each || (each && some_are_gone),
            closure,
            alias,
            after,
            steps: before_steps,
            absences: before_absences,
            clauses: before_clauses,
        }));
        if some_stop {
            // The steps that an event takes a run to from the closure. Past them one
            // event waits, always, and the alias names the last until a step takes it.
            for step in self.steps_after(closure) {
                self.states[step].asks = Asks::Any;
            }
        }
        for step in steps {
            self.states[step].asks = Asks::Each;
        }
        for absence in absences {
            if let Some(info) = &mut self.states[absence].negation_info {
                info.asks_each = true;
            }
        }
    }

    /// The alias of the closure that ends the pattern, when `run` is in it.
    pub(crate) fn final_closure_of(&self, run: &Run) -> Option<&str> {
        let at = self.states.get(run.current_state)?;
        at.alias.as_deref().filter(|_| at.is_final_kleene())
    }

    /// How many numbers a run takes, `most` being how many events a closure lists.
    pub(crate) fn numbers_a_run(&self, most: u32) -> u32 {
        self.waited.as_ref().map_or(1, |_| most.max(1))
    }

    /// The closure whose events each wait for their own, if `run` went through it.
    pub(crate) fn waited_in(&self, run: &Run) -> Option<&Waited> {
        let waited = self.waited.as_deref()?;
        let taken = run.kleene_capture.as_deref()?;
        taken.lists(&waited.alias).then_some(waited)
    }
}

/// Whether `state` takes an event under `alias`.
fn takes_the_alias(state: &State, alias: &str) -> bool {
    aliases_bound(state).any(|bound| bound == alias)
}

impl State {
    /// Whether this is a closure that ends the pattern ([`Nfa::has_final_kleene`]).
    pub(crate) fn is_final_kleene(&self) -> bool {
        self.state_type == StateType::Kleene && self.self_loop && self.has_epsilon_to_accept
    }

    /// The closure has just taken `event`, which gives a match only if it meets
    /// [`State::gives`]: it waits no more when it does not, and is the last that the closure
    /// took all the same, for what ends it ([`State::end_reads_it`]). One past those that the
    /// closure lists does not wait.
    pub(crate) fn let_the_last_go(
        &self,
        run: &mut Run,
        nfa: &Nfa,
        event: &SharedEvent,
        evaluator: Option<&dyn ExprEvaluator>,
    ) {
        let gives = |condition: &Predicate| takes(condition, event, &run.captured, evaluator);
        if self.gives.as_deref().is_none_or(gives) {
            return;
        }
        let taken = run.kleene_capture.as_deref();
        let place = taken.and_then(|taken| taken.place_of(self.alias.as_deref(), event));
        if let Some((waited, place)) = nfa.waited_in(run).zip(place) {
            waited.let_go(run, &[place]);
            if self.end_reads_it() {
                waited.name(run, Arc::clone(event));
            }
        }
    }
}

impl Waited {
    /// The closure `state` took the event at hand past those that it lists: it waits for
    /// nothing, and its match does not come.
    pub(crate) fn note_past_the_list(&self, state: usize) {
        if self.asks_each && state == self.closure {
            let noted = PAST_THE_LIST.get();
            PAST_THE_LIST.set(PastTheList {
                unasked: true,
                ..noted
            });
        }
    }

    /// How many events the closure lists.
    fn listed(&self, run: &Run) -> u32 {
        let taken = run.kleene_capture.as_deref();
        taken.map_or(0, |taken| taken.len_of(&self.alias))
    }

    /// Whether the step at `state` may take `event` for one that waits ([`Look`]).
    pub(crate) fn step_may_take(&self, state: usize, run: &Run, event: &Event) -> bool {
        let look = self.steps.get(state);
        look.is_none_or(|look| look.may_fit(self, run, event))
    }

    /// Whether the absence that leads to `next` may forbid `event` to one that waits.
    pub(crate) fn absence_may_forbid(&self, next: usize, run: &Run, event: &Event) -> bool {
        let look = self.absences.get(next);
        look.is_none_or(|look| look.may_fit(self, run, event))
    }

    /// The look before the `.not()` numbered `clause`.
    pub(crate) fn before_clause(&self, clause: usize) -> Option<&Look> {
        self.clauses.get(clause)
    }

    /// Ask `holds` of each event that waits ([`KleeneCapture::ask`]).
    pub(crate) fn ask(
        &self,
        run: &mut Run,
        holds: impl FnMut(&SharedEvent, &FxHashMap<String, SharedEvent>) -> bool,
    ) -> Answers {
        let taken = run.kleene_capture.as_deref();
        let answers = taken.and_then(|taken| taken.ask(&self.alias, &mut run.captured, holds));
        answers.unwrap_or_default()
    }

    /// Whether `holds` says yes of an event that waits, `run` left as it is.
    pub(crate) fn one_says(
        &self,
        run: &Run,
        holds: impl Fn(&FxHashMap<String, SharedEvent>) -> bool,
    ) -> bool {
        let mut captured = run.captured.clone();
        let taken = run.kleene_capture.as_deref();
        let asked = |taken: &KleeneCapture| {
            taken.ask(&self.alias, &mut captured, |_, captured| holds(captured))
        };
        taken.and_then(asked).is_some_and(|all| !all.yes.is_empty())
    }

    /// Whether `run` is in the closure, which takes more events.
    pub(crate) const fn is_open(&self, run: &Run) -> bool {
        run.current_state == self.closure
    }

    /// Whether the closure takes more events: `run` is in it, or at the `and` beside which it goes
    /// on.
    pub(crate) fn goes_on(&self, nfa: &Nfa, run: &Run) -> bool {
        self.is_open(run) || open_closure(nfa, run).is_some()
    }

    /// Whether `run` began with the first event of the closure.
    pub(crate) fn opened(&self, run: &Run) -> bool {
        let taken = run.kleene_capture.as_deref();
        let of_it = taken.and_then(|taken| taken.listed(&self.alias).first());
        let first = run.stack.first().map(|entry| &entry.event);
        matches!((first, of_it), (Some(first), Some(of_it)) if Arc::ptr_eq(first, of_it))
    }

    /// Whether an event that the closure lists waits no more.
    pub(crate) fn some_are_gone(&self, run: &Run) -> bool {
        let taken = run.kleene_capture.as_deref();
        taken.is_some_and(|taken| !taken.gone(Some(&self.alias)).is_empty())
    }

    /// The events that wait, each with its place in the closure's list.
    pub(crate) fn waiting<'r>(
        &self,
        run: &'r Run,
    ) -> impl Iterator<Item = (u32, &'r SharedEvent)> + use<'_, 'r> {
        let taken = run.kleene_capture.as_deref().into_iter();
        taken.flat_map(|taken| taken.waiting(&self.alias))
    }

    /// Add to `listed` the events that the closure of `run` lists.
    pub(crate) fn list(&self, run: &Run, listed: &mut Vec<Listed>) {
        let taken = run.kleene_capture.as_deref();
        let events = taken.map_or(&[][..], |taken| taken.listed(&self.alias));
        let gone = taken.map_or(&[][..], |taken| taken.gone(Some(&self.alias)));
        listed.extend((0..).zip(events).map(|(place, event)| Listed {
            seq: run.seq,
            event: Arc::clone(event),
            gone: gone.contains(&place),
        }));
    }

    /// Whether an event waits.
    pub(crate) fn one_waits(&self, run: &Run) -> bool {
        self.last(run).is_some()
    }

    /// The last event that waits. Where the match is not one event's (`each`), one
    /// that the closure takes past its list waits as those before it.
    fn last<'r>(&self, run: &'r Run) -> Option<&'r SharedEvent> {
        let taken = run.kleene_capture.as_deref()?;
        if !self.each && taken.past(&self.alias) > 0 {
            return run.captured.get(&*self.alias);
        }
        taken.last_waiting(&self.alias)
    }

    /// Whether the alias names an event of the closure in `run`: no step past it has
    /// taken the alias again.
    pub(crate) fn has_the_alias(&self, run: &Run) -> bool {
        let alias = Some(&*self.alias);
        let mut taken = run.stack.iter().rev();
        let last = taken.find(|entry| entry.alias.as_deref() == alias);
        let listed = run.kleene_capture.as_deref().zip(last);
        listed.is_some_and(|(listed, last)| listed.place_of(alias, &last.event).is_some())
    }

    /// Whether nothing can come of `run` any more: none of its events waits, and
    /// the closure is over, or lists no more than the `most` it has.
    pub(crate) fn is_over(&self, nfa: &Nfa, run: &Run, most: u32) -> bool {
        !self.one_waits(run) && (!self.goes_on(nfa, run) || self.listed(run) >= most)
    }

    /// The events at `places` wait no more.
    pub(crate) fn let_go(&self, run: &mut Run, places: &[u32]) {
        if places.is_empty() {
            return;
        }
        if let Some(taken) = run.kleene_capture.as_deref_mut() {
            taken.let_go(&self.alias, places);
        }
        if !self.is_open(run) && self.has_the_alias(run) {
            self.name_the_last(run);
        }
    }

    /// Only the events at `places` wait from now on.
    pub(crate) fn keep(&self, run: &mut Run, places: &[u32]) {
        if let Some(taken) = run.kleene_capture.as_deref_mut() {
            taken.let_the_others_go(&self.alias, places);
        }
        self.name_the_last(run);
    }

    /// Have the alias name the last event that waits, for the conditions that are
    /// read once for the run. Returns the one it named.
    pub(crate) fn name_the_last(&self, run: &mut Run) -> Option<SharedEvent> {
        let last = Arc::clone(self.last(run)?);
        self.name(run, last)
    }

    /// Have the alias name `event`. Returns the one it named.
    pub(crate) fn name(&self, run: &mut Run, event: SharedEvent) -> Option<SharedEvent> {
        let named = run.captured.get_mut(&*self.alias)?;
        Some(std::mem::replace(named, event))
    }

    /// The number of a copy of `run` that holds some of its events, `run` keeping
    /// `kept` of them.
    const fn after(run: &Run, kept: usize) -> u64 {
        run.seq + kept as u64
    }

    /// The number of a copy of `run` that holds the events `run` has just let go.
    pub(crate) fn number_after(&self, run: &Run) -> u64 {
        let taken = run.kleene_capture.as_deref();
        let kept = taken.map_or(0, |taken| taken.how_many_wait(&self.alias));
        Self::after(run, kept)
    }

    /// The copy of `run`, which an event takes further for those of its events at
    /// `places`, that waits on for the others. It takes no more events in the
    /// closure.
    pub(crate) fn for_the_others(&self, nfa: &Nfa, run: &Run, places: &[u32]) -> Run {
        let mut copy = run.clone();
        copy.seq = Self::after(run, places.len());
        if self.is_open(&copy) {
            copy.current_state = self.after;
        }
        self.let_go(&mut copy, places);
        // The run leaves with this event the `or`s that the closure ends, not one that it
        // stands before.
        let state = copy.current_state;
        let is_left = |m: &OrFamily| nfa.or_groups[m.group].is_left_at(state);
        (copy.or_families).retain(|m| !m.forked.is_empty() || !is_left(m));
        copy
    }

    /// Give each event of `run` at `places` a run of its own, where it waits alone, and
    /// leave the others in `run`, when it can still give a match. Where `ends`, it takes no
    /// more events in the closure: it began with one that would open no run now, and the next
    /// one opens a run.
    ///
    /// In an `or`, the members of a family that hold an event are a family of its own from
    /// then on: the first to leave the `or` ends the others for that event alone. An
    /// alternative that had begun before the event was read stays closed to it. `families`
    /// holds the number, by the number of the former family and the place of the event.
    pub(crate) fn set_apart(
        &self,
        nfa: &Nfa,
        mut run: Run,
        places: &[u32],
        ends: bool,
        families: &mut FxHashMap<(u64, u32), u64>,
    ) -> Vec<Run> {
        let waiting: Vec<u32> = self.waiting(&run).map(|(place, _)| place).collect();
        let mut alone = |&place: &u32| {
            let others: Vec<u32> = waiting.iter().copied().filter(|&p| p != place).collect();
            let mut copy = self.for_the_others(nfa, &run, &others);
            for m in &mut copy.or_families {
                let of_its_own = families.entry((m.family, place));
                m.family = *of_its_own.or_insert_with(OrFamily::next_id);
            }
            Self::end_beside_the_and(nfa, &mut copy);
            copy
        };
        let copies: Vec<Run> = places.iter().map(&mut alone).collect();
        if ends {
            let seq = run.seq;
            run = self.for_the_others(nfa, &run, places);
            run.seq = seq;
            Self::end_beside_the_and(nfa, &mut run);
        } else {
            self.let_go(&mut run, places);
        }
        let goes_on = self.goes_on(nfa, &run) || self.one_waits(&run);
        goes_on.then_some(run).into_iter().chain(copies).collect()
    }

    /// The closure that goes on beside the `and` of `run` takes no more events.
    fn end_beside_the_and(nfa: &Nfa, run: &mut Run) {
        if let Some(and) = run.and_state.as_deref_mut() {
            and.closure_is_over = nfa.states[run.current_state].closure.is_some();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::DateTime;
    use varpulis_core::{Event, Value};

    use super::super::types::{CompareOp, EmissionMode, MatchResult, SasePattern};
    use super::super::{BackpressureStrategy, PatternBuilder as P, SaseEngine};
    use super::*;

    fn step(event_type: &str, alias: &str, predicate: Option<Predicate>) -> SasePattern {
        SasePattern::Event {
            event_type: event_type.into(),
            predicate,
            alias: Some(alias.into()),
        }
    }

    fn all(event_type: &str, alias: &str, predicate: Option<Predicate>) -> SasePattern {
        P::one_or_more(step(event_type, alias, predicate))
    }

    fn compare(field: &str, op: CompareOp, value: i64) -> Predicate {
        let (field, value) = (field.into(), Value::Int(value));
        Predicate::Compare { field, op, value }
    }

    fn with(field: &str, op: CompareOp, alias: &str, of: &str) -> Predicate {
        Predicate::CompareRef {
            field: field.into(),
            op,
            ref_alias: alias.into(),
            ref_field: of.into(),
        }
    }

    fn both(left: Predicate, right: Predicate) -> Predicate {
        Predicate::And(Box::new(left), Box::new(right))
    }

    /// `A 1 10` at second 0, the next event a second later: the type, `k` and `v`.
    fn events(written: &str) -> Vec<Event> {
        let event = |(at, written): (usize, &str)| {
            let mut said = written.split(' ');
            let mut event = Event::new(said.next().unwrap());
            for (field, value) in ["k", "v"].into_iter().zip(said) {
                event = event.with_field(field, Value::Int(value.parse().unwrap()));
            }
            event.with_timestamp(DateTime::from_timestamp(1_600_000_000 + at as i64, 0).unwrap())
        };
        written.split(", ").enumerate().map(event).collect()
    }

    /// The `v` of the event under `b`, and how many the match holds under it.
    fn of_b(m: &MatchResult) -> (i64, usize) {
        let of_b = m.stack.iter().filter(|e| e.alias.as_deref() == Some("b"));
        (m.captured["b"].get_int("v").unwrap(), of_b.count())
    }

    /// What each of the events written gives, and how many runs are open after it.
    fn given(engine: &mut SaseEngine, written: &str) -> Vec<(Vec<(i64, usize)>, usize)> {
        let mut given = Vec::new();
        for event in events(written) {
            let matches = engine.process(&event);
            let matches = matches.iter().map(of_b).collect();
            given.push((matches, engine.stats().active_runs));
        }
        given
    }

    /// A condition asks each event of the closure unless what it reads of it is
    /// the same in all of them: a field said to be tied, or the key of the partition.
    #[test]
    fn a_condition_with_one_answer_for_the_closure_is_asked_once() {
        use CompareOp::{Eq, Ge};
        let same = || with("k", Eq, "b", "k");
        let k: &[&str] = &["k"];
        for (tied, key, later, asks) in [
            (&[][..], None, same(), Asks::Each),
            (k, None, same(), Asks::Nothing),
            (&["v"], None, same(), Asks::Each),
            (&["v", "k"], None, same(), Asks::Nothing),
            (&[], Some("k"), same(), Asks::Nothing),
            (&[], Some("v"), same(), Asks::Each),
            (k, None, with("v", Ge, "b", "k"), Asks::Nothing),
            (k, None, both(same(), with("v", Ge, "b", "v")), Asks::Each),
            (k, None, Predicate::Not(Box::new(same())), Asks::Each),
            (&[], None, with("k", Eq, "a", "k"), Asks::Nothing),
            (&[], None, compare("k", Eq, 3), Asks::Nothing),
        ] {
            let said = format!("{tied:?} by {key:?} -> C where {later:?}");
            let pattern = P::seq(vec![
                step("A", "a", None),
                all("B", "b", None),
                step("C", "c", Some(later)),
            ]);
            let tied = Tied {
                fields: tied.iter().map(|field| (*field).to_string()).collect(),
                times: Vec::new(),
            };
            let mut engine = SaseEngine::new(pattern).with_fields_tied(tied);
            if let Some(key) = key {
                engine = engine.with_partition_by(key.into());
            }
            let asked = |engine: &SaseEngine| {
                let states = engine.nfa().states.iter();
                let mut last = states.filter(|state| state.alias.as_deref() == Some("c"));
                last.next().unwrap().asks
            };
            assert_eq!(asked(&engine), asks, "{said}");
            // The other modes ask the run.
            for mode in [EmissionMode::Longest, EmissionMode::Subsets] {
                engine = engine.with_emission_mode(mode);
                assert_eq!(asked(&engine), Asks::Nothing, "{said}, {mode:?}");
            }
        }
    }

    /// An event that does not meet the condition on those that give a match is in
    /// the closure, and waits for nothing: a step takes no event while no other
    /// waits. The run is over once none does and the closure lists no more.
    #[test]
    fn an_event_that_gives_no_match_is_in_the_closure_and_waits_for_nothing() {
        let large = || compare("v", CompareOp::Gt, 1000);
        let pattern = |start: bool| {
            let closure_on = [all("B", "b", None), step("C", "c", None)];
            let start = start.then(|| step("A", "a", None));
            P::seq(start.into_iter().chain(closure_on).collect())
        };
        let mut engine = SaseEngine::new(pattern(true)).with_matches_where(large());
        assert_eq!(
            given(
                &mut engine,
                "A 1 0, B 1 50, C 1 0, B 1 5000, B 1 60, B 1 7000, C 1 0"
            ),
            [
                (vec![], 1),
                (vec![], 1),
                (vec![], 1),
                (vec![], 1),
                (vec![], 1),
                (vec![], 1),
                (vec![(5000, 2), (7000, 4)], 0),
            ]
        );
        // The closure starts the pattern: each event opens a run of its own too.
        let mut engine = SaseEngine::new(pattern(false)).with_matches_where(large());
        assert_eq!(
            given(&mut engine, "B 1 50, C 1 0, B 1 5000, C 1 0"),
            [
                (vec![], 1),
                (vec![], 1),
                (vec![], 2),
                (vec![(5000, 2), (5000, 1)], 0)
            ]
        );
        // A list of two events, and one past it.
        for (lines, matches, open) in [
            (
                "A 1 0, B 1 50, B 1 60, B 1 5000, C 1 0",
                vec![],
                [1, 1, 0, 0, 0],
            ),
            (
                "A 1 0, B 1 5000, B 1 7000, B 1 50, C 1 0",
                vec![(5000, 1), (7000, 2)],
                [1, 1, 1, 1, 0],
            ),
        ] {
            let engine = SaseEngine::new(pattern(true)).with_matches_where(large());
            let mut given = given(&mut engine.with_max_kleene_events(2), lines);
            let runs: Vec<usize> = given.iter().map(|(_, runs)| *runs).collect();
            assert_eq!(
                (given.pop().unwrap().0, runs),
                (matches, open.to_vec()),
                "{lines}"
            );
        }
    }

    /// The copy that waits for the other events takes a place among the runs. At
    /// the cap it is lost and counted, and the run that took the event goes on.
    #[test]
    fn at_the_cap_the_events_that_wait_on_are_lost_and_counted() {
        let same = || Some(with("k", CompareOp::Eq, "b", "k"));
        let pattern = || {
            let steps = vec![
                step("A", "a", None),
                all("B", "b", None),
                step("C", "c", same()),
                step("D", "d", same()),
            ];
            P::within(P::seq(steps), Duration::from_mins(1))
        };
        let lines = "A 0 0, B 1 10, B 2 20, C 1 0, D 1 0, C 2 0, D 2 0";
        for (max, open, second, dropped) in [
            (2, [1, 1, 1, 2, 1, 1, 0], vec![(20, 2)], 0),
            (1, [1, 1, 1, 1, 0, 0, 0], vec![], 1),
        ] {
            let mut engine = SaseEngine::new(pattern()).with_max_runs(max);
            let given = given(&mut engine, lines);
            let runs: Vec<usize> = given.iter().map(|(_, runs)| *runs).collect();
            assert_eq!(runs, open, "{max} runs");
            assert_eq!(given[4].0, [(10, 1)], "{max} runs");
            assert_eq!(given[6].0, second, "{max} runs");
            assert_eq!(engine.total_runs_dropped, dropped, "{max} runs");
        }
        // It does not take the place of the run that it is cut from.
        for strategy in [
            BackpressureStrategy::EvictOldest,
            BackpressureStrategy::EvictLeastProgress,
        ] {
            let engine = SaseEngine::new(pattern()).with_max_runs(1);
            let mut engine = engine.with_backpressure(strategy);
            assert_eq!(given(&mut engine, lines)[4].0, [(10, 1)]);
            let lost = (engine.total_runs_dropped, engine.total_runs_evicted);
            assert_eq!(lost, (1, 0));
        }
    }

    /// A look at a run, before its events are asked, says no only where each of them
    /// would, with nothing counted: the engine gives the same matches, holds the same
    /// runs and counts the same events without it.
    #[test]
    fn a_look_before_the_asking_changes_nothing() {
        use CompareOp::{Eq, Ge, Lt, NotEq};
        let mut state = 7_u64;
        let mut pick = |n: usize| {
            state = state.wrapping_mul(6_364_136_223_846_793_005);
            state = state.wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % n
        };
        let (mut matches, mut uncounted, mut looks) = (0, 0, 0);
        for _ in 0..3_000 {
            let mut condition = None;
            for _ in 0..=pick(3) {
                let part = match pick(9) {
                    0..=2 => with("k", Eq, "b", "k"),
                    3 => with("k", Eq, "a", "k"),
                    4 => with("v", Ge, "b", "v"),
                    5 => with("v", NotEq, "b", "k"),
                    6 => with("v", Lt, "a", "v"),
                    7 => compare("v", Ge, 1),
                    _ => Predicate::Not(Box::new(with("v", Eq, "b", "v"))),
                };
                condition = Some(match condition {
                    None => part,
                    Some(before) if pick(6) == 0 => Predicate::Or(Box::new(before), Box::new(part)),
                    Some(before) => both(before, part),
                });
            }
            let first = [step("A", "a", None), all("B", "b", None)];
            let c = |condition| step("C", "c", condition);
            let shape = pick(4);
            let last = match shape {
                0 => vec![c(condition.clone())],
                1 => vec![P::not(c(condition.clone())), step("D", "d", None)],
                2 => vec![c(condition.clone()), step("D", "d", None)],
                _ => vec![step("D", "d", None)],
            };
            let pattern = P::seq(first.into_iter().chain(last).collect());
            let mut engine = SaseEngine::new(pattern.clone());
            let mut asks_all = SaseEngine::new(pattern);
            if shape == 3 {
                engine.add_negation("C".into(), condition.clone());
                asks_all.add_negation("C".into(), condition.clone());
            }
            if let Some(waited) = asks_all.nfa_mut().waited.as_mut() {
                let seen = |looks: &[Look]| looks.iter().any(|look| !look.each.is_empty());
                let all = [&waited.steps, &waited.absences, &waited.clauses];
                looks += u32::from(all.into_iter().any(|looks| seen(looks)));
                waited.steps.clear();
                waited.absences.clear();
                waited.clauses.clear();
            }
            for at in 0..14 {
                let ty = ["A", "B", "B", "C", "C", "D"][if at == 0 { 0 } else { pick(6) }];
                let mut event = Event::new(ty);
                for field in ["k", "v"] {
                    let value = match pick(12) {
                        0 => continue,
                        1 => Value::Null,
                        2 => Value::str("1"),
                        3 => Value::array(vec![Value::Int(1)]),
                        4 => Value::Float(1.0),
                        5 => Value::Float(f64::NAN),
                        _ => Value::Int(pick(3) as i64),
                    };
                    event = event.with_field(field, value);
                }
                let at = DateTime::from_timestamp(1_600_000_000 + at, 0).unwrap();
                let event = event.with_timestamp(at);
                let given = |engine: &mut SaseEngine| {
                    let matches = engine.process(&event);
                    let events = |m: &MatchResult| {
                        let places = m.stack.iter().map(|e| e.event.timestamp);
                        (m.captured["b"].timestamp, places.collect::<Vec<_>>())
                    };
                    let matches: Vec<_> = matches.iter().map(events).collect();
                    let stats = engine.stats();
                    (
                        matches,
                        stats.active_runs,
                        engine.total_events_without_value,
                    )
                };
                let (with_it, without) = (given(&mut engine), given(&mut asks_all));
                assert_eq!(with_it, without, "shape {shape}, {condition:?}, {event:?}");
                matches += with_it.0.len();
                uncounted = with_it.2.max(uncounted);
            }
        }
        // The programs do what is compared: they match, leave values out, and look.
        assert!(
            matches > 5_000 && uncounted > 3 && looks > 1_500,
            "{matches} {uncounted} {looks}"
        );
    }
}
