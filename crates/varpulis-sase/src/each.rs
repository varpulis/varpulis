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
//! Which conditions are asked so is known as the pattern loads
//! ([`Nfa::let_each_wait`]). One whose answer is the same for all the events of a
//! closure is asked once for the run, as in the other emission modes:
//! `all LoginFailed as f where user == first.user -> LoginOk where user == f.user`.

use std::sync::Arc;

use rustc_hash::FxHashMap;

use super::kleene::{Answers, KleeneCapture};
use super::nfa::{aliases_before, aliases_bound, Nfa, State, StateType};
use super::predicate::takes;
use super::run::Run;
use super::run_index::{compares_only, fields_tied, reads_only, Earlier};
use super::types::{GlobalNegation, Predicate, SharedEvent};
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
    pub(crate) closure: usize,
    pub(crate) alias: Arc<str>,
    /// Where a run waits once the closure is over and before the next step has
    /// taken an event: at the negated step right after the closure, or else at
    /// the closure's exit.
    pub(crate) after: usize,
}

impl Nfa {
    /// Say what each step, each absence and each of `clauses`, the `.not()`s of the
    /// pattern, asks of the events of the last closure: under `.each()` (`each`),
    /// when no closure ends the pattern. `key` is the field of `partition by`.
    ///
    /// A condition that reads the alias of the closure asks each event, unless
    /// what it reads there is the same in all of them ([`fields_tied`]). An absence
    /// or a `.not()` that says one thing of them all ends the run, whatever the form
    /// of its condition: the closure takes no event after it. In an
    /// `and` or an `or` it is read with the last event that waits, and so is the
    /// one of a step past another that takes the same alias.
    pub(crate) fn let_each_wait(
        &mut self,
        each: bool,
        key: Option<&str>,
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
        if !each || self.has_final_kleene() {
            return;
        }
        let is_closure = |state: &&State| state.state_type == StateType::Kleene && state.self_loop;
        let mut closures = self.states.iter().filter(is_closure);
        let Some((last, alias)) = closures
            .next_back()
            .and_then(|last| Some((last, last.alias.clone()?)))
        else {
            return;
        };
        let takes_it = |state: &State| aliases_bound(state).any(|bound| bound == &*alias);
        if closures.any(takes_it) {
            return;
        }
        let exit = last.epsilon_transitions.iter().find(|&&to| to != last.id);
        let Some(&exit) = exit else {
            return;
        };
        // An `or` right after the closure can start with an absence: the run is
        // before all its alternatives.
        let after = match self.states[exit].transitions[..] {
            [next] if self.states[next].negation_info.is_some() => next,
            _ => exit,
        };
        let closure = last.id;

        let before = &aliases_before(self)[closure];
        let own = last.predicate.as_ref();
        let mut tied =
            own.map_or_else(Vec::new, |own| fields_tied(own, &alias, Earlier { before }));
        tied.extend(key);
        let asks_each = |condition: Option<&Predicate>| {
            condition.is_some_and(|condition| !compares_only(condition, &alias, &tied))
        };
        let forbids_each = |condition: Option<&Predicate>| {
            condition.is_some_and(|condition| !reads_only(condition, &alias, &tied))
        };
        // The states come in the order of the pattern.
        let later = &self.states[closure + 1..];
        let taken_again = later.iter().find(|state| takes_it(state)).map(|s| s.id);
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
        let mut some_stop = !absences.is_empty() || last.gives.is_some();
        if taken_again.is_none() {
            for clause in clauses {
                clause.asks_each = forbids_each(clause.predicate.as_ref());
                some_stop |= clause.asks_each;
            }
        }
        if !some_stop && steps.is_empty() {
            return;
        }

        self.waited = Some(Box::new(Waited {
            closure,
            alias,
            after,
        }));
        if some_stop {
            for state in &mut self.states[closure + 1..] {
                if state.event_type.is_some() || state.and_config.is_some() {
                    state.asks = Asks::Any;
                }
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

    /// The closure whose events each wait for their own, if `run` went through it.
    pub(crate) fn waited_in(&self, run: &Run) -> Option<&Waited> {
        let waited = self.waited.as_deref()?;
        let taken = run.kleene_capture.as_deref()?;
        taken.lists(&waited.alias).then_some(waited)
    }
}

impl State {
    /// The closure has just taken `event`, which gives a match only if it meets
    /// [`State::gives`]: it waits no more when it does not. One past those that the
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
        }
    }
}

impl Waited {
    /// How many events the closure lists.
    fn listed(&self, run: &Run) -> u32 {
        let taken = run.kleene_capture.as_deref();
        taken.map_or(0, |taken| taken.len_of(&self.alias))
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

    /// What `read` says of `run` with no event under the alias of the closure.
    pub(crate) fn without<T>(&self, run: &mut Run, read: impl FnOnce(&Run) -> T) -> T {
        let named = run.captured.remove_entry(&*self.alias);
        let answer = read(run);
        run.captured.extend(named);
        answer
    }

    /// Whether an event that the closure lists waits no more.
    pub(crate) fn some_are_gone(&self, run: &Run) -> bool {
        let taken = run.kleene_capture.as_deref();
        taken.is_some_and(|taken| !taken.gone(Some(&self.alias)).is_empty())
    }

    /// Whether an event waits.
    pub(crate) fn one_waits(&self, run: &Run) -> bool {
        self.last(run).is_some()
    }

    fn last<'r>(&self, run: &'r Run) -> Option<&'r SharedEvent> {
        run.kleene_capture.as_deref()?.last_waiting(&self.alias)
    }

    /// Whether nothing can come of `run` any more: none of its events waits, and
    /// the closure is over, or lists no more than the `most` it has.
    pub(crate) fn is_over(&self, run: &Run, most: u32) -> bool {
        !self.one_waits(run) && (!self.is_open(run) || self.listed(run) >= most)
    }

    /// The events at `places` wait no more.
    pub(crate) fn let_go(&self, run: &mut Run, places: &[u32]) {
        if let Some(taken) = run.kleene_capture.as_deref_mut() {
            taken.let_go(&self.alias, places);
        }
        if !self.is_open(run) {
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

    /// The copy of `run`, which an event takes further for those of its events at
    /// `places`, that waits on for the others. It takes no more events in the
    /// closure.
    pub(crate) fn for_the_others(&self, nfa: &Nfa, run: &Run, places: &[u32]) -> Run {
        let mut copy = run.clone();
        copy.seq = Run::next_seq();
        if self.is_open(&copy) {
            copy.current_state = self.after;
        }
        self.let_go(&mut copy, places);
        // The run leaves with this event the `or`s that the closure ends.
        let state = copy.current_state;
        (copy.or_families).retain(|m| !nfa.or_groups[m.group].is_left_at(state));
        copy
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::DateTime;
    use varpulis_core::{Event, Value};

    use super::super::types::{CompareOp, EmissionMode, MatchResult, SasePattern};
    use super::super::{PatternBuilder as P, SaseEngine};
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
    /// the same in all of them: a field that the closure's own condition makes
    /// equal to a constant, to a field of an earlier event or to itself in the event
    /// before, or the key of the partition.
    #[test]
    fn a_condition_with_one_answer_for_the_closure_is_asked_once() {
        use CompareOp::{Eq, Ge};
        let own = || Some(with("k", Eq, "a", "k"));
        let same = || with("k", Eq, "b", "k");
        for (closure, key, later, asks) in [
            (None, None, same(), Asks::Each),
            (own(), None, same(), Asks::Nothing),
            (Some(compare("k", Eq, 3)), None, same(), Asks::Nothing),
            (Some(with("k", Eq, "b", "k")), None, same(), Asks::Nothing),
            (None, Some("k"), same(), Asks::Nothing),
            (None, Some("v"), same(), Asks::Each),
            (Some(with("k", Ge, "a", "k")), None, same(), Asks::Each),
            (own(), None, with("v", Ge, "b", "k"), Asks::Nothing),
            (
                own(),
                None,
                both(same(), with("v", Ge, "b", "v")),
                Asks::Each,
            ),
            (own(), None, Predicate::Not(Box::new(same())), Asks::Each),
            (None, None, with("k", Eq, "a", "k"), Asks::Nothing),
            (None, None, compare("k", Eq, 3), Asks::Nothing),
        ] {
            let said = format!("all B where {closure:?} by {key:?} -> C where {later:?}");
            let pattern = P::seq(vec![
                step("A", "a", None),
                all("B", "b", closure),
                step("C", "c", Some(later)),
            ]);
            let mut engine = SaseEngine::new(pattern);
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
    }
}
