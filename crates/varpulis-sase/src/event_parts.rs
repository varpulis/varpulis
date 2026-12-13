//! The parts of a condition that read the event alone, read once per event.
//!
//! A run reads a step's condition against the event and the events it
//! captured before the step, under the aliases of the steps before it
//! ([`Earlier`]). A part of the condition that names none of those aliases,
//! and calls nothing whose value may differ between two calls
//! ([`ExprEvaluator::reads_only_events`]), finds nothing a run captured: it
//! gives every run waiting at the step the same verdict. The `.where()` of
//! the stream the step names is such a part ([`Predicate::inherited`]).
//!
//! For each condition a run waits on, the engine reads those parts once per
//! event, before any run reads anything: the stream's `.where()` first,
//! quietly, then the step's own parts that read the event alone, in the
//! order written ([`EventParts::read_before_runs`]). When they do not all
//! hold, no run reads more of that condition, and the predicate index
//! looks up no run for it. Otherwise each run reads the rest, in the order
//! [`in_reading_order`] gives it: its equalities with earlier events, its
//! other comparisons with them, then the rest.
//!
//! A part read once per event counts a value it leaves out once per event
//! and condition, however many runs wait on it and however the engine
//! finds them.
//!
//! [`Earlier`]: crate::run_index::Earlier
//! [`in_reading_order`]: crate::run_index::in_reading_order

use rustc_hash::FxHashMap;
use varpulis_core::Event;

use crate::advance::{waits_at, Waiting};
use crate::clock::Timestamp;
use crate::nfa::{aliases_before, all_aliases, operand_names, Nfa};
use crate::predicate::{expr_references_alias, takes};
use crate::run::Run;
use crate::run_index::{collect_conjuncts, RunIndex};
use crate::types::{GlobalNegation, Predicate, SharedEvent};
use crate::ExprEvaluator;

/// A condition with parts that read the event alone.
#[derive(Debug)]
struct Site {
    /// The parts read once per event: the `.where()` of the stream the step
    /// names, then the step's own parts that read the event alone, in the
    /// order written.
    event: Predicate,
    /// What each run reads once they hold, in its reading order; `None`
    /// when every part reads the event alone.
    rest: Option<Predicate>,
}

/// The conditions of an engine that have parts reading the event alone, and
/// what those parts gave the event being processed.
#[derive(Debug, Default)]
pub(crate) struct EventParts {
    sites: Vec<Site>,
    /// The event types a step, an operand of an `and` or an absence with a
    /// site is read for.
    types: Vec<String>,
    /// Whether such a step has no event type: it is read for every type.
    every_type: bool,
    /// By state: the site of the state's own condition.
    step: Vec<Option<usize>>,
    /// By the state an absence confirms the run to
    /// (`NegationInfo::continue_state`, `NegationConstraint::next_state`):
    /// the site of the negated step's condition.
    absence: Vec<Option<usize>>,
    /// By AND state, branch and option: the site of the option's `where`.
    options: Vec<Vec<Vec<Option<usize>>>>,
    /// By `.not()` clause, in the order they were added.
    clauses: Vec<Option<usize>>,
    /// The event being processed, counted from 1; 0 never matches.
    generation: u64,
    /// By site: `generation << 1`, and whether the parts held, for the
    /// event they were last read for.
    verdicts: Vec<u64>,
    /// By site: the event it was last marked for reading.
    marks: Vec<u64>,
    /// By state: the event for which a run there with no absence, no `and`
    /// and no `or` family was last walked; such runs all wait on the same
    /// conditions.
    walked: Vec<u64>,
    /// The sites marked for the event being processed.
    marked: Vec<usize>,
    /// Between [`EventParts::read_before_runs`] and
    /// [`EventParts::end_pass`]: every condition a run reads was read
    /// before the runs. Checked in debug builds.
    pass: bool,
}

impl EventParts {
    /// The sites of `nfa`'s conditions and of the `.not()` clauses, each
    /// read with `evaluator`: what it may call decides which parts read the
    /// event alone. Without an evaluator an expression has no value, for
    /// every run alike.
    pub(crate) fn new(
        nfa: &Nfa,
        negations: &[GlobalNegation],
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> Self {
        let states = nfa.states.len();
        let mut parts = Self {
            step: vec![None; states],
            absence: vec![None; states],
            options: vec![Vec::new(); states],
            walked: vec![0; states],
            generation: 1,
            ..Self::default()
        };
        let before = aliases_before(nfa);
        for (id, state) in nfa.states.iter().enumerate() {
            if let Some(predicate) = &state.predicate {
                parts.step[id] = parts.site(
                    predicate,
                    &before[id],
                    evaluator,
                    Some(state.event_type.as_deref()),
                );
            }
            if let Some(info) = &state.negation_info {
                if let Some(predicate) = &info.predicate {
                    let site = parts.site(
                        predicate,
                        &before[id],
                        evaluator,
                        Some(Some(&info.forbidden_type)),
                    );
                    if let Some(slot) = parts.absence.get_mut(info.continue_state) {
                        *slot = site;
                    }
                }
            }
            if let Some(config) = &state.and_config {
                let names = operand_names(&before[id], config);
                parts.options[id] = config
                    .branches
                    .iter()
                    .zip(&names)
                    .map(|(branch, names)| {
                        branch
                            .options
                            .iter()
                            .map(|option| {
                                option.predicate.as_ref().and_then(|predicate| {
                                    parts.site(
                                        predicate,
                                        names,
                                        evaluator,
                                        Some(Some(&option.event_type)),
                                    )
                                })
                            })
                            .collect()
                    })
                    .collect();
            }
        }
        // A `.not()` clause judges a run wherever it waits.
        let all = all_aliases(nfa);
        parts.clauses = negations
            .iter()
            .map(|negation| {
                negation
                    .predicate
                    .as_ref()
                    .and_then(|predicate| parts.site(predicate, &all, evaluator, None))
            })
            .collect();
        parts.verdicts = vec![0; parts.sites.len()];
        parts.marks = vec![0; parts.sites.len()];
        parts
    }

    /// The site of `predicate`, read by a condition that finds earlier
    /// events under `names`, if some of its parts read the event alone.
    /// `read_for`: when the engine reads it before the runs, the event type
    /// it is read for (`None`: every type); a `.not()` clause is read where
    /// it is judged.
    fn site(
        &mut self,
        predicate: &Predicate,
        names: &[String],
        evaluator: Option<&dyn ExprEvaluator>,
        read_for: Option<Option<&str>>,
    ) -> Option<usize> {
        let mut conjuncts = Vec::new();
        collect_conjuncts(predicate, &mut conjuncts);
        let (event, rest): (Vec<&Predicate>, Vec<&Predicate>) = conjuncts
            .into_iter()
            .partition(|part| reads_event_alone(part, names, evaluator));
        let event = conjunction(event)?;
        match read_for {
            Some(Some(event_type)) => {
                if !self.types.iter().any(|known| known == event_type) {
                    self.types.push(event_type.to_string());
                }
            }
            Some(None) => self.every_type = true,
            None => {}
        }
        self.sites.push(Site {
            event,
            rest: conjunction(rest),
        });
        Some(self.sites.len() - 1)
    }

    /// Read, once for `event`, the parts that read the event alone of each
    /// condition a run waits on: a run of `runs` the event visits (hidden
    /// or not), or one `index` files. They spend from the input event's
    /// budget before any run reads anything, in the order of the sites,
    /// and count what they leave out once.
    pub(crate) fn read_before_runs(
        &mut self,
        nfa: &Nfa,
        runs: &[Run],
        index: Option<&RunIndex>,
        event: &Event,
        now: Timestamp,
        evaluator: Option<&dyn ExprEvaluator>,
    ) {
        self.generation += 1;
        self.pass = true;
        let ty: &str = &event.event_type;
        if !self.every_type && !self.types.iter().any(|known| known == ty) {
            return;
        }
        let generation = self.generation;
        let Self {
            sites,
            step,
            absence,
            options,
            verdicts,
            marks,
            walked,
            marked,
            ..
        } = self;
        marked.clear();
        let mut wait = |waiting: Waiting| {
            let site = match waiting {
                Waiting::Step(state) => step.get(state).copied().flatten(),
                Waiting::Option(state, branch, option) => options
                    .get(state)
                    .and_then(|branches| branches.get(branch))
                    .and_then(|options| options.get(option))
                    .copied()
                    .flatten(),
                Waiting::Absence(next) => absence.get(next).copied().flatten(),
            };
            if let Some(site) = site {
                if marks[site] != generation {
                    marks[site] = generation;
                    marked.push(site);
                }
            }
        };
        for run in runs {
            // Gone at this pass: the event visits it no more.
            if run.invalidated || run.deadline.is_some_and(|deadline| now > deadline) {
                continue;
            }
            let plain = run.pending_negations.is_empty()
                && run.and_state.is_none()
                && run.or_families.is_empty();
            if plain {
                if walked[run.current_state] == generation {
                    continue;
                }
                walked[run.current_state] = generation;
            }
            waits_at(nfa, run, ty, &mut wait);
        }
        if let Some(index) = index {
            for state in index.filed_states(ty) {
                if let [next] = nfa.states[state].transitions[..] {
                    wait(Waiting::Step(next));
                }
            }
        }
        marked.sort_unstable();
        let nothing: FxHashMap<String, SharedEvent> = FxHashMap::default();
        for &site in marked.iter() {
            let holds = takes(&sites[site].event, event, &nothing, evaluator);
            verdicts[site] = (generation << 1) | u64::from(holds);
        }
    }

    /// The pass over the runs is over: a condition read from here on (a
    /// start) may not have been read before.
    pub(crate) fn end_pass(&mut self) {
        self.pass = false;
    }

    /// What the parts read once per event gave `site` for the event being
    /// processed, if they were read.
    fn verdict(&self, site: usize) -> Option<bool> {
        let verdict = self.verdicts[site];
        (verdict >> 1 == self.generation).then_some(verdict & 1 == 1)
    }

    /// Of a condition, what a run reads for `event` once the parts read once
    /// per event hold: `whole` when it has no site, else what the site
    /// leaves (`None`: nothing). `None` when those parts do not hold: the
    /// condition does not, and the run reads nothing.
    ///
    /// Parts not read for this event yet are read now, as `evaluator` reads
    /// them: at a start, which no run waits on, and when asking whether a
    /// run could have taken an event it hides, which reads without
    /// counting. `checked`: a reader the engine reads before the runs, for
    /// which a debug build checks that it did.
    fn rest_of<'a>(
        &'a self,
        site: Option<usize>,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Option<Option<&'a Predicate>> {
        let Some(site) = site else {
            return Some(whole);
        };
        let holds = match self.verdict(site) {
            Some(holds) => holds,
            None => {
                debug_assert!(
                    !(checked && self.pass),
                    "a condition a run reads was not read before the runs"
                );
                takes(
                    &self.sites[site].event,
                    event,
                    &FxHashMap::default(),
                    evaluator,
                )
            }
        };
        holds.then_some(self.sites[site].rest.as_ref())
    }

    /// [`EventParts::rest_of`] for the condition of the step at `state`.
    pub(crate) fn step<'a>(
        &'a self,
        state: &'a crate::nfa::State,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Option<Option<&'a Predicate>> {
        let site = self.step.get(state.id).copied().flatten();
        self.rest_of(site, state.predicate.as_ref(), event, evaluator, checked)
    }

    /// [`EventParts::rest_of`] for the `where` of option `option` of branch
    /// `branch` of the AND state `state`, `whole`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn option<'a>(
        &'a self,
        state: usize,
        branch: usize,
        option: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Option<Option<&'a Predicate>> {
        let site = self
            .options
            .get(state)
            .and_then(|branches| branches.get(branch))
            .and_then(|options| options.get(option))
            .copied()
            .flatten();
        self.rest_of(site, whole, event, evaluator, checked)
    }

    /// [`EventParts::rest_of`] for the condition of the negated step whose
    /// absence confirms a run to `next`, `whole`.
    pub(crate) fn absence<'a>(
        &'a self,
        next: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Option<Option<&'a Predicate>> {
        let site = self.absence.get(next).copied().flatten();
        self.rest_of(site, whole, event, evaluator, checked)
    }

    /// For the `.not()` clause numbered `clause`, whose `where` is `whole`:
    /// the parts that read the event alone, read now, once for every run
    /// the clause judges, and what each run reads once they hold. `None`
    /// when they do not hold.
    pub(crate) fn clause<'a>(
        &'a self,
        clause: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> Option<Option<&'a Predicate>> {
        let Some(site) = self.clauses.get(clause).copied().flatten() else {
            return Some(whole);
        };
        let site = &self.sites[site];
        takes(&site.event, event, &FxHashMap::default(), evaluator).then_some(site.rest.as_ref())
    }

    /// Whether the parts read once per event refuse the event at `state`,
    /// for this event: the predicate index looks up no run waiting for it.
    pub(crate) fn refuses_step(&self, state: usize) -> bool {
        self.step
            .get(state)
            .copied()
            .flatten()
            .is_some_and(|site| self.verdict(site) == Some(false))
    }
}

/// Whether a condition holds for a run that captured `captured`, read as
/// [`EventParts`] leaves it (`reading`): `None`, its parts that read the
/// event alone do not hold; else what is left, read with what the run
/// captured (nothing left: it holds). A part without a value that decides
/// against the event notes the event, as a step's condition does.
pub(crate) fn rest_holds(
    reading: Option<Option<&Predicate>>,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    match reading {
        None => false,
        Some(None) => true,
        Some(Some(rest)) => takes(rest, event, captured, evaluator),
    }
}

/// Whether `part`, a conjunct of a condition that finds earlier events
/// under `names`, reads the event alone: it names none of them, as the
/// evaluator resolves a name, and every function it calls computes its
/// value from its arguments alone ([`ExprEvaluator::reads_only_events`]).
/// The `.where()` of the stream a step names reads the event alone.
fn reads_event_alone(
    part: &Predicate,
    names: &[String],
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    if part.as_inherited().is_some() {
        return true;
    }
    match part {
        Predicate::Compare { .. } => true,
        Predicate::CompareRef { ref_alias, .. } => !names.contains(ref_alias),
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            reads_event_alone(left, names, evaluator) && reads_event_alone(right, names, evaluator)
        }
        Predicate::Not(inner) => reads_event_alone(inner, names, evaluator),
        Predicate::Expr(expr) => {
            !names.iter().any(|alias| expr_references_alias(expr, alias))
                && evaluator.is_none_or(|evaluator| evaluator.reads_only_events(expr))
        }
    }
}

/// `parts` joined by `and`, read in their order; `None` for no part.
fn conjunction(parts: Vec<&Predicate>) -> Option<Predicate> {
    parts
        .into_iter()
        .cloned()
        .reduce(|left, right| Predicate::And(Box::new(left), Box::new(right)))
}
