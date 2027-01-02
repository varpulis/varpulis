//! The parts of a condition that read the event alone, read once per event.
//!
//! A run reads a step's condition against the event and the events it
//! captured before the step, under the aliases of the steps before it
//! ([`Earlier`]). A part of the condition that names none of those aliases,
//! and calls nothing whose value may differ between two calls
//! ([`ExprEvaluator::reads_only_events`]), finds nothing a run captured: it
//! gives every run waiting at the step the same verdict. The answer of the
//! stream the step names is such a part ([`Predicate::LetThrough`]).
//!
//! For each condition a run waits on, the engine reads those parts once per
//! event, before any run reads anything: the stream's answer first, then the
//! step's own parts that read the event alone, in the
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

use std::cell::Cell;
use std::ops::Deref;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_core::Event;

use crate::advance::{filed_waits_at, waits_at, Uncounted, Waiting};
use crate::and_op::{AndBranch, AndOption, EqualFields};
use crate::clock::Timestamp;
use crate::kept::{Late, Left};
use crate::nfa::{
    aliases_before, all_aliases, operand_aliases, operand_names, sibling_refs, Nfa, Place,
    StateType,
};
use crate::predicate::{quietly, takes};
use crate::run::Run;
use crate::run_index::{collect_conjuncts, RunIndex};
use crate::types::{GlobalNegation, Predicate, SharedEvent};
use crate::ExprEvaluator;

/// What a run reads of a condition for the event being processed: `None`
/// when the parts read once per event do not hold, and neither does the
/// condition; else what is left to read (`None`: nothing, it holds).
#[allow(clippy::option_option)] // refused, or what is left if anything
pub(crate) type Reading<'a> = Option<Option<&'a Predicate>>;

/// A condition of an option of an `and` that reads an earlier event, after the
/// siblings that match before it is read.
pub(crate) type LeftToRead = (Vec<usize>, Predicate);

/// A condition with parts that read the event alone.
#[derive(Debug)]
struct Site {
    /// The parts read once per event: the answer of the stream the step
    /// names, then the step's own parts that read the event alone, in the
    /// order written.
    event: Predicate,
    /// What each run reads once they hold, in its reading order; `None`
    /// when every part reads the event alone.
    rest: Option<Predicate>,
}

/// The conditions of an engine that have parts reading the event alone.
#[derive(Debug, Default)]
pub(crate) struct SiteMap {
    sites: Vec<Site>,
    /// By site: whether a run can wait on it. A step that only the start
    /// state leads to is read when a run starts, afresh.
    waited: Vec<bool>,
    /// The event types a step, an operand of an `and` or an absence with a
    /// site is read for, each with how many of those sites a run can wait
    /// on.
    types: Vec<(String, usize)>,
    /// How many sites of steps without an event type a run can wait on:
    /// they are read for every type.
    every_type: usize,
    /// Whether a run can wait on some site, for some event type.
    waits: bool,
    /// Whether a step, an operand of an `and` or an absence has a site:
    /// without one, a run reads each condition whole and looks up nothing.
    sited: bool,
    /// By state: the site of the state's own condition, that of a negated step
    /// among them.
    step: Vec<Option<usize>>,
    /// By state: that condition, where it reads the event alone and has no site,
    /// as only a start reads it.
    of_a_start: Vec<Option<Predicate>>,
    /// By the state an absence confirms the run to
    /// (`NegationInfo::continue_state`, `NegationConstraint::next_state`):
    /// the site of the negated step's condition.
    absence: Vec<Option<usize>>,
    /// By closure: the site of the condition of the event that ends it.
    until: Vec<Option<usize>>,
    /// By AND state, branch and option: the site of the option's `where`.
    options: Vec<Vec<Vec<Option<usize>>>>,
    /// By AND state, branch and option: the conditions of the option's `where`
    /// that read an earlier event.
    conditions: Vec<Vec<Vec<Vec<LeftToRead>>>>,
    /// By AND state: the fields that its match has equal.
    equal: Vec<EqualFields>,
    /// By `.not()` clause, in the order they were added.
    clauses: Vec<Option<usize>>,
}

/// Those conditions, and what their parts that read the event alone gave the
/// event being processed.
#[derive(Debug, Default)]
pub(crate) struct EventParts {
    of: Arc<SiteMap>,
    /// The event being processed, counted from 1; 0 never matches.
    generation: u64,
    /// An event that the pattern has held is offered: the parts that no
    /// verdict says to hold refuse it ([`EventParts::for_held`]).
    held: bool,
    /// By site: `generation << 1`, and whether the parts held, for the
    /// event they were last read for.
    verdicts: Vec<u64>,
    /// By site: the event it was last marked for reading.
    marks: Vec<u64>,
    /// By state: the event for which a run there with no absence, no `and`
    /// and no `or` family was last walked; such runs all wait on the same
    /// conditions.
    walked: Vec<u64>,
    /// By state, then by event type of `types`: the sites such a run waits
    /// on for an event of that type, found at the first one walked.
    plain: Vec<Option<Box<[usize]>>>,
    /// The sites marked for the event being processed.
    marked: Vec<usize>,
    /// Between [`EventParts::read_before_runs`] and
    /// [`EventParts::end_pass`]: every condition a run reads was read
    /// before the runs. Kept and checked in debug builds only.
    #[cfg(debug_assertions)]
    pass: bool,
}

impl Deref for EventParts {
    type Target = SiteMap;

    fn deref(&self) -> &SiteMap {
        &self.of
    }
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
        let mut parts = SiteMap {
            step: vec![None; states],
            of_a_start: vec![None; states],
            absence: vec![None; states],
            until: vec![None; states],
            options: vec![Vec::new(); states],
            conditions: vec![Vec::new(); states],
            equal: vec![EqualFields::default(); states],
            ..SiteMap::default()
        };
        let before = aliases_before(nfa);
        let waited = waited_steps(nfa);
        for (id, state) in nfa.states.iter().enumerate() {
            // A step that only the start state leads to is read afresh at a
            // start. When every part of its condition reads the event alone,
            // it needs no site: the start reads the condition whole, in the
            // same order.
            if let Some(predicate) = &state.predicate {
                if waited[id] || !every_part_reads_the_event(predicate, &before[id], evaluator) {
                    parts.step[id] = parts.site(
                        predicate,
                        &before[id],
                        evaluator,
                        Some(state.event_type.as_deref()),
                        waited[id],
                    );
                } else {
                    parts.of_a_start[id] = Some(predicate.clone());
                }
            }
            if let Some(info) = &state.negation_info {
                if let Some(predicate) = &info.predicate {
                    let site = parts.site(
                        predicate,
                        &before[id],
                        evaluator,
                        Some(Some(&info.forbidden_type)),
                        true,
                    );
                    parts.step[id] = site;
                    if let Some(slot) = parts.absence.get_mut(info.continue_state) {
                        *slot = site;
                    }
                }
            }
            if let Some(until) = &state.until {
                parts.until[id] = until.predicate.as_ref().and_then(|predicate| {
                    let read_for = Some(Some(&*until.event_type));
                    parts.site(predicate, &before[id], evaluator, read_for, true)
                });
            }
            if let Some(config) = &state.and_config {
                let names = operand_names(&before[id], config);
                let expressions = evaluator.is_some_and(|e| e.indexable_comparisons());
                parts.equal[id] = EqualFields::new(config, &before[id], expressions);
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
                                        true,
                                    )
                                })
                            })
                            .collect()
                    })
                    .collect();
                let aliases = operand_aliases(&config.branches);
                let conditions = |(idx, branch): (usize, &AndBranch)| {
                    let options = branch.options.iter().enumerate();
                    let of = |(at, option)| {
                        parts.left_to_read((id, idx, at), option, &aliases, evaluator)
                    };
                    options.map(of).collect()
                };
                let branches = config.branches.iter().enumerate();
                parts.conditions[id] = branches.map(conditions).collect();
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
                    .and_then(|predicate| parts.site(predicate, &all, evaluator, None, false))
            })
            .collect();
        parts.waits = parts.every_type > 0 || parts.types.iter().any(|&(_, count)| count > 0);
        let mut of_a_state = parts.step.iter().chain(&parts.absence).chain(&parts.until);
        parts.sited = of_a_state.any(Option::is_some)
            || parts
                .options
                .iter()
                .flatten()
                .flatten()
                .any(Option::is_some);
        Self {
            generation: 1,
            verdicts: vec![0; parts.sites.len()],
            marks: vec![0; parts.sites.len()],
            walked: vec![0; states],
            plain: vec![None; states * parts.types.len()],
            of: Arc::new(parts),
            ..Self::default()
        }
    }

    /// Those that judge the events the pattern has held, for a run that reads on
    /// ([`Self::hold`]).
    pub(crate) fn for_held(&self) -> Self {
        Self {
            of: Arc::clone(&self.of),
            held: true,
            verdicts: vec![0; self.verdicts.len()],
            ..Self::default()
        }
    }

    /// The next event is held for each of `places`: what the condition there reads
    /// of the event alone lets it pass ([`SiteMap::may_take`]).
    pub(crate) fn hold(&mut self, places: impl Iterator<Item = Place>) {
        self.generation += 1;
        for place in places {
            if let Some(site) = self.site_at(place) {
                self.verdicts[site] = self.generation << 1 | 1;
            }
        }
    }

    /// Whether some condition may have been read before the runs for the event
    /// being processed ([`Self::read_before_runs`]).
    #[inline]
    pub(crate) fn has_read_some(&self) -> bool {
        !self.marked.is_empty()
    }

    /// Whether the condition at `place` has refused the event being processed, on
    /// its parts that read the event alone. One that no run waited at has refused
    /// none.
    #[inline]
    pub(crate) fn has_refused(&self, place: Place) -> bool {
        self.site_at(place).and_then(|site| self.verdict(site)) == Some(false)
    }
}

impl SiteMap {
    /// The site of `predicate`, read by a condition that finds earlier
    /// events under `names`, if some of its parts read the event alone.
    /// `read_for`: when the engine reads it before the runs, the event type
    /// it is read for (`None`: every type); a `.not()` clause is read where
    /// it is judged. `waited`: a run can wait on it.
    #[allow(clippy::option_option)] // before the runs or not, and for which type
    fn site(
        &mut self,
        predicate: &Predicate,
        names: &[String],
        evaluator: Option<&dyn ExprEvaluator>,
        read_for: Option<Option<&str>>,
        waited: bool,
    ) -> Option<usize> {
        let mut conjuncts = Vec::new();
        collect_conjuncts(predicate, &mut conjuncts);
        let (event, rest): (Vec<&Predicate>, Vec<&Predicate>) = conjuncts
            .into_iter()
            .partition(|part| reads_event_alone(part, names, evaluator));
        let event = conjunction(event)?;
        let waited = waited && read_for.is_some();
        match read_for {
            Some(Some(event_type)) => {
                match self.types.iter_mut().find(|(known, _)| known == event_type) {
                    Some((_, count)) => *count += usize::from(waited),
                    None => self
                        .types
                        .push((event_type.to_string(), usize::from(waited))),
                }
            }
            Some(None) => self.every_type += usize::from(waited),
            None => {}
        }
        self.sites.push(Site {
            event,
            rest: conjunction(rest),
        });
        self.waited.push(waited);
        Some(self.sites.len() - 1)
    }
}

impl EventParts {
    /// Read, once for `event`, the parts that read the event alone of each
    /// condition a run waits on: a run of `runs` the event visits (hidden
    /// or not), one `index` files, or one of `late`, kept past its end. Of
    /// those `left` past their end in `runs` and `index`, a run waits when
    /// the event finds it ([`Left`]). They spend from the input event's
    /// budget before any run reads anything, in the order of the sites, and
    /// count what they leave out once. The engine calls it for each event
    /// when a run can wait on a site ([`EventParts::waits`]).
    #[allow(clippy::inline_always)] // an event with nothing to read costs no call
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    pub(crate) fn read_before_runs(
        &mut self,
        nfa: &Nfa,
        runs: &[Run],
        index: Option<&RunIndex>,
        late: &[Late],
        left: Option<&Left<'_>>,
        event: &Event,
        now: Timestamp,
        evaluator: Option<&dyn ExprEvaluator>,
    ) {
        self.generation += 1;
        #[cfg(debug_assertions)]
        {
            self.pass = true;
        }
        let typed = self
            .types
            .iter()
            .position(|(known, _)| *known == *event.event_type);
        let waited = self.every_type + typed.map_or(0, |at| self.types[at].1);
        if waited > 0 {
            self.read_sites(
                nfa, runs, index, late, left, event, now, evaluator, waited, typed,
            );
        }
    }

    /// [`EventParts::read_before_runs`] for an event for which runs can
    /// wait on `waited` sites, of the type at `typed` in `types` if it is
    /// there: the walk over the runs stops once each of them is marked, as
    /// the runs left would mark nothing new.
    #[allow(clippy::too_many_arguments)]
    fn read_sites(
        &mut self,
        nfa: &Nfa,
        runs: &[Run],
        index: Option<&RunIndex>,
        late: &[Late],
        left: Option<&Left<'_>>,
        event: &Event,
        now: Timestamp,
        evaluator: Option<&dyn ExprEvaluator>,
        waited: usize,
        typed: Option<usize>,
    ) {
        let ty: &str = &event.event_type;
        let generation = self.generation;
        let stride = self.types.len();
        let Self {
            of,
            verdicts,
            marks,
            walked,
            plain,
            marked,
            ..
        } = self;
        let SiteMap {
            sites,
            waited: can_wait,
            step,
            absence,
            until,
            options,
            ..
        } = &**of;
        marked.clear();
        let site_of = |waiting: Waiting| match waiting {
            Waiting::Step(state) => step.get(state).copied().flatten(),
            Waiting::Option(state, branch, option) => options
                .get(state)
                .and_then(|branches| branches.get(branch))
                .and_then(|options| options.get(option))
                .copied()
                .flatten(),
            Waiting::Absence(next) => absence.get(next).copied().flatten(),
            Waiting::Until(closure) => until.get(closure).copied().flatten(),
        };
        let found = Cell::new(0);
        let mut mark = |site: usize| {
            if marks[site] != generation {
                marks[site] = generation;
                marked.push(site);
                if can_wait[site] {
                    found.set(found.get() + 1);
                }
            }
        };
        // The latest first: those left past their end are the earliest.
        for run in runs.iter().rev() {
            if found.get() == waited {
                break;
            }
            // Gone at this pass: the event visits it no more.
            if run.invalidated || run.deadline.is_some_and(|deadline| now > deadline) {
                continue;
            }
            let alike = run.pending_negations.is_empty()
                && run.and_state.is_none()
                && run.or_families.is_empty();
            if alike && walked[run.current_state] == generation {
                continue;
            }
            if left.is_some_and(|left| left.misses(run)) {
                continue;
            }
            // Over for this event, stamped past its `within`, though it is
            // held until a clock moves: it does not wait, and whether it is
            // still here depends on what moved the clocks, and on a restore.
            // Asked after the state is known to be new, and at the cost of a
            // comparison whatever the event carries.
            if run.event_time_excludes(event.timestamp) {
                continue;
            }
            if alike {
                walked[run.current_state] = generation;
                if let Some(at) = typed {
                    let known = plain[run.current_state * stride + at].get_or_insert_with(|| {
                        let mut known = Vec::new();
                        waits_at(nfa, run, ty, &mut |waiting| known.extend(site_of(waiting)));
                        known.sort_unstable();
                        known.dedup();
                        known.into_boxed_slice()
                    });
                    for &site in known.iter() {
                        mark(site);
                    }
                    continue;
                }
            }
            waits_at(nfa, run, ty, &mut |waiting| {
                if let Some(site) = site_of(waiting) {
                    mark(site);
                }
            });
        }
        let filed = index.into_iter();
        let filed = filed.flat_map(|index| index.filed_states(event, left));
        // None of those kept past their end is in an `and`.
        for (state, lacked) in filed.chain(late.iter().map(|late| (late.state, 0))) {
            if found.get() == waited {
                break;
            }
            filed_waits_at(nfa, state, lacked, ty, &mut |waiting| {
                if let Some(site) = site_of(waiting) {
                    mark(site);
                }
            });
        }
        marked.sort_unstable();
        let nothing: FxHashMap<String, SharedEvent> = FxHashMap::default();
        for &site in marked.iter() {
            let holds = takes(&sites[site].event, event, &nothing, evaluator);
            verdicts[site] = (generation << 1) | u64::from(holds);
        }
    }

    /// Whether a run can wait on a site. Without one, there is nothing to
    /// read before the runs and no verdict for the predicate index to look
    /// at: the engine calls neither [`EventParts::read_before_runs`] nor
    /// [`EventParts::refuses_step`].
    #[inline]
    pub(crate) fn waits(&self) -> bool {
        self.waits
    }

    /// [`Self::read_before_runs`] and [`Self::end_pass`] for an event that
    /// finds no run: no condition is read for it but the start's, and what
    /// was read for the event before is not its own.
    #[inline]
    pub(crate) fn pass_without_runs(&mut self) {
        if self.waits {
            self.generation += 1;
            self.marked.clear();
        }
    }

    /// The pass over the runs is over: a condition read from here on (a
    /// start) may not have been read before. Nothing to do in a release
    /// build.
    #[inline]
    pub(crate) fn end_pass(&mut self) {
        #[cfg(debug_assertions)]
        {
            self.pass = false;
        }
    }

    /// What the parts read once per event gave `site` for the event being
    /// processed, if they were read.
    #[inline]
    fn verdict(&self, site: usize) -> Option<bool> {
        let verdict = self.verdicts[site];
        (verdict >> 1 == self.generation).then_some(verdict & 1 == 1)
    }

    /// Of a condition, what a run reads for `event` once the parts read once
    /// per event hold: `whole` when it has no site, else what the site
    /// leaves (`None`: nothing). `None` when those parts do not hold: the
    /// condition does not, and the run reads nothing.
    #[allow(clippy::inline_always)] // a condition without a site costs a run no call
    #[inline(always)]
    fn reading<'a>(
        &'a self,
        site: Option<usize>,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'a> {
        match site {
            None => Some(whole),
            Some(site) => self.rest_of(site, event, evaluator, checked),
        }
    }

    /// [`EventParts::reading`] of a condition with a site, `site`.
    ///
    /// Parts not read for this event yet are read now, as `evaluator` reads
    /// them: at a start, which no run waits on, and when asking whether a
    /// run could have taken an event it hides, which reads without
    /// counting. `checked`: a reader the engine reads before the runs, for
    /// which a debug build checks that it did.
    fn rest_of(
        &self,
        site: usize,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'_> {
        let holds = match self.verdict(site) {
            Some(holds) => holds,
            None if self.held => false,
            None => {
                #[cfg(debug_assertions)]
                assert!(
                    !(checked && self.pass),
                    "a condition a run reads was not read before the runs"
                );
                #[cfg(not(debug_assertions))]
                let _ = checked;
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

    /// [`EventParts::reading`] of the condition of the step at `state`.
    #[allow(clippy::inline_always)] // as `reading`
    #[inline(always)]
    pub(crate) fn step<'a>(
        &'a self,
        state: &'a crate::nfa::State,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'a> {
        if !self.sited {
            return Some(state.predicate.as_ref());
        }
        let site = self.step.get(state.id).copied().flatten();
        self.reading(site, state.predicate.as_ref(), event, evaluator, checked)
    }

    /// [`EventParts::reading`] of the `where` of option `option` of branch
    /// `branch` of the AND state `state`, `whole`.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub(crate) fn option<'a>(
        &'a self,
        state: usize,
        branch: usize,
        option: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'a> {
        if !self.sited {
            return Some(whole);
        }
        let site = self.site_of_option(state, branch, option);
        self.reading(site, whole, event, evaluator, checked)
    }
}

impl SiteMap {
    #[inline]
    fn site_at(&self, place: Place) -> Option<usize> {
        match place.option {
            None => self.step[place.state],
            Some((branch, option)) => self.site_of_option(place.state, branch, option),
        }
    }

    fn site_of_option(&self, state: usize, branch: usize, option: usize) -> Option<usize> {
        let options = self.options.get(state)?.get(branch)?;
        options.get(option).copied().flatten()
    }

    /// What is left to read of the `where` of an option, `whole`, for an
    /// event it did not refuse as it came ([`EventParts::option`]), once the
    /// siblings it reads have matched. `None`: nothing, it holds.
    pub(crate) fn rest_of_option<'a>(
        &'a self,
        state: usize,
        branch: usize,
        option: usize,
        whole: Option<&'a Predicate>,
    ) -> Option<&'a Predicate> {
        match self.site_of_option(state, branch, option) {
            Some(site) => self.sites[site].rest.as_ref(),
            None => whole,
        }
    }
}

/// Whether the `parts` of a condition that read the event alone, if it has some,
/// do not refuse `event`. They are read now, and count nothing.
fn lets(parts: Option<&Predicate>, event: &Event, evaluator: Option<&dyn ExprEvaluator>) -> bool {
    parts.is_none_or(|parts| {
        let evaluator = evaluator.map(Uncounted);
        let evaluator = evaluator.as_ref().map(|e| e as &dyn ExprEvaluator);
        quietly(|| takes(parts, event, &FxHashMap::default(), evaluator))
    })
}

impl SiteMap {
    /// Whether the condition at `place` does not refuse `event`, on its parts that
    /// read the event alone. They are read now, and count nothing.
    pub(crate) fn may_take(
        &self,
        place: Place,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> bool {
        let parts = self.site_at(place).map(|site| &self.sites[site].event);
        let of_a_start = self.of_a_start[place.state].as_ref();
        lets(parts.or(of_a_start), event, evaluator)
    }

    /// What is left to read of the `where` of `option`, the one at `(state,
    /// branch, option)`, condition by condition, each with the siblings that
    /// match before it is read: those it reads, or all that the option waits
    /// for where it calls what may give another value later. `aliases`: those
    /// of each operand.
    fn left_to_read(
        &self,
        (state, branch, at): (usize, usize, usize),
        option: &AndOption,
        aliases: &[Vec<String>],
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> Vec<LeftToRead> {
        let mut conditions = Vec::new();
        if let Some(rest) = self.rest_of_option(state, branch, at, option.predicate.as_ref()) {
            collect_conjuncts(rest, &mut conditions);
        }
        let siblings = |condition| {
            if reads_event_alone(condition, &[], evaluator) {
                sibling_refs(Some(condition), aliases, branch)
            } else {
                option.sibling_refs.clone()
            }
        };
        let conditions = conditions.into_iter();
        conditions.map(|c| (siblings(c), c.clone())).collect()
    }

    /// The conditions of an option of the AND state `state` that are left to
    /// read for an event it did not refuse as it came, each with the siblings
    /// that match before it is read.
    pub(crate) fn conditions(&self, state: usize, (branch, at): (usize, usize)) -> &[LeftToRead] {
        &self.conditions[state][branch][at]
    }

    /// The fields that a match of the AND state `state` has equal.
    pub(crate) fn equal(&self, state: usize) -> &EqualFields {
        &self.equal[state]
    }
}

impl EventParts {
    /// [`EventParts::reading`] of the condition of the negated step whose
    /// absence confirms a run to `next`, `whole`.
    #[inline]
    pub(crate) fn absence<'a>(
        &'a self,
        next: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'a> {
        if !self.sited {
            return Some(whole);
        }
        let site = self.absence.get(next).copied().flatten();
        self.reading(site, whole, event, evaluator, checked)
    }

    /// [`EventParts::reading`] of the condition of the event that ends the closure at
    /// `state`, `whole`.
    #[inline]
    pub(crate) fn until<'a>(
        &'a self,
        state: usize,
        whole: Option<&'a Predicate>,
        event: &Event,
        evaluator: Option<&dyn ExprEvaluator>,
        checked: bool,
    ) -> Reading<'a> {
        if !self.sited {
            return Some(whole);
        }
        let site = self.until.get(state).copied().flatten();
        self.reading(site, whole, event, evaluator, checked)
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
    ) -> Reading<'a> {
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
#[inline]
pub(crate) fn rest_holds(
    reading: Reading<'_>,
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

/// Whether every part of `predicate` joined by `and` reads the event alone
/// ([`reads_event_alone`]).
fn every_part_reads_the_event(
    predicate: &Predicate,
    names: &[String],
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    let mut conjuncts = Vec::new();
    collect_conjuncts(predicate, &mut conjuncts);
    conjuncts
        .into_iter()
        .all(|part| reads_event_alone(part, names, evaluator))
}

/// Whether `part`, a conjunct of a condition that finds earlier events
/// under `names`, reads the event alone: it names none of them, as the
/// evaluator resolves a name, and every function it calls computes its
/// value from its arguments alone ([`ExprEvaluator::reads_only_events`]).
fn reads_event_alone(
    part: &Predicate,
    names: &[String],
    evaluator: Option<&dyn ExprEvaluator>,
) -> bool {
    match part {
        Predicate::Compare { .. } | Predicate::LetThrough(_) => true,
        Predicate::CompareRef { ref_alias, .. } => !names.contains(ref_alias),
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            reads_event_alone(left, names, evaluator) && reads_event_alone(right, names, evaluator)
        }
        Predicate::Not(inner) => reads_event_alone(inner, names, evaluator),
        Predicate::OfTimes { comparison, .. } => reads_event_alone(comparison, names, evaluator),
        Predicate::Expr(expr) => {
            !names.iter().any(|alias| expr.reads_alias(alias))
                && evaluator.is_none_or(|evaluator| evaluator.reads_only_events(expr))
        }
    }
}

/// By state: whether a run can wait at the step there ([`waits_at`]). A
/// run waits at the steps that the state it is at leads to, and a closure
/// at its own step. No run is at the start state: a step that only the
/// start state leads to is read when a run starts. A state that leads back
/// to the start state makes the steps the start state leads to ones a run
/// can wait at too.
fn waited_steps(nfa: &Nfa) -> Vec<bool> {
    let start = nfa.start_state;
    let back_to_start = nfa.states.iter().any(|state| {
        state.transitions.contains(&start)
            || state.epsilon_transitions.contains(&start)
            || state
                .negation_info
                .as_ref()
                .is_some_and(|info| info.continue_state == start)
    });
    let mut waited = vec![false; nfa.states.len()];
    for (id, state) in nfa.states.iter().enumerate() {
        if id != start || back_to_start {
            for &next in &state.transitions {
                waited[next] = true;
            }
        }
        if state.state_type == StateType::Kleene && state.self_loop {
            waited[id] = true;
        }
    }
    waited
}

/// `parts` joined by `and`, read in their order; `None` for no part.
fn conjunction(parts: Vec<&Predicate>) -> Option<Predicate> {
    parts
        .into_iter()
        .cloned()
        .reduce(|left, right| Predicate::And(Box::new(left), Box::new(right)))
}
