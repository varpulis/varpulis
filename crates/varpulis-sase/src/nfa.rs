//! NFA state machine and compiler

use std::sync::{Arc, Once};
use std::time::Duration;

use rustc_hash::FxHashMap;
use varpulis_core::beside::Time;
use varpulis_core::event::every_event_has;

use super::and_op::{AndBranch, AndConfig, AndOption, NegationInfo};
use super::each::{Asks, Waited};
use super::event_parts::{rest_holds, EventParts};
use super::run::Run;
use super::run_index::{exclude_each_other, in_reading_order, Earlier};
use super::types::{Predicate, SasePattern, SharedEvent};
use crate::ExprEvaluator;

// ============================================================================
// NFA STATE MACHINE
// ============================================================================

/// The start of the alias of a closure written without one.
///
/// The engine gives `A -> all B -> C` this alias followed by its state's
/// number: `.each()` tells the closure's events apart by their alias, to give
/// one match per event. It is not an identifier, so no program reads it, and
/// a match event leaves it out ([`is_unnamed_closure`]).
///
/// The condition of a closure written without an alias reads the closure's
/// own event under this name alone, as `.increasing()` and `.decreasing()`
/// do: the engine puts the closure's alias there.
pub const UNNAMED_CLOSURE: &str = "#closure";

/// Whether `alias` is the one the engine gave a closure written without
/// one.
pub fn is_unnamed_closure(alias: &str) -> bool {
    alias.starts_with(UNNAMED_CLOSURE)
}

/// NFA state types
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateType {
    /// Initial state
    Start,
    /// Normal matching state
    Normal,
    /// Kleene closure state (loops back)
    Kleene,
    /// Negation state (invalidates on match)
    Negation,
    /// AND-01: State that waits for multiple events in any order
    And,
    /// Final accepting state
    Accept,
}

/// Where a pattern reads an event: a step, an absence, or an option of an operand
/// of an `and`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Place {
    /// The state of the step, of the absence or of the `and`.
    pub(crate) state: usize,
    /// In an `and`, the operand, by its branch, then its option.
    pub(crate) option: Option<(usize, usize)>,
}

impl Place {
    /// The step, or the absence, at `state`.
    pub(crate) fn step(state: usize) -> Self {
        let option = None;
        Self { state, option }
    }

    /// Of the `and` at `state`, that option of that operand.
    pub(crate) fn option(state: usize, option: (usize, usize)) -> Self {
        let option = Some(option);
        Self { state, option }
    }

    /// The operand that it is an option of, in an `and`.
    pub(crate) fn operand(self) -> Option<usize> {
        self.option.map(|(operand, _)| operand)
    }
}

/// A single state in the SASE+ NFA.
#[derive(Debug, Clone)]
pub struct State {
    /// Unique identifier for this state within the NFA.
    pub id: usize,
    /// Classification of this state (Normal, Kleene, Negation, etc.).
    pub state_type: StateType,
    /// Event type to match (None for epsilon transitions)
    pub event_type: Option<String>,
    /// Predicate to evaluate
    pub predicate: Option<Predicate>,
    /// Alias for captured event, which each run shares
    pub alias: Option<Arc<str>>,
    /// Epsilon transitions (no event consumed)
    pub epsilon_transitions: Vec<usize>,
    /// Event transitions: next state on match
    pub transitions: Vec<usize>,
    /// For Kleene states: self-loop transition
    pub self_loop: bool,
    /// Timeout for negation states
    pub timeout: Option<Duration>,
    /// AND-01: Configuration for AND states
    pub and_config: Option<AndConfig>,
    /// NEG-01: For negation states - info about what to forbid
    pub negation_info: Option<NegationInfo>,
    /// PERF: Pre-computed flag — true when an epsilon transition leads to Accept.
    /// Avoids per-event iteration over epsilon_transitions in Kleene hot paths.
    pub has_epsilon_to_accept: bool,
    /// Greedy emission mode for Kleene states with self-referencing predicates
    /// (e.g., `.increasing(field)` / `.decreasing(field)`). When true, the run
    /// accumulates events silently and emits the longest match when the self-loop
    /// predicate breaks. When false (default), the closure gives
    /// its matches as the emission mode of the pattern says.
    pub is_greedy: bool,
    /// For a trend (`is_greedy`), what its condition makes of its groups
    /// and which fields it compares, read once at load ([`TrendGroup`]).
    pub(crate) trend_group: Option<TrendGroup>,
    /// For a closure, whether no event it takes fits a step after it
    /// ([`Nfa::excludes_next`]). It is asked first then, which gives the same
    /// matches and reads one condition for each event it takes.
    pub(crate) excludes_next: bool,
    /// `each` stands before this step ([`SasePattern::Each`]): a run that waits for it
    /// stays there, and a copy of it takes each event.
    pub(crate) each: bool,
    /// A run that waits here takes the next event that it is offered, or ends there: the step
    /// that it waits for comes after `strict` ([`SasePattern::Strict`]), or every step does
    /// ([`super::types::SelectionStrategy::StrictContiguous`]).
    pub(crate) strict: bool,
    /// For a closure whose event is written after `strict` (`all strict B`): once it has its
    /// first, an event that it does not take ends it, and the run goes on without it
    /// ([`Nfa::after_closure`]).
    pub(crate) unbroken: bool,
    /// For a closure with an end of its own (`all B until C`): the event that ends it.
    pub(crate) until: Option<Box<Until>>,
    /// For a closure: what the steps after it do with an event of theirs that is read late
    /// ([`Nfa::let_steps_end_late`]).
    pub(crate) late_steps: Box<[LateStep]>,
    /// For an `and`: the closure right before it, where that one goes on while the `and`
    /// only holds events ([`Nfa::leave_closures_open`]).
    pub(crate) closure: Option<usize>,
    /// What it asks of the events of the last closure, each of which waits for
    /// its own ([`Nfa::let_each_wait`]).
    pub(crate) asks: Asks,
    /// For the last closure under `.each()`: what an event it lists has to meet
    /// to give a match ([`crate::SaseEngine::with_matches_where`]).
    pub(crate) gives: Option<Box<Predicate>>,
    /// Where a run waits for the first point of a trend, and moves its base: the negated
    /// steps right before the anchor step. The base stays from the first event that one of
    /// them forbids ([`crate::Run::base_stays`]). Empty at any other state.
    pub(crate) hold_the_base: Box<[usize]>,
}

/// The event that ends a closure ([`SasePattern::Until`]). Once the closure has its first event,
/// the run goes on without it ([`Nfa::after_closure`]). Before that, the negated step right
/// before the closure forbids it ([`NegationInfo::ends_the_closure`]).
#[derive(Debug, Clone)]
pub(crate) struct Until {
    pub event_type: String,
    pub predicate: Option<Predicate>,
    /// Its condition reads an event of the closure: it fits none before there is one.
    pub reads_the_closure: bool,
    /// What the closure took after it is in no run, where it is read late
    /// ([`Nfa::let_steps_end_late`]).
    pub loses_the_later: bool,
}

/// What a step after a closure does with the events of a type that are read late, stamped before
/// some that the closure has taken.
#[derive(Debug, Clone)]
pub(crate) struct LateStep {
    pub event_type: String,
    /// One that it takes ends the closure at its own time. Otherwise it is hidden, and counted.
    pub ends_it: bool,
    /// Its condition reads the last event of the closure.
    pub reads_it: bool,
}

/// A key of a trend's group: a part of the top-level `and` of the trend's
/// condition that compares a field, or a field path, with `==` to the same
/// field or path of an alias bound by then, the closure's own, the anchor's
/// or an earlier step's (`sensor_id == first.sensor_id`,
/// `meta.site == first.meta.site`, either side).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupKey {
    /// The field compared, and the fields inside it for a path
    /// (`meta.site`: `meta`, then `site`), the same on both sides.
    pub path: Vec<String>,
    /// The alias whose event holds the group's value.
    pub alias: String,
    /// What the field is declared to hold, if it is a time, in the event and in that of
    /// the alias: `==` reads each so.
    pub(crate) declared: [Option<Time>; 2],
}

impl GroupKey {
    /// What two values that events hold under the alias are read as, to tell whether they
    /// are of one group: the time that the alias's field is declared to hold, or else the
    /// one that the event's is.
    pub(crate) fn declared_under_the_alias(&self) -> [Option<Time>; 2] {
        let [own, held] = self.declared;
        [held.or(own); 2]
    }
}

/// What a trend's condition says, read once at load, about the trend's
/// groups and the events that say nothing about it.
///
/// A trend has one run per group. Its group is its partition
/// (`.partition_by()`), its run of the steps before its anchor, and its
/// keys ([`GroupKey`]). A key written inside a function call, under `or`
/// or `not`, between two different fields or paths, or reached through a
/// place in a list (`tags[0]`) is a condition like any other, and makes no
/// group. So is one of the time or the type of an event, which are no fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrendGroup {
    /// The keys, in the order the condition writes them.
    pub keys: Vec<GroupKey>,
    /// The fields and field paths the condition reads through the
    /// closure's own alias (the field of `.increasing()` and
    /// `.decreasing()` among them): an event of the trend's type that the
    /// condition does not take and that lacks one, or holds `null` there,
    /// says nothing about the trend. No event lacks a time or a type, so
    /// neither is one of them.
    pub compared: Vec<Vec<String>>,
}

impl TrendGroup {
    /// The group and the compared fields of the trend whose condition is
    /// `condition` and alias `own`, after the steps that bind `bound`.
    pub fn of(condition: &Predicate, own: &str, bound: &[String]) -> Self {
        let mut keys: Vec<GroupKey> = Vec::new();
        let mut parts = Vec::new();
        top_level_parts(condition, &mut parts);
        for part in parts {
            if let Some(key) = key_of(part, bound) {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        let mut compared: Vec<Vec<String>> = Vec::new();
        reads_through(condition, own, &mut |path| {
            if is_a_field(path) && !compared.iter().any(|known| known.iter().eq(path.iter())) {
                compared.push(path.iter().map(|field| (*field).to_string()).collect());
            }
        });
        Self { keys, compared }
    }
}

/// Whether `path` is a field of an event or a path inside one, and not the
/// time or the type that every event has.
fn is_a_field(path: &[impl AsRef<str>]) -> bool {
    path.first()
        .is_some_and(|name| !every_event_has(name.as_ref()))
}

/// The parts of `condition`'s top-level `and`.
fn top_level_parts<'a>(condition: &'a Predicate, parts: &mut Vec<&'a Predicate>) {
    match condition {
        Predicate::And(left, right) => {
            top_level_parts(left, parts);
            top_level_parts(right, parts);
        }
        other => parts.push(other),
    }
}

/// A name and the fields read inside it, one after the other: `meta.site`
/// is `meta`, then `site`; a name alone reads none.
fn member_path(expr: &varpulis_core::ast::Expr) -> Option<(&str, Vec<&str>)> {
    use varpulis_core::ast::Expr;
    match expr {
        Expr::Ident(name) => Some((name, Vec::new())),
        Expr::Member { expr, member } => {
            let (root, mut path) = member_path(expr)?;
            path.push(member);
            Some((root, path))
        }
        _ => None,
    }
}

/// The key `part` writes, if it is one: `f == alias.f`, `p.f == alias.p.f`,
/// either side, `alias` bound by then (`bound`). A name alone is a field of
/// the event, as the evaluator reads it, even one that names an alias; a
/// path whose first name is not bound by then is read in the event.
fn key_of(part: &Predicate, bound: &[String]) -> Option<GroupKey> {
    use varpulis_core::ast::{BinOp, Expr};
    let key = match part {
        Predicate::OfTimes {
            comparison,
            declared,
        } => GroupKey {
            declared: *declared,
            ..key_of(comparison, bound)?
        },
        Predicate::CompareRef {
            field,
            op: super::types::CompareOp::Eq,
            ref_alias,
            ref_field,
        } if field == ref_field => GroupKey {
            path: vec![field.clone()],
            alias: ref_alias.clone(),
            declared: [None, None],
        },
        Predicate::Expr(expr) => {
            let [of_left, of_right] = match expr.as_ref() {
                Expr::OfTimes { declared, .. } => *declared,
                _ => [None, None],
            };
            let Expr::Binary {
                op: BinOp::Eq,
                left,
                right,
            } = expr.as_written()
            else {
                return None;
            };
            let of_an_alias = |(root, path): &(&str, Vec<&str>)| {
                !path.is_empty() && bound.iter().any(|alias| alias.as_str() == *root)
            };
            let (left, right) = (member_path(left)?, member_path(right)?);
            let ((alias, path), (root, inside), declared) =
                match (of_an_alias(&left), of_an_alias(&right)) {
                    (true, false) => (left, right, [of_right, of_left]),
                    (false, true) => (right, left, [of_left, of_right]),
                    _ => return None,
                };
            let read = std::iter::once(root).chain(inside);
            if !read.eq(path.iter().copied()) {
                return None;
            }
            GroupKey {
                path: path.iter().map(|field| (*field).to_string()).collect(),
                alias: alias.to_string(),
                declared,
            }
        }
        _ => return None,
    };
    (bound.contains(&key.alias) && is_a_field(&key.path)).then_some(key)
}

/// Hand `f` the path of each field `condition` reads through `alias`
/// (`alias.v`: `v`; `alias.meta.v`: `meta`, then `v`).
fn reads_through(condition: &Predicate, alias: &str, f: &mut dyn FnMut(&[&str])) {
    match condition {
        Predicate::CompareRef {
            ref_alias,
            ref_field,
            ..
        } if ref_alias == alias => f(&[ref_field.as_str()]),
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            reads_through(left, alias, f);
            reads_through(right, alias, f);
        }
        Predicate::Not(inner) => reads_through(inner, alias, f),
        Predicate::OfTimes { comparison, .. } => reads_through(comparison, alias, f),
        Predicate::Expr(expr) => paths_through(expr, alias, f),
        Predicate::Compare { .. } | Predicate::CompareRef { .. } | Predicate::LetThrough(_) => {}
    }
}

/// [`reads_through`] in an expression: each path read through `alias`, at
/// any depth, as [`varpulis_core::ast::Expr::alias_reads`] finds its
/// first field. A read of the alias as a whole (`alias[0]`) reads no path.
fn paths_through(expr: &varpulis_core::ast::Expr, alias: &str, f: &mut dyn FnMut(&[&str])) {
    use varpulis_core::ast::{Arg, Expr};
    if let Some((root, path)) = member_path(expr) {
        if root == alias && !path.is_empty() {
            f(&path);
            return;
        }
    }
    let mut each = |e: &Expr| paths_through(e, alias, f);
    match expr {
        Expr::Ident(name) => {
            if let Some(field) = name
                .strip_prefix(alias)
                .and_then(|rest| rest.strip_prefix('.'))
            {
                f(&[field]);
            }
        }
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Constant(_) => {}
        Expr::OfTimes { operation, .. } => each(operation),
        Expr::Array(items) => items.iter().for_each(each),
        Expr::Map(entries) => entries.iter().for_each(|(_, value)| each(value)),
        Expr::Binary { left, right, .. } => {
            each(left);
            each(right);
        }
        Expr::Member { expr: object, .. }
        | Expr::OptionalMember { expr: object, .. }
        | Expr::Unary { expr: object, .. }
        | Expr::Lambda { body: object, .. } => {
            // `alias?.v` reads `v`, as `alias_reads` finds it.
            match expr {
                Expr::OptionalMember { member, .. } if matches!(object.as_ref(), Expr::Ident(name) if name == alias) =>
                {
                    f(&[member.as_str()]);
                }
                _ => each(object),
            }
        }
        Expr::Index {
            expr: object,
            index,
        } => {
            if !matches!(object.as_ref(), Expr::Ident(name) if name == alias) {
                each(object);
            }
            each(index);
        }
        Expr::Slice {
            expr: object,
            start,
            end,
        } => {
            each(object);
            for bound in [start, end].into_iter().flatten() {
                each(bound);
            }
        }
        Expr::Call { func, args } => {
            each(func);
            for arg in args {
                let (Arg::Positional(e) | Arg::Named(_, e)) = arg;
                each(e);
            }
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            each(cond);
            each(then_branch);
            each(else_branch);
        }
        Expr::Coalesce {
            expr: inner,
            default,
        } => {
            each(inner);
            each(default);
        }
        Expr::Range { start, end, .. } => {
            each(start);
            each(end);
        }
        Expr::Block { stmts, result } => {
            for (_, _, value, _) in stmts {
                each(value);
            }
            each(result);
        }
    }
}

impl State {
    /// Create a new state with the given id and type, no transitions.
    pub fn new(id: usize, state_type: StateType) -> Self {
        Self {
            id,
            state_type,
            event_type: None,
            predicate: None,
            alias: None,
            epsilon_transitions: Vec::new(),
            transitions: Vec::new(),
            self_loop: false,
            timeout: None,
            and_config: None,
            negation_info: None,
            has_epsilon_to_accept: false,
            is_greedy: false,
            trend_group: None,
            excludes_next: false,
            each: false,
            strict: false,
            unbroken: false,
            until: None,
            late_steps: Box::default(),
            closure: None,
            asks: Asks::Nothing,
            gives: None,
            hold_the_base: Box::default(),
        }
    }

    /// Whether an event can end this closure alone, the run going on without it
    /// ([`Self::unbroken`], [`Self::until`]).
    #[inline]
    pub(crate) const fn can_close(&self) -> bool {
        self.unbroken || self.until.is_some()
    }

    /// Whether the event that ends this closure ([`Self::until`]) is of type `ty`.
    pub(crate) fn ends_at_type(&self, ty: &str) -> bool {
        (self.until.as_deref()).is_some_and(|until| until.event_type == ty)
    }

    /// Whether the condition of the event that ends this closure reads the last that it took.
    pub(crate) fn end_reads_it(&self) -> bool {
        (self.until.as_deref()).is_some_and(|until| until.reads_the_closure)
    }

    /// Whether what leaves this closure for the event that ends it, read late, is in no run.
    pub(crate) fn end_loses_the_later(&self) -> bool {
        (self.until.as_deref()).is_some_and(|until| until.loses_the_later)
    }

    /// Whether `event` ends this closure ([`Until`]) in a run that captured `captured`, the
    /// parts of the condition that read the event alone being those that the engine read once
    /// for the event ([`EventParts`]). `checked`: it read them before the runs. Out of line: a
    /// closure without an end of its own pays for the question whether it has one, no more.
    #[inline(never)]
    pub(crate) fn ends_at(
        &self,
        event: &varpulis_core::Event,
        captured: &FxHashMap<String, SharedEvent>,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
        checked: bool,
    ) -> bool {
        (self.until.as_deref()).is_some_and(|until| {
            let whole = until.predicate.as_ref();
            *event.event_type == until.event_type
                && (whole.is_none() || {
                    let reading = parts.until(self.id, whole, event, evaluator, checked);
                    rest_holds(reading, event, captured, evaluator)
                })
        })
    }

    /// The types of the events it takes: its own, or those of the operands of
    /// its `and`.
    pub(crate) fn takes(&self) -> impl Iterator<Item = &str> {
        self.takes_where().map(|(ty, _)| ty)
    }

    /// The same, each with the condition that it has to meet.
    pub(crate) fn takes_where(&self) -> impl Iterator<Item = (&str, Option<&Predicate>)> {
        let operands = self.and_config.iter().flat_map(|and| &and.branches);
        let options = operands.flat_map(|operand| &operand.options);
        let own = self.event_type.as_deref().into_iter();
        own.map(|ty| (ty, self.predicate.as_ref()))
            .chain(options.map(|option| (option.event_type.as_str(), option.predicate.as_ref())))
    }

    /// The states that a run goes to from here: along the transitions and the epsilon
    /// transitions, from a negated step to the step its absence confirms, and from an `and` to
    /// its join.
    pub(crate) fn leads_to(&self) -> impl Iterator<Item = usize> + '_ {
        let along = self.transitions.iter().chain(&self.epsilon_transitions);
        let confirmed = self.negation_info.as_ref().map(|info| info.continue_state);
        let joined = self.and_config.as_ref().map(|config| config.join_state);
        along.copied().chain(confirmed).chain(joined)
    }

    /// Whether its step takes events of type `ty`, or it forbids them.
    pub(crate) fn reads_type(&self, ty: &str) -> bool {
        let forbids = (self.negation_info.as_ref()).is_some_and(|info| info.forbidden_type == ty);
        forbids || self.takes().any(|taken| taken == ty)
    }

    /// The type of the events that it reads, where that is one, and their
    /// condition: those that its step takes, or that it forbids, negated.
    pub(crate) fn reads(&self) -> Option<(&str, Option<&Predicate>)> {
        match &self.negation_info {
            Some(info) => Some((&info.forbidden_type, info.predicate.as_ref())),
            None => Some((self.event_type.as_deref()?, self.predicate.as_ref())),
        }
    }

    /// Set the event type this state matches.
    pub fn with_event(mut self, event_type: String) -> Self {
        self.event_type = Some(event_type);
        self
    }

    /// Attach a predicate that must hold for a match at this state.
    pub fn with_predicate(mut self, predicate: Predicate) -> Self {
        self.predicate = Some(predicate);
        self
    }

    /// Set the alias under which the matched event is captured.
    pub fn with_alias(mut self, alias: impl Into<Arc<str>>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    /// Mark this state as having a self-loop (for Kleene closure).
    pub fn with_self_loop(mut self) -> Self {
        self.self_loop = true;
        self
    }
}

/// Non-deterministic finite automaton for SASE+ pattern matching.
#[derive(Debug)]
pub struct Nfa {
    /// All states in the automaton.
    pub states: Vec<State>,
    /// Index of the initial start state.
    pub start_state: usize,
    /// Indices of accepting (final) states.
    pub accept_states: Vec<usize>,
    /// The `or`s of the pattern, outermost first. See [`OrGroup`].
    pub or_groups: Vec<OrGroup>,
    /// The closure whose events each wait for their own
    /// ([`Self::let_each_wait`]). `None` for a pattern that asks nothing of each.
    pub(crate) waited: Option<Box<Waited>>,
    /// Whether an event that no step takes can change a run: one that waits for the next event
    /// at a state ([`State::strict`]), or in a closure ([`State::unbroken`]).
    pub(crate) strict: bool,
}

/// An `or` of the pattern, with what a run needs to follow every
/// alternative at once.
///
/// A run before the `or` that an event takes into an alternative still
/// needing more events forks: the copy goes into the alternative and the
/// run stays, open to the others. The run and its copies form a family;
/// the first of them to leave the `or` (to reach the end of an alternative)
/// ends the others, so one run gives at most one match through the `or`.
#[derive(Debug, Clone, Default)]
pub struct OrGroup {
    /// The states the alternatives follow.
    pub prevs: Vec<usize>,
    /// The first state of each alternative.
    pub entries: Vec<usize>,
    /// The last state of each alternative: arriving there leaves the `or`.
    pub ends: Vec<usize>,
    /// The states of the alternatives, a contiguous range of ids.
    pub inside: std::ops::Range<usize>,
}

impl OrGroup {
    /// Whether a run that has just arrived at `state` is out of this `or`.
    pub fn is_left_at(&self, state: usize) -> bool {
        self.ends.contains(&state) || !self.inside.contains(&state)
    }
}

impl Nfa {
    /// Create a new NFA with a single start state.
    pub fn new() -> Self {
        let start = State::new(0, StateType::Start);
        Self {
            states: vec![start],
            start_state: 0,
            accept_states: Vec::new(),
            or_groups: Vec::new(),
            waited: None,
            strict: false,
        }
    }

    /// Add a state to the NFA, returning its assigned id.
    pub fn add_state(&mut self, state: State) -> usize {
        let id = self.states.len();
        let mut state = state;
        state.id = id;
        self.states.push(state);
        id
    }

    /// Add an event-consuming transition from state `from` to state `to`.
    pub fn add_transition(&mut self, from: usize, to: usize) {
        if let Some(state) = self.states.get_mut(from) {
            state.transitions.push(to);
        }
    }

    /// Add an epsilon (event-free) transition from state `from` to state `to`.
    pub fn add_epsilon(&mut self, from: usize, to: usize) {
        if let Some(state) = self.states.get_mut(from) {
            state.epsilon_transitions.push(to);
        }
    }

    /// Returns true if the NFA contains any greedy Kleene state (i.e., the
    /// pattern uses .increasing() / .decreasing() or a self-ref Kleene alias).
    /// Used by the engine to disable overlapping runs.
    pub fn has_greedy_kleene(&self) -> bool {
        self.states.iter().any(|s| s.is_greedy)
    }

    /// Returns true if the start state's direct transitions land on a Kleene
    /// self-loop state AND that Kleene has an epsilon path to Accept (meaning
    /// it's a true Kleene-final pattern like bare `B+` or `all B as b` with
    /// no terminator after the Kleene).
    ///
    /// For `all B as b -> Tick` (Kleene followed by a terminator), this
    /// returns false — the Kleene's only continuation is via the Tick
    /// transition, not via epsilon, so multiple concurrent runs are valid
    /// (each anchored at a different B).
    pub fn is_kleene_final_from_start(&self) -> bool {
        let start = &self.states[self.start_state];
        start.transitions.iter().any(|&t| {
            self.states.get(t).is_some_and(|s| {
                s.state_type == StateType::Kleene && s.self_loop && s.has_epsilon_to_accept
            })
        })
    }

    /// Whether a Kleene closure ends the pattern (`A -> all B`): the only kind
    /// under which `.each()` emits a match at every closure event. A closure
    /// followed by another step (`A -> all B -> C`) is not a match until that
    /// step arrives. The validator finds the same closure on the syntax tree
    /// (`Compiled::ends_on_closure` in `varpulis_core::validate::session_reads`,
    /// for E017 and E045).
    pub fn has_final_kleene(&self) -> bool {
        self.states.iter().any(State::is_final_kleene)
    }

    /// Whether the pattern has a negated step (`-> NOT B`), the one step that
    /// time alone completes: its deadline passing without B.
    pub fn has_negation(&self) -> bool {
        self.states
            .iter()
            .any(|s| s.state_type == StateType::Negation)
    }

    /// Whether the state `at` is a negated step that only negated steps follow
    /// to the end of the pattern ([`NegationInfo::ends_pattern`]).
    fn ends_on_absences_from(&self, at: usize) -> bool {
        self.states[at].negation_info.as_ref().is_some_and(|info| {
            let next = &self.states[info.continue_state];
            next.state_type == StateType::Accept
                || next.epsilon_transitions.is_empty()
                    && !next.transitions.is_empty()
                    && next
                        .transitions
                        .iter()
                        .all(|&t| self.ends_on_absences_from(t))
        })
    }

    /// The negated steps that end the pattern after `state`, where that is all
    /// that follows it, in their order: a run that comes there watches them all
    /// from the first.
    pub(crate) fn last_absences(
        &self,
        state: usize,
    ) -> impl Iterator<Item = (usize, &NegationInfo)> + '_ {
        let after = |state: usize| {
            let [next] = self.states[state].transitions[..] else {
                return None;
            };
            let info = self.states[next].negation_info.as_ref();
            Some((next, info.filter(|info| info.ends_pattern)?))
        };
        std::iter::successors(after(state), move |(_, info)| after(info.continue_state))
    }

    /// What is read at `place` ([`State::reads`]).
    pub(crate) fn reads_at(&self, place: Place) -> Option<(&str, Option<&Predicate>)> {
        let state = &self.states[place.state];
        let Some((branch, option)) = place.option else {
            return state.reads();
        };
        let option = &state.and_config.as_ref()?.branches[branch].options[option];
        Some((&option.event_type, option.predicate.as_ref()))
    }

    /// Whether an event of type `ty` can open a run.
    pub fn opens_on(&self, ty: &str) -> bool {
        let first = self.states[self.start_state].transitions.iter();
        first
            .map(|at| &self.states[*at])
            .any(|state| state.takes().any(|taken| taken == ty))
    }

    /// The types of the events the pattern reads at its steps, those of its
    /// absences and those that end its closures included.
    pub(crate) fn types_read(&self) -> impl Iterator<Item = &str> {
        self.states.iter().flat_map(|state| {
            let absence = state.negation_info.iter();
            let until = state.until.iter().map(|until| until.event_type.as_str());
            state
                .takes()
                .chain(absence.map(|info| info.forbidden_type.as_str()))
                .chain(until)
        })
    }

    /// Whether an absence ends the pattern, whichever way a run takes through
    /// it: time completes every match, at its deadline.
    pub fn ends_on_absences(&self) -> bool {
        let accepts = |at: &usize| self.states[*at].state_type == StateType::Accept;
        let mut ends = false;
        for state in &self.states {
            match &state.negation_info {
                Some(info) => ends |= accepts(&info.continue_state),
                None => {
                    let mut next = state.transitions.iter().chain(&state.epsilon_transitions);
                    if state.has_epsilon_to_accept || next.any(accepts) {
                        return false;
                    }
                }
            }
        }
        ends
    }

    /// The alias of the last Kleene closure that another step follows
    /// (`B` in `A -> all B as b -> C`), if the pattern has one.
    pub fn followed_closure_alias(&self) -> Option<&str> {
        self.states
            .iter()
            .filter(|s| {
                s.state_type == StateType::Kleene && s.self_loop && !s.has_epsilon_to_accept
            })
            .filter_map(|s| s.alias.as_deref())
            .next_back()
    }

    /// The outermost `or` that `next` enters from `split`, if any: `split`
    /// is one of the states its alternatives follow and `next` the first
    /// state of one of them.
    pub fn or_split(&self, split: usize, next: usize) -> Option<usize> {
        self.or_splits(split, next).next()
    }

    /// Every `or` that `next` enters from `split`, outermost first: several
    /// where an `or` starts an alternative of another
    /// (`((A or (B -> C)) -> D) or E`).
    pub(crate) fn or_splits(&self, split: usize, next: usize) -> impl Iterator<Item = usize> + '_ {
        let enters = move |g: &OrGroup| g.entries.contains(&next) && g.prevs.contains(&split);
        (0..self.or_groups.len()).filter(move |&g| enters(&self.or_groups[g]))
    }

    /// The negated steps in the middle of the pattern that lead to `step`, right
    /// before it or before each other (`X -> NOT N -> NOT M -> step`).
    pub(crate) fn absences_before(&self, step: usize) -> Vec<usize> {
        let mut found = Vec::new();
        let mut next = vec![step];
        while let Some(to) = next.pop() {
            for (id, state) in self.states.iter().enumerate() {
                let Some(info) = state.negation_info.as_ref().filter(|i| !i.ends_pattern) else {
                    continue;
                };
                if self.states[info.continue_state].transitions.contains(&to)
                    && !found.contains(&id)
                {
                    found.push(id);
                    next.push(id);
                }
            }
        }
        found
    }

    /// Where a run waits for `step`, each place with the states that it comes from: a state
    /// that leads to the step, which it is at, or, where negated steps come before the step,
    /// the first of them, from which it watches them all.
    pub(crate) fn waits_for(&self, step: usize) -> Vec<(usize, Vec<usize>)> {
        let absences = self.absences_before(step);
        let after_an_absence = |at: usize| {
            let mut infos = absences
                .iter()
                .filter_map(|&n| self.states[n].negation_info.as_ref());
            infos.any(|info| info.continue_state == at)
        };
        let from = |to: usize| -> Vec<usize> {
            let leads = |at: &usize| self.states[*at].transitions.contains(&to);
            let leading = (0..self.states.len()).filter(leads);
            leading.filter(|&at| !after_an_absence(at)).collect()
        };
        let mut waits: Vec<_> = from(step).into_iter().map(|at| (at, vec![at])).collect();
        waits.extend(absences.iter().map(|&absence| (absence, from(absence))));
        waits.retain(|(_, from)| !from.is_empty());
        waits
    }

    /// The states an event can take a run at `state` into, as the run
    /// follows them on an event: the transitions of the state and of those
    /// its epsilon transitions lead to, and past a negated step in the
    /// middle of the pattern, the run's own among them, the steps after it.
    pub(crate) fn steps_after(&self, state: usize) -> Vec<usize> {
        let at = &self.states[state];
        let mut from: Vec<usize> = match &at.negation_info {
            Some(negation) => vec![negation.continue_state],
            None => std::iter::once(state)
                .chain(at.epsilon_transitions.iter().copied())
                .collect(),
        };
        let mut seen = from.clone();
        let mut steps = Vec::new();
        while let Some(followed) = from.pop() {
            for &next in &self.states[followed].transitions {
                match &self.states[next].negation_info {
                    Some(negation) => {
                        if !seen.contains(&negation.continue_state) {
                            seen.push(negation.continue_state);
                            from.push(negation.continue_state);
                        }
                    }
                    None => {
                        if !steps.contains(&next) {
                            steps.push(next);
                        }
                    }
                }
            }
        }
        steps
    }

    /// A run that waits at a state that `is_strict` takes the next event, or ends there
    /// ([`State::strict`]).
    pub(crate) fn wait_for_the_next(&mut self, is_strict: impl Fn(&Self, usize) -> bool) {
        for at in 0..self.states.len() {
            let strict = is_strict(self, at);
            self.states[at].strict |= strict;
            self.strict |= strict || self.states[at].unbroken;
        }
    }

    /// Where a run waits once `closure` is over and before the next step has taken an event:
    /// at the negated step right after the closure, or else at the closure's exit.
    pub(crate) fn after_closure(&self, closure: &State) -> Option<usize> {
        let mut exits = closure.epsilon_transitions.iter();
        let exit = *exits.find(|&&to| to != closure.id)?;
        // An `or` right after the closure can start with an absence: the run is
        // before all its alternatives.
        Some(match self.states[exit].transitions[..] {
            [next] if self.states[next].negation_info.is_some() => next,
            _ => exit,
        })
    }

    /// The closure with an end of its own ([`State::until`]) that took the last events of `run`:
    /// the run is in it, or an event has ended it.
    pub(crate) fn closure_with_an_end(&self, run: &Run) -> Option<&State> {
        let last = run.stack.last().and_then(|entry| entry.alias.as_ref());
        self.states.iter().find(|closure| {
            let is_there = || {
                closure.id == run.current_state
                    || self.after_closure(closure) == Some(run.current_state)
            };
            closure.until.is_some() && closure.alias.as_ref() == last && is_there()
        })
    }

    /// Whether `step` takes the event right after the one before it, or none
    /// ([`State::strict`]).
    pub(crate) fn is_the_next_at(&self, step: usize) -> bool {
        let mut before = self.states.iter().filter(|s| s.transitions.contains(&step));
        before.any(|state| state.strict)
    }

    /// Whether the state `at` is a closure, and no event it takes fits a step
    /// after it: the two are for different types, or their conditions exclude
    /// each other by what they compare with an earlier event (`before`). The
    /// conditions of an `and` are not looked at: an operand may read another
    /// one under the name of an earlier step.
    fn excludes_next(&self, at: usize, before: Earlier<'_>) -> bool {
        let closure = &self.states[at];
        let other_type = |ty: Option<&String>| {
            let types = closure.event_type.as_ref().zip(ty);
            types.is_some_and(|(own, of)| own != of)
        };
        let excluded = |of: Option<&Predicate>| {
            let conditions = closure.predicate.as_ref().zip(of);
            conditions.is_some_and(|(own, of)| exclude_each_other(own, of, before))
        };
        closure.state_type == StateType::Kleene
            && self.steps_after(at).into_iter().all(|step| {
                let step = &self.states[step];
                match &step.and_config {
                    Some(and) => {
                        let mut operands = and.branches.iter().flat_map(|b| &b.options);
                        operands.all(|operand| other_type(Some(&operand.event_type)))
                    }
                    None => {
                        other_type(step.event_type.as_ref()) || excluded(step.predicate.as_ref())
                    }
                }
            })
    }

    /// Mark a state as an accepting (final) state.
    pub fn set_accept(&mut self, state_id: usize) {
        if let Some(state) = self.states.get_mut(state_id) {
            state.state_type = StateType::Accept;
        }
        if !self.accept_states.contains(&state_id) {
            self.accept_states.push(state_id);
        }
    }
}

impl Default for Nfa {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================================
// NFA COMPILER
// ============================================================================

/// Compiles a SasePattern into an NFA
#[derive(Debug)]
pub struct NfaCompiler {
    nfa: Nfa,
    /// The states of the steps after `strict` ([`SasePattern::Strict`]).
    strict: Vec<usize>,
}

impl NfaCompiler {
    /// Create a new NFA compiler with a fresh empty NFA.
    pub fn new() -> Self {
        Self {
            nfa: Nfa::new(),
            strict: Vec::new(),
        }
    }

    /// Compile a [`SasePattern`] into a ready-to-use NFA.
    pub fn compile(mut self, pattern: &SasePattern) -> Nfa {
        let start = self.nfa.start_state;
        let frag = self.compile_pattern(pattern, &[start]);
        for end in frag.ends {
            self.nfa.set_accept(end);
        }
        // PERF: Pre-compute has_epsilon_to_accept for each state
        let accept_flags: Vec<(usize, bool)> = self
            .nfa
            .states
            .iter()
            .map(|s| {
                let flag = s
                    .epsilon_transitions
                    .iter()
                    .any(|&eps_id| self.nfa.states[eps_id].state_type == StateType::Accept);
                (s.id, flag)
            })
            .collect();
        for (id, flag) in accept_flags {
            self.nfa.states[id].has_epsilon_to_accept = flag;
        }
        // Which absences end the pattern, once: a run that waits at one is
        // offered every event until its deadline.
        for at in 0..self.nfa.states.len() {
            let ends_pattern = self.nfa.ends_on_absences_from(at);
            if let Some(info) = &mut self.nfa.states[at].negation_info {
                info.ends_pattern = ends_pattern;
            }
        }
        // The start waits for no event after another. Nothing is left to a run whose closure
        // is over at the end of the pattern.
        let strict = std::mem::take(&mut self.strict);
        self.nfa.wait_for_the_next(|nfa, at| {
            nfa.states[at].unbroken && nfa.states[at].is_final_kleene()
                || at != start && (nfa.steps_after(at).iter()).any(|step| strict.contains(step))
        });
        // Mark Kleene states whose predicate self-references their own alias
        // (the .increasing()/.decreasing() monotonic operator pattern). These
        // states use greedy emission semantics — accumulate then emit on break.
        // The validator finds the same closures on the syntax tree
        // (`Compiled::is_trend` in `varpulis_core::validate::session_reads`,
        // for E017 and E045).
        let greedy_flags: Vec<(usize, bool)> = self
            .nfa
            .states
            .iter()
            .map(|s| {
                let is_self_ref_kleene = s.state_type == StateType::Kleene
                    && s.self_loop
                    && s.alias.as_ref().is_some_and(|a| {
                        s.predicate
                            .as_ref()
                            .is_some_and(|p| super::predicate::predicate_references_alias(p, a))
                    });
                (s.id, is_self_ref_kleene)
            })
            .collect();
        for (id, flag) in greedy_flags {
            self.nfa.states[id].is_greedy = flag;
        }
        // Each trend's groups and compared fields, from its condition as
        // written, once.
        if self.nfa.states.iter().any(|state| state.is_greedy) {
            let before = aliases_before(&self.nfa);
            for (state, bound) in self.nfa.states.iter_mut().zip(&before) {
                if state.is_greedy {
                    state.trend_group = state
                        .alias
                        .as_deref()
                        .zip(state.predicate.as_ref())
                        .map(|(own, condition)| TrendGroup::of(condition, own, bound));
                }
            }
        }
        self.nfa.put_conditions_in_reading_order();
        for (at, before) in aliases_before(&self.nfa).iter().enumerate() {
            self.nfa.states[at].excludes_next = self.nfa.excludes_next(at, Earlier { before });
        }
        self.nfa
    }

    /// Compile `pattern` so that it follows every state in `prevs`.
    ///
    /// A fragment can have several entries and several ends: `B or C` enters
    /// at B and at C and ends at both, and what follows it is reached from
    /// each. An `or` adds no state of its own; the state before it simply has
    /// one transition per alternative, and the run there follows each (see
    /// [`OrGroup`]).
    fn compile_pattern(&mut self, pattern: &SasePattern, prevs: &[usize]) -> Frag {
        match pattern {
            SasePattern::Event {
                event_type,
                predicate,
                alias,
            } => {
                let mut state = State::new(0, StateType::Normal).with_event(event_type.clone());
                if let Some(p) = predicate {
                    state = state.with_predicate(p.clone());
                }
                if let Some(a) = alias {
                    state = state.with_alias(a.as_str());
                }
                let id = self.nfa.add_state(state);
                for &prev in prevs {
                    self.nfa.add_transition(prev, id);
                }
                Frag::single(id)
            }

            SasePattern::Seq(patterns) => {
                let mut current: Vec<usize> = prevs.to_vec();
                let mut entries: Option<Vec<usize>> = None;
                for p in patterns {
                    let frag = self.compile_pattern(p, &current);
                    if entries.is_none() {
                        entries = Some(frag.entries);
                    }
                    current = frag.ends;
                }
                Frag {
                    entries: entries.unwrap_or_else(|| prevs.to_vec()),
                    ends: current,
                }
            }

            SasePattern::And(_, _) => {
                // AND-01: every branch must match, in any order. Nested ANDs
                // are one state: `A and B and C` waits for three events. An
                // `or` of events is one branch with an option per event.
                let mut branches = Vec::new();
                collect_and_branches(pattern, &mut branches);
                let aliases = operand_aliases(&branches);
                for (idx, branch) in branches.iter_mut().enumerate() {
                    for option in &mut branch.options {
                        option.sibling_refs =
                            sibling_refs(option.predicate.as_ref(), &aliases, idx);
                    }
                }

                // Create join state (where we go after both branches complete)
                let join = self.nfa.add_state(State::new(0, StateType::Normal));

                let mut and_state = State::new(0, StateType::And);
                and_state.and_config = Some(AndConfig {
                    branches,
                    join_state: join,
                    cap_told: Arc::new(Once::new()),
                });

                let and_state_id = self.nfa.add_state(and_state);
                for &prev in prevs {
                    self.nfa.add_transition(prev, and_state_id);
                }

                Frag {
                    entries: vec![and_state_id],
                    ends: vec![join],
                }
            }

            SasePattern::Or(_, _) => {
                // Either alternative can match. Each follows `prevs`
                // directly; their ends are all ends of the OR. Nested ORs
                // are one: `A or B or C` has three alternatives.
                let mut alternatives = Vec::new();
                collect_or_alternatives(pattern, &mut alternatives);
                let group = self.nfa.or_groups.len();
                self.nfa.or_groups.push(OrGroup::default());
                let first = self.nfa.states.len();
                let mut entries = Vec::new();
                let mut ends = Vec::new();
                for alternative in alternatives {
                    let frag = self.compile_pattern(alternative, prevs);
                    // The first event of an alternative leaves no run before the `or`,
                    // which waits for any of them.
                    for &entry in &frag.entries {
                        self.nfa.states[entry].each = false;
                    }
                    self.strict.retain(|step| !frag.entries.contains(step));
                    entries.extend(frag.entries);
                    ends.extend(frag.ends);
                }
                self.nfa.or_groups[group] = OrGroup {
                    prevs: prevs.to_vec(),
                    entries: entries.clone(),
                    ends: ends.clone(),
                    inside: first..self.nfa.states.len(),
                };
                Frag { entries, ends }
            }

            SasePattern::Not(inner) => {
                // NEG-01: Temporal negation - pattern must NOT match during the window
                // Extract event type from inner pattern
                let (forbidden_type, predicate) = extract_event_info(inner);

                // Create negation state
                let mut neg_state = State::new(0, StateType::Negation);

                // Continue state (reached after negation is confirmed via timeout)
                let continue_state = self.nfa.add_state(State::new(0, StateType::Normal));

                // Store negation info for runtime processing
                neg_state.negation_info = Some(NegationInfo {
                    forbidden_type: forbidden_type.unwrap_or_default(),
                    predicate,
                    continue_state,
                    ends_pattern: false,
                    asks_each: false,
                    ends_the_closure: false,
                });

                let neg_state_id = self.nfa.add_state(neg_state);
                for &prev in prevs {
                    self.nfa.add_transition(prev, neg_state_id);
                }

                // Note: No epsilon transition to continue_state!
                // The transition happens only when negation is confirmed via watermark/timeout

                Frag {
                    entries: vec![neg_state_id],
                    ends: vec![continue_state],
                }
            }

            SasePattern::KleenePlus(inner) => {
                // A+: one or more - must match at least once, then can loop
                let frag = self.compile_pattern(inner, prevs);
                let continue_state = self.nfa.add_state(State::new(0, StateType::Normal));

                for &inner_end in &frag.ends {
                    self.mark_kleene(inner_end);
                    // Add back-edge for loop
                    for &inner_start in &frag.entries {
                        self.nfa.add_epsilon(inner_end, inner_start);
                    }
                    self.nfa.add_epsilon(inner_end, continue_state);
                }

                Frag {
                    entries: frag.entries,
                    ends: vec![continue_state],
                }
            }

            SasePattern::KleeneStar(inner) => {
                // A*: zero or more - can skip entirely
                let skip_state = self.nfa.add_state(State::new(0, StateType::Normal));
                for &prev in prevs {
                    self.nfa.add_epsilon(prev, skip_state);
                }

                let frag = self.compile_pattern(inner, prevs);

                // Both paths lead to continue
                let continue_state = self.nfa.add_state(State::new(0, StateType::Normal));
                self.nfa.add_epsilon(skip_state, continue_state);
                for &inner_end in &frag.ends {
                    self.mark_kleene(inner_end);
                    for &inner_start in &frag.entries {
                        self.nfa.add_epsilon(inner_end, inner_start);
                    }
                    self.nfa.add_epsilon(inner_end, continue_state);
                }

                Frag {
                    entries: prevs.to_vec(),
                    ends: vec![continue_state],
                }
            }

            SasePattern::Each(inner) => {
                let frag = self.compile_pattern(inner, prevs);
                if let (SasePattern::Event { .. }, [step]) = (&**inner, &frag.entries[..]) {
                    self.nfa.states[*step].each = true;
                }
                frag
            }

            SasePattern::Strict(inner) => {
                let frag = self.compile_pattern(inner, prevs);
                if let (SasePattern::Event { .. } | SasePattern::KleenePlus(_), [step]) =
                    (&**inner, &frag.entries[..])
                {
                    self.strict.push(*step);
                }
                frag
            }

            SasePattern::Until(closure, end) if is_closure_of_an_event(closure) => {
                // No run waits for the first step of a pattern.
                let gap = (prevs != [self.nfa.start_state])
                    .then(|| self.compile_pattern(&SasePattern::Not(end.clone()), prevs));
                let before = gap.as_ref().map_or(prevs, |gap| &gap.ends);
                let frag = self.compile_pattern(closure, before);
                let (event_type, predicate) = extract_event_info(end);
                let closure = &mut self.nfa.states[frag.entries[0]];
                let reads = |condition| (closure.alias.as_deref()).zip(condition);
                let reads_the_closure = reads(predicate.as_ref())
                    .is_some_and(|(alias, condition)| predicate_mentions_alias(condition, alias));
                closure.until = Some(Box::new(Until {
                    event_type: event_type.unwrap_or_default(),
                    predicate,
                    reads_the_closure,
                    loses_the_later: false,
                }));
                let Some(gap) = gap else {
                    return frag;
                };
                if let Some(absence) = &mut self.nfa.states[gap.entries[0]].negation_info {
                    absence.ends_the_closure = true;
                    if reads_the_closure {
                        let none = varpulis_core::ast::Expr::Bool(false);
                        absence.predicate = Some(Predicate::Expr(Box::new(none)));
                    }
                }
                Frag {
                    entries: gap.entries,
                    ends: frag.ends,
                }
            }

            SasePattern::Until(inner, _) => self.compile_pattern(inner, prevs),

            SasePattern::Within(inner, duration) => {
                // Compile inner with timeout tracking. The timeout is tracked
                // at runtime, on the state a run starts in: every entry, so an
                // `or` at the start carries it whichever alternative opens.
                let frag = self.compile_pattern(inner, prevs);
                for &entry in &frag.entries {
                    if let Some(state) = self.nfa.states.get_mut(entry) {
                        state.timeout = Some(*duration);
                    }
                }
                frag
            }
        }
    }

    /// Make `state_id` a Kleene self-loop.
    ///
    /// Its condition is judged on each event as it comes, a reference to the
    /// closure's own alias included: `captured[alias]` is the event the
    /// closure took last (`push_at_kleene()`), and the evaluator reads
    /// `alias.field` there in any expression. So `v > x.v` and
    /// `v > x.v * 1.1` both compare with the last event taken. Postponed to
    /// the end of the closure, the expression would be judged on its
    /// combinations instead, and `v > x.v * 1.0` would match otherwise than
    /// `v > x.v`.
    ///
    /// `strict` before that event is said of those that follow the first
    /// ([`State::unbroken`]).
    fn mark_kleene(&mut self, state_id: usize) {
        let unbroken = self.strict.contains(&state_id);
        self.strict.retain(|&step| step != state_id);
        if let Some(state) = self.nfa.states.get_mut(state_id) {
            state.state_type = StateType::Kleene;
            state.self_loop = true;
            state.unbroken = unbroken;
            if state.alias.is_none() {
                let alias = format!("{UNNAMED_CLOSURE}{state_id}");
                if let Some(condition) = &mut state.predicate {
                    read_own_event_as(condition, &alias);
                }
                state.alias = Some(alias.into());
            }
        }
    }
}

/// Whether `pattern` is a closure of one event, which `strict` can stand before
/// ([`SasePattern::Until`]).
fn is_closure_of_an_event(pattern: &SasePattern) -> bool {
    match pattern {
        SasePattern::Strict(closure) => is_closure_of_an_event(closure),
        SasePattern::KleenePlus(taken) => match &**taken {
            SasePattern::Strict(event) => matches!(**event, SasePattern::Event { .. }),
            event => matches!(event, SasePattern::Event { .. }),
        },
        _ => false,
    }
}

/// Have `condition`, of a closure written without an alias, read the
/// closure's own event under `alias`, where it reads it under
/// [`UNNAMED_CLOSURE`]: a comparison with a field of it, or, for the time
/// that every event has, an expression (`.increasing(timestamp)`).
fn read_own_event_as(condition: &mut Predicate, alias: &str) {
    use varpulis_core::ast::Expr;
    match condition {
        Predicate::CompareRef { ref_alias, .. } if ref_alias == UNNAMED_CLOSURE => {
            *ref_alias = alias.to_string();
        }
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            read_own_event_as(left, alias);
            read_own_event_as(right, alias);
        }
        Predicate::Not(inner) => read_own_event_as(inner, alias),
        Predicate::OfTimes { comparison, .. } => read_own_event_as(comparison, alias),
        Predicate::Expr(expr) => {
            let expr = match expr.as_mut() {
                Expr::OfTimes { operation, .. } => operation.as_mut(),
                expr => expr,
            };
            let Expr::Binary { right, .. } = expr else {
                return;
            };
            let Expr::Member { expr: own, .. } = right.as_mut() else {
                return;
            };
            if matches!(own.as_ref(), Expr::Ident(name) if name == UNNAMED_CLOSURE) {
                **own = Expr::Ident(alias.to_string());
            }
        }
        Predicate::Compare { .. } | Predicate::CompareRef { .. } | Predicate::LetThrough(_) => {}
    }
}

/// The states a compiled pattern starts at and ends at.
#[derive(Debug)]
struct Frag {
    entries: Vec<usize>,
    ends: Vec<usize>,
}

impl Frag {
    fn single(id: usize) -> Self {
        Self {
            entries: vec![id],
            ends: vec![id],
        }
    }
}

/// The branches of an AND, nested ANDs flattened, in source order. An `or`
/// of events is one branch, with one option per event.
fn collect_and_branches(pattern: &SasePattern, out: &mut Vec<AndBranch>) {
    match pattern {
        SasePattern::And(left, right) => {
            collect_and_branches(left, out);
            collect_and_branches(right, out);
        }
        SasePattern::Or(_, _) => {
            let mut alternatives = Vec::new();
            collect_or_alternatives(pattern, &mut alternatives);
            out.push(AndBranch {
                options: alternatives.into_iter().map(and_option).collect(),
            });
        }
        other => out.push(AndBranch {
            options: vec![and_option(other)],
        }),
    }
}

fn and_option(pattern: &SasePattern) -> AndOption {
    let (event_type, predicate) = extract_event_info(pattern);
    AndOption {
        event_type: event_type.unwrap_or_default(),
        predicate,
        alias: extract_alias(pattern).map(Arc::from),
        sibling_refs: Vec::new(),
    }
}

/// The alternatives of an OR, nested ORs flattened, in source order.
fn collect_or_alternatives<'p>(pattern: &'p SasePattern, out: &mut Vec<&'p SasePattern>) {
    match pattern {
        SasePattern::Or(left, right) => {
            collect_or_alternatives(left, out);
            collect_or_alternatives(right, out);
        }
        other => out.push(other),
    }
}

/// The other branches of the same AND whose alias `predicate` reads. An
/// option can only be judged once those have matched.
pub(crate) fn sibling_refs(
    predicate: Option<&Predicate>,
    aliases: &[Vec<String>],
    own: usize,
) -> Vec<usize> {
    let Some(predicate) = predicate else {
        return Vec::new();
    };
    aliases
        .iter()
        .enumerate()
        .filter(|&(idx, names)| {
            idx != own && names.iter().any(|a| predicate_mentions_alias(predicate, a))
        })
        .map(|(idx, _)| idx)
        .collect()
}

/// Whether `predicate` reads `alias`, in a comparison or anywhere in an
/// expression (`abs(x - a.x) < 5`).
fn predicate_mentions_alias(predicate: &Predicate, alias: &str) -> bool {
    match predicate {
        Predicate::CompareRef { ref_alias, .. } => ref_alias == alias,
        Predicate::Compare { .. } | Predicate::LetThrough(_) => false,
        Predicate::And(l, r) | Predicate::Or(l, r) => {
            predicate_mentions_alias(l, alias) || predicate_mentions_alias(r, alias)
        }
        Predicate::Not(inner) => predicate_mentions_alias(inner, alias),
        Predicate::OfTimes { comparison, .. } => predicate_mentions_alias(comparison, alias),
        Predicate::Expr(expr) => expr.mentions_name(alias),
    }
}

impl Default for NfaCompiler {
    fn default() -> Self {
        Self::new()
    }
}

/// Extract event type and predicate from a pattern (for AND/NOT
/// compilation). [`Nfa::put_conditions_in_reading_order`] orders the
/// predicate once the pattern is compiled.
fn extract_event_info(pattern: &SasePattern) -> (Option<String>, Option<Predicate>) {
    match pattern {
        SasePattern::Event {
            event_type,
            predicate,
            alias: _,
        } => (Some(event_type.clone()), predicate.clone()),
        SasePattern::Seq(patterns) if !patterns.is_empty() => extract_event_info(&patterns[0]),
        SasePattern::Each(inner) | SasePattern::Strict(inner) => extract_event_info(inner),
        _ => (None, None),
    }
}

/// The aliases `state` binds: its own, and those of the operands of its
/// `and`.
pub(crate) fn aliases_bound(state: &State) -> impl Iterator<Item = &str> {
    state
        .alias
        .iter()
        .chain(state.and_config.iter().flat_map(|config| {
            config
                .branches
                .iter()
                .flat_map(|branch| branch.options.iter().filter_map(|o| o.alias.as_ref()))
        }))
        .map(|alias| &**alias)
}

/// For each state, the aliases of the steps a run can have taken before it
/// reaches that state. Under each of them the evaluator finds the event the
/// run captured, so a condition the state judges reads an earlier event
/// only under one of them ([`Earlier`]).
///
/// A run moves as [`State::leads_to`] says. A loop brings the aliases after it back to its
/// start.
pub(crate) fn aliases_before(nfa: &Nfa) -> Vec<Vec<String>> {
    let mut before: Vec<Vec<String>> = vec![Vec::new(); nfa.states.len()];
    let mut changed = true;
    while changed {
        changed = false;
        for (id, state) in nfa.states.iter().enumerate() {
            let mut out = before[id].clone();
            for alias in aliases_bound(state) {
                if !out.iter().any(|known| known == alias) {
                    out.push(alias.to_string());
                }
            }
            for to in state.leads_to() {
                for alias in &out {
                    if !before[to].contains(alias) {
                        before[to].push(alias.clone());
                        changed = true;
                    }
                }
            }
        }
    }
    before
}

/// Every alias the pattern binds: the names under which a `.not()` clause,
/// which judges a run wherever it waits, reads an event the run captured.
pub(crate) fn all_aliases(nfa: &Nfa) -> Vec<String> {
    let mut all: Vec<String> = Vec::new();
    for alias in nfa.states.iter().flat_map(aliases_bound) {
        if !all.iter().any(|known| known == alias) {
            all.push(alias.to_string());
        }
    }
    all
}

impl Nfa {
    /// Put each condition in the order a step reads it
    /// ([`in_reading_order`]), knowing the steps before it
    /// ([`aliases_before`]): a step's own, a negated step's, and each
    /// operand's of an `and`, which also reads the other operands it waits
    /// for.
    fn put_conditions_in_reading_order(&mut self) {
        let before = aliases_before(self);
        for (state, before) in self.states.iter_mut().zip(&before) {
            if let Some(predicate) = state.predicate.take() {
                state.predicate = Some(in_reading_order(predicate, Earlier { before }));
            }
            if let Some(info) = state.negation_info.as_mut() {
                if let Some(predicate) = info.predicate.take() {
                    info.predicate = Some(in_reading_order(predicate, Earlier { before }));
                }
            }
            if let Some(until) = state.until.as_mut() {
                if let Some(predicate) = until.predicate.take() {
                    until.predicate = Some(in_reading_order(predicate, Earlier { before }));
                }
            }
            if let Some(config) = state.and_config.as_mut() {
                let names = operand_names(before, config);
                for (branch, names) in config.branches.iter_mut().zip(&names) {
                    for option in &mut branch.options {
                        if let Some(predicate) = option.predicate.take() {
                            option.predicate =
                                Some(in_reading_order(predicate, Earlier { before: names }));
                        }
                    }
                }
            }
        }
    }
}

/// For each operand of the `and` `config`, the names under which its
/// options read earlier events: the aliases of the steps before the `and`
/// (`before`), and those of its other operands, which an option waits for.
pub(crate) fn operand_names(before: &[String], config: &AndConfig) -> Vec<Vec<String>> {
    let operands = operand_aliases(&config.branches);
    (0..operands.len())
        .map(|at| {
            let mut names = before.to_vec();
            for (other, aliases) in operands.iter().enumerate() {
                if other != at {
                    names.extend_from_slice(aliases);
                }
            }
            names
        })
        .collect()
}

/// For each of `branches`, the operands of an `and`, the aliases its options
/// give their event.
pub(crate) fn operand_aliases(branches: &[AndBranch]) -> Vec<Vec<String>> {
    let aliases = |branch: &AndBranch| {
        let aliases = branch.options.iter().filter_map(|o| o.alias.as_deref());
        aliases.map(str::to_string).collect()
    };
    branches.iter().map(aliases).collect()
}

/// Extract alias from a pattern
fn extract_alias(pattern: &SasePattern) -> Option<String> {
    match pattern {
        SasePattern::Event { alias, .. } => alias.clone(),
        SasePattern::Seq(patterns) if !patterns.is_empty() => extract_alias(&patterns[0]),
        SasePattern::Each(inner) | SasePattern::Strict(inner) => extract_alias(inner),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::Value;

    use super::*;
    use crate::types::CompareOp;

    #[test]
    fn test_nfa_new_has_start_state() {
        let nfa = Nfa::new();
        assert_eq!(nfa.states.len(), 1);
        assert_eq!(nfa.start_state, 0);
        assert_eq!(nfa.states[0].state_type, StateType::Start);
        assert!(nfa.accept_states.is_empty());
    }

    #[test]
    fn test_nfa_add_state_assigns_sequential_ids() {
        let mut nfa = Nfa::new();
        let s1 = State::new(0, StateType::Normal).with_event("A".to_string());
        let s2 = State::new(0, StateType::Normal).with_event("B".to_string());
        let id1 = nfa.add_state(s1);
        let id2 = nfa.add_state(s2);
        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
        // State ids should be corrected to their actual position
        assert_eq!(nfa.states[id1].id, 1);
        assert_eq!(nfa.states[id2].id, 2);
        assert_eq!(nfa.states[id1].event_type.as_deref(), Some("A"));
        assert_eq!(nfa.states[id2].event_type.as_deref(), Some("B"));
    }

    #[test]
    fn test_nfa_add_transition_and_epsilon() {
        let mut nfa = Nfa::new();
        let id1 = nfa.add_state(State::new(0, StateType::Normal));
        let id2 = nfa.add_state(State::new(0, StateType::Normal));

        nfa.add_transition(0, id1);
        nfa.add_epsilon(id1, id2);

        assert_eq!(nfa.states[0].transitions, vec![id1]);
        assert_eq!(nfa.states[id1].epsilon_transitions, vec![id2]);
        // Ensure the other direction has no spurious transitions
        assert!(nfa.states[id2].transitions.is_empty());
        assert!(nfa.states[id2].epsilon_transitions.is_empty());
    }

    #[test]
    fn test_nfa_set_accept_marks_state() {
        let mut nfa = Nfa::new();
        let id = nfa.add_state(State::new(0, StateType::Normal));
        assert_eq!(nfa.states[id].state_type, StateType::Normal);

        nfa.set_accept(id);
        assert_eq!(nfa.states[id].state_type, StateType::Accept);
        assert_eq!(nfa.accept_states, vec![id]);

        // Calling set_accept again should not duplicate
        nfa.set_accept(id);
        assert_eq!(nfa.accept_states, vec![id]);
    }

    #[test]
    fn test_state_builder_methods() {
        let state = State::new(0, StateType::Normal)
            .with_event("Trade".to_string())
            .with_alias("t".to_string())
            .with_self_loop();

        assert_eq!(state.event_type.as_deref(), Some("Trade"));
        assert_eq!(state.alias.as_deref(), Some("t"));
        assert!(state.self_loop);
        assert!(state.predicate.is_none());
    }

    #[test]
    fn test_compile_simple_sequence() {
        // SEQ(A, B) => start --transition--> A --transition--> B (accept)
        let pattern = SasePattern::Seq(vec![
            SasePattern::Event {
                event_type: "A".to_string(),
                predicate: None,
                alias: Some("a".to_string()),
            },
            SasePattern::Event {
                event_type: "B".to_string(),
                predicate: None,
                alias: Some("b".to_string()),
            },
        ]);

        let nfa = NfaCompiler::new().compile(&pattern);

        // Should have: start(0), A(1), B(2)
        assert_eq!(nfa.states.len(), 3);
        assert_eq!(nfa.start_state, 0);
        assert_eq!(nfa.accept_states, vec![2]);
        assert_eq!(nfa.states[1].event_type.as_deref(), Some("A"));
        assert_eq!(nfa.states[1].alias.as_deref(), Some("a"));
        assert_eq!(nfa.states[2].event_type.as_deref(), Some("B"));
        assert_eq!(nfa.states[2].state_type, StateType::Accept);
        // start -> A transition
        assert!(nfa.states[0].transitions.contains(&1));
        // A -> B transition
        assert!(nfa.states[1].transitions.contains(&2));
    }

    /// The steps before a state bind the names its condition reads earlier
    /// events under, along every way a run can take to it.
    #[test]
    fn a_state_knows_the_aliases_of_the_steps_before_it() {
        let step = |event_type: &str, alias: &str| SasePattern::Event {
            event_type: event_type.to_string(),
            predicate: None,
            alias: Some(alias.to_string()),
        };
        let pattern = SasePattern::Seq(vec![
            step("A", "a"),
            SasePattern::Or(Box::new(step("B", "b")), Box::new(step("C", "c"))),
            step("D", "d"),
        ]);
        let nfa = NfaCompiler::new().compile(&pattern);
        let before = aliases_before(&nfa);
        let names_before = |event_type: &str| {
            let at = nfa
                .states
                .iter()
                .position(|s| s.event_type.as_deref() == Some(event_type))
                .expect("a state for each step");
            let mut names = before[at].clone();
            names.sort();
            names
        };
        assert!(names_before("A").is_empty());
        assert_eq!(names_before("B"), ["a"]);
        assert_eq!(names_before("C"), ["a"]);
        assert_eq!(names_before("D"), ["a", "b", "c"]);
    }

    #[test]
    fn test_compile_kleene_plus_has_self_loop() {
        // A+ => must match at least once, then loops
        let pattern = SasePattern::KleenePlus(Box::new(SasePattern::Event {
            event_type: "A".to_string(),
            predicate: None,
            alias: Some("a".to_string()),
        }));

        let nfa = NfaCompiler::new().compile(&pattern);

        // Find the Kleene state
        let kleene_states: Vec<_> = nfa
            .states
            .iter()
            .filter(|s| s.state_type == StateType::Kleene)
            .collect();
        assert_eq!(
            kleene_states.len(),
            1,
            "should have exactly one Kleene state"
        );
        assert!(
            kleene_states[0].self_loop,
            "Kleene state should have self-loop set"
        );

        // Kleene state should have an epsilon transition leading to the accept state
        assert!(
            nfa.accept_states.len() == 1,
            "should have exactly one accept state"
        );
    }

    #[test]
    fn test_compile_within_stores_timeout() {
        let pattern = SasePattern::Within(
            Box::new(SasePattern::Event {
                event_type: "A".to_string(),
                predicate: None,
                alias: None,
            }),
            Duration::from_secs(30),
        );

        let nfa = NfaCompiler::new().compile(&pattern);

        // The first compiled state (state 1) should carry the timeout
        let state_with_timeout = nfa.states.iter().find(|s| s.timeout.is_some());
        assert!(
            state_with_timeout.is_some(),
            "should have a state with timeout"
        );
        assert_eq!(
            state_with_timeout.unwrap().timeout,
            Some(Duration::from_secs(30))
        );
    }

    /// Which closures are asked for an event before the steps after them:
    /// those whose events fit none of these steps, by the types or by the
    /// comparisons with an earlier event.
    #[test]
    fn a_closure_is_asked_first_when_its_events_fit_no_step_after_it() {
        use CompareOp::{Gt, Le};
        let event = |ty: &str, condition: Option<(CompareOp, &str)>, alias: &str| {
            let compared = condition.map(|(op, earlier)| Predicate::CompareRef {
                field: "v".to_string(),
                op,
                ref_alias: earlier.to_string(),
                ref_field: "v".to_string(),
            });
            SasePattern::Event {
                event_type: ty.to_string(),
                predicate: compared,
                alias: Some(alias.to_string()),
            }
        };
        // `A as a -> all B where v <= a.v as b`, then the steps given.
        let asked_first = |after: Vec<SasePattern>| {
            let closure = SasePattern::KleenePlus(Box::new(event("B", Some((Le, "a")), "b")));
            let mut steps = vec![event("A", None, "a"), closure];
            steps.extend(after);
            let nfa = NfaCompiler::new().compile(&SasePattern::Seq(steps));
            let mut closures = nfa
                .states
                .iter()
                .filter(|s| s.state_type == StateType::Kleene);
            closures.next().expect("the closure").excludes_next
        };
        let above = || event("B", Some((Gt, "a")), "c");
        let any = || event("B", None, "c");
        let other = || event("C", None, "d");
        let not = |of| SasePattern::Not(Box::new(of));
        let and = |l, r| SasePattern::And(Box::new(l), Box::new(r));
        let or = |l, r| SasePattern::Or(Box::new(l), Box::new(r));

        assert!(asked_first(vec![above()]));
        assert!(asked_first(vec![other()]));
        assert!(asked_first(vec![not(other()), above()]));
        assert!(asked_first(vec![or(above(), other())]));
        assert!(asked_first(vec![and(other(), event("A", None, "e"))]));

        assert!(!asked_first(vec![any()]));
        assert!(!asked_first(vec![event("B", Some((Le, "a")), "c")]));
        assert!(!asked_first(vec![event("B", Some((Gt, "b")), "c")]));
        assert!(!asked_first(vec![not(other()), any()]));
        assert!(!asked_first(vec![or(above(), any())]));
        // The `a` of the operand is the `and`'s own.
        assert!(!asked_first(vec![and(event("A", None, "a"), above())]));
    }

    #[test]
    fn test_extract_event_info_from_simple_event() {
        let pattern = SasePattern::Event {
            event_type: "Trade".to_string(),
            predicate: Some(Predicate::Compare {
                field: "price".to_string(),
                op: CompareOp::Gt,
                value: Value::Float(100.0),
            }),
            alias: Some("t".to_string()),
        };
        let (etype, pred) = extract_event_info(&pattern);
        assert_eq!(etype.as_deref(), Some("Trade"));
        assert!(pred.is_some());
    }

    #[test]
    fn test_extract_event_info_from_seq() {
        // For a Seq, extract_event_info returns info from the first element
        let pattern = SasePattern::Seq(vec![
            SasePattern::Event {
                event_type: "First".to_string(),
                predicate: None,
                alias: None,
            },
            SasePattern::Event {
                event_type: "Second".to_string(),
                predicate: None,
                alias: None,
            },
        ]);
        let (etype, _) = extract_event_info(&pattern);
        assert_eq!(etype.as_deref(), Some("First"));
    }

    /// A negated step ends the pattern when only negated steps follow it.
    #[test]
    fn a_negated_step_ends_the_pattern_when_only_such_steps_follow() {
        let step = |event_type: &str| SasePattern::Event {
            event_type: event_type.to_string(),
            predicate: None,
            alias: None,
        };
        let not = |event_type| SasePattern::Not(Box::new(step(event_type)));
        for (steps, ends) in [
            (vec![step("A"), not("B")], vec![true]),
            (vec![step("A"), not("B"), not("C")], vec![true, true]),
            (vec![step("A"), not("B"), step("C")], vec![false]),
            (
                vec![step("A"), not("B"), not("C"), step("D")],
                vec![false, false],
            ),
            (
                vec![step("A"), not("B"), step("C"), not("D")],
                vec![false, true],
            ),
        ] {
            let nfa = NfaCompiler::new().compile(&SasePattern::Seq(steps));
            let negated = nfa.states.iter().filter_map(|s| s.negation_info.as_ref());
            let found: Vec<bool> = negated.map(|info| info.ends_pattern).collect();
            assert_eq!(found, ends);
        }
    }

    #[test]
    fn test_extract_alias_from_event() {
        let pattern = SasePattern::Event {
            event_type: "A".to_string(),
            predicate: None,
            alias: Some("myalias".to_string()),
        };
        assert_eq!(extract_alias(&pattern), Some("myalias".to_string()));
    }
}
