//! Whether a pattern can go on with the runs of a snapshot.
//!
//! A run refers to its pattern by number: the state it is at, the operands of
//! the `and` it is in, the alternatives of an `or`. [`SaseEngine::layout`] is
//! one number for all that these mean, and [`Paths`] tells whether the events
//! a run holds lead where it stands.
//!
//! Conditions are in neither: a run goes on under those of the pattern it is
//! put back in, from its next event on. Its deadline is its own too.

use std::fmt::Write;

use super::and_op::{AndConfig, AndOption, NegationInfo};
use super::engine::SaseEngine;
use super::nfa::{is_unnamed_closure, Nfa, OrGroup, State, StateType};

/// An event a run took: its type, and the alias the run holds it under.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held<'a> {
    pub event_type: &'a str,
    pub alias: Option<&'a str>,
    /// Whether a closure took it, or another step: `None` when the run does not
    /// say.
    pub by_a_closure: Option<bool>,
}

/// Where a run says it is.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Stands<'a> {
    pub state: usize,
    /// In an `and`, which of its operands have their event, by position: as
    /// many as it says, those after them having none. `None` in a run that
    /// does not say, as those of v0.11.0.
    pub operands: Option<&'a [bool]>,
}

/// The ways through a pattern, conditions left out.
#[doc(hidden)]
#[derive(Debug)]
pub struct Paths<'n> {
    nfa: &'n Nfa,
    /// The states the pattern's start opens a run at.
    entries: Vec<usize>,
    /// For each state, those the next event can take a run at it into
    /// ([`Nfa::steps_after`]).
    next: Vec<Vec<usize>>,
    /// The closure whose events can wait apart, and where a run waits for them once it
    /// is over ([`Nfa::waits_apart`]).
    waits: Option<(usize, usize)>,
}

/// Where the events a run took so far can have left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// At a state.
    At(usize),
    /// In the `and` that is this state, which took its events from this one
    /// on, some of its operands still to have theirs.
    In(usize, usize),
}

impl<'n> Paths<'n> {
    /// Those of `nfa`, whose start opens a run at `entries`.
    pub(crate) fn new(nfa: &'n Nfa, entries: Vec<usize>) -> Self {
        let next = (0..nfa.states.len()).map(|state| nfa.steps_after(state));
        Self {
            nfa,
            entries,
            next: next.collect(),
            waits: (nfa.waits_apart()).map(|(closure, _, after)| (closure, after)),
        }
    }

    /// Whether a run that took `held`, in order, can be where it `stands`.
    pub fn lead(&self, held: &[Held<'_>], stands: Stands<'_>) -> bool {
        self.lead_from(&self.entries, held, stands)
    }

    /// Whether a run that took `held`, and is where it `stands`, is over: a
    /// closure right before an absence took all of them but the last, which is
    /// at the negated step, under no alias. A run of an earlier version can be
    /// there, and takes no event any more.
    pub fn is_over(&self, held: &[Held<'_>], stands: Stands<'_>) -> bool {
        let Some((last, before)) = held.split_last() else {
            return false;
        };
        let ends_at = |closure: usize| {
            let at_the_closure = Stands {
                state: closure,
                ..stands
            };
            self.nfa.states[closure].state_type == StateType::Kleene
                && self.absences_after(closure).any(|at| at == stands.state)
                && self.lead(before, at_the_closure)
        };
        last.alias.is_none() && (0..self.nfa.states.len()).any(ends_at)
    }

    /// How many steps are under `alias`.
    pub fn steps_under(&self, alias: &str) -> usize {
        let states = self.nfa.states.iter();
        let steps = states.map(|state| {
            let operands = state.and_config.iter().flat_map(|and| &and.branches);
            let options = operands.flat_map(|operand| &operand.options);
            let aliases = options.map(|option| option.alias.as_deref());
            let aliases = aliases.chain([state.alias.as_deref()]);
            aliases.filter(|name| *name == Some(alias)).count()
        });
        steps.sum()
    }

    /// Whether `alias` is that of a closure.
    pub fn is_closure(&self, alias: &str) -> bool {
        let mut states = self.nfa.states.iter();
        states.any(|state| {
            state.state_type == StateType::Kleene && state.alias.as_deref() == Some(alias)
        })
    }

    /// The closures that can have given a run `held`, in the order of the
    /// pattern, and whether another step can have.
    pub(crate) fn taken_by(&self, held: &Held<'_>) -> (Vec<&'n State>, bool) {
        let states = self.nfa.states.iter();
        let (closures, steps): (Vec<_>, Vec<_>) = states
            .clone()
            .filter(|state| state.event_type.is_some() && takes(state, held))
            .partition(|state| state.state_type == StateType::Kleene);
        let operands =
            states.flat_map(|state| state.and_config.iter().flat_map(|and| &and.branches));
        let mut options = operands.flat_map(|operand| &operand.options);
        (
            closures,
            !steps.is_empty() || options.any(|option| option_takes(option, held)),
        )
    }

    /// Whether an event of this type can wait in the `and` at `state` for
    /// `operands`, each by its branch and its place there, or for one of its
    /// operands when the run does not say which.
    pub fn wait(&self, state: usize, event_type: &str, operands: &[(usize, usize)]) -> bool {
        let and = self.nfa.states.get(state);
        let Some(and) = and.and_then(|state| state.and_config.as_ref()) else {
            return false;
        };
        let takes = |option: &AndOption| option.event_type == event_type;
        if operands.is_empty() {
            return and.branches.iter().flat_map(|b| &b.options).any(takes);
        }
        operands.iter().all(|&(branch, at)| {
            let branch = and.branches.get(branch);
            branch.and_then(|b| b.options.get(at)).is_some_and(takes)
        })
    }

    /// Whether the `or` numbered `group` has the alternatives that start at
    /// the states `forked`, and one at the place `rank`.
    pub fn has_alternatives(&self, group: usize, forked: &[usize], rank: usize) -> bool {
        self.nfa.or_groups.get(group).is_some_and(|or| {
            rank < or.entries.len() && forked.iter().all(|entry| or.entries.contains(entry))
        })
    }

    /// [`Self::lead`] for a run opened at one of `entries`: each event taken
    /// under its alias by a step of its type the run could take it at, or by
    /// an operand of an `and`, in any order. A run that holds none was opened
    /// by an event that waits in an `and`, and is at its entry. None is at the
    /// end of the pattern: it was a match there.
    pub(crate) fn lead_from(
        &self,
        entries: &[usize],
        held: &[Held<'_>],
        stands: Stands<'_>,
    ) -> bool {
        let at = self.nfa.states.get(stands.state);
        let Some(at) = at.filter(|at| at.state_type != StateType::Accept) else {
            return false;
        };
        // An `and` says of its first operands alone which have their event.
        let operands = at.and_config.as_ref().map_or(0, |and| and.branches.len());
        if stands.operands.is_some_and(|taken| taken.len() > operands) {
            return false;
        }
        let Some((first, rest)) = held.split_first() else {
            let waits = at.and_config.is_some() && !stands.took_an_operand();
            return waits && entries.contains(&stands.state);
        };
        let mut places: Vec<Place> = Vec::new();
        for &entry in entries {
            self.enter(entry, 0, first, held, &mut places);
        }
        for (event, at) in rest.iter().zip(1..) {
            let mut after = Vec::with_capacity(places.len());
            for place in places {
                self.take(place, at, event, held, &mut after);
            }
            places = after;
        }
        places.iter().any(|place| self.is(*place, held, stands))
    }

    /// Where a run at `place` is once it takes `event`, the one at `at` of
    /// those it `held`.
    fn take(
        &self,
        place: Place,
        at: usize,
        event: &Held<'_>,
        held: &[Held<'_>],
        after: &mut Vec<Place>,
    ) {
        match place {
            Place::In(state, from) => self.fill(state, from, at, held, after),
            Place::At(state) => {
                let closure = &self.nfa.states[state];
                if closure.state_type == StateType::Kleene
                    && closure.self_loop
                    && takes(closure, event)
                {
                    self.arrive(state, after);
                }
                for &next in &self.next[state] {
                    self.enter(next, at, event, held, after);
                }
            }
        }
    }

    /// `event` takes a run into `state`: a step that takes it, or an `and`
    /// one of whose operands can.
    fn enter(
        &self,
        state: usize,
        at: usize,
        event: &Held<'_>,
        held: &[Held<'_>],
        after: &mut Vec<Place>,
    ) {
        let entered = &self.nfa.states[state];
        match &entered.and_config {
            Some(_) => self.fill(state, at, at, held, after),
            None if takes(entered, event) => self.arrive(state, after),
            None => {}
        }
    }

    /// The `and` at `state`, which took its events from the one at `from` on,
    /// takes the one at `at`: a run whose operands all have one leaves it.
    fn fill(
        &self,
        state: usize,
        from: usize,
        at: usize,
        held: &[Held<'_>],
        after: &mut Vec<Place>,
    ) {
        let Some(and) = &self.nfa.states[state].and_config else {
            return;
        };
        let events = &held[from..=at];
        if events.len() < and.branches.len() {
            put(Place::In(state, from), after);
        } else if each_has_an_operand(and, events, |_| true) {
            self.arrive(and.join_state, after);
        }
    }

    /// A run arrives at `state`: it is there, or at the negated step right
    /// after it, which it enters at once, or past the closure it is at, which
    /// an event ended ([`State::can_close`]) or some of whose events wait there
    /// ([`super::each`]): whatever the pattern asks of them, and in every mode,
    /// for it may have asked another thing when the run was taken.
    fn arrive(&self, state: usize, after: &mut Vec<Place>) {
        put(Place::At(state), after);
        let closed = Some(&self.nfa.states[state]).filter(|closure| closure.can_close());
        if let Some(past) = closed.and_then(|closure| self.nfa.after_closure(closure)) {
            put(Place::At(past), after);
        }
        if let Some((_, past)) = self.waits.filter(|(closure, _)| *closure == state) {
            put(Place::At(past), after);
        }
        for next in self.absences_after(state) {
            put(Place::At(next), after);
        }
    }

    /// The negated steps right after `state`.
    fn absences_after(&self, state: usize) -> impl Iterator<Item = usize> + '_ {
        let states = &self.nfa.states;
        let then = states[state].epsilon_transitions.iter();
        let then = then.flat_map(|&then| &states[then].transitions);
        let next = states[state].transitions.iter().chain(then).copied();
        next.filter(|&next| states[next].negation_info.is_some())
    }

    /// Whether a run that took `held`, and is at `place`, is where it
    /// `stands`. One that stands at an `and` whose operands have no event yet
    /// is at the state before it.
    fn is(&self, place: Place, held: &[Held<'_>], stands: Stands<'_>) -> bool {
        let state = &self.nfa.states[stands.state];
        match (place, &state.and_config) {
            (Place::In(at, from), Some(and)) => {
                let events = &held[from..];
                let taken = stands.operands;
                let had = taken.map(|taken| taken.iter().filter(|taken| **taken).count());
                at == stands.state
                    && had.is_none_or(|had| had == events.len())
                    && each_has_an_operand(and, events, |i| {
                        taken.is_none_or(|taken| taken.get(i) == Some(&true))
                    })
            }
            (Place::At(at), Some(_)) => {
                self.next[at].contains(&stands.state) && !stands.took_an_operand()
            }
            (Place::At(at), None) => at == stands.state && stands.operands.is_none(),
            (Place::In(..), None) => false,
        }
    }
}

impl Stands<'_> {
    /// Whether an operand of its `and` has its event.
    fn took_an_operand(&self) -> bool {
        self.operands.is_some_and(|taken| taken.contains(&true))
    }
}

fn put(place: Place, places: &mut Vec<Place>) {
    if !places.contains(&place) {
        places.push(place);
    }
}

/// Whether the step at `state` takes `held`: its type, under its alias. An
/// event a closure written without an alias took is held under the name the
/// engine gives it, or under none by a run of v0.11.0.
fn takes(state: &State, held: &Held<'_>) -> bool {
    let named = match (state.alias.as_deref(), held.alias) {
        (Some(alias), None) => is_unnamed_closure(alias),
        (alias, held) => alias == held,
    };
    let by_a_closure = state.state_type == StateType::Kleene;
    named
        && held.by_a_closure.is_none_or(|by| by == by_a_closure)
        && !matches!(state.state_type, StateType::Negation | StateType::And)
        && state
            .event_type
            .as_deref()
            .is_none_or(|event_type| event_type == held.event_type)
}

/// [`takes`] for an operand of an `and`.
fn option_takes(option: &AndOption, held: &Held<'_>) -> bool {
    held.by_a_closure != Some(true)
        && option.event_type == held.event_type
        && option.alias.as_deref() == held.alias
}

/// Whether each of `events` can be that of an operand of `and` of its own,
/// among those that have one (`has`).
///
/// Each takes the first free one that can take it, or that of an event which
/// finds another, and so on.
fn each_has_an_operand(and: &AndConfig, events: &[Held<'_>], has: impl Fn(usize) -> bool) -> bool {
    let can_take = |operand: usize, event: usize| {
        let mut options = and.branches[operand].options.iter();
        options.any(|option| option_takes(option, &events[event]))
    };
    let operands = 0..and.branches.len();
    let mut event_of: Vec<Option<usize>> = vec![None; operands.len()];
    let mut operand_of = vec![usize::MAX; events.len()];
    (0..events.len()).all(|event| {
        // The event that asks for each operand, the first to.
        let mut asked_by: Vec<Option<usize>> = vec![None; event_of.len()];
        let mut asking = vec![event];
        while let Some(asks) = asking.pop() {
            for operand in operands.clone() {
                if asked_by[operand].is_some() || !has(operand) || !can_take(operand, asks) {
                    continue;
                }
                asked_by[operand] = Some(asks);
                if let Some(holder) = event_of[operand] {
                    asking.push(holder);
                    continue;
                }
                // Free: each event on the way here moves to the one it asked
                // for.
                let mut free = operand;
                while let Some(takes) = asked_by[free] {
                    event_of[free] = Some(takes);
                    free = std::mem::replace(&mut operand_of[takes], free);
                    if takes == event {
                        return true;
                    }
                }
            }
        }
        false
    })
}

impl SaseEngine {
    /// The ways through its pattern.
    #[doc(hidden)]
    pub fn paths(&self) -> Paths<'_> {
        Paths::new(self.nfa(), self.start_entries())
    }

    /// One number for what the runs of its pattern refer to by number: each
    /// state's kind, type, alias and successors, the operands of an `and`,
    /// the alternatives of an `or`, and the key they are filed under. The
    /// same on every platform and in every version that builds the pattern so;
    /// a pattern whose conditions or whose `within` alone differ has the same.
    pub fn layout(&self) -> u64 {
        fnv_1a(listing(self.nfa(), self.partition_by()).as_bytes())
    }
}

/// FNV-1a: the standard library's hashes are not the same from one version to
/// the next.
fn fnv_1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// What [`SaseEngine::layout`] is the number of: a line for the key, one for
/// each state in order, one for each `or`. A name is written after its length.
fn listing(nfa: &Nfa, key: Option<&str>) -> String {
    let name = |name: Option<&str>| {
        name.map_or_else(|| "-".to_string(), |name| format!("{}:{name}", name.len()))
    };
    let list = |numbers: &[usize]| {
        let numbers = numbers.iter().map(usize::to_string);
        format!("[{}]", numbers.collect::<Vec<_>>().join(" "))
    };
    let mut text = format!("by {} from {}\n", name(key), nfa.start_state);
    for state in &nfa.states {
        // Every field is named, so that a field added to a state is in the
        // listing or said not to be.
        let State {
            id,
            state_type,
            event_type,
            predicate: _,
            alias,
            epsilon_transitions,
            transitions,
            self_loop,
            timeout: _,
            and_config,
            negation_info,
            has_epsilon_to_accept: _,
            is_greedy,
            trend_group: _,
            excludes_next: _,
            // Which events the step takes, as its condition says: a run waits for it at
            // the same state.
            each: _,
            strict: _,
            unbroken,
            until,
            // A condition, and what the conditions make of it.
            asks: _,
            gives: _,
            closure: _,
            // What the steps after it, which are listed, and the selection say for it.
            late_steps: _,
            // What the negated steps, which are listed, say for it.
            hold_the_base: _,
        } = state;
        let kind = match state_type {
            StateType::Start => "start",
            StateType::Normal => "event",
            // A trend keeps one run for each of its groups, a closure as many
            // as it opens.
            StateType::Kleene if *is_greedy => "trend",
            // A run in it has read each event that came since its first.
            StateType::Kleene if *unbroken => "all strict",
            StateType::Kleene => "all",
            StateType::Negation => "not",
            StateType::And => "and",
            StateType::Accept => "accept",
        };
        let _ = write!(
            text,
            "{id} {kind} {} {} {} {}{}",
            name(event_type.as_deref()),
            name(alias.as_deref()),
            list(transitions),
            list(epsilon_transitions),
            if *self_loop { " again" } else { "" },
        );
        if let Some(AndConfig {
            branches,
            join_state,
            cap_told: _,
        }) = and_config
        {
            for branch in branches {
                let options = branch.options.iter();
                let options = options.map(|option| {
                    let alias = name(option.alias.as_deref());
                    format!("{} {alias}", name(Some(&option.event_type)))
                });
                let _ = write!(text, " ({})", options.collect::<Vec<_>>().join("|"));
            }
            let _ = write!(text, " then {join_state}");
        }
        if let Some(NegationInfo {
            forbidden_type,
            predicate: _,
            continue_state,
            ends_pattern: _,
            asks_each: _,
            ends_the_closure: _,
        }) = negation_info
        {
            let _ = write!(
                text,
                " no {} then {continue_state}",
                name(Some(forbidden_type))
            );
        }
        // No event of this type has ended it for a run that is in it.
        if let Some(until) = until {
            let _ = write!(text, " until {}", name(Some(&until.event_type)));
        }
        text.push('\n');
    }
    for OrGroup {
        prevs,
        entries,
        ends,
        inside,
    } in &nfa.or_groups
    {
        let _ = writeln!(
            text,
            "or {} {} {} {}..{}",
            list(prevs),
            list(entries),
            list(ends),
            inside.start,
            inside.end
        );
    }
    text
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::types::{CompareOp, Predicate, SasePattern};
    use super::*;
    use crate::PatternBuilder as P;

    /// `A as a`, by the name.
    fn step(name: &str) -> SasePattern {
        P::event_as(&name.to_uppercase(), name)
    }

    /// `A as a -> all B as b -> C as c`.
    fn closure(name: &str) -> SaseEngine {
        let closure = P::one_or_more(P::event_as("B", name));
        SaseEngine::new(P::seq(vec![step("a"), closure, step("c")]))
    }

    /// `(A as a and B as b) -> C as c`.
    fn conjunction() -> SaseEngine {
        SaseEngine::new(P::seq(vec![P::and(step("a"), step("b")), step("c")]))
    }

    /// `A as a -> (B as b or C as c) -> D as d`.
    fn alternatives() -> SaseEngine {
        let either = P::or(step("b"), step("c"));
        SaseEngine::new(P::seq(vec![step("a"), either, step("d")]))
    }

    /// The state that takes events of this type, or the `and`.
    fn at(engine: &SaseEngine, event_type: Option<&str>) -> usize {
        let mut states = engine.nfa().states.iter();
        let found = states.position(|state| match event_type {
            Some(_) => state.event_type.as_deref() == event_type,
            None => state.state_type == StateType::And,
        });
        found.unwrap_or(usize::MAX)
    }

    /// The events of `text`: `A:a B` is an `A` under `a`, then a `B` under
    /// none.
    fn held(text: &str) -> Vec<Held<'_>> {
        let events = text.split_whitespace().map(|event| {
            let (event_type, alias) = match event.split_once(':') {
                Some((event_type, alias)) => (event_type, Some(alias)),
                None => (event, None),
            };
            Held {
                event_type,
                alias,
                by_a_closure: None,
            }
        });
        events.collect()
    }

    /// The number has the text it is made of, and the hash its published
    /// values: a snapshot of another version is read by both.
    #[test]
    fn a_layout_is_the_same_from_one_version_to_the_next() {
        assert_eq!(fnv_1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv_1a(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv_1a(b"foobar"), 0x8594_4171_f739_67e8);

        let of = |engine: &SaseEngine| listing(engine.nfa(), engine.partition_by());
        assert_eq!(
            of(&closure("b").with_partition_by("user".to_string())),
            "by 4:user from 0\n\
             0 start - - [1] []\n\
             1 event 1:A 1:a [2] []\n\
             2 all 1:B 1:b [] [2 3] again\n\
             3 event - - [4] []\n\
             4 accept 1:C 1:c [] []\n"
        );
        assert_eq!(
            of(&conjunction()),
            "by - from 0\n\
             0 start - - [2] []\n\
             1 event - - [3] []\n\
             2 and - - [] [] (1:A 1:a) (1:B 1:b) then 1\n\
             3 accept 1:C 1:c [] []\n"
        );
        assert_eq!(
            of(&alternatives()),
            "by - from 0\n\
             0 start - - [1] []\n\
             1 event 1:A 1:a [2 3] []\n\
             2 event 1:B 1:b [4] []\n\
             3 event 1:C 1:c [4] []\n\
             4 accept 1:D 1:d [] []\n\
             or [1] [2 3] [2 3] 2..4\n"
        );
        let absence = P::seq(vec![step("a"), P::not(P::event("B"))]);
        assert_eq!(
            of(&SaseEngine::new(absence)),
            "by - from 0\n\
             0 start - - [1] []\n\
             1 event 1:A 1:a [3] []\n\
             2 accept - - [] []\n\
             3 not - - [] [] no 1:B then 2\n"
        );
    }

    /// Another step, type, alias, key or order is another layout; another
    /// condition or `within` is not.
    #[test]
    fn a_layout_is_of_what_a_run_says_by_number() {
        let layout = |steps: Vec<SasePattern>| SaseEngine::new(P::seq(steps)).layout();
        let two = layout(vec![step("a"), step("b")]);
        for (what, other) in [
            ("a step more", vec![step("a"), step("b"), step("c")]),
            ("another order", vec![step("b"), step("a")]),
            ("another type", vec![step("a"), P::event_as("C", "b")]),
            ("another alias", vec![step("a"), P::event_as("B", "c")]),
            ("no alias", vec![step("a"), P::event("B")]),
            ("a closure", vec![step("a"), P::one_or_more(step("b"))]),
            ("any order", vec![P::and(step("a"), step("b"))]),
            ("either", vec![P::or(step("a"), step("b"))]),
            ("an absence", vec![step("a"), P::not(step("b"))]),
        ] {
            assert_ne!(layout(other), two, "{what}");
        }
        let three = |a, b, c| layout(vec![P::and(P::and(step(a), step(b)), step(c))]);
        assert_ne!(three("a", "b", "c"), three("a", "c", "b"), "the operands");
        let keyed = SaseEngine::new(P::seq(vec![step("a"), step("b")]));
        let keyed = keyed.with_partition_by("k".to_string());
        assert_ne!(keyed.layout(), two, "a key");

        let b_where = |condition| SasePattern::Event {
            event_type: "B".to_string(),
            predicate: Some(condition),
            alias: Some("b".to_string()),
        };
        let above = Predicate::Compare {
            field: "v".to_string(),
            op: CompareOp::Gt,
            value: varpulis_core::Value::Int(3),
        };
        // A trend keeps its runs by group: each `B` is compared with the one
        // before it.
        let rises = Predicate::CompareRef {
            field: "v".to_string(),
            op: CompareOp::Gt,
            ref_alias: "b".to_string(),
            ref_field: "v".to_string(),
        };
        let all = |condition| layout(vec![step("a"), P::one_or_more(b_where(condition))]);
        assert_eq!(
            all(above.clone()),
            layout(vec![step("a"), P::one_or_more(step("b"))])
        );
        assert_ne!(all(rises), all(above.clone()), "a trend");

        let pattern = P::seq(vec![step("a"), b_where(above)]);
        assert_eq!(SaseEngine::new(pattern.clone()).layout(), two);
        let within = P::within(pattern, Duration::from_secs(3));
        assert_eq!(SaseEngine::new(within).layout(), two);
    }

    /// A run is where the events it took lead, and nowhere else.
    #[test]
    fn a_run_is_where_its_events_lead() {
        let three = SaseEngine::new(P::seq(vec![step("a"), step("b"), step("c")]));
        let without_a_name = {
            let closure = P::one_or_more(P::event("B"));
            SaseEngine::new(P::seq(vec![step("a"), closure, step("c")]))
        };
        let named = format!(
            "A:a B:#closure{0} B:#closure{0}",
            at(&without_a_name, Some("B"))
        );
        let twice = {
            let both = P::and(P::event_as("A", "x"), P::event_as("A", "y"));
            SaseEngine::new(P::seq(vec![both, step("c")]))
        };
        // An `and` after a step, or two.
        let bc = || P::and(step("b"), step("c"));
        let second = SaseEngine::new(P::seq(vec![step("a"), bc()]));
        let third = SaseEngine::new(P::seq(vec![step("a"), step("d"), bc()]));
        let (closure, conjunction, alternatives) = (closure("b"), conjunction(), alternatives());
        for (engine, held_text, state, operands, leads) in [
            (&three, "A:a", Some("A"), None, true),
            (&three, "A:a B:b", Some("B"), None, true),
            // One state further, or back.
            (&three, "A:a", Some("B"), None, false),
            (&three, "A:a B:b", Some("A"), None, false),
            // Past the last one, or at it: it was a match there.
            (&three, "A:a", Some("Z"), None, false),
            (&three, "A:a B:b C:c", Some("C"), None, false),
            (&three, "", Some("A"), None, false),
            (&three, "B:b", Some("B"), None, false),
            (&three, "A:a B:x", Some("B"), None, false),
            (&three, "A:a C:b", Some("B"), None, false),
            (&three, "A:a", Some("A"), Some(&[true][..]), false),
            (&three, "A:a", Some("A"), Some(&[][..]), false),
            (&closure, "A:a B:b B:b B:b", Some("B"), None, true),
            (&closure, "A:a A:a B:b", Some("B"), None, false),
            (&closure, "A:a B:b C:b", Some("B"), None, false),
            (&without_a_name, "A:a B B", Some("B"), None, true),
            (&without_a_name, &named, Some("B"), None, true),
            (&without_a_name, "A:a B:b", Some("B"), None, false),
            (&alternatives, "A:a C:c", Some("C"), None, true),
            (&alternatives, "A:a C:c", Some("B"), None, false),
            // An `and`: the operands that have their event, those it says.
            (&conjunction, "B:b", None, None, true),
            (&conjunction, "B:b", None, Some(&[false, true][..]), true),
            (&conjunction, "B:b", None, Some(&[true, false][..]), false),
            (&conjunction, "B:b", None, Some(&[true, true][..]), false),
            (
                &conjunction,
                "B:b",
                None,
                Some(&[false, true, false][..]),
                false,
            ),
            (&conjunction, "A:a", None, Some(&[true][..]), true),
            // One in which an event waits has taken none.
            (&conjunction, "", None, Some(&[][..]), true),
            (&conjunction, "", None, Some(&[true][..]), false),
            (&twice, "A:y", None, Some(&[false, true][..]), true),
            (&twice, "A:y", None, Some(&[true, false][..]), false),
            // The steps before it have their events, one that waits or not.
            (&second, "A:a", None, Some(&[][..]), true),
            (&second, "A:a", None, None, true),
            (&second, "A:a C:c", None, Some(&[false, true][..]), true),
            (&second, "A:a", None, Some(&[true, false][..]), false),
            (&second, "", None, Some(&[][..]), false),
            (&third, "A:a D:d", None, Some(&[][..]), true),
            (&third, "A:a", None, Some(&[][..]), false),
        ] {
            let stands = Stands {
                state: at(engine, state),
                operands,
            };
            let lead = engine.paths().lead(&held(held_text), stands);
            assert_eq!(lead, leads, "{held_text:?} at {state:?} {operands:?}");
        }
        // Its operands in any order, it is after the `and`.
        let ands = conjunction.nfa().states.iter();
        let after = ands.filter_map(|state| Some(state.and_config.as_ref()?.join_state));
        for state in after {
            let stands = Stands {
                state,
                operands: None,
            };
            let lead = |text| conjunction.paths().lead(&held(text), stands);
            assert!(lead("A:a B:b") && lead("B:b A:a"));
            assert!(!lead("A:a") && !lead("A:a A:a"));
        }
        // The `A` that came first leaves the operand that the `B` can have
        // for the one that the `B` cannot.
        let either = P::or(P::event("A"), P::event("B"));
        let and = P::and(either, P::event("A"));
        let and = SaseEngine::new(P::seq(vec![and, step("c")]));
        let mut configs = and.nfa().states.iter();
        let state = configs.find_map(|state| Some(state.and_config.as_ref()?.join_state));
        let after = Stands {
            state: state.unwrap(),
            operands: None,
        };
        for (text, leads) in [("A B", true), ("B A", true), ("A A", true), ("B B", false)] {
            assert_eq!(and.paths().lead(&held(text), after), leads, "{text}");
        }
        // The absence that follows a closure is there from its first event on.
        let closure = P::one_or_more(step("b"));
        let watched = SaseEngine::new(P::seq(vec![step("a"), closure, P::not(step("c"))]));
        let mut states = watched.nfa().states.iter();
        let state = states.position(|state| state.negation_info.is_some());
        let stands = Stands {
            state: state.unwrap(),
            operands: None,
        };
        for (text, leads) in [("A:a", false), ("A:a B:b", true), ("A:a B:b B:b", true)] {
            assert_eq!(watched.paths().lead(&held(text), stands), leads, "{text}");
        }
        // A run of an earlier version is over there, with an event more, which
        // has no alias.
        for (text, over) in [
            ("A:a B:b C", true),
            ("A:a B:b B:b D", true),
            ("A:a B:b", false),
            ("A:a B:b C:b", false),
            ("A:a C", false),
            ("A:a B:b C C", false),
            ("", false),
        ] {
            assert_eq!(watched.paths().is_over(&held(text), stands), over, "{text}");
            let at_the_closure = Stands {
                state: at(&watched, Some("B")),
                ..stands
            };
            assert!(!watched.paths().is_over(&held(text), at_the_closure));
        }
        // Past a step that is no closure, no version leaves one.
        let one = SaseEngine::new(P::seq(vec![step("a"), P::not(step("c"))]));
        let mut states = one.nfa().states.iter();
        let stands = Stands {
            state: states.position(|s| s.negation_info.is_some()).unwrap(),
            operands: None,
        };
        assert!(one.paths().lead(&held("A:a"), stands));
        assert!(!one.paths().is_over(&held("A:a C"), stands));
    }

    /// A step and a closure of one type can share a name: which of them took an
    /// event changes where a run is.
    #[test]
    fn a_run_is_where_its_closures_and_its_steps_lead() {
        let all_c = || P::one_or_more(step("c"));
        let pattern = P::seq(vec![all_c(), step("c"), all_c(), step("d")]);
        let engine = SaseEngine::new(pattern);
        // The states of the two closures, and of the step between them.
        let of_c = |closure: bool| -> Vec<usize> {
            let states = engine.nfa().states.iter().enumerate();
            let states = states.filter(|(_, state)| {
                let is_closure = state.state_type == StateType::Kleene;
                state.event_type.as_deref() == Some("C") && is_closure == closure
            });
            states.map(|(at, _)| at).collect()
        };
        let (closures, steps) = (of_c(true), of_c(false));
        let ([first, last], [step]) = (&closures[..], &steps[..]) else {
            panic!("{closures:?} {steps:?}");
        };
        for (state, by, leads) in [
            (first, [true, true, true], true),
            (first, [true, true, false], false),
            (step, [true, true, false], true),
            (step, [true, false, false], false),
            (last, [true, false, true], true),
            (last, [true, true, true], false),
            (last, [false, true, true], false),
        ] {
            let mut held = held("C:c C:c C:c");
            let stands = Stands {
                state: *state,
                operands: None,
            };
            assert!(engine.paths().lead(&held, stands));
            for (event, by) in held.iter_mut().zip(by) {
                event.by_a_closure = Some(by);
            }
            assert_eq!(engine.paths().lead(&held, stands), leads, "{state} {by:?}");
        }
        let and = conjunction();
        let taken = |by_a_closure| Held {
            by_a_closure,
            ..held("A:a")[0]
        };
        let stands = Stands {
            state: at(&and, None),
            operands: None,
        };
        for (by, leads) in [(None, true), (Some(false), true), (Some(true), false)] {
            assert_eq!(and.paths().lead(&[taken(by)], stands), leads, "{by:?}");
        }
    }

    /// What a run says by number beside its state.
    #[test]
    fn the_numbers_of_a_run_are_those_of_its_pattern() {
        let and = conjunction();
        let (paths, state) = (and.paths(), at(&and, None));
        assert!(paths.wait(state, "A", &[]) && paths.wait(state, "A", &[(0, 0)]));
        assert!(!paths.wait(state, "C", &[]));
        for operand in [(1, 0), (0, 1), (2, 0)] {
            assert!(!paths.wait(state, "A", &[operand]), "{operand:?}");
        }
        assert!(!paths.wait(at(&and, Some("C")), "C", &[]));
        assert!(!paths.wait(usize::MAX, "A", &[]));

        let or = alternatives();
        let (paths, b, c) = (or.paths(), at(&or, Some("B")), at(&or, Some("C")));
        assert!(paths.has_alternatives(0, &[b, c], 1) && paths.has_alternatives(0, &[], 0));
        assert!(!paths.has_alternatives(0, &[], 2));
        assert!(!paths.has_alternatives(0, &[at(&or, Some("D"))], 0));
        assert!(!paths.has_alternatives(1, &[], 0));

        let closure = closure("b");
        let paths = closure.paths();
        assert!(paths.is_closure("b") && !paths.is_closure("a"));
        assert_eq!(
            ["a", "b", "z"].map(|name| paths.steps_under(name)),
            [1, 1, 0]
        );
        let twice = SaseEngine::new(P::seq(vec![step("a"), P::event_as("B", "a")]));
        assert_eq!(twice.paths().steps_under("a"), 2);
        let operand = P::and(P::event_as("B", "a"), step("c"));
        let twice = SaseEngine::new(P::seq(vec![step("a"), operand]));
        assert_eq!(twice.paths().steps_under("a"), 2);
    }
}
