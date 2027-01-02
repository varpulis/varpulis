//! Where each condition written after a pattern is judged.
//!
//! A run takes the first event that fits each of its steps, and closes with the
//! one that completes it. A condition judged on the match comes after that
//! choice: the event that meets it may be the next one, which completes
//! nothing. So a `.where()` after a pattern is split at its `and`s, and each
//! part is judged on the last step whose event it reads, as the `where` of that
//! step is: it says which event the step takes. One on the event of a closure is
//! judged on the closure where each of its events waits for its own (`.each()`):
//! it says which of them give a match. Where the match has the last event of the
//! closure alone, it is judged on the step after it. What no step can answer
//! filters the match.
//!
//! One function says which is which (`Pattern::conditions`). The engine makes the
//! parts the conditions of their steps by it ([`settle`]), and the validator warns
//! by it of those that filter the match where a run could have waited for another
//! event (W039). Under `.subsets()` no step can wait for the event of a closure, for
//! each subset would have an answer: a step that asks is refused (E056).

use std::cell::LazyCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use super::args::render;
use super::builtins::OVER_A_STEP;
use super::called::bound;
use super::filters::{Filter, Filters};
use super::names::{beside_each, events_named, stream_reads, Beside, Written};
use super::results::calls;
use super::session_reads::{is_closure, is_step_closure, Closure, Compiled};
use super::shapes::OF_A_MATCH;
use super::{Severity, Validator};
use crate::ast::{
    Arg, BinOp, EmissionMode, Expr, MonotonicOp, Program, SasePatternExpr, SelectionMode, Stmt,
    StreamOp, StreamSource, UnaryOp, UntilClause,
};
use crate::constant::names;
use crate::event::every_event_has;
use crate::floats::Floats;
use crate::span::Span;
use crate::types::Type;

/// A condition that filters the match, where a run could have waited for an
/// event that meets it.
const FILTERS_THE_MATCH: &str = "W039";

/// What follows a closure reads its event, under `.subsets()`.
const READS_A_SUBSET: &str = "E056";

/// The function that stands for `match_duration_ms` in the condition of a step.
///
/// Called with the time of the event that starts the run, it gives how long
/// after it the event at hand comes. No program can write its name.
pub const DURATION_SINCE: &str = "match_duration_ms'";

/// The function that gives the first of its arguments that has a value, `null`
/// or another: what `t_x.y` reads of a step. No program can write its name.
pub const FIRST_READ: &str = "first_read'";

/// The function that gives its third argument as a field of an event holds it.
///
/// The first two are the type of the event and the name of the field: where the type
/// declares a `float`, an integer is one. No program can write its name.
pub const AS_IN_THE_FIELD: &str = "as_in_the_field'";

/// What the functions of a program read beside their arguments.
#[derive(Debug, Default)]
pub struct Bodies<'p>(HashMap<&'p str, Body<'p>>);

#[derive(Debug, Default)]
struct Body<'p> {
    /// The names it reads that are neither its parameters nor bound in it: it
    /// reads them of the event it is called for.
    names: Vec<&'p str>,
    calls: Vec<&'p str>,
}

impl<'p> Bodies<'p> {
    pub fn of(program: &'p Program) -> Self {
        let mut bodies = HashMap::new();
        for stmt in &program.statements {
            let Stmt::FnDecl {
                name, params, body, ..
            } = &stmt.node
            else {
                continue;
            };
            let mut own: HashSet<&str> = params.iter().map(|p| p.name.as_str()).collect();
            own.extend(bound(body));
            let mut read = Body::default();
            for stmt in body {
                stmt.node.each_expr(stmt.span, &mut |e, _| {
                    let of_the_event = names(e).into_iter().filter(|name| !own.contains(name));
                    read.names.extend(of_the_event);
                    calls(e, &mut read.calls);
                });
            }
            bodies.insert(name.as_str(), read);
        }
        Self(bodies)
    }

    /// The names that a call of `function` reads of the event, those that the
    /// functions it calls read among them.
    fn read_by<'n>(&'n self, function: &'n str) -> Vec<&'n str> {
        let (mut todo, mut seen, mut read) = (vec![function], HashSet::new(), Vec::new());
        while let Some(function) = todo.pop() {
            if let Some(body) = self.0.get(function).filter(|_| seen.insert(function)) {
                read.extend(&body.names);
                todo.extend(&body.calls);
            }
        }
        read
    }
}

/// A named pattern, and its key.
type Declared<'p> = (&'p SasePatternExpr, Option<&'p Expr>);

/// A step of a pattern, as a condition after the pattern reads it.
#[derive(Debug)]
struct Step<'p> {
    event_type: &'p str,
    alias: Option<&'p str>,
    /// Its own `where`.
    filter: Option<&'p Expr>,
    /// `.increasing(p)`, `.decreasing(p)`.
    monotonic: Option<&'p MonotonicOp>,
    takes: Takes,
    /// Its place in the pattern: the steps of an `and` or an `or` share one.
    rank: usize,
    beside: Beside,
    /// Whether its event may come after the one that starts the run.
    waited_for: bool,
    /// Whether each event that it takes comes right after the one before it: `strict`
    /// stands before it, and after the `all` of a closure too.
    strict: bool,
    /// The event that ends it, `until C` after a closure.
    until: Option<&'p UntilClause>,
}

impl<'s> From<&'s Step<'_>> for Written<'s> {
    fn from(step: &'s Step<'_>) -> Self {
        Self {
            event_type: step.event_type,
            alias: step.alias,
            closure: step.takes.is_a_closure(),
            negated: step.takes == Takes::Nothing,
            // No step here is the end of a closure, nor a `.not()`.
            until: false,
            ends_run: false,
            beside: &step.beside,
        }
    }
}

impl Step<'_> {
    /// Whether the last event of this trend passes `e` where another of its events
    /// does: `t.p > 5`, of a trend that rises by `p`.
    fn ends_at_its_best(&self, e: &Expr) -> bool {
        let (Some(t), Some((more, less))) = (self.alias, greater(e)) else {
            return false;
        };
        let field = |e: &Expr| match e {
            Expr::Member { expr, member } => {
                let of_the_trend = matches!(&**expr, Expr::Ident(alias) if alias == t);
                of_the_trend.then(|| member.clone())
            }
            Expr::Ident(name) => {
                let name = name.strip_prefix(t)?.strip_prefix('_')?;
                Some(name.to_string())
            }
            _ => None,
        };
        let (rises, by) = match (field(more), field(less)) {
            (Some(by), None) if !less.mentions_name(t) => (true, by),
            (None, Some(by)) if !more.mentions_name(t) => (false, by),
            _ => return false,
        };
        match self.monotonic {
            Some(trend) => rises == trend.rises() && trend.field() == by,
            // `p > t.p` in its `where`.
            None => {
                let mut goes_so = false;
                let mut compares = |operand: &Expr| {
                    let Some((more, less)) = greater(operand) else {
                        return;
                    };
                    let (event, last) = if rises { (more, less) } else { (less, more) };
                    let of_the_event = matches!(event, Expr::Ident(name) if *name == by);
                    goes_so |= of_the_event && field(last).as_ref() == Some(&by);
                };
                if let Some(filter) = self.filter {
                    each_operand(filter, &mut compares);
                }
                goes_so
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Takes {
    One,
    /// One, as an operand: of an `and`, however deep, or else of an `or`.
    OneOf(&'static str),
    /// Those of a closure.
    Several,
    /// Those of a trend, which goes from the last event before it.
    Trend,
    /// None: an absence.
    Nothing,
}

impl Takes {
    /// What a step takes: as a closure of the pattern, or as an operand of
    /// `group`.
    fn of(
        compiled: &Compiled<'_>,
        closure: Option<Closure<'_>>,
        group: Option<&'static str>,
    ) -> Self {
        match closure {
            Some(closure) if compiled.is_trend(closure) => Self::Trend,
            Some(_) => Self::Several,
            None => group.map_or(Self::One, Self::OneOf),
        }
    }

    const fn is_a_closure(self) -> bool {
        matches!(self, Self::Several | Self::Trend)
    }
}

/// What a name written after a pattern stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read<'e> {
    /// `t.x`, or `t_x`: a field of the last event taken as `t`. With a third
    /// name, `t_x.y`: its field `x.y`, else the entry `y` of its `x`.
    Field(&'e str, &'e str, Option<&'e str>),
    /// `b[0]`, `collect(b)`, `sum(b.x)`: the events taken as `b`.
    Events(&'e str),
    /// `count(b)`, `b.LEN`: how many they are.
    Count,
    /// `match_duration_ms`.
    Duration,
    /// `timestamp`, `match_rate`: a time of the match.
    Time,
    /// Any other field of the match.
    Other,
}

/// What a condition reads of the match.
#[derive(Debug, Clone, Copy)]
struct Found<'e> {
    read: Read<'e>,
    /// The expression that reads it.
    by: &'e Expr,
    /// Its name in the body of the function that `by` calls, where that reads it.
    inside: Option<&'e str>,
}

impl Found<'_> {
    /// Whether it is a field of the event of a step, written in the condition.
    const fn is_a_field(&self) -> bool {
        matches!(self.read, Read::Field(..)) && self.inside.is_none()
    }
}

/// An operand of the `and`s of a condition written after a pattern.
#[derive(Debug, Clone, Copy)]
struct Part<'e> {
    condition: &'e Expr,
    /// The step that judges it. The match does where there is none.
    judge: Option<usize>,
    /// The step it reads last, and what reads it.
    last: Option<(usize, Found<'e>)>,
    /// What it reads that the match alone has.
    of_the_match: Option<Found<'e>>,
}

/// A `.where()` written after a pattern.
#[derive(Debug)]
struct Condition<'e> {
    /// Its place among the operators.
    op: usize,
    written: &'e Expr,
    parts: Vec<Part<'e>>,
    /// The operator before it that acts on each match, where one does. It filters
    /// the matches then.
    follows: Option<&'static str>,
}

impl<'e> Condition<'e> {
    /// The step that judges `part`, one of its parts.
    fn judge(&self, part: &Part<'_>) -> Option<usize> {
        part.judge.filter(|_| self.follows.is_none())
    }

    /// The parts of it, each with the step that judges it. It is one part where
    /// one step judges all of it.
    fn placed(&self) -> Vec<(Option<usize>, &'e Expr)> {
        let parts = self.parts.iter();
        let placed: Vec<_> = parts
            .map(|part| (self.judge(part), part.condition))
            .collect();
        match placed[0] {
            (first, _) if placed.iter().all(|(at, _)| *at == first) => vec![(first, self.written)],
            _ => placed,
        }
    }
}

/// The pattern of a stream, as the conditions after it read it.
#[derive(Debug)]
struct Pattern<'p> {
    /// The name of the stream, which is the type of its matches.
    stream: &'p str,
    steps: Vec<Step<'p>>,
    /// What a run gives: a match for each event of its last closure, one match, or
    /// one for each subset.
    mode: EmissionMode,
    selection: Option<SelectionMode>,
    key: Option<&'p str>,
    /// The named pattern that the stream reads, if it reads one.
    named: Option<&'p SasePatternExpr>,
    /// Whether other streams read it too.
    shared: bool,
    /// Whether an event that would start a run may start none, as another run took
    /// it: `.stnm()`, where a later step takes the type of the first.
    start_is_taken: bool,
    bodies: &'p Bodies<'p>,
    /// Those that the matches hold, where an `event` has the name of the stream.
    floats: &'p Floats,
    /// The streams that only filter, which a step may name.
    filters: &'p Filters<'p>,
}

impl<'p> Pattern<'p> {
    fn of(
        bodies: &'p Bodies<'p>,
        floats: &'p Floats,
        filters: &'p Filters<'p>,
        stream: &'p str,
        source: &'p StreamSource,
        ops: &'p [StreamOp],
        declared: &dyn Fn(&str) -> Option<Declared<'p>>,
    ) -> Option<Self> {
        let compiled = Compiled::of(source, ops, &|name| declared(name).map(|(expr, _)| expr))?;
        let mut key = ops.iter().find_map(|op| match op {
            StreamOp::PartitionBy(key) => Some(key),
            _ => None,
        });
        let (mut steps, mut named) = (Vec::new(), None);
        match &compiled {
            Compiled::Written { source, clauses } => {
                of_the_source(source, &mut steps);
                for clause in clauses {
                    let closure = is_step_closure(clause).then(|| Closure::from(*clause));
                    steps.push(Step {
                        event_type: &clause.event_type,
                        alias: clause.alias.as_deref(),
                        filter: clause.filter.as_ref(),
                        monotonic: clause.monotonic.as_ref(),
                        takes: Takes::of(&compiled, closure, None),
                        rank: steps.len(),
                        beside: Rc::from([]),
                        waited_for: true,
                        strict: clause.strict && (closure.is_none() || clause.all_strict),
                        until: clause.until.as_deref(),
                    });
                }
            }
            Compiled::Named { name, expr } => {
                named = Some(*expr);
                key = key.or(declared(name)?.1);
                of_a_pattern(expr, &compiled, None, false, &mut steps);
                for (step, beside) in steps.iter_mut().zip(beside_each(expr, |_| 1)) {
                    step.beside = beside;
                }
            }
        }
        let subsets = StreamOp::EmissionMode(EmissionMode::Subsets);
        let mode = match compiled.emits_at_end(ops) {
            false => EmissionMode::Each,
            true if ops.contains(&subsets) => EmissionMode::Subsets,
            true => EmissionMode::Longest,
        };
        Some(Self {
            stream,
            steps,
            mode,
            selection: ops.iter().find_map(|op| match op {
                StreamOp::SelectionMode(mode) => Some(*mode),
                _ => None,
            }),
            key: key.and_then(|key| match key {
                Expr::Ident(field) | Expr::Member { member: field, .. } => Some(field.as_str()),
                _ => None,
            }),
            named,
            shared: false,
            start_is_taken: false,
            bodies,
            floats,
            filters,
        })
    }

    /// The field that `e` reads of the event judged, in the condition of the step at
    /// `at`: `x`, or `T.x` by a name that is of this event alone ([`events_named`]).
    fn own_field<'e>(&self, at: usize, e: &'e Expr) -> Option<&'e String> {
        let (name, field) = match e {
            Expr::Ident(field) => return Some(field),
            Expr::Member { expr, member } => match &**expr {
                Expr::Ident(name) => (name, member),
                _ => return None,
            },
            _ => return None,
        };
        let source = self.filters.source(self.steps[at].event_type);
        let named = events_named(&self.steps, at, source, |_| false, name);
        (named.judged && !named.is_of_several()).then_some(field)
    }

    /// The last step whose event is taken as `alias`.
    fn taken_as(&self, alias: &str) -> Option<usize> {
        let is = |step: &Step<'_>| step.takes != Takes::Nothing && step.alias == Some(alias);
        self.steps.iter().rposition(is)
    }

    /// The last step that takes an event.
    fn ending(&self) -> Option<usize> {
        let takes = |step: &Step<'_>| step.takes != Takes::Nothing;
        self.steps.iter().rposition(takes)
    }

    /// The closure whose events each wait for their own: the last one, under
    /// `.each()`, where a step or an absence follows it.
    fn waited(&self) -> Option<usize> {
        let last = self.last_closure()?;
        let waits = self.mode == EmissionMode::Each && last + 1 < self.steps.len();
        waits.then_some(last)
    }

    /// The last closure.
    fn last_closure(&self) -> Option<usize> {
        let closure = |step: &Step<'_>| step.takes.is_a_closure();
        self.steps.iter().rposition(closure)
    }

    /// Whether the matches have the last event of the closure at `at`, and none of
    /// the others, under its alias: those of `.longest()`, and those of `.each()`
    /// where another closure comes after.
    fn has_the_last(&self, at: usize) -> bool {
        let mut later = self.steps[at + 1..].iter();
        match self.mode {
            EmissionMode::Longest => true,
            EmissionMode::Each => later.any(|step| step.takes.is_a_closure()),
            EmissionMode::Subsets => false,
        }
    }

    /// What `name` stands for, alone or before a `.`.
    fn named<'e>(&self, name: &'e str) -> Read<'e> {
        if self.taken_as(name).is_some() {
            return Read::Events(name);
        }
        match name {
            _ if self.key == Some(name) => Read::Other,
            "match_duration_ms" => Read::Duration,
            "match_rate" | "timestamp" => Read::Time,
            _ if every_event_has(name) || OF_A_MATCH.contains(&name) => Read::Other,
            // `t_x`, under which the match holds the field `x` of `t`, whole
            // where it has a dot. No name is that of a field of two steps (E047).
            // One name in backquotes, `t.x`, is read as two.
            _ => {
                let cuts = name.match_indices(['_', '.']);
                let mut fields = cuts.map(|(at, _)| (&name[..at], &name[at + 1..]));
                match fields.find(|(alias, _)| self.taken_as(alias).is_some()) {
                    Some((alias, field)) if !field.is_empty() => Read::Field(alias, field, None),
                    _ => Read::Other,
                }
            }
        }
    }

    /// What `name.member` stands for.
    fn member<'e>(&self, name: &'e str, member: &'e str) -> Read<'e> {
        match self.named(name) {
            Read::Events(_) if member == "LEN" => Read::Count,
            Read::Events(alias) => Read::Field(alias, member, None),
            // By the name of its stream, the match itself answers.
            Read::Field(alias, field, _) if name != self.stream => {
                Read::Field(alias, field, Some(member))
            }
            _ => Read::Other,
        }
    }

    /// Adds to `found` what `e` reads of the match, but for the names of
    /// `bound`, which the lambdas and the blocks around it bind.
    fn reads<'e>(&'e self, e: &'e Expr, bound: &mut Vec<&'e str>, found: &mut Vec<Found<'e>>) {
        let outer = bound.len();
        let name = |of: &'e Expr| free(of, bound);
        let is_a_step = |name: &&str| self.taken_as(name).is_some();
        let by = |read| Found {
            read,
            by: e,
            inside: None,
        };
        let read = match e {
            Expr::Ident(_) => name(e).map(|name| self.named(name)),
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                name(expr).map(|name| self.member(name, member))
            }
            Expr::Index { expr, .. } => name(expr).filter(is_a_step).map(Read::Events),
            _ => None,
        };
        found.extend(read.map(by));
        // A step reads `t.x` for `t_x`: a name `t` bound around it would take it.
        if matches!(read, Some(Read::Field(alias, ..)) if bound.contains(&alias)) {
            found.push(by(Read::Other));
        }
        match e {
            Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. }
                if matches!(**expr, Expr::Ident(_)) => {}
            Expr::Index { index, .. } if read.is_some() => self.reads(index, bound, found),
            Expr::Call { func, args } => {
                let mut args = args.as_slice();
                match func.as_ref() {
                    Expr::Ident(function) => {
                        let inside = self.bodies.read_by(function).into_iter();
                        found.extend(inside.map(|name| Found {
                            inside: Some(name),
                            ..by(self.named(name))
                        }));
                        let of = args.first().and_then(|arg| over(function, arg, args.len()));
                        if let Some(alias) = of.and_then(name).filter(is_a_step) {
                            found.push(by(if function == "count" {
                                Read::Count
                            } else {
                                Read::Events(alias)
                            }));
                            args = &args[1..];
                        }
                    }
                    // A method, of what is before it.
                    Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                        self.reads(expr, bound, found);
                    }
                    func => self.reads(func, bound, found),
                }
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    self.reads(arg, bound, found);
                }
            }
            Expr::Lambda { params, body } => {
                bound.extend(params.iter().map(String::as_str));
                self.reads(body, bound, found);
            }
            // Each name from its `let` on. One without a value binds nothing, and
            // where it is that of a step the match answers for it.
            Expr::Block { stmts, result } => {
                for (name, _, value, _) in stmts {
                    self.reads(value, bound, found);
                    found.extend(self.taken_as(name).map(|_| by(Read::Other)));
                    bound.push(name);
                }
                self.reads(result, bound, found);
            }
            e => e.each_child(&mut |child| self.reads(child, bound, found)),
        }
        bound.truncate(outer);
    }

    /// The operand `condition` of a condition after the pattern, and the step that
    /// judges it: the last one that it reads. That is the closure where each of its
    /// events waits for its own ([`Self::waited`]), and the step after a closure
    /// whose last event the match has.
    fn part<'e>(&'e self, condition: &'e Expr) -> Part<'e> {
        let mut found = Vec::new();
        self.reads(condition, &mut Vec::new(), &mut found);
        let waited = self.waited();
        let (mut last, mut of_the_match) = (None::<(usize, Found<'_>)>, None);
        for read in found {
            let (at, of_a_step) = match read.read {
                Read::Field(alias, ..) => {
                    let at = self.taken_as(alias);
                    let closure = at.is_some_and(|at| self.steps[at].takes.is_a_closure());
                    (at, !closure || self.mode != EmissionMode::Subsets)
                }
                Read::Events(alias) => (self.taken_as(alias), false),
                // One that an absence ends is over with the match.
                Read::Duration => {
                    let end = self.ending();
                    (end, self.start().is_some() && end != waited)
                }
                Read::Time => (self.ending(), false),
                Read::Count | Read::Other => (None, false),
            };
            // What the match alone has, before an event of a closure.
            if read.inside.is_some() || !of_a_step {
                let first = of_the_match.filter(|found: &Found<'_>| !found.is_a_field());
                of_the_match = first.or(Some(read));
            }
            let is_later = |at: &usize| last.is_none_or(|(last, _)| last < *at);
            last = at.filter(is_later).map(|at| (at, read)).or(last);
        }
        let of_the_steps = last.filter(|_| of_the_match.is_none());
        let judge = of_the_steps.and_then(|(at, _)| match self.steps[at].takes {
            _ if waited == Some(at) => waited,
            Takes::One => Some(at).filter(|at| self.takes_conditions(*at)),
            Takes::Several => self.next(at).filter(|at| self.takes_conditions(*at)),
            _ => None,
        });
        Part {
            condition,
            judge,
            last,
            of_the_match,
        }
    }

    /// Whether the step at `at` can take a condition written after the pattern: it
    /// takes one event, and no trend goes from that.
    fn takes_conditions(&self, at: usize) -> bool {
        self.steps[at].takes == Takes::One && !self.is_before_a_trend(at)
    }

    /// Whether a trend goes from the step at `at`, or from the `and` or the `or`
    /// it is in.
    fn is_before_a_trend(&self, at: usize) -> bool {
        let next = self.next(at);
        next.is_some_and(|next| self.steps[next].takes == Takes::Trend)
    }

    /// The step that takes an event after the one at `at`, or after the `and` or
    /// the `or` it is in.
    fn next(&self, at: usize) -> Option<usize> {
        let rank = self.steps[at].rank;
        let is_after = |step: &Step<'_>| step.rank > rank && step.takes != Takes::Nothing;
        self.steps.iter().position(is_after)
    }

    /// The step whose event `part` reads last, and what reads it, where it loses the
    /// match of another event that a run could have taken: `part` filters the match.
    fn loses<'e>(&self, part: &Part<'e>) -> Option<(usize, Found<'e>)> {
        let (at, read) = part.last?;
        let step = &self.steps[at];
        let closure = step.takes.is_a_closure();
        let of_one_event = match read.read {
            // The first event to come is the nearest to the start, and the last
            // of a closure the farthest.
            Read::Duration => asks_for_longer(part.condition) != Some(closure),
            Read::Field(..) => self.next(at).is_some() || !step.ends_at_its_best(part.condition),
            _ => !closure,
        };
        // Under `.strict()`, and at a step after `strict`, a run takes the next
        // event or ends, but where a closure before takes what the step refuses.
        let mut before = self.steps[..at].iter();
        let strict = step.strict || self.selection == Some(SelectionMode::Strict);
        let passes_over = !strict || before.any(|step| step.takes.is_a_closure());
        let has_a_choice = match step.takes {
            Takes::Nothing => false,
            // Several streams of one pattern may sort its matches by its last `or`.
            Takes::OneOf("or") if self.shared && self.next(at).is_none() => false,
            Takes::One | Takes::OneOf(_) if step.waited_for => {
                self.is_before_a_trend(at) || passes_over
            }
            // Each event that starts a run has its own, but for one run a trend, and
            // for one that another run took.
            Takes::One | Takes::OneOf(_) => self.is_before_a_trend(at) || self.start_is_taken,
            // The last event, where the match has that one. Else each has its own,
            // up to the event of the next step, which ends the closure.
            Takes::Several | Takes::Trend if self.next(at).is_none() => self.has_the_last(at),
            Takes::Several | Takes::Trend => {
                passes_over && (self.has_the_last(at) || step.waited_for || self.start_is_taken)
            }
        };
        (of_one_event && has_a_choice).then_some((at, read))
    }

    /// The alias of the event that starts the run, where one step takes it, and
    /// no other step has its alias.
    fn start(&self) -> Option<&'p str> {
        let first = self.steps.first().filter(|step| step.takes == Takes::One)?;
        first.alias.filter(|alias| self.taken_as(alias) == Some(0))
    }

    /// The `.where()`s of `ops` that read the match as the pattern gives it.
    fn conditions<'e>(&'e self, ops: &'e [StreamOp]) -> Vec<Condition<'e>> {
        let conditions = wheres(ops).into_iter().map(|(op, written, follows)| {
            let mut parts = Vec::new();
            each_operand(written, &mut |operand| parts.push(self.part(operand)));
            Condition {
                op,
                written,
                parts,
                follows,
            }
        });
        conditions.collect()
    }

    /// The condition `e` as the step at `at` reads it: the fields of its own
    /// event bare, `x` for `t.x`.
    fn on_the_step(&self, at: usize, e: &Expr) -> Expr {
        let own = self.steps[at].alias;
        let mut e = e.clone();
        self.write_out(&mut e, own, &mut Vec::new());
        if let Some(own) = own {
            read_alias_as_event(&mut e, own);
        }
        e
    }

    /// Writes what the match has under a name of its own, `t_x`, `t_x.y`,
    /// `match_duration_ms`, as a step reads it: it looks in the same places, in
    /// the same order. What is in a field of the step's `own` event, `t.x.y`, is
    /// the entry `y` of that field: `x.y`, bare, would be read of a step `x`.
    /// `bound`: the names that the lambdas and the blocks around `e` bind.
    fn write_out(&self, e: &mut Expr, own: Option<&str>, bound: &mut Vec<String>) {
        let outer = bound.len();
        let written = match &*e {
            Expr::Ident(name) => match free(e, bound).map(|name| self.named(name)) {
                Some(Read::Field(alias, field, _)) => Some(field_of(alias, field)),
                Some(Read::Duration) => self.start().map(since),
                _ => None,
            }
            .map(|read| self.as_in_the_match(name, read)),
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
                match (free(expr, bound), &**expr) {
                    // Its field `x.y`, else the entry `y` of its field `x`.
                    (Some(name), _) => match self.member(name, member) {
                        Read::Field(alias, field, Some(entry)) => {
                            let whole = field_of(alias, &format!("{field}.{entry}"));
                            let whole = self.as_in_the_match(&format!("{name}.{entry}"), whole);
                            let of = self.as_in_the_match(name, field_of(alias, field));
                            Some(call(FIRST_READ, vec![whole, entry_of(of, entry)]))
                        }
                        _ => None,
                    },
                    (
                        _,
                        Expr::Member {
                            expr: of,
                            member: field,
                        }
                        | Expr::OptionalMember {
                            expr: of,
                            member: field,
                        },
                    ) if own.is_some() && free(of, bound) == own => Some(if member.is_empty() {
                        // An event of the match that the step took ([`super::alone`]).
                        Expr::Member {
                            expr: Box::new(field_of("", field)),
                            member: String::new(),
                        }
                    } else {
                        entry_of((**expr).clone(), member)
                    }),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some(written) = written {
            *e = written;
            return;
        }
        match e {
            Expr::Call { func, args } => {
                match func.as_mut() {
                    Expr::Ident(_) => {}
                    Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                        self.write_out(expr, own, bound);
                    }
                    func => self.write_out(func, own, bound),
                }
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    self.write_out(arg, own, bound);
                }
            }
            Expr::Lambda { params, body } => {
                bound.extend(params.iter().cloned());
                self.write_out(body, own, bound);
            }
            Expr::Block { stmts, result } => {
                for (name, _, value, _) in stmts {
                    self.write_out(value, own, bound);
                    bound.push(name.clone());
                }
                self.write_out(result, own, bound);
            }
            e => e.each_child_mut(&mut |child| self.write_out(child, own, bound)),
        }
        bound.truncate(outer);
    }

    /// What the match has under `name`, a name of its own: `read`, of a step, with the
    /// floats that an `event` of the stream's name declares there.
    fn as_in_the_match(&self, name: &str, read: Expr) -> Expr {
        if !self.floats.is_in(self.stream, name) {
            return read;
        }
        let [stream, name] = [self.stream, name].map(|name| Expr::Str(name.into()));
        call(AS_IN_THE_FIELD, vec![stream, name, read])
    }

    /// The parts of the `.where()`s of `ops` that lose the match of another event
    /// than the one a run took, and the operands that do.
    fn losses(&self, ops: &[StreamOp]) -> Vec<Loss> {
        let mut losses = self.losses_in_a_group();
        for condition in self.conditions(ops) {
            for part in &condition.parts {
                if condition.judge(part).is_some() {
                    continue;
                }
                let Some((at, read)) = self.loses(part) else {
                    continue;
                };
                let (why, hint) = match condition.follows {
                    Some(op) if part.judge.is_some() => (
                        format!("follows `{op}`, which acts on each match"),
                        format!("write this `.where()` before the `{op}`"),
                    ),
                    _ => self.why(part, at, read),
                };
                losses.push(Loss {
                    op: Some(condition.op),
                    message: format!("`.where()` {why}: it filters the match, {}", self.lost(at)),
                    hint,
                });
            }
        }
        losses
    }

    /// The operands of an `and` or an `or` whose own condition reads the event of the
    /// closure before them, where each event of the closure would wait for its own: they
    /// read the last one alone.
    fn losses_in_a_group(&self) -> Vec<Loss> {
        let Some(at) = self.waited() else {
            return Vec::new();
        };
        let closure = &self.steps[at];
        let Some(alias) = closure.alias else {
            return Vec::new();
        };
        let tied = self.tied(at);
        let later = self.steps.iter().enumerate().skip(at + 1);
        let losses = later.filter_map(|(later, step)| {
            let Takes::OneOf(word) = step.takes else {
                return None;
            };
            let filter = step.filter?;
            let field = read_apart(filter, alias, &tied).into_iter().next()?;
            // Whether an `==` compares it with a field of the operand's event.
            let mut by_equality = false;
            each_operand(filter, &mut |operand| {
                if let Expr::Binary {
                    op: BinOp::Eq,
                    left,
                    right,
                } = operand.as_written()
                {
                    let is_it = |e: &Expr| member_of(e, Some(alias)) == Some(&field);
                    let is_its_own = |e: &Expr| self.own_field(later, e).is_some();
                    by_equality |=
                        is_it(left) && is_its_own(right) || is_it(right) && is_its_own(left);
                }
            });
            let read = match field.as_str() {
                "" => alias.to_string(),
                field => format!("{alias}.{field}"),
            };
            let earlier = self.start().filter(|start| by_equality && *start != alias);
            let hint = match (earlier, field.as_str()) {
                (Some(start), field) if !field.is_empty() => format!(
                    "compare with an event before the closure: `{start}.{field}` there, and \
                     `where {field} == {start}.{field}` in the closure, whose events then all fit"
                ),
                _ => format!(
                    "write the step without the `{word}`, or `.longest()`, where the match has \
                     the last event"
                ),
            };
            Some(Loss {
                op: None,
                message: format!(
                    "`{}` is in an `{word}`, and its `where` reads `{read}` of the last event of \
                     the closure `{alias}`: a `{}` before it gives no match where it alone fits",
                    step.event_type, closure.event_type
                ),
                hint,
            })
        });
        losses.collect()
    }

    /// The fields that say one thing of all the events of the closure at `at`, which the
    /// engine has from here ([`Settled::tied`]).
    ///
    /// The key has one value in them. So has a field that an `==` gives one, joined to the
    /// rest by `and`, in the closure's own `where` or in a condition of the streams that it
    /// reads its events through: a constant, a value of an earlier step or its own in the
    /// event before.
    ///
    /// An `==` that may read a time, which the checks mark ([`Expr::OfTimes`]), holds the
    /// field to that time, and each event writes it in its own way: `2000 == 2s` and
    /// `"2s" == 2s` hold, and `2000 == "2s"` does not ([`Tied::times`]).
    fn tied(&self, at: usize) -> Tied {
        let (before, step) = (&self.steps[..at], &self.steps[at]);
        let mut tied = Tied {
            fields: self.key.into_iter().map(str::to_string).collect(),
            times: Vec::new(),
        };
        // `through`: the stream that has the condition, else the closure has it.
        let mut read = |condition: &Expr, through: Option<&Filter<'_>>| {
            each_operand(condition, &mut |operand| {
                let Expr::Binary {
                    op: BinOp::Eq,
                    left,
                    right,
                } = operand.as_written()
                else {
                    return;
                };
                let held = match operand {
                    Expr::OfTimes { .. } => &mut tied.times,
                    _ => &mut tied.fields,
                };
                for (own, with) in [(left, right), (right, left)] {
                    let field = match (through, &**own) {
                        (None, own) => self.own_field(at, own),
                        (Some(_), Expr::Ident(field)) => Some(field),
                        (Some(stream), own) => member_of(own, stream.alias),
                    };
                    let Some(own) = field else {
                        continue;
                    };
                    let before = if through.is_none() { before } else { &[] };
                    // Itself, in the closure's event before.
                    let itself = through.is_none() && member_of(with, step.alias) == Some(own);
                    if itself || has_one_value(with, step.alias, before) {
                        held.push(own.clone());
                    }
                }
            });
        };
        if let Some(own) = step.filter {
            read(own, None);
        }
        for stream in self.filters.way(step.event_type) {
            for condition in &stream.conditions {
                read(condition, Some(stream));
            }
        }
        tied
    }

    /// The parts of `condition` that say which event a run takes, where a stream
    /// filters by it the matches of this one, which has the pattern.
    fn losses_below(&self, op: Option<usize>, condition: &Expr) -> Vec<Loss> {
        let mut losses = Vec::new();
        each_operand(condition, &mut |operand| {
            let part = self.part(operand);
            losses.extend(self.loses(&part).map(|(at, read)| {
                let (stream, written) = (self.stream, render(operand));
                let hint = match part.judge {
                    Some(_) => {
                        format!("write it in `{stream}`, after its last step: `.where({written})`")
                    }
                    None => self.why(&part, at, read).1,
                };
                let lost = self.lost(at);
                Loss {
                    op,
                    message: format!("`{written}` filters the matches of `{stream}`, {lost}"),
                    hint,
                }
            }));
        });
        losses
    }

    /// What a condition on the event of the step at `at` loses, judged on the match.
    fn lost(&self, at: usize) -> String {
        let step = &self.steps[at];
        let event = step.event_type;
        let first = |step: &Step<'_>| match step.takes {
            Takes::OneOf(word) => format!("the first event that fits the `{word}`"),
            _ => format!("the first `{}` that fits its step", step.event_type),
        };
        if step.takes.is_a_closure() && self.has_the_last(at) {
            return format!(
                "so a `{event}` that passes the condition gives no match where one that fails \
                 it comes last"
            );
        }
        let closure = step.takes.is_a_closure() && step.waited_for;
        if let Some(next) = self.next(at).filter(|_| closure) {
            return format!(
                "and {} ends the closure, so a `{event}` that passes the condition after it \
                 gives no match",
                first(&self.steps[next])
            );
        }
        if self.is_before_a_trend(at) {
            return format!(
                "and a trend goes from one `{event}`, so another that passes the condition gives \
                 no match"
            );
        }
        format!(
            "and a run takes {}, so one that passes the condition after one that fails it gives \
             no match",
            first(step)
        )
    }

    /// Why no step judges `part`, which reads last the event of the step at `at`
    /// by `read`, and what to write.
    fn why(&self, part: &Part<'_>, at: usize, read: Found<'_>) -> (String, String) {
        let step = &self.steps[at];
        let its = |field: &str| match step.alias {
            Some(alias) => format!("`{alias}.{field}`"),
            None => format!("`x.{field}`, with `{} as x`", step.event_type),
        };
        let closure = step.takes.is_a_closure();
        let of_the_match = part.of_the_match;
        let Some(found) = of_the_match.filter(|found| !(closure && found.is_a_field())) else {
            if closure {
                return self.why_of_a_closure(part, at, read);
            }
            let (why, which) = match step.takes {
                Takes::OneOf(word) => (
                    format!("the last step it reads is in an `{word}`"),
                    ", in the pattern",
                ),
                _ => (
                    "a trend goes from the last step it reads".to_string(),
                    ", if the trend is to go from an event that meets it",
                ),
            };
            return (
                format!("reads `{}`, and {why}", render(read.by)),
                self.in_its_where(at, part.condition) + which,
            );
        };
        if let (Some(name), Expr::Call { func, .. }) = (found.inside, found.by) {
            let function = render(func);
            let given = match found.read {
                Read::Duration => format!("`{name}`"),
                _ => its("x"),
            };
            return (
                format!("calls `{function}()`, which reads `{name}` of the match"),
                format!("give `{function}()` what it reads as an argument, such as {given}"),
            );
        }
        let by = render(found.by);
        let one = |alias: &str| {
            let at = self.taken_as(alias);
            at.is_some_and(|at| !self.steps[at].takes.is_a_closure())
        };
        let hint = match found.read {
            Read::Events(alias) if one(alias) => {
                // `max(t.xs)` is that of a list as well.
                let of_a_list = match found.by {
                    Expr::Call { func, args } => match (render(func), &args[..]) {
                        (of, [Arg::Positional(field @ Expr::Member { .. })])
                            if !OVER_A_STEP.contains(&&*of) =>
                        {
                            Some((render(field), of))
                        }
                        _ => None,
                    },
                    _ => None,
                };
                let which = of_a_list.map_or_else(
                    || format!("a field of it, `{alias}.x`, or the event, `{alias}`"),
                    |(xs, of)| format!("`{xs}`, or `{xs}.{of}()` where it is a list"),
                );
                format!("`{alias}` takes one event: read {which}")
            }
            Read::Time if by == "timestamp" => format!("write {}", its("timestamp")),
            Read::Time => "compare `match_duration_ms`".to_string(),
            Read::Duration => match self.steps.first() {
                Some(first) if first.takes == Takes::One && first.alias.is_none() => {
                    format!("name the first step: `{} as x`", first.event_type)
                }
                _ => format!(
                    "compare the times of two steps: {} and that of an earlier one",
                    its("timestamp")
                ),
            },
            Read::Other if self.key == Some(by.as_str()) => {
                format!("write {}: each event of the match has the key", its(&by))
            }
            Read::Field(closure, ..) => format!(
                "write `.each()`, where each event of `{closure}` waits for its own, or \
                 `.longest()`, where the last one does"
            ),
            _ => format!(
                "say in that step's `where` which `{}` the run waits for, where it is not the \
                 first",
                step.event_type
            ),
        };
        let why = match found.read {
            Read::Field(closure, ..) => {
                format!("each subset of the events of `{closure}` has a match")
            }
            _ => "only the match has it".to_string(),
        };
        (format!("reads `{by}`, and {why}"), hint)
    }

    /// What to write for the step at `at` to judge `condition` in its `where`.
    fn in_its_where(&self, at: usize, condition: &Expr) -> String {
        let step = &self.steps[at];
        let mut found = Vec::new();
        self.reads(condition, &mut Vec::new(), &mut found);
        for Found { read, .. } in found {
            match read {
                Read::Duration => {
                    let start = self.start().unwrap_or("x");
                    return format!(
                        "compare `timestamp - {start}.timestamp` in that step's `where`"
                    );
                }
                // Bare in that `where`, `card` is the step of that name.
                Read::Field(alias, field, _)
                    if step.alias == Some(alias) && self.taken_as(field).is_some() =>
                {
                    return format!(
                        "give the step `{field}`, which hides the field `{field}`, another name, \
                         and write it in the `where` of `{}`",
                        step.event_type
                    );
                }
                _ => {}
            }
        }
        let all = if step.takes.is_a_closure() {
            "all "
        } else {
            ""
        };
        let goes = match step.monotonic {
            Some(trend) if trend.rises() => format!(".increasing({})", trend.field()),
            Some(trend) => format!(".decreasing({})", trend.field()),
            None => String::new(),
        };
        let own = step.filter.map_or("", |_| "... and ");
        let mut condition = self.on_the_step(at, condition);
        name_the_event(&mut condition, step.event_type);
        let condition = to_copy(&condition).unwrap_or_else(|| "...".to_string());
        let named = step
            .alias
            .map_or(String::new(), |alias| format!(" as {alias}"));
        // The first step of a sequence written in a stream, `all X as x`, has no `where`.
        let starts_a_stream = at == 0 && step.takes.is_a_closure() && self.named.is_none();
        let of = if starts_a_stream {
            ", of a named pattern (a stream cannot begin with it)"
        } else {
            ""
        };
        format!(
            "write it in that step, `{all}{}{goes} where {own}{condition}{named}`{of}",
            step.event_type
        )
    }

    /// As [`Self::why`], where that step is a closure.
    fn why_of_a_closure(&self, part: &Part<'_>, at: usize, found: Found<'_>) -> (String, String) {
        let step = &self.steps[at];
        let by = render(found.by);
        let closure = step.alias.unwrap_or(step.event_type);
        let written = self.in_its_where(at, part.condition);
        match found.read {
            Read::Duration => (
                format!("reads `{by}`, up to the last event of the closure `{closure}`"),
                format!(
                    "for a closure of those that pass it, {written}; for the last of all, read \
                     `last({closure}).timestamp`"
                ),
            ),
            Read::Field(_, field, _) if self.has_the_last(at) || step.takes == Takes::Trend => {
                let mut last = part.condition.clone();
                self.write_out(&mut last, None, &mut Vec::new());
                read_the_last(&mut last, closure);
                let last = to_copy(&last).map_or_else(
                    || format!("read `last({closure}).{field}`"),
                    |last| format!("write `{last}`"),
                );
                (
                    format!("reads `{by}` of the last event of the closure `{closure}`"),
                    format!(
                        "for a closure of those that pass it, {written}; for the last of all, \
                         {last}"
                    ),
                )
            }
            _ => (
                format!("reads `{by}`, and each event of the closure `{closure}` has a match"),
                format!(
                    "{written}: a run then waits for one that passes, and `count({closure})` is \
                     of those alone"
                ),
            ),
        }
    }
}

/// A condition that filters the match, and loses an event: where it is among the
/// operators of its stream, or in the source.
#[derive(Debug)]
struct Loss {
    op: Option<usize>,
    message: String,
    hint: String,
}

/// Adds the steps that the source of a sequence written in a stream makes.
fn of_the_source<'p>(source: &'p StreamSource, steps: &mut Vec<Step<'p>>) {
    let mut ends_at = None;
    let (event_type, filter, alias, takes) = match source {
        StreamSource::Sequence(decl) => {
            steps.extend(decl.steps.iter().enumerate().map(|(at, step)| Step {
                event_type: &step.event_type,
                alias: Some(&step.alias),
                filter: step.filter.as_ref(),
                monotonic: None,
                takes: Takes::One,
                rank: at,
                beside: Rc::from([]),
                waited_for: at > 0,
                strict: false,
                until: None,
            }));
            return;
        }
        StreamSource::Ident(name) => (name.as_str(), None, None, Takes::One),
        StreamSource::IdentWithAlias { name, alias } => {
            (name.as_str(), None, Some(alias), Takes::One)
        }
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } => (name.as_str(), Some(filter), alias.as_ref(), Takes::One),
        StreamSource::AllWithAlias {
            name, alias, until, ..
        } => {
            ends_at = until.as_deref();
            (name.as_str(), None, alias.as_ref(), Takes::Several)
        }
        // It starts no sequence.
        _ => ("", None, None, Takes::Nothing),
    };
    steps.push(Step {
        event_type,
        alias: alias.map(String::as_str),
        filter,
        monotonic: None,
        takes,
        rank: 0,
        beside: Rc::from([]),
        waited_for: false,
        strict: false,
        until: ends_at,
    });
}

/// Adds the steps of `expr`, a part of the named pattern `compiled`, in the order
/// of [`SasePatternExpr::items`]. `group`: the `and` or the `or` they are operands
/// of, with its rank; `after`: whether a step comes before them.
fn of_a_pattern<'p>(
    expr: &'p SasePatternExpr,
    compiled: &Compiled<'_>,
    group: Option<(&'static str, usize)>,
    after: bool,
    steps: &mut Vec<Step<'p>>,
) {
    let (operands, word) = match expr {
        SasePatternExpr::Seq(items) => {
            for (at, item) in items.iter().enumerate() {
                let absent = item.event_type.strip_prefix('!');
                let closure = is_closure(item).then(|| Closure::from(item));
                steps.push(Step {
                    event_type: absent.unwrap_or(&item.event_type),
                    alias: item.alias.as_deref(),
                    filter: item.filter.as_ref(),
                    monotonic: item.monotonic.as_ref(),
                    takes: match absent {
                        Some(_) => Takes::Nothing,
                        None => Takes::of(compiled, closure, group.map(|(word, _)| word)),
                    },
                    rank: group.map_or(steps.len(), |(_, rank)| rank),
                    beside: Rc::from([]),
                    waited_for: after || at > 0,
                    strict: item.strict && (closure.is_none() || item.all_strict),
                    until: item.until.as_deref(),
                });
            }
            return;
        }
        SasePatternExpr::FollowedBy(parts) => {
            for (at, part) in parts.iter().enumerate() {
                of_a_pattern(part, compiled, group, after || at > 0, steps);
            }
            return;
        }
        SasePatternExpr::Or(operands) if !matches!(group, Some(("and", _))) => (operands, "or"),
        SasePatternExpr::And(operands) | SasePatternExpr::Or(operands) => (operands, "and"),
    };
    let rank = group.map_or(steps.len(), |(_, rank)| rank);
    for operand in operands {
        // Any operand of an `and` may come after another has started the run.
        let after = after || word == "and";
        of_a_pattern(operand, compiled, Some((word, rank)), after, steps);
    }
}

/// E094: beside `.latest()`, a `.where()` that filters the matches of `pattern`. Of the
/// runs that one event completes, it would judge the match of the one that began last
/// alone, and that of another could have passed.
fn check_latest(
    v: &mut Validator,
    pattern: &Pattern<'_>,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    if !ops.contains(&StreamOp::Latest) {
        return;
    }
    let conditions = pattern.conditions(ops).into_iter();
    let whole = conditions.filter(|one| one.placed().iter().any(|(at, _)| at.is_none()));
    for op in whole.map(|one| one.op).chain(wheres_past_the_match(ops)) {
        v.emit_with_hint(
            Severity::Error,
            op_spans.get(op).copied().unwrap_or(span),
            super::at_load::NOT_THE_LATEST,
            "this `.where()` filters the match, and under `.latest()` it would judge the one \
             that began last alone: that of a run that began before could have passed"
                .to_string(),
            "to filter what `.latest()` keeps, write it in a stream that reads this one"
                .to_string(),
        );
    }
}

/// E056: under `.subsets()`, a step, an absence, the `until` of a closure or a `.not()` of
/// `pattern` that reads the event of a closure before it. A match has any of the closure's
/// events, and one answer would have to do for all the matches: it does where the field that is
/// read has one value in all of them ([`Pattern::tied`]). Where it holds one time and is read as
/// each event wrote it, W039: the answer is that of the last event. An `until` can read the last
/// event of its own closure: where that one ends is one for them all.
fn check_subsets(v: &mut Validator, pattern: &Pattern<'_>, ops: &[StreamOp], span: Span) {
    if pattern.mode != EmissionMode::Subsets {
        return;
    }
    let steps = &pattern.steps;
    let later = steps.iter().enumerate().map(|(at, step)| {
        let absent = step.takes == Takes::Nothing;
        let what = if absent { "NOT " } else { "" };
        (at, format!("`{what}{}`", step.event_type), step.filter)
    });
    let ends = steps.iter().enumerate().filter_map(|(at, step)| {
        let end = step.until?;
        Some((
            at,
            format!("`until {}`", end.event_type),
            end.filter.as_ref(),
        ))
    });
    let clauses = ops.iter().filter_map(|op| match op {
        StreamOp::Not(clause) => Some((
            steps.len(),
            format!("`.not({})`", clause.event_type),
            clause.filter.as_ref(),
        )),
        _ => None,
    });
    for (at, what, condition) in later.chain(ends).chain(clauses) {
        let Some(condition) = condition else { continue };
        // An alias is that of the last step that takes it.
        let mut named = HashSet::new();
        let before = steps[..at].iter().enumerate().rev();
        let mut before = before.filter_map(|(closure, step)| {
            let alias = step.alias.filter(|_| step.takes != Takes::Nothing)?;
            (named.insert(alias) && step.takes.is_a_closure()).then_some((closure, alias))
        });
        let read = before.find_map(|(closure, alias)| {
            let tied = pattern.tied(closure);
            let read = read_apart(condition, alias, &tied);
            let is_one_time = |field: &&String| tied.times.contains(field);
            let of_several = read.iter().find(|field| !is_one_time(field));
            let field = of_several.or(read.first())?;
            Some((alias, field.clone(), is_one_time(&field)))
        });
        if let Some((alias, field, is_one_time)) = read {
            let read = match field.as_str() {
                "" => alias.to_string(),
                field => format!("{alias}.{field}"),
            };
            if is_one_time {
                v.emit_with_hint(
                    Severity::Warning,
                    span,
                    FILTERS_THE_MATCH,
                    format!(
                        "the `where` of {what} reads `{read}` as the last event of the closure \
                         `{alias}` writes it, and each may write that time in its own way"
                    ),
                    format!(
                        "declare `{field}` in each type that has it, and compare it alone: a \
                         comparison then reads the time"
                    ),
                );
                continue;
            }
            v.emit_with_hint(
                Severity::Error,
                span,
                READS_A_SUBSET,
                format!(
                    "the `where` of {what} reads `{read}`, and under `.subsets()` a match has any \
                     of the events of the closure `{alias}`: no one of them is `{alias}` there"
                ),
                format!(
                    "write `.each()`, where each event of `{alias}` waits for its own, or \
                     `.longest()`, where the last one does; or compare in a `.where()` after the \
                     last step, which filters the matches"
                ),
            );
        }
    }
}

/// The `.where()`s of `ops` that read what comes in as it comes, a match after
/// the last `->`: each with its place, and with the first operator before it
/// that acts on each event.
fn wheres(ops: &[StreamOp]) -> Vec<(usize, &Expr, Option<&'static str>)> {
    let is_a_step = |op: &StreamOp| matches!(op, StreamOp::FollowedBy(_));
    let from = ops.iter().rposition(is_a_step).map_or(0, |at| at + 1);
    let (mut wheres, mut follows) = (Vec::new(), None);
    for (at, op) in ops.iter().enumerate().skip(from) {
        let acts = match op {
            StreamOp::Where(condition) => {
                wheres.push((at, condition, follows));
                continue;
            }
            StreamOp::Print(_) => ".print()",
            StreamOp::Log(_) => ".log()",
            StreamOp::Alert(_) => ".alert()",
            StreamOp::To { .. } => ".to()",
            op if says_how_to_match(op) => continue,
            _ => break,
        };
        follows = follows.or(Some(acts));
    }
    wheres
}

/// The places in `ops` of the other `.where()`s after a pattern that judge one match:
/// what a `.select()` or a `.process()` makes of it, or as a window takes it. Past an
/// `.aggregate()`, a condition judges what several make.
fn wheres_past_the_match(ops: &[StreamOp]) -> Vec<usize> {
    let is_a_step = |op: &StreamOp| matches!(op, StreamOp::FollowedBy(_));
    let from = ops.iter().rposition(is_a_step).map_or(0, |at| at + 1);
    let of_the_match = wheres(ops);
    let one_match = |op: &StreamOp| !matches!(op, StreamOp::Aggregate(_) | StreamOp::Emit { .. });
    let after = ops.iter().enumerate().skip(from);
    after
        .take_while(|(_, op)| one_match(op))
        .filter(|(at, op)| {
            matches!(op, StreamOp::Where(_)) && of_the_match.iter().all(|(read, ..)| read != at)
        })
        .map(|(at, _)| at)
        .collect()
}

/// Whether `op`, after a pattern, says how the pattern matches.
const fn says_how_to_match(op: &StreamOp) -> bool {
    matches!(
        op,
        StreamOp::Within(_)
            | StreamOp::PartitionBy(_)
            | StreamOp::Not(_)
            | StreamOp::Watermark(_)
            | StreamOp::AllowedLateness(_)
            | StreamOp::SelectionMode(_)
            | StreamOp::EmissionMode(_)
            | StreamOp::Latest
            | StreamOp::Context(_)
    )
}

/// The alias that the call of `function` reads all the events of, by its first
/// argument: `count(b)`, `sum(b.x)`.
fn over<'e>(function: &str, first: &'e Arg, count: usize) -> Option<&'e Expr> {
    let (Arg::Positional(of) | Arg::Named(_, of)) = first;
    let of_a_field = OVER_A_STEP.contains(&function)
        || count == 1 && matches!(function, "sum" | "avg" | "min" | "max");
    match of {
        Expr::Ident(_) => Some(of),
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } if of_a_field => Some(expr),
        _ => None,
    }
}

/// The two sides of `e` where it compares which is the greater, that one first.
fn greater(e: &Expr) -> Option<(&Expr, &Expr)> {
    match e.as_written() {
        Expr::Binary {
            op: BinOp::Gt | BinOp::Ge,
            left,
            right,
        } => Some((left, right)),
        Expr::Binary {
            op: BinOp::Lt | BinOp::Le,
            left,
            right,
        } => Some((right, left)),
        _ => None,
    }
}

/// Whether `e` asks for a match longer than a bound, `match_duration_ms > 2000`,
/// or for a shorter one. `None`: it says something else.
fn asks_for_longer(e: &Expr) -> Option<bool> {
    let is_the_duration = |e: &Expr| matches!(e, Expr::Ident(name) if name == "match_duration_ms");
    match greater(e)? {
        (more, less) if is_the_duration(more) && names(less).is_empty() => Some(true),
        (more, less) if is_the_duration(less) && names(more).is_empty() => Some(false),
        _ => None,
    }
}

/// The name that `e` is, but for those of `bound`.
fn free<'e>(e: &'e Expr, bound: &[impl AsRef<str>]) -> Option<&'e str> {
    match e {
        Expr::Ident(name) if bound.iter().all(|bound| bound.as_ref() != name) => Some(name),
        _ => None,
    }
}

/// Calls `f` with each operand of the `and`s of `condition`, in order.
fn each_operand<'e>(condition: &'e Expr, f: &mut dyn FnMut(&'e Expr)) {
    match condition {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => {
            each_operand(left, f);
            each_operand(right, f);
        }
        operand => f(operand),
    }
}

/// `earlier and condition`, or `condition` alone.
pub fn and(earlier: Option<Expr>, condition: Expr) -> Expr {
    match earlier {
        None => condition,
        Some(earlier) => Expr::Binary {
            op: BinOp::And,
            left: Box::new(earlier),
            right: Box::new(condition),
        },
    }
}

/// Adds `condition` to that of the step that `source` is, the first of a `->`.
/// Gives it back where the source takes none.
pub fn and_of_the_source(source: &mut StreamSource, condition: Expr) -> Result<(), Expr> {
    let (name, alias) = match source {
        StreamSource::Ident(name) => (std::mem::take(name), None),
        StreamSource::IdentWithAlias { name, alias } => {
            (std::mem::take(name), Some(std::mem::take(alias)))
        }
        StreamSource::IdentWithFilterAndAlias { filter, .. } => {
            let own = std::mem::replace(filter, Expr::Null);
            *filter = and(Some(own), condition);
            return Ok(());
        }
        _ => return Err(condition),
    };
    *source = StreamSource::IdentWithFilterAndAlias {
        name,
        filter: condition,
        alias,
    };
    Ok(())
}

fn field_of(alias: &str, field: &str) -> Expr {
    Expr::Member {
        expr: Box::new(Expr::Ident(alias.to_string())),
        member: field.to_string(),
    }
}

/// The entry `name` of what `of` gives.
fn entry_of(of: Expr, name: &str) -> Expr {
    Expr::Index {
        expr: Box::new(of),
        index: Box::new(Expr::Str(name.into())),
    }
}

/// `alias.x` in `e` made `last(alias).x`.
fn read_the_last(e: &mut Expr, alias: &str) {
    match e {
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } if matches!(&**expr, Expr::Ident(name) if name == alias) =>
        {
            **expr = call("last", vec![(**expr).clone()]);
        }
        e => e.each_child_mut(&mut |child| read_the_last(child, alias)),
    }
}

/// The event at hand in `e` by its type, and one of the match that it is by the
/// name it has there, as the `where` of a step names them.
fn name_the_event(e: &mut Expr, event_type: &str) {
    match e {
        Expr::Member { expr, member } if matches!(&**expr, Expr::Ident(name) if name.is_empty()) => {
            let name = match std::mem::take(member) {
                whole if whole.is_empty() => event_type.to_string(),
                name => name,
            };
            *e = Expr::Ident(name);
        }
        e => e.each_child_mut(&mut |child| name_the_event(child, event_type)),
    }
}

/// `e` as a program writes it, but for the names that no program can write.
fn to_copy(e: &Expr) -> Option<String> {
    Some(render(e)).filter(|text| !text.contains('\''))
}

/// How long after the event taken as `start` the event at hand comes, in
/// milliseconds ([`DURATION_SINCE`]).
fn since(start: &str) -> Expr {
    call(DURATION_SINCE, vec![field_of(start, "timestamp")])
}

fn call(function: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        func: Box::new(Expr::Ident(function.to_string())),
        args: args.into_iter().map(Arg::Positional).collect(),
    }
}

/// `alias.f` in `e` made `f`, the field of the event, and `alias` alone the event
/// at hand.
///
/// Not where a lambda parameter or a block's `let` takes the alias's name:
/// there `alias` names it. One that takes the name of a field read through
/// the alias (`x => a.x + x`) would take that read once it is `x`: it is
/// renamed first, with its uses, to a name no program can write.
pub fn read_alias_as_event(e: &mut Expr, alias: &str) {
    match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } if matches!(&**expr, Expr::Ident(a) if a == alias) => {
            match std::mem::take(member) {
                whole if whole.is_empty() => **expr = Expr::Ident(whole),
                field => *e = Expr::Ident(field),
            }
        }
        Expr::Lambda { params, body } => {
            if params.iter().any(|p| p == alias) {
                return;
            }
            let fields = fields_read(body, alias);
            for p in params.iter_mut().filter(|p| fields.contains(p)) {
                let fresh = unwritable(p);
                rename_free(body, p, &fresh);
                *p = fresh;
            }
            read_alias_as_event(body, alias);
        }
        Expr::Block { stmts, result } => {
            let mut fields = fields_read(result, alias);
            for (_, _, value, _) in stmts.iter() {
                fields.extend(fields_read(value, alias));
            }
            for i in 0..stmts.len() {
                // A `let`'s value reads what is bound before it.
                read_alias_as_event(&mut stmts[i].2, alias);
                let name = stmts[i].0.clone();
                if name == alias {
                    // From here on `alias` names the `let`.
                    return;
                }
                if fields.contains(&name) {
                    let fresh = unwritable(&name);
                    rename_in_tail(&mut stmts[i + 1..], result, &name, &fresh);
                    stmts[i].0 = fresh;
                }
            }
            read_alias_as_event(result, alias);
        }
        e => e.each_child_mut(&mut |child| read_alias_as_event(child, alias)),
    }
}

/// `f`, where `e` is `alias.f`.
fn member_of<'e>(e: &'e Expr, alias: Option<&str>) -> Option<&'e String> {
    let Expr::Member { expr, member } = e else {
        return None;
    };
    let of_it = matches!(&**expr, Expr::Ident(name) if Some(name.as_str()) == alias);
    of_it.then_some(member)
}

/// Whether `e` has one value for all the events of the closure `own`: a constant, what
/// the event of one of the steps `before` it holds, or a number made of those.
fn has_one_value(e: &Expr, own: Option<&str>, before: &[Step<'_>]) -> bool {
    let one = |e| has_one_value(e, own, before);
    match e.as_written() {
        Expr::Member { expr, .. } => match &**expr {
            Expr::Ident(name) => {
                let name = Some(name.as_str());
                name != own && before.iter().any(|step| step.alias == name)
            }
            inside => one(inside),
        },
        Expr::Binary {
            op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod,
            left,
            right,
        } => one(left) && one(right),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => one(expr),
        e => crate::constant::size(e).is_some(),
    }
}

/// The fields that `condition` reads of an event of the closure `alias` and that do not say
/// one thing to it of them all: those that are not `tied`.
fn read_apart(condition: &Expr, alias: &str, tied: &Tied) -> Vec<String> {
    let mut apart = Vec::new();
    condition.alias_reads_of_times(alias, &mut |field, as_a_time| {
        let field = field.filter(|field| !tied.has(field, as_a_time));
        apart.extend(field.map(str::to_string));
    });
    apart
}

/// The fields `e` reads as `alias.f`.
fn fields_read(e: &Expr, alias: &str) -> Vec<String> {
    fn read(e: &Expr, alias: &str, fields: &mut Vec<String>) {
        match e {
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } if matches!(&**expr, Expr::Ident(a) if a == alias) =>
            {
                fields.push(member.clone());
            }
            e => e.each_child(&mut |child| read(child, alias, fields)),
        }
    }
    let mut fields = Vec::new();
    read(e, alias, &mut fields);
    fields
}

/// A name for `name` that no program can write, so no field and no other
/// name takes it.
fn unwritable(name: &str) -> String {
    format!("{name}'")
}

/// `from` made `to` in the statements of a block after the `let` that
/// binds `from`, and in its result, up to a `let` that binds `from` again.
fn rename_in_tail(
    stmts: &mut [(String, Option<Type>, Expr, bool)],
    result: &mut Expr,
    from: &str,
    to: &str,
) {
    for (name, _, value, _) in stmts.iter_mut() {
        rename_free(value, from, to);
        if name.as_str() == from {
            return;
        }
    }
    rename_free(result, from, to);
}

/// The reads of the name `from` in `e` made reads of `to`: not inside a
/// lambda that binds `from` again, nor after a block's `let` that does,
/// nor the name of a function a call makes.
fn rename_free(e: &mut Expr, from: &str, to: &str) {
    match e {
        Expr::Ident(name) if name == from => *name = to.to_string(),
        Expr::Call { func, args } if matches!(**func, Expr::Ident(_)) => {
            for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                rename_free(arg, from, to);
            }
        }
        Expr::Lambda { params, .. } if params.iter().any(|p| p == from) => {}
        Expr::Block { stmts, result } => rename_in_tail(stmts, result, from, to),
        e => e.each_child_mut(&mut |child| rename_free(child, from, to)),
    }
}

/// What [`settle`] made of the `.where()`s after a pattern.
#[derive(Debug, Default)]
pub struct Settled {
    /// The named pattern that the stream reads, with the conditions of this
    /// stream, which runs it in the place of the one declared.
    pub named: Option<SasePatternExpr>,
    /// What an event of the last closure has to meet to give a match, as a step
    /// reads it, where each of its events waits for its own.
    pub gives: Option<Expr>,
    pub judged: Vec<Judged>,
    /// The fields that say one thing of all the events of that closure.
    pub tied: Tied,
}

/// The fields that say one thing of all the events of a closure.
#[derive(Debug, Clone, Default)]
pub struct Tied {
    /// Those that have one value in them.
    pub fields: Vec<String>,
    /// Those that hold one time, which each event may write in its own way.
    pub times: Vec<String>,
}

impl Tied {
    /// Whether `field` says one thing to what reads it as it came or, `as_a_time`, alone
    /// on a side of a comparison that reads the time it is declared to hold.
    pub fn has(&self, field: &str, as_a_time: bool) -> bool {
        let has = |fields: &[String]| fields.iter().any(|tied| tied == field);
        has(&self.fields) || (as_a_time && has(&self.times))
    }
}

/// What a step, or a closure, judges of the `.where()`s after its pattern.
#[derive(Debug, Clone)]
pub struct Judged {
    /// The step, by how many come before it that wait for an event of their own:
    /// all but the absences, and the operands of an `and`, which wait together.
    pub step: usize,
    pub alias: Option<String>,
    /// The condition, as the step reads it.
    pub condition: Expr,
}

/// Makes each part of the `.where()`s after a stream's pattern the condition of the step
/// that judges it.
///
/// It is [`Settled::gives`] where that step is a closure. Nothing of a stream without a
/// pattern in `ops`.
pub fn settle<'p>(
    bodies: &Bodies<'_>,
    floats: &Floats,
    filters: &Filters<'_>,
    stream: &str,
    declared: &dyn Fn(&str) -> Option<Declared<'p>>,
    source: &mut StreamSource,
    ops: &mut Vec<StreamOp>,
) -> Settled {
    let of = |name: &str| declared(name);
    let Some(pattern) = Pattern::of(bodies, floats, filters, stream, source, ops, &of) else {
        return Settled::default();
    };
    let tied = pattern.last_closure().map(|at| pattern.tied(at));
    let as_it_is = Settled {
        tied: tied.unwrap_or_default(),
        ..Settled::default()
    };
    if wheres(ops).is_empty() {
        return as_it_is;
    }
    let mut conditions: Vec<Option<Expr>> = vec![None; pattern.steps.len()];
    let mut left = Vec::new();
    for condition in pattern.conditions(ops) {
        let placed = condition.placed();
        if placed.iter().all(|(at, _)| at.is_none()) {
            continue;
        }
        let mut of_the_match = None;
        for (at, part) in placed {
            let (to, part) = match at {
                Some(at) => (&mut conditions[at], pattern.on_the_step(at, part)),
                None => (&mut of_the_match, part.clone()),
            };
            *to = Some(and(to.take(), part));
        }
        left.push((condition.op, of_the_match));
    }
    if left.is_empty() {
        return as_it_is;
    }
    let mut named = pattern.named.cloned();
    let (mut judged, mut step) = (Vec::new(), 0);
    for (its, condition) in pattern.steps.iter().zip(&conditions) {
        judged.extend(condition.clone().map(|condition| Judged {
            step,
            alias: its.alias.map(str::to_string),
            condition,
        }));
        if !matches!(its.takes, Takes::Nothing | Takes::OneOf("and")) {
            step += 1;
        }
    }
    // It says nothing of what the closure takes, as a condition of its own does.
    let gives = pattern.waited().and_then(|at| conditions[at].take());
    for (op, of_the_match) in left.into_iter().rev() {
        match of_the_match {
            Some(condition) => ops[op] = StreamOp::Where(condition),
            None => {
                ops.remove(op);
            }
        }
    }
    let mut conditions = conditions.into_iter();
    let mut steps: Vec<&mut Option<Expr>> = Vec::new();
    match (&mut named, &mut *source) {
        (Some(pattern), _) => conditions_of(pattern, &mut steps),
        (None, StreamSource::Sequence(decl)) => {
            steps.extend(decl.steps.iter_mut().map(|step| &mut step.filter));
        }
        (None, source) => {
            // Of a step that takes one event, which the source is then.
            if let Some(condition) = conditions.next().flatten() {
                let placed = and_of_the_source(source, condition);
                debug_assert!(placed.is_ok());
            }
        }
    }
    steps.extend(ops.iter_mut().filter_map(|op| match op {
        StreamOp::FollowedBy(clause) => Some(&mut clause.filter),
        _ => None,
    }));
    for (own, condition) in steps.into_iter().zip(conditions) {
        if let Some(condition) = condition {
            *own = Some(and(own.take(), condition));
        }
    }
    Settled {
        named,
        gives,
        judged,
        ..as_it_is
    }
}

/// Adds the condition of each step of `pattern`, in the order of
/// [`SasePatternExpr::items`].
fn conditions_of<'e>(pattern: &'e mut SasePatternExpr, steps: &mut Vec<&'e mut Option<Expr>>) {
    match pattern {
        SasePatternExpr::Seq(items) => steps.extend(items.iter_mut().map(|item| &mut item.filter)),
        SasePatternExpr::FollowedBy(parts)
        | SasePatternExpr::And(parts)
        | SasePatternExpr::Or(parts) => {
            for part in parts {
                conditions_of(part, steps);
            }
        }
    }
}

/// How many times each of `names` comes.
fn counted<'n>(names: impl Iterator<Item = &'n str>) -> HashMap<&'n str, usize> {
    let mut times = HashMap::new();
    for name in names {
        *times.entry(name).or_insert(0) += 1;
    }
    times
}

/// W039: a condition after a pattern that filters the match, where a run could
/// have waited for an event that meets it. The stream that reads a pattern's
/// matches from another stream, alone, filters them so too. `program` is as the
/// engine reads it, with each event that is read by its name alone.
pub(super) fn check_program(v: &mut Validator, program: &Program) {
    let (mut patterns, mut streams) = (HashMap::new(), HashMap::new());
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::PatternDecl {
                name,
                expr,
                partition_by,
                ..
            } => {
                patterns.insert(name.as_str(), (expr, partition_by.as_ref()));
            }
            Stmt::StreamDecl {
                name, source, ops, ..
            } => {
                streams.insert(name.as_str(), (source, ops.as_slice()));
            }
            _ => {}
        }
    }
    let bodies = Bodies::of(program);
    let declared = Rc::clone(&v.declared);
    let filters = Filters::of(program, &declared.floats);
    // How many times the streams read each stream, or the types of a pattern's
    // steps for the pattern, and how many have each name for their source.
    let reads = LazyCell::new(|| counted(stream_reads(program).0.into_values().flatten()));
    let sources = LazyCell::new(|| {
        counted(streams.values().filter_map(|(source, _)| match source {
            StreamSource::Ident(name) => Some(name.as_str()),
            _ => None,
        }))
    });
    let pattern = |name, (source, ops)| {
        let of = |name: &str| patterns.get(name).copied();
        let floats = &declared.floats;
        let mut pattern = Pattern::of(&bodies, floats, &filters, name, source, ops, &of)?;
        if let (Some(_), StreamSource::Ident(name)) = (pattern.named, source) {
            pattern.shared = sources.get(name.as_str()).is_some_and(|times| *times > 1);
        }
        if pattern.selection == Some(SelectionMode::Stnm) {
            let takes = |step: &&Step<'_>| step.takes != Takes::Nothing;
            let taken = pattern.steps.iter().filter(takes);
            let times = counted(taken.clone().map(|step| filters.source(step.event_type)));
            let mut starts = taken.filter(|step| !step.waited_for);
            pattern.start_is_taken = starts.any(|step| times[filters.source(step.event_type)] > 1);
        }
        Some(pattern)
    };
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name,
            source,
            ops,
            op_spans,
            ..
        } = &stmt.node
        else {
            continue;
        };
        let own = pattern(name, (source, ops));
        if let Some(own) = &own {
            let is_the_mode = |op: &StreamOp| matches!(op, StreamOp::EmissionMode(_));
            let at = ops.iter().position(is_the_mode);
            let of_the_mode = at.and_then(|at| op_spans.get(at)).copied();
            check_subsets(v, own, ops, of_the_mode.unwrap_or(stmt.span));
            check_latest(v, own, ops, op_spans, stmt.span);
        }
        let losses = own.map(|own| own.losses(ops)).unwrap_or_else(|| {
            let (name, alias, written) = match source {
                StreamSource::Ident(name) => (name, None, None),
                StreamSource::IdentWithAlias { name, alias } => (name, Some(alias), None),
                StreamSource::IdentWithFilterAndAlias {
                    name,
                    filter,
                    alias,
                } => (name, alias.as_ref(), Some(filter)),
                _ => return Vec::new(),
            };
            let stream = filters.source(name);
            let Some(&(of, above)) = streams.get(stream) else {
                return Vec::new();
            };
            let gives_its_matches = |op: &StreamOp| {
                matches!(op, StreamOp::FollowedBy(_) | StreamOp::Where(_)) || says_how_to_match(op)
            };
            let Some(pattern) = pattern(stream, (of, above)).filter(|_| {
                let once = |name: &str| reads.get(name) == Some(&1);
                above.iter().all(gives_its_matches) && once(stream) && once(name)
            }) else {
                return Vec::new();
            };
            let own = wheres(ops).into_iter().map(|(op, e, _)| (Some(op), e));
            let own = written.map(|e| (None, e)).into_iter().chain(own);
            own.flat_map(|(op, condition)| {
                let mut condition = condition.clone();
                read_alias_as_event(&mut condition, alias.unwrap_or(name));
                pattern.losses_below(op, &condition)
            })
            .collect()
        });
        for loss in losses {
            let span = loss.op.and_then(|op| op_spans.get(op)).copied();
            let span = span.unwrap_or(stmt.span);
            // A condition that is refused filters nothing.
            let said = |d: &super::Diagnostic| {
                d.span == span && (d.severity == Severity::Error || d.message == loss.message)
            };
            if !v.diagnostics.iter().any(said) {
                v.emit_with_hint(
                    Severity::Warning,
                    span,
                    FILTERS_THE_MATCH,
                    loss.message,
                    loss.hint,
                );
            }
        }
    }
}
