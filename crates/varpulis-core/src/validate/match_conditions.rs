//! Where each condition written after a pattern is judged.
//!
//! A run takes the first event that fits each of its steps, and closes with the
//! one that completes it. A condition judged on the match comes after that
//! choice: the event that meets it may be the next one, which completes
//! nothing. So a `.where()` after a pattern is split at its `and`s, and each
//! part is judged on the last step whose event it reads, as the `where` of that
//! step is: it says which event the step takes. What no step can answer filters
//! the match.
//!
//! One function says which is which (`Pattern::conditions`). The engine makes the
//! parts the conditions of their steps by it ([`settle`]), and the validator warns
//! by it of those that filter the match where a run could have waited for another
//! event (W039).

use std::cell::LazyCell;
use std::collections::{HashMap, HashSet};

use super::args::render;
use super::builtins::OVER_A_STEP;
use super::called::bound;
use super::filters::Filters;
use super::names::stream_reads;
use super::results::calls;
use super::session_reads::{is_closure, is_step_closure, Closure, Compiled};
use super::shapes::OF_A_MATCH;
use super::{Severity, Validator};
use crate::ast::{
    Arg, BinOp, EmissionMode, Expr, Program, SasePatternExpr, SelectionMode, Stmt, StreamOp,
    StreamSource,
};
use crate::constant::names;
use crate::event::every_event_has;
use crate::types::Type;

/// A condition that filters the match, where a run could have waited for an
/// event that meets it.
const FILTERS_THE_MATCH: &str = "W039";

/// The function that stands for `match_duration_ms` in the condition of a step.
///
/// Called with the time of the event that starts the run, it gives how long
/// after it the event at hand comes. No program can write its name.
pub const DURATION_SINCE: &str = "match_duration_ms'";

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
    takes: Takes,
    /// Its place in the pattern: the steps of an `and` or an `or` share one.
    rank: usize,
    /// Whether its event may come after the one that starts the run.
    waited_for: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Takes {
    One,
    /// One, as an operand of an `and` or of an `or`, which the word says.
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
    /// `t.x`, or `t_x`: a field of the last event taken as `t`.
    Field(&'e str, &'e str),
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

/// Where a part of a condition is judged.
#[derive(Debug, Clone, Copy)]
enum Place<'e> {
    /// On the step it reads last.
    Step,
    /// On the match, or on a step after those it reads. The last one that it
    /// reads may take no condition from here: it is that of a closure, or the
    /// first, which each of its events passes; it is in an `and` or an `or`, or
    /// a trend goes from it.
    Any,
    /// On the match, for what it reads there.
    Match(Found<'e>),
}

/// An operand of the `and`s of a condition written after a pattern.
#[derive(Debug, Clone, Copy)]
struct Part<'e> {
    condition: &'e Expr,
    place: Place<'e>,
    /// The step it reads last, and what reads it.
    last: Option<(usize, Found<'e>)>,
}

/// A `.where()` written after a pattern.
#[derive(Debug)]
struct Condition<'e> {
    /// Its place among the operators.
    op: usize,
    written: &'e Expr,
    parts: Vec<Part<'e>>,
    /// The operator before it that acts on each match, where one does.
    follows: Option<&'static str>,
}

impl<'e> Condition<'e> {
    /// The parts of it, each with the step that judges it: the match does where
    /// there is none. It is one part where one step judges all of it.
    fn placed(&self) -> Vec<(Option<usize>, &'e Expr)> {
        let on_a_step = |part: &Part<'_>| match (part.place, part.last) {
            (Place::Step, Some((at, _))) if self.follows.is_none() => Some(at),
            _ => None,
        };
        // A part that a later step can judge as well goes with the last of the
        // others, where the match has to judge none of them.
        let of_the_match = |part: &Part<'_>| matches!(part.place, Place::Match(_));
        let last = self.parts.iter().filter_map(on_a_step).max();
        let last = last.filter(|_| !self.parts.iter().any(of_the_match));
        let step = |part: &Part<'_>| {
            let after = |at: &usize| part.last.is_none_or(|(read, _)| read < *at);
            on_a_step(part).or_else(|| last.filter(after))
        };
        let parts = self.parts.iter();
        let placed: Vec<_> = parts.map(|part| (step(part), part.condition)).collect();
        match placed[0] {
            (first, _) if placed.iter().all(|(at, _)| *at == first) => vec![(first, self.written)],
            _ => placed,
        }
    }
}

/// The pattern of a stream, as the conditions after it read it.
#[derive(Debug)]
struct Pattern<'p> {
    steps: Vec<Step<'p>>,
    /// Whether a run gives one match, with the last event of each closure
    /// (`.longest()`): the one that the steps after the closure read.
    one_match: bool,
    selection: Option<SelectionMode>,
    key: Option<&'p str>,
    /// The named pattern that the stream reads, if it reads one.
    named: Option<&'p SasePatternExpr>,
    bodies: &'p Bodies<'p>,
}

impl<'p> Pattern<'p> {
    fn of(
        bodies: &'p Bodies<'p>,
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
                        takes: Takes::of(&compiled, closure, None),
                        rank: steps.len(),
                        waited_for: true,
                    });
                }
            }
            Compiled::Named { name, expr } => {
                named = Some(*expr);
                key = key.or(declared(name)?.1);
                of_a_pattern(expr, &compiled, None, false, &mut steps);
            }
        }
        let subsets = StreamOp::EmissionMode(EmissionMode::Subsets);
        Some(Self {
            steps,
            one_match: compiled.emits_at_end(ops) && !ops.contains(&subsets),
            selection: ops.iter().find_map(|op| match op {
                StreamOp::SelectionMode(mode) => Some(*mode),
                _ => None,
            }),
            key: key.and_then(|key| match key {
                Expr::Ident(field) | Expr::Member { member: field, .. } => Some(field.as_str()),
                _ => None,
            }),
            named,
            bodies,
        })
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

    /// What `name` stands for, alone or before a `.`.
    fn named<'e>(&self, name: &'e str) -> Read<'e> {
        if let Some((name, member)) = name.split_once('.') {
            return self.member(name, member);
        }
        if self.taken_as(name).is_some() {
            return Read::Events(name);
        }
        match name {
            _ if self.key == Some(name) => Read::Other,
            "match_duration_ms" => Read::Duration,
            "match_rate" | "timestamp" => Read::Time,
            _ if every_event_has(name) || OF_A_MATCH.contains(&name) => Read::Other,
            // `t_x`, under which the match holds `t.x`. No name is that of a
            // field of two steps (E047).
            _ => {
                let mut fields = name.match_indices('_').map(|(at, _)| name.split_at(at));
                let field = fields.find(|(alias, _)| self.taken_as(alias).is_some());
                match field.map(|(alias, field)| (alias, &field[1..])) {
                    Some((alias, field)) if !matches!(field, "" | "LEN") => {
                        Read::Field(alias, field)
                    }
                    _ => Read::Other,
                }
            }
        }
    }

    /// What `name.member` stands for: a field, or what is in one.
    fn member<'e>(&self, name: &'e str, member: &'e str) -> Read<'e> {
        match self.named(name) {
            Read::Events(_) if member == "LEN" => Read::Count,
            Read::Events(alias) => Read::Field(alias, member),
            read => read,
        }
    }

    /// Adds to `found` what `e` reads of the match, but for the names of
    /// `bound`, which the lambdas and the blocks around it bind.
    fn reads<'e>(&'e self, e: &'e Expr, bound: &mut Vec<&'e str>, found: &mut Vec<Found<'e>>) {
        let outer = bound.len();
        let name = |of: &'e Expr| match of {
            Expr::Ident(name) if !bound.contains(&name.as_str()) => Some(name.as_str()),
            _ => None,
        };
        let is_a_step = |name: &&str| self.taken_as(name).is_some();
        let by = |read| Found {
            read,
            by: e,
            inside: None,
        };
        match e {
            Expr::Ident(_) => found.extend(name(e).map(|name| by(self.named(name)))),
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member }
                if matches!(**expr, Expr::Ident(_)) =>
            {
                found.extend(name(expr).map(|name| by(self.member(name, member))));
            }
            Expr::Index { expr, index } if name(expr).as_ref().is_some_and(is_a_step) => {
                found.extend(name(expr).map(|alias| by(Read::Events(alias))));
                self.reads(index, bound, found);
            }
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
            // Each name from its `let` on.
            Expr::Block { stmts, result } => {
                for (name, _, value, _) in stmts {
                    self.reads(value, bound, found);
                    bound.push(name);
                }
                self.reads(result, bound, found);
            }
            e => e.each_child(&mut |child| self.reads(child, bound, found)),
        }
        bound.truncate(outer);
    }

    /// Where the operand `condition` of an `and` is judged. `closures`: a step
    /// after a closure reads the event of it that the match has, the last.
    fn part<'e>(&'e self, condition: &'e Expr, closures: bool) -> Part<'e> {
        let mut found = Vec::new();
        self.reads(condition, &mut Vec::new(), &mut found);
        let (mut last, mut of_the_match) = (None::<(usize, Found<'_>)>, None);
        for read in found {
            let (at, of_a_step) = match read.read {
                Read::Field(alias, _) => {
                    let at = self.taken_as(alias);
                    let closure = at.is_some_and(|at| self.steps[at].takes.is_a_closure());
                    (at, closures || !closure)
                }
                Read::Events(alias) => (self.taken_as(alias), false),
                Read::Duration => (self.ending(), self.start().is_some()),
                Read::Time => (self.ending(), false),
                Read::Count | Read::Other => (None, false),
            };
            if read.inside.is_some() || !of_a_step {
                of_the_match = of_the_match.or(Some(read));
            }
            let is_later = |at: &usize| last.is_none_or(|(last, _)| last < *at);
            last = at.filter(is_later).map(|at| (at, read)).or(last);
        }
        let place = match (of_the_match, last) {
            (Some(read), _) => Place::Match(read),
            (None, Some((at, _))) if self.takes_conditions(at) => Place::Step,
            _ => Place::Any,
        };
        Part {
            condition,
            place,
            last,
        }
    }

    /// Whether the step at `at` can take a condition written after the pattern:
    /// one event, for which a run waits, that no trend goes from.
    fn takes_conditions(&self, at: usize) -> bool {
        let step = &self.steps[at];
        step.takes == Takes::One
            && (step.waited_for || self.steps.len() == 1)
            && !self.is_before_a_trend(at)
    }

    /// Whether a trend goes from the step at `at`, or from the `and` or the `or`
    /// it is in.
    fn is_before_a_trend(&self, at: usize) -> bool {
        let rank = self.steps[at].rank;
        let mut after = self.steps[at..].iter().filter(|step| step.rank > rank);
        let next = after.find(|step| step.takes != Takes::Nothing);
        next.is_some_and(|step| step.takes == Takes::Trend)
    }

    /// Whether the step at `at` takes one event where another could have been
    /// taken: a condition on it that filters the match may lose the match of that
    /// other one.
    fn has_a_choice(&self, at: usize, filters: &Filters<'_>) -> bool {
        let step = &self.steps[at];
        if !matches!(step.takes, Takes::One | Takes::OneOf(_)) {
            return false;
        }
        if step.waited_for {
            // Under `.strict()` a run takes the next event or ends, but where a
            // closure takes what the step refuses.
            let closure = self.steps[..at]
                .iter()
                .any(|step| step.takes.is_a_closure());
            return self.selection != Some(SelectionMode::Strict) || closure;
        }
        // Each event that starts a run has its own, but for one run a trend, and
        // under `.stnm()`, where an event that a run takes starts none.
        let source = filters.source(step.event_type);
        let takes_it = |later: &Step<'_>| {
            let same = filters.source(later.event_type) == source;
            later.rank > step.rank && later.takes != Takes::Nothing && same
        };
        self.is_before_a_trend(at)
            || self.selection == Some(SelectionMode::Stnm) && self.steps.iter().any(takes_it)
    }

    /// The alias of the event that starts the run, where one step takes it, and
    /// no other step has its alias.
    fn start(&self) -> Option<&'p str> {
        let first = self.steps.first().filter(|step| step.takes == Takes::One)?;
        first.alias.filter(|alias| self.taken_as(alias) == Some(0))
    }

    /// The `.where()`s of `ops` that read the match as the pattern gives it.
    fn conditions<'e>(&'e self, ops: &'e [StreamOp]) -> Vec<Condition<'e>> {
        let ends = self.steps.last().filter(|step| step.takes == Takes::One);
        let ends = ends.and_then(|step| step.alias);
        let mut held = false;
        let conditions = wheres(ops).into_iter().map(|(op, written, follows)| {
            // Where each event of a closure has its match, a later step reads
            // the last one alone. A condition in the forms of `is_plain` goes
            // to the last step all the same, up to the first in another form.
            let reads_the_end = ends.is_some_and(|alias| written.mentions_name(alias));
            held |= reads_the_end && !self.is_plain(written);
            let closures = self.one_match || (reads_the_end && !held);
            let mut parts = Vec::new();
            each_operand(written, &mut |operand| {
                parts.push(self.part(operand, closures));
            });
            Condition {
                op,
                written,
                parts,
                follows,
            }
        });
        conditions.collect()
    }

    /// Whether `e` is written with fields of the steps, constants, operators
    /// and functions of one value.
    fn is_plain(&self, e: &Expr) -> bool {
        let is_a_field =
            |alias: &str, member: &str| self.taken_as(alias).is_some() && member != "LEN";
        let mut plain = match e {
            Expr::Ident(name) => name.split_once('.').is_some_and(|(a, f)| is_a_field(a, f)),
            Expr::Member { expr, member } => {
                return matches!(&**expr, Expr::Ident(alias) if is_a_field(alias, member));
            }
            Expr::Call { func, args } => {
                let of_values = |name: &str| {
                    OF_VALUES.contains(&name) || matches!(name, "min" | "max") && args.len() > 1
                };
                return matches!(&**func, Expr::Ident(name) if of_values(name))
                    && args
                        .iter()
                        .all(|arg| matches!(arg, Arg::Positional(e) if self.is_plain(e)));
            }
            Expr::Index { expr, .. } => matches!(**expr, Expr::Array(_) | Expr::Map(_)),
            Expr::Slice { .. }
            | Expr::OptionalMember { .. }
            | Expr::If { .. }
            | Expr::Lambda { .. }
            | Expr::Block { .. } => false,
            _ => true,
        };
        e.each_child(&mut |child| plain = plain && self.is_plain(child));
        plain
    }

    /// The condition `e` as the step at `at` reads it: the fields of its own
    /// event bare, `x` for `t.x`. For the engine (`runs`), or for a message.
    fn on_the_step(&self, at: usize, e: &Expr, runs: bool) -> Expr {
        let own = self.steps[at].alias;
        let mut e = e.clone();
        self.write_out(&mut e, own, &mut Vec::new(), runs);
        if let Some(own) = own {
            read_alias_as_event(&mut e, own);
        }
        e
    }

    /// Writes `t_x` as `t.x` in `e`, and `match_duration_ms` as a step reads it.
    /// For the engine, what a field of the step's `own` event holds, `t.x.y`, is
    /// the entry `y` of that field: `x.y`, bare, would be read of a step `x`.
    /// `bound`: the names that the lambdas and the blocks around `e` bind.
    fn write_out(&self, e: &mut Expr, own: Option<&str>, bound: &mut Vec<String>, runs: bool) {
        let outer = bound.len();
        match e {
            Expr::Call { func, args } => {
                match func.as_mut() {
                    Expr::Ident(_) => {}
                    Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                        self.write_out(expr, own, bound, runs);
                    }
                    func => self.write_out(func, own, bound, runs),
                }
                for Arg::Positional(arg) | Arg::Named(_, arg) in args {
                    self.write_out(arg, own, bound, runs);
                }
            }
            Expr::Lambda { params, body } => {
                bound.extend(params.iter().cloned());
                self.write_out(body, own, bound, runs);
            }
            Expr::Block { stmts, result } => {
                for (name, _, value, _) in stmts {
                    self.write_out(value, own, bound, runs);
                    bound.push(name.clone());
                }
                self.write_out(result, own, bound, runs);
            }
            _ => e.each_child_mut(&mut |child| self.write_out(child, own, bound, runs)),
        }
        bound.truncate(outer);
        let is_own = |of: &Expr| match of {
            Expr::Ident(name) => own == Some(name) && !bound.contains(name),
            _ => false,
        };
        let written = match &*e {
            Expr::Ident(name) if !bound.contains(name) => match self.named(name) {
                Read::Field(alias, field) => Some(field_of(alias, field)),
                Read::Duration => self.start().map(|start| since(start, runs)),
                _ => None,
            },
            Expr::Member { expr, member } | Expr::OptionalMember { expr, member } if runs => {
                match expr.as_ref() {
                    Expr::Member { expr: of, .. } | Expr::OptionalMember { expr: of, .. }
                        if is_own(of) =>
                    {
                        Some(Expr::Index {
                            expr: expr.clone(),
                            index: Box::new(Expr::Str(member.as_str().into())),
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some(written) = written {
            *e = written;
        }
    }

    /// The parts of the `.where()`s of `ops` that filter the match where a run
    /// could have waited for another event.
    fn losses(&self, ops: &[StreamOp], filters: &Filters<'_>) -> Vec<Loss> {
        let mut losses = Vec::new();
        for Condition {
            op, parts, follows, ..
        } in self.conditions(ops)
        {
            for part in parts {
                let last = part.last.filter(|(at, _)| self.has_a_choice(*at, filters));
                let Some((at, read)) = last else {
                    continue;
                };
                let (why, hint) = match (part.place, follows) {
                    (Place::Step, None) => continue,
                    (Place::Step, Some(op)) => (
                        format!("follows `{op}`, which acts on each match"),
                        format!(
                            "write the condition in that step's `where`: `{}`",
                            render(&self.on_the_step(at, part.condition, false))
                        ),
                    ),
                    _ => self.why(part, at, read),
                };
                losses.push(Loss {
                    op: Some(op),
                    message: format!("`.where()` {why}: it filters the match, {}", self.lost(at)),
                    hint,
                });
            }
        }
        losses
    }

    /// The parts of `condition` that say which event a run waits for, where a
    /// stream filters by it the matches of `stream`, which has the pattern.
    fn losses_below(
        &self,
        stream: &str,
        op: Option<usize>,
        condition: &Expr,
        filters: &Filters<'_>,
    ) -> Vec<Loss> {
        let mut losses = Vec::new();
        each_operand(condition, &mut |operand| {
            let part = self.part(operand, self.one_match);
            let last = part.last.filter(|(at, _)| self.has_a_choice(*at, filters));
            losses.extend(last.map(|(at, read)| {
                let written = render(operand);
                let lost = self.lost(at);
                let hint = match part.place {
                    Place::Step => {
                        format!("write it in `{stream}`, after its last step: `.where({written})`")
                    }
                    _ => self.why(part, at, read).1,
                };
                Loss {
                    op,
                    message: format!("`{written}` filters the matches of `{stream}`, {lost}"),
                    hint,
                }
            }));
        });
        losses
    }

    /// What a condition on the match loses of the step at `at`.
    fn lost(&self, at: usize) -> String {
        let event = self.steps[at].event_type;
        if self.is_before_a_trend(at) {
            return format!(
                "and a trend goes from one `{event}`, so another that passes the condition gives \
                 no match"
            );
        }
        format!(
            "and a run takes the first `{event}` that fits its step, so one that passes the \
             condition after one that fails it gives no match"
        )
    }

    /// Why no step judges `part`, which reads last the event of the step at `at`
    /// by `read`, and what to write.
    fn why(&self, part: Part<'_>, at: usize, read: Found<'_>) -> (String, String) {
        let step = &self.steps[at];
        let its = |field: &str| match step.alias {
            Some(alias) => format!("`{alias}.{field}`"),
            None => format!("`x.{field}`, with `{} as x`", step.event_type),
        };
        let Place::Match(found) = part.place else {
            let (why, which) = match step.takes {
                Takes::OneOf(word) => (
                    format!("the last step it reads is in an `{word}`"),
                    ", in the pattern",
                ),
                _ if self.is_before_a_trend(at) => (
                    "a trend goes from the last step it reads".to_string(),
                    ", if the trend is to go from an event that meets it",
                ),
                _ => (
                    "under `.stnm()` an event that a run takes starts none of its own".to_string(),
                    "",
                ),
            };
            return (
                format!("reads `{}`, and {why}", render(read.by)),
                format!("write the condition in that step's `where`{which}"),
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
                format!("`{alias}` takes one event: read a field of it, `{alias}.x`")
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
            _ => format!(
                "say in that step's `where` which `{}` the run waits for, where it is not the \
                 first",
                step.event_type
            ),
        };
        let why = match found.read {
            Read::Field(closure, _) => format!("each event of the closure `{closure}` has a match"),
            _ => "only the match has it".to_string(),
        };
        (format!("reads `{by}`, and {why}"), hint)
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

/// The functions of one value, whatever the event or the match.
const OF_VALUES: &[&str] = &[
    "abs",
    "sqrt",
    "floor",
    "ceil",
    "round",
    "log",
    "log10",
    "exp",
    "pow",
    "clamp",
    "len",
    "trim",
    "lower",
    "lowercase",
    "upper",
    "uppercase",
    "contains",
    "starts_with",
    "ends_with",
    "regex_match",
    "replace",
    "substring",
    "to_string",
    "to_int",
    "to_float",
    "is_null",
    "coalesce",
];

/// Adds the steps that the source of a sequence written in a stream makes.
fn of_the_source<'p>(source: &'p StreamSource, steps: &mut Vec<Step<'p>>) {
    let (event_type, alias, takes) = match source {
        StreamSource::Sequence(decl) => {
            steps.extend(decl.steps.iter().enumerate().map(|(at, step)| Step {
                event_type: &step.event_type,
                alias: Some(&step.alias),
                takes: Takes::One,
                rank: at,
                waited_for: at > 0,
            }));
            return;
        }
        StreamSource::Ident(name) => (name.as_str(), None, Takes::One),
        StreamSource::IdentWithAlias { name, alias } => (name.as_str(), Some(alias), Takes::One),
        StreamSource::IdentWithFilterAndAlias { name, alias, .. } => {
            (name.as_str(), alias.as_ref(), Takes::One)
        }
        StreamSource::AllWithAlias { name, alias } => {
            (name.as_str(), alias.as_ref(), Takes::Several)
        }
        // It starts no sequence.
        _ => ("", None, Takes::Nothing),
    };
    steps.push(Step {
        event_type,
        alias: alias.map(String::as_str),
        takes,
        rank: 0,
        waited_for: false,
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
                    takes: match absent {
                        Some(_) => Takes::Nothing,
                        None => Takes::of(compiled, closure, group.map(|(word, _)| word)),
                    },
                    rank: group.map_or(steps.len(), |(_, rank)| rank),
                    waited_for: after || at > 0,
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
        SasePatternExpr::And(operands) => (operands, "and"),
        SasePatternExpr::Or(operands) => (operands, "or"),
    };
    let rank = group.map_or(steps.len(), |(_, rank)| rank);
    for operand in operands {
        // Any operand of an `and` may come after another has started the run.
        let after = after || word == "and";
        of_a_pattern(operand, compiled, Some((word, rank)), after, steps);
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

fn field_of(alias: &str, field: &str) -> Expr {
    Expr::Member {
        expr: Box::new(Expr::Ident(alias.to_string())),
        member: field.to_string(),
    }
}

/// How long after the event taken as `start` the event at hand comes, in
/// milliseconds: as the engine reads it ([`DURATION_SINCE`]), or as a program
/// writes it.
fn since(start: &str, runs: bool) -> Expr {
    let from = field_of(start, "timestamp");
    if runs {
        Expr::Call {
            func: Box::new(Expr::Ident(DURATION_SINCE.to_string())),
            args: vec![Arg::Positional(from)],
        }
    } else {
        Expr::Binary {
            op: BinOp::Sub,
            left: Box::new(Expr::Ident("timestamp".to_string())),
            right: Box::new(from),
        }
    }
}

/// `alias.f` in `e` made `f`, the field of the event.
///
/// Not where a lambda parameter or a block's `let` takes the alias's name:
/// there `alias` names it. One that takes the name of a field read through
/// the alias (`x => a.x + x`) would take that read once it is `x`: it is
/// renamed first, with its uses, to a name no program can write.
pub fn read_alias_as_event(e: &mut Expr, alias: &str) {
    match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } if matches!(&**expr, Expr::Ident(a) if a == alias) =>
        {
            let field = std::mem::take(member);
            *e = Expr::Ident(field);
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

/// Makes each part of the `.where()`s after the pattern of a stream, in `ops`,
/// the condition of the step that judges it.
///
/// Where the stream reads a named pattern, it is given with the conditions of
/// this stream, which runs it in the place of the one declared.
pub fn settle<'p>(
    bodies: &Bodies<'_>,
    declared: &dyn Fn(&str) -> Option<Declared<'p>>,
    source: &mut StreamSource,
    ops: &mut Vec<StreamOp>,
) -> Option<SasePatternExpr> {
    if wheres(ops).is_empty() {
        return None;
    }
    let pattern = Pattern::of(bodies, source, ops, &|name| declared(name))?;
    let mut judged: Vec<Option<Expr>> = vec![None; pattern.steps.len()];
    let mut left = Vec::new();
    for condition in pattern.conditions(ops) {
        let placed = condition.placed();
        if placed.iter().all(|(at, _)| at.is_none()) {
            continue;
        }
        let mut of_the_match = None;
        for (at, part) in placed {
            let (to, part) = match at {
                Some(at) => (&mut judged[at], pattern.on_the_step(at, part, true)),
                None => (&mut of_the_match, part.clone()),
            };
            *to = Some(and(to.take(), part));
        }
        left.push((condition.op, of_the_match));
    }
    if left.is_empty() {
        return None;
    }
    let mut named = pattern.named.cloned();
    for (op, of_the_match) in left.into_iter().rev() {
        match of_the_match {
            Some(condition) => ops[op] = StreamOp::Where(condition),
            None => {
                ops.remove(op);
            }
        }
    }
    // The conditions of the steps, from the last: the source of a `->`, which
    // starts the run, takes none of these.
    let mut steps: Vec<&mut Option<Expr>> = Vec::new();
    match (&mut named, source) {
        (Some(pattern), _) => conditions_of(pattern, &mut steps),
        (None, StreamSource::Sequence(decl)) => {
            steps.extend(decl.steps.iter_mut().map(|step| &mut step.filter));
        }
        (None, _) => {}
    }
    steps.extend(ops.iter_mut().filter_map(|op| match op {
        StreamOp::FollowedBy(clause) => Some(&mut clause.filter),
        _ => None,
    }));
    for (own, condition) in steps.into_iter().rev().zip(judged.into_iter().rev()) {
        if let Some(condition) = condition {
            *own = Some(and(own.take(), condition));
        }
    }
    named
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

/// W039: a condition after a pattern that filters the match, where a run could
/// have waited for an event that meets it. The stream that reads a pattern's
/// matches from another stream, alone, filters them so too.
pub(super) fn check_program(v: &mut Validator, program: &Program, filters: &Filters<'_>) {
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
    let pattern = |(source, ops)| Pattern::of(&bodies, source, ops, &|n| patterns.get(n).copied());
    let reads = LazyCell::new(|| stream_reads(program).0);
    let read_once = |name: &str| {
        let names = reads.values().flatten();
        names.filter(|read| **read == name).count() == 1
    };
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            source,
            ops,
            op_spans,
            ..
        } = &stmt.node
        else {
            continue;
        };
        let losses = pattern((source, ops)).map(|own| own.losses(ops, filters));
        let losses = losses.unwrap_or_else(|| {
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
            let Some(pattern) = pattern((of, above)).filter(|_| {
                above.iter().all(gives_its_matches) && read_once(stream) && read_once(name)
            }) else {
                return Vec::new();
            };
            let own = wheres(ops).into_iter().map(|(op, e, _)| (Some(op), e));
            let own = written.map(|e| (None, e)).into_iter().chain(own);
            own.flat_map(|(op, condition)| {
                let mut condition = condition.clone();
                if let Some(alias) = alias {
                    read_alias_as_event(&mut condition, alias);
                }
                pattern.losses_below(stream, op, &condition, filters)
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
