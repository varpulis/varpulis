//! The names a program reads: the aliases in a step's `where`, the named
//! patterns, and the streams that read each other.
//!
//! Each of these loaded and never fired, or stopped on its way:
//! - a step's `where`, a `.not()` clause or an operator after the steps
//!   that reads an alias it cannot have, which never passes (one that may
//!   be a field the event carries is warned about);
//! - a named pattern read as a step, with an alias or beside other
//!   sources, which was taken as an event type that never comes, and a
//!   sequence whose first step is a `merge()`, a `join()`, a timer or a
//!   connector's stream, which the sequence compiler dropped;
//! - streams that read each other in a circle, whose events went round
//!   until a depth cap of ten dropped them, and dropped the events of any
//!   chain longer than ten with them;
//! - a name declared as a stream and as a pattern, which a reader took for
//!   the one or the other.
//!
//! They are refused here; the load runs this validator first.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::rc::Rc;

use super::args::render;
use super::at_load::source_names;
use super::filters::Filters;
use super::results::{stream_results, stream_results_in_full, Results};
use super::shapes::{self, Item, Naming};
use super::until::ends;
use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    Arg, BinOp, Expr, KleeneOp, Program, SasePatternExpr, SasePatternItem, SelectItem, Stmt,
    StreamOp, StreamSource, UntilClause,
};
use crate::event::{every_event_has, TYPE_KEY};
use crate::span::Span;
use crate::types::Type;

/// A step's `where`, a `.not()` clause or an operator after the steps reads
/// an alias it cannot have.
pub(super) const UNBOUND_ALIAS: &str = "E039";
/// A name read as `z.k` that is neither an alias nor a field its declared
/// event lists (as `check_expr_field_refs` warns for `alias.field`).
const UNDECLARED_FIELD: &str = "W034";
/// A source read as a step where it cannot be one: a named pattern other
/// than as the whole source of a stream, or a `merge()`, a `join()`, a
/// timer or a connector's stream before a `->`.
const SOURCE_AS_STEP: &str = "E041";
/// Streams that read each other in a circle.
const STREAM_CIRCLE: &str = "E042";
/// A type that a stream is declared with and that nothing reads.
const UNREAD_TYPE: &str = "W019";
/// A type the results of a stream carry in place of its name (`.emit as
/// T`, or an `emit` in a function its `.process()` calls) where its events
/// cannot be told apart, or such a stream read by its name.
const TYPED_EMIT: &str = "E043";
/// A name declared as a stream and as a pattern.
const STREAM_AND_PATTERN: &str = "E044";
/// `first(b.x)` or `last(b.x)` on a step's alias `b`: it has no value,
/// where `first(b).x` reads the field of the first event `b` took.
const FIELD_OF_FIRST: &str = "E046";
/// Two aliases of one pattern, one the other followed by `_` (`a` and
/// `a_b`): the match holds `a.b_x` and `a_b.x` under one name.
const ALIASES_COLLIDE: &str = "E047";
/// The alias `match`, whose fields may have the names of the numbers of the
/// match itself.
const ALIAS_OF_THE_MATCH: &str = "W047";
/// An alias that a later step takes again.
const ALIAS_AGAIN: &str = "W036";
/// One alias for two closures.
const TWO_CLOSURES: &str = "E057";
/// The type of the event of a step is compared with one it never has.
const NEVER_ITS_TYPE: &str = "W065";

/// One step of a sequence, or a `.not()` clause, in the order written.
struct Step<'a> {
    event_type: &'a str,
    alias: Option<&'a str>,
    /// A closure (`all B as b`) reads its own alias: the last event it took.
    closure: bool,
    /// A `.not()` clause, or a negated item of a pattern: it cancels runs,
    /// and binds nothing. So does the event that ends a closure.
    negated: bool,
    /// The event that ends the closure before it, `until C`.
    until: bool,
    /// The step whose event ends the match: its alias is bound only as the
    /// run ends, so a `.not()` clause, which cancels a run in flight, never
    /// reads it. A closure keeps the run open after its first event, and so
    /// does an absence after the last step; each branch of a final `or` ends
    /// it. Set for the steps of a stream only.
    ends_run: bool,
    beside: Beside,
    filter: Option<&'a Expr>,
    /// Each `.where()` written after the step and before the next `->`,
    /// with its span: the load makes it the step's condition.
    moved: Vec<(&'a Expr, Span)>,
    span: Span,
}

impl<'a> Step<'a> {
    /// The event that ends the closure of a step, right after it, for what its condition reads:
    /// the steps before, and the last event of the closure.
    fn end(end: &'a UntilClause, beside: Beside, span: Span) -> Self {
        Self {
            event_type: &end.event_type,
            alias: None,
            closure: false,
            negated: true,
            until: true,
            ends_run: false,
            beside,
            filter: end.filter.as_ref(),
            moved: Vec::new(),
            span,
        }
    }

    /// Whether the step binds `name` for what reads it.
    fn binds(&self, name: &str) -> bool {
        !self.negated && self.alias == Some(name)
    }

    /// The step as a message names it.
    fn label(&self) -> String {
        if self.until {
            format!("`until {}`", self.event_type)
        } else if self.negated {
            format!("`.not({})`", self.event_type)
        } else {
            format!("step '{}'", self.event_type)
        }
    }
}

/// The places of the steps in the other operands of each `and` and each `or` that a
/// step is in: none of them comes before it, nor after.
pub(super) type Beside = Rc<[Range<usize>]>;

/// A step of a pattern by what says which events a name is in a condition of the
/// pattern ([`events_named`]).
#[derive(Clone, Copy)]
pub(super) struct Written<'s> {
    /// The type or the stream that it is written with.
    pub(super) event_type: &'s str,
    pub(super) alias: Option<&'s str>,
    pub(super) closure: bool,
    pub(super) negated: bool,
    /// Whether it ends the closure before it: the steps after it have taken no event yet.
    pub(super) until: bool,
    pub(super) ends_run: bool,
    pub(super) beside: &'s [Range<usize>],
}

impl<'s> From<&'s Step<'_>> for Written<'s> {
    fn from(step: &'s Step<'_>) -> Self {
        Self {
            event_type: step.event_type,
            alias: step.alias,
            closure: step.closure,
            negated: step.negated,
            until: step.until,
            ends_run: step.ends_run,
            beside: &step.beside,
        }
    }
}

/// The events that the name of a type or of a stream is, before a dot, in the
/// condition of a step. Where they are several, the name is refused ([`super::given`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Named {
    /// The event that the step judges.
    pub(super) judged: bool,
    /// The last one that the step has taken, a closure.
    pub(super) last: bool,
    /// The event of another step, by its place.
    pub(super) other: Option<usize>,
}

impl Named {
    /// Whether it is the event judged and another one.
    pub(super) const fn is_of_several(self) -> bool {
        self.judged && (self.last || self.other.is_some())
    }
}

/// Which events `name` is, before a dot, in the condition of the step at `at` of
/// `steps`, whose event has the type `source` and `declares` some fields.
///
/// The event judged has the name that its step is written with, a type or a
/// stream, and the type at the source of a stream that only filters. Another event
/// that the condition can read has the name that its own step is written with: that
/// of a step before, which comes in a row with this one, and in a closure the last
/// one that it took. For a `.not()`, each step of the pattern counts. The event that ends a
/// closure comes right after it.
///
/// The alias of another step comes before all of them, and so does that of a
/// closure, which is the last event that it took. Two operands may share an alias,
/// and each has it for its own event. A field that the event declares comes before
/// them too, but for the name of the event's own type, by which its fields are read
/// first.
pub(super) fn events_named<'s, S>(
    steps: &'s [S],
    at: usize,
    source: &str,
    declares: impl Fn(&str) -> bool,
    name: &str,
) -> Named
where
    Written<'s>: From<&'s S>,
{
    let step = |i: usize| Written::from(&steps[i]);
    let judged = step(at);
    let is_beside = |i: &usize| judged.beside.iter().any(|operand| operand.contains(i));
    let is_an_alias = |i: usize| {
        let step = step(i);
        let is_its_own = i == at || (judged.alias == Some(name) && is_beside(&i));
        step.alias == Some(name) && !step.negated && (step.closure || !is_its_own)
    };
    let is_declared = declares(name);
    if (0..steps.len()).any(is_an_alias) || (is_declared && name != source) {
        return Named::default();
    }
    let has_the_name = |i: &usize| {
        let step = step(*i);
        *i != at && !step.negated && step.event_type == name && !is_declared
    };
    // A step that a `.not()` cannot read, for it ends the match or comes later, is
    // the last to be named in a hint.
    let is_read = |i: &usize| !(judged.negated && step(*i).ends_run);
    let before = || (0..at).rev().filter(|i| has_the_name(i) && !is_beside(i));
    let of_any = judged.negated && !judged.until;
    let any = || (0..steps.len()).find(|i| of_any && has_the_name(i));
    Named {
        judged: judged.event_type == name || source == name,
        last: judged.closure && judged.event_type == name && !is_declared,
        other: before().find(is_read).or_else(any),
    }
}

/// The steps of a stream, and what the operators after the last step read:
/// (operator, expression, span).
#[derive(Default)]
struct Sequence<'a> {
    steps: Vec<Step<'a>>,
    after: Vec<(&'static str, &'a Expr, Span)>,
    /// Those of `after` that read an event whose names the checker knows
    /// ([`super::given`]): the match, or what a `.select()` made of it, and
    /// not an event that a function or an enrichment gave fields to.
    names_known: Vec<bool>,
    /// What the last operator before gave each of `after` its names, where one
    /// did: a field may have the name of a type.
    given: Vec<Rc<[Item<'a>]>>,
    /// The expressions after the last step that read the match event,
    /// where a bare name is one of its fields: up to the operator that
    /// makes another event of it (`.emit()`, `.aggregate()`, `.select()`,
    /// its own expressions included) or adds fields to it (`.enrich()`,
    /// `.process()`...), up to a `.forecast()`, which is refused (E090),
    /// and not `.partition_by()`, which reads each incoming event.
    reads_match: Vec<(&'static str, &'a Expr, Span)>,
}

/// The steps of a stream with a sequence, its source first, or of the
/// named pattern it reads, with its `.not()` clauses where they are
/// written. Empty for a stream with neither.
fn stream_steps<'a>(
    program: &'a Program,
    source: &'a StreamSource,
    ops: &'a [StreamOp],
    op_spans: &[Span],
    span: Span,
) -> Sequence<'a> {
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    let has_arrow = last_arrow.is_some();
    let mut steps = Vec::new();
    // Each step written inline may end the match, unless it is a closure;
    // only the last one does, which the end of this function settles.
    let step = |event_type, alias, closure, filter| Step {
        event_type,
        alias,
        closure,
        negated: false,
        until: false,
        ends_run: !closure,
        beside: Rc::from([]),
        filter,
        moved: Vec::new(),
        span,
    };
    let mut reads_pattern = false;
    match source {
        StreamSource::Ident(name) if has_arrow => steps.push(step(name, None, false, None)),
        StreamSource::Ident(name) => {
            // A stream that reads a named pattern reads its aliases. The
            // pattern's own conditions are checked with its declaration.
            if let Some(expr) = pattern_expr(program, name) {
                reads_pattern = true;
                let ending = ending_items(expr);
                for item in expr.items() {
                    let closure = matches!(item.kleene, Some(KleeneOp::Plus | KleeneOp::Star));
                    steps.push(Step {
                        negated: item.event_type.starts_with('!'),
                        ends_run: ending.iter().any(|e| std::ptr::eq(*e, item)),
                        ..step(
                            item.event_type.trim_start_matches('!'),
                            item.alias.as_deref(),
                            closure,
                            None,
                        )
                    });
                    steps.extend(item.until.as_deref().map(|end| Step {
                        filter: None,
                        ..Step::end(end, Rc::from([]), span)
                    }));
                }
            }
        }
        StreamSource::IdentWithAlias { name, alias } if has_arrow => {
            steps.push(step(name, Some(alias), false, None));
        }
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } if has_arrow => steps.push(step(name, alias.as_deref(), false, Some(filter))),
        StreamSource::AllWithAlias {
            name, alias, until, ..
        } => {
            steps.push(step(name, alias.as_deref(), true, None));
            let end = until.as_deref();
            steps.extend(end.map(|end| Step::end(end, Rc::from([]), span)));
        }
        StreamSource::Sequence(decl) => {
            for s in &decl.steps {
                steps.push(step(
                    &s.event_type,
                    Some(&s.alias),
                    false,
                    s.filter.as_ref(),
                ));
            }
        }
        _ => {}
    }
    if steps.is_empty() && !has_arrow {
        return Sequence::default();
    }
    let mut after = Vec::new();
    let mut names_known = Vec::new();
    let mut given = Vec::new();
    let mut last_given: Rc<[Item<'_>]> = Rc::from([]);
    let mut reads_match = Vec::new();
    let mut is_match = true;
    let mut known = true;
    for (i, op) in ops.iter().enumerate() {
        let at = op_spans.get(i).copied().unwrap_or(span);
        match op {
            StreamOp::FollowedBy(clause) => {
                steps.push(Step {
                    span: at,
                    ends_run: !(clause.match_all || clause.monotonic.is_some()),
                    ..step(
                        &clause.event_type,
                        clause.alias.as_deref(),
                        clause.match_all,
                        clause.filter.as_ref(),
                    )
                });
                let end = clause.until.as_deref();
                steps.extend(end.map(|end| Step::end(end, Rc::from([]), at)));
            }
            StreamOp::Not(clause) => steps.push(Step {
                negated: true,
                ends_run: false,
                span: at,
                ..step(
                    &clause.event_type,
                    clause.alias.as_deref(),
                    false,
                    clause.filter.as_ref(),
                )
            }),
            StreamOp::Where(condition) if last_arrow.is_some_and(|last| i < last) => {
                if let Some(s) = steps.iter_mut().rev().find(|s| !s.negated) {
                    s.moved.push((condition, at));
                }
            }
            _ if last_arrow.is_none_or(|last| i > last) => {
                let naming = shapes::naming(op);
                if matches!(naming, Naming::Adds | Naming::Unknown)
                    || matches!(op, StreamOp::Pattern(_))
                {
                    is_match = false;
                }
                if let Some((name, exprs)) = op_exprs(op) {
                    if is_match && !matches!(op, StreamOp::PartitionBy(_)) {
                        reads_match.extend(exprs.iter().map(|e| (name, *e, at)));
                    }
                    after.extend(exprs.into_iter().map(|e| (name, e, at)));
                    // The key of a pattern is read on each step's event.
                    let of_a_step = matches!(op, StreamOp::PartitionBy(_));
                    names_known.resize(after.len(), known && !of_a_step);
                    given.resize(after.len(), Rc::clone(&last_given));
                }
                if naming == Naming::Gives {
                    last_given = shapes::items(op);
                }
                if naming == Naming::Gives || matches!(op, StreamOp::Emit { .. }) {
                    is_match = false;
                }
                known = match naming {
                    Naming::Gives => true,
                    Naming::Adds | Naming::Unknown => false,
                    Naming::Keeps => known,
                };
            }
            _ => {}
        }
    }
    if !reads_pattern {
        let last = steps.iter().rposition(|s| !s.negated);
        for (j, s) in steps.iter_mut().enumerate() {
            s.ends_run &= Some(j) == last;
        }
    }
    Sequence {
        steps,
        after,
        names_known,
        given,
        reads_match,
    }
}

/// The items of a pattern whose event ends a run: the last step of a
/// sequence, unless it is a closure or an absence follows it, and each
/// branch of an `or` that ends the pattern. An `and` ends with whichever
/// operand comes last, so a run may be in flight after each of them.
pub(super) fn ending_items(expr: &SasePatternExpr) -> Vec<&SasePatternItem> {
    match expr {
        SasePatternExpr::Seq(items) => items
            .last()
            .filter(|i| !i.event_type.starts_with('!') && i.kleene.is_none())
            .into_iter()
            .collect(),
        SasePatternExpr::FollowedBy(parts) => parts.last().map(ending_items).unwrap_or_default(),
        SasePatternExpr::Or(parts) => parts.iter().flat_map(ending_items).collect(),
        SasePatternExpr::And(_) => Vec::new(),
    }
}

/// The steps that an item of a pattern makes: itself, and the event that ends its closure.
pub(super) fn steps_of(item: &SasePatternItem) -> usize {
    1 + usize::from(item.until.is_some())
}

/// For each item of `pattern`, in order, what is written [beside](Beside) it, by the places
/// of the steps. `steps_of`: how many steps an item makes.
pub(super) fn beside_each(
    pattern: &SasePatternExpr,
    steps_of: fn(&SasePatternItem) -> usize,
) -> Vec<Beside> {
    struct Walk {
        steps_of: fn(&SasePatternItem) -> usize,
        /// The place of the step at hand.
        at: usize,
        beside: Vec<Range<usize>>,
        each: Vec<Beside>,
    }
    impl Walk {
        fn steps(&self, pattern: &SasePatternExpr) -> usize {
            pattern.items().into_iter().map(self.steps_of).sum()
        }

        fn walk(&mut self, pattern: &SasePatternExpr) {
            match pattern {
                SasePatternExpr::Seq(items) => {
                    for item in items {
                        self.each.push(Rc::from(self.beside.as_slice()));
                        self.at += (self.steps_of)(item);
                    }
                }
                SasePatternExpr::FollowedBy(parts) => {
                    for part in parts {
                        self.walk(part);
                    }
                }
                SasePatternExpr::And(parts) | SasePatternExpr::Or(parts) => {
                    let first = self.at;
                    let last = first + self.steps(pattern);
                    for part in parts {
                        let after = self.at + self.steps(part);
                        self.beside.extend([first..self.at, after..last]);
                        self.walk(part);
                        self.beside.truncate(self.beside.len() - 2);
                    }
                }
            }
        }
    }
    let mut walk = Walk {
        steps_of,
        at: 0,
        beside: Vec::new(),
        each: Vec::new(),
    };
    walk.walk(pattern);
    walk.each
}

/// The declaration of pattern `name`.
fn pattern_expr<'a>(program: &'a Program, name: &str) -> Option<&'a SasePatternExpr> {
    program.statements.iter().find_map(|s| match &s.node {
        Stmt::PatternDecl { name: n, expr, .. } if n == name => Some(expr),
        _ => None,
    })
}

/// The expressions an operator after the steps reads, with its name for a
/// message.
pub(super) fn op_exprs(op: &StreamOp) -> Option<(&'static str, Vec<&Expr>)> {
    Some(match op {
        StreamOp::Where(e) => (".where()", vec![e]),
        StreamOp::Having(e) => (".having()", vec![e]),
        StreamOp::PartitionBy(e) => (".partition_by()", vec![e]),
        StreamOp::Distinct(Some(e)) => (".distinct()", vec![e]),
        StreamOp::Select(items) => (
            ".select()",
            items
                .iter()
                .filter_map(|item| match item {
                    SelectItem::Alias(_, e) => Some(e),
                    SelectItem::Field(_) => None,
                })
                .collect(),
        ),
        StreamOp::Emit { fields, .. } => (".emit()", fields.iter().map(|f| &f.value).collect()),
        StreamOp::Aggregate(items) => (".aggregate()", items.iter().map(|i| &i.expr).collect()),
        StreamOp::OrderBy(items) => (".order_by()", items.iter().map(|i| &i.expr).collect()),
        StreamOp::Print(exprs) => (".print()", exprs.iter().collect()),
        StreamOp::Log(args) => (".log()", args.iter().map(|a| &a.value).collect()),
        StreamOp::To { .. } => (".to()", op.expressions()),
        StreamOp::TrendAggregate(items) => (
            ".trend_aggregate()",
            items.iter().filter_map(|i| i.arg.as_ref()).collect(),
        ),
        _ => return None,
    })
}

/// The names whose member `expr` reads, `z` in `z.k`, but for the
/// parameters of its lambdas and the names its blocks declare.
pub(super) fn member_roots<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) {
    fn roots<'a>(expr: &'a Expr, bound: &mut Vec<&'a str>, out: &mut Vec<&'a str>) {
        let outer = bound.len();
        match expr {
            Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => {
                if let Expr::Ident(root) = expr.as_ref() {
                    if !bound.contains(&root.as_str()) {
                        out.push(root);
                    }
                }
            }
            Expr::Lambda { params, .. } => bound.extend(params.iter().map(String::as_str)),
            Expr::Block { stmts, .. } => bound.extend(stmts.iter().map(|(name, ..)| &**name)),
            _ => {}
        }
        expr.each_child(&mut |child| roots(child, bound, out));
        bound.truncate(outer);
    }
    roots(expr, &mut Vec::new(), out);
}

/// The calls `first(z.k)` and `last(z.k)` in `expr`, as (function, `z`,
/// `k`), outside lambdas.
fn firsts_of_fields<'a>(expr: &'a Expr, out: &mut Vec<(&'a str, &'a str, &'a str)>) {
    match expr {
        Expr::Call { func, args } => {
            if let (Expr::Ident(name), [Arg::Positional(Expr::Member { expr: of, member })]) =
                (func.as_ref(), args.as_slice())
            {
                if let (true, Expr::Ident(alias)) =
                    (matches!(name.as_str(), "first" | "last"), of.as_ref())
                {
                    out.push((name, alias, member));
                }
            }
            firsts_of_fields(func, out);
            for arg in args {
                let (Arg::Positional(e) | Arg::Named(_, e)) = arg;
                firsts_of_fields(e, out);
            }
        }
        Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. }
        | Expr::Unary { expr, .. } => {
            firsts_of_fields(expr, out);
        }
        Expr::Binary { left, right, .. } => {
            firsts_of_fields(left, out);
            firsts_of_fields(right, out);
        }
        Expr::Index { expr, index } => {
            firsts_of_fields(expr, out);
            firsts_of_fields(index, out);
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            firsts_of_fields(cond, out);
            firsts_of_fields(then_branch, out);
            firsts_of_fields(else_branch, out);
        }
        Expr::Coalesce { expr, default } => {
            firsts_of_fields(expr, out);
            firsts_of_fields(default, out);
        }
        Expr::Array(items) => items.iter().for_each(|e| firsts_of_fields(e, out)),
        Expr::Map(entries) => entries.iter().for_each(|(_, e)| firsts_of_fields(e, out)),
        _ => {}
    }
}

/// `first(b.x)` and `last(b.x)` on a step's alias `b`, a closure's
/// included, take an element of the list that `x` holds, and an `x` declared
/// as no list has none: `first(b).x` reads the field of an event (E046). They
/// are refused rather than read as
/// `first(b).x`, since `first(x)` over a window skips the events whose `x`
/// is null, and the two would not mean the same. Read where the operators
/// after the last step read the match, outside `.aggregate()` and
/// `.having()`, whose `first(x)` is the window's.
fn check_first_of_field(v: &mut Validator, sequence: &Sequence<'_>) {
    let aliases = names_of(&sequence.steps);
    if aliases.is_empty() {
        return;
    }
    for &(op, expr, span) in &sequence.reads_match {
        if matches!(op, ".aggregate()" | ".having()") {
            continue;
        }
        let mut calls = Vec::new();
        firsts_of_fields(expr, &mut calls);
        for (func, alias, field) in calls {
            if !aliases.contains(&alias) {
                continue;
            }
            // An `x` that nothing declares is looked at with the call.
            let mut steps = sequence.steps.iter().filter(|step| step.binds(alias));
            let field_of = |step: &Step<'_>| v.declared.field(step.event_type, field);
            let is_no_list = |step| field_of(step).map(|ty| !shapes::may_be_a_list(ty));
            if !steps.all(|step| is_no_list(step) == Some(true)) {
                continue;
            }
            v.emit_with_hint(
                Severity::Error,
                span,
                FIELD_OF_FIRST,
                format!(
                    "`{op}` after the last step reads `{func}({alias}.{field})`, which has no \
                     value: `{func}()` takes an event of `{alias}`, not one of its fields"
                ),
                format!("read the field of that event: `{func}({alias}).{field}`"),
            );
        }
    }
}

/// The names `expr` reads a member of, each once, in order.
fn sorted_roots(expr: &Expr) -> Vec<&str> {
    let mut roots = Vec::new();
    member_roots(expr, &mut roots);
    roots.sort_unstable();
    roots.dedup();
    roots
}

/// The conditions of each step: its `where`, and each `.where()` written
/// after it and before the next `->`.
fn check_steps(v: &mut Validator, filters: &Filters<'_>, steps: &[Step<'_>]) {
    for (i, step) in steps.iter().enumerate() {
        if let Some(filter) = step.filter {
            check_condition(v, filters, steps, i, filter, step.span, false);
        }
        for &(condition, at) in &step.moved {
            check_condition(v, filters, steps, i, condition, at, true);
        }
    }
}

/// Whether `root.k` in a condition of step `i` reads the event a step took
/// under the alias `root`: an earlier step's, but for a `.not()` clause the
/// step's that ends the match, or its own in a closure.
fn reads_alias(steps: &[Step<'_>], i: usize, root: &str) -> bool {
    let step = &steps[i];
    steps[..i]
        .iter()
        .any(|s| s.binds(root) && !(step.negated && s.ends_run))
        || (step.closure && step.alias == Some(root))
}

/// [`events_named`] of `root` in the condition of step `i`.
fn named(v: &Validator, filters: &Filters<'_>, steps: &[Step<'_>], i: usize, root: &str) -> Named {
    let source = filters.source(steps[i].event_type);
    let declares = |field: &str| v.declared.field(source, field).is_some();
    events_named(steps, i, source, declares, root)
}

/// The aliases of a stream's sequence, or of the named pattern it reads,
/// each the name of a step's event. Empty for a stream with neither.
pub(super) fn step_names<'a>(
    program: &'a Program,
    source: &'a StreamSource,
    ops: &'a [StreamOp],
) -> Vec<&'a str> {
    names_of(&stream_steps(program, source, ops, &[], Span::default()).steps)
}

/// The aliases `steps` bind.
fn names_of<'a>(steps: &[Step<'a>]) -> Vec<&'a str> {
    steps
        .iter()
        .filter(|s| !s.negated)
        .filter_map(|s| s.alias)
        .collect()
}

/// The aliases of a stream's sequence, or of the named pattern it reads,
/// that name a step's event and nothing else in the conditions of the steps.
///
/// `alias.k` in a condition has then no value while the step has taken no
/// event, whatever the event at hand carries: an object of that name, or a
/// field `alias.k`. Left out is an alias that a condition reads where no step
/// has bound it yet: `check` takes it there for a field of the event at hand,
/// which declares it, and refuses it otherwise (E039).
#[doc(hidden)]
pub fn step_aliases<'a>(
    program: &'a Program,
    source: &'a StreamSource,
    ops: &'a [StreamOp],
) -> Vec<&'a str> {
    let inline = stream_steps(program, source, ops, &[], Span::default());
    let mut aliases = names_of(&inline.steps);
    if aliases.is_empty() {
        return aliases;
    }
    let mut fields = roots_read_as_fields(&inline.steps);
    // The conditions of a named pattern are in its declaration.
    if let StreamSource::Ident(name) = source {
        if let Some(steps) =
            pattern_expr(program, name).and_then(|e| pattern_steps(e, Span::default()))
        {
            fields.extend(roots_read_as_fields(&steps));
        }
    }
    aliases.retain(|alias| !fields.contains(alias));
    aliases
}

/// The names that stand for an event in the stream that reads `source` through
/// `ops`: the types and the streams it reads, its branches, and their aliases.
///
/// Where a constant of the program has such a name, the name is the event's:
/// the parser leaves it, and the checker reads it so.
#[doc(hidden)]
pub fn of_the_events<'a>(source: &'a StreamSource, ops: &'a [StreamOp]) -> BTreeSet<&'a str> {
    let mut names = BTreeSet::new();
    match source {
        StreamSource::Ident(name) => {
            names.insert(name.as_str());
        }
        StreamSource::IdentWithAlias { name, alias } => {
            names.extend([name.as_str(), alias]);
        }
        StreamSource::IdentWithFilterAndAlias { name, alias, .. }
        | StreamSource::AllWithAlias { name, alias, .. } => {
            names.insert(name);
            names.extend(alias.as_deref());
        }
        StreamSource::Sequence(decl) => {
            for step in &decl.steps {
                names.extend([step.alias.as_str(), &step.event_type]);
            }
        }
        // A branch and a joined stream are read by their names
        // (`A.symbol == B.symbol`).
        StreamSource::Merge(branches) => {
            for branch in branches {
                names.extend([branch.name.as_str(), &branch.source]);
            }
        }
        StreamSource::Join(clauses) => {
            for clause in clauses {
                names.extend([clause.name.as_str(), &clause.source]);
            }
        }
        StreamSource::FromConnector { .. } | StreamSource::Timer(_) => {}
    }
    for op in ops {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            names.insert(&clause.event_type);
            names.extend(clause.alias.as_deref());
        }
    }
    names.extend(ends(source, ops).map(|(end, _)| end.event_type.as_str()));
    names
}

/// The names that stand for an event in a named pattern ([`of_the_events`]):
/// each step binds its type and its alias for the whole pattern, whichever
/// `and` or `or` it sits in.
#[doc(hidden)]
pub fn of_the_steps(pattern: &SasePatternExpr) -> BTreeSet<&str> {
    let items = pattern.items().into_iter();
    items
        .flat_map(|item| {
            let end = item.until.as_ref().map(|end| end.event_type.as_str());
            [Some(item.event_type.as_str()), item.alias.as_deref(), end]
        })
        .flatten()
        .collect()
}

/// The names a condition of `steps` reads a member of where no step has
/// taken an event under them.
fn roots_read_as_fields<'a>(steps: &[Step<'a>]) -> Vec<&'a str> {
    let mut fields = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        let conditions = step
            .filter
            .into_iter()
            .chain(step.moved.iter().map(|&(e, _)| e));
        for condition in conditions {
            fields.extend(
                sorted_roots(condition)
                    .into_iter()
                    .filter(|root| !reads_alias(steps, i, root)),
            );
        }
    }
    fields
}

/// What a condition of step `i` may read as `z.k`: an alias an earlier step
/// binds, its own alias in a closure, or a field `z` of its own event.
/// Refused: the step's own alias elsewhere (never bound while the step is
/// judged), an alias a later step binds, and the type of the event of another
/// step. That of its own is the event it judges, where no other event has the
/// name ([`events_named`]).
/// A `.not()` clause is judged against the aliases of the steps written
/// before it, the step that ends the match excepted: it cancels a run in
/// flight, and that step's alias is bound only as the run ends. Any other
/// name reads the field `k` of a map field `z` (types.md, "Nested Field
/// Access"): an event carries fields its declaration does not list, so it
/// loads as written, with a warning where the event is declared without
/// `z`.
///
/// `moved` is a `.where()` after the step: one that reads an alias is
/// refused before this (E022).
fn check_condition(
    v: &mut Validator,
    filters: &Filters<'_>,
    steps: &[Step<'_>],
    i: usize,
    condition: &Expr,
    span: Span,
    moved: bool,
) {
    check_types_compared(v, filters, steps, Some(i), condition, span);
    let step = &steps[i];
    let event = filters.source(step.event_type);
    let declared = v.declared.contains(event);
    for root in sorted_roots(condition) {
        let is_field = v.declared.field(event, root).is_some();
        let ends_run = |s: &Step<'_>| s.binds(root) && s.ends_run;
        let is_judged = named(v, filters, steps, i, root).judged;
        if is_field || is_judged || reads_alias(steps, i, root) {
            continue;
        }
        if moved && steps.iter().any(|s| s.binds(root)) {
            continue;
        }
        let own = step.alias == Some(root);
        let (severity, code, why, hint) = if own {
            (
                Severity::Error,
                UNBOUND_ALIAS,
                format!("`{root}` is its own alias, which is not bound while its event is judged"),
                format!(
                    "write the event's fields bare: `k == a.k`, not `{root}.k == a.k`. Only a \
                     closure (`all B where x > {root}.x as {root}`) reads its own alias: the \
                     last event it took"
                ),
            )
        } else if step.negated && !step.until && steps.iter().any(ends_run) {
            (
                Severity::Error,
                UNBOUND_ALIAS,
                format!(
                    "`{root}` is bound by the last step, which ends the match: a `.not()` \
                     cancels a run while it is in flight, before `{root}` is bound"
                ),
                last_step_hint(steps, root, step.event_type),
            )
        } else if steps[i + 1..].iter().any(|s| s.binds(root)) {
            (
                Severity::Error,
                UNBOUND_ALIAS,
                format!("`{root}` is bound by a later step"),
                if step.until {
                    "the condition after `until` reads the aliases of the steps before, and that of \
                     the closure that it ends: compare in the later step"
                        .to_string()
                } else if step.negated {
                    "a `.not()` clause reads the aliases of the steps written before it: write \
                     it after the step that binds the alias"
                        .to_string()
                } else {
                    "a step reads the aliases of the steps before it: compare in the later step"
                        .to_string()
                },
            )
        } else if steps.iter().any(|s| s.event_type == root) {
            // Where the event holds nothing under the name, it is refused
            // ([`super::given`]).
            continue;
        } else if v.symbols.variables.contains_key(root) {
            continue;
        } else if declared {
            (
                Severity::Warning,
                UNDECLARED_FIELD,
                format!(
                    "no step before it is named `{root}`, and '{event}' declares no field `{root}`"
                ),
                format!(
                    "if `{root}` is a step, end it with `as {root}`; if it is a field of \
                     '{event}', declare it"
                ),
            )
        } else {
            continue;
        };
        let what = if moved {
            format!("the `.where()` after {}", step.label())
        } else {
            format!("the `where` of {}", step.label())
        };
        v.emit_with_hint(
            severity,
            span,
            code,
            format!("{what} reads `{root}.`: {why}"),
            hint,
        );
    }
}

/// W065 on each comparison, in `expr`, of the type of the event that a step
/// takes with a text that is never its type: a step reads a stream that only
/// filters at its source. `at_hand` is the step whose event is judged, which
/// `event_type` alone reads, and `T.event_type` by its type.
fn check_types_compared(
    v: &mut Validator,
    filters: &Filters<'_>,
    steps: &[Step<'_>],
    at_hand: Option<usize>,
    expr: &Expr,
    span: Span,
) {
    expr.each_child(&mut |child| check_types_compared(v, filters, steps, at_hand, child, span));
    let Expr::Binary {
        op: BinOp::Eq | BinOp::NotEq,
        left,
        right,
    } = expr
    else {
        return;
    };
    let ((read, Expr::Str(text)) | (Expr::Str(text), read)) = (left.literal(), right.literal())
    else {
        return;
    };
    let is_read = |i: usize, step: &Step<'_>| match read {
        Expr::Ident(name) => name == TYPE_KEY && at_hand == Some(i),
        Expr::Member { expr, member } if member == TYPE_KEY => {
            let is_judged = |name: &str| {
                let named = || named(v, filters, steps, i, name);
                at_hand == Some(i) && named().judged && !named().is_of_several()
            };
            matches!(&**expr, Expr::Ident(name) if step.binds(name) || is_judged(name))
        }
        _ => false,
    };
    let read_of = steps
        .iter()
        .enumerate()
        .filter(|(i, step)| is_read(*i, step));
    let types = read_of.map(|(_, step)| filters.source(step.event_type));
    let types: BTreeSet<&str> = types.collect();
    // What a stream makes may have another type, by its `.emit as`, and an
    // event a field of that name, which comes before its type.
    let is_known = |ty: &&str| {
        let no_field = || v.declared.contains(ty) && v.declared.field(ty, TYPE_KEY).is_none();
        !v.symbols.streams.contains_key(*ty) && (filters.get(text).is_some() || no_field())
    };
    if types.is_empty() || types.contains(&**text) || !types.iter().all(is_known) {
        return;
    }
    let types = Vec::from_iter(types).join("\" or \"");
    v.emit_with_hint(
        Severity::Warning,
        span,
        NEVER_ITS_TYPE,
        format!(
            "`{}` is never \"{text}\": the step takes events of type \"{types}\"",
            render(read)
        ),
        format!("compare it with \"{types}\""),
    );
}

/// What a `.not()` that reads the alias of the step that ends the match can
/// be written as: a comparison with an earlier step's alias, or an absence
/// at the end of a pattern, which waits after that step.
fn last_step_hint(steps: &[Step<'_>], root: &str, ty: &str) -> String {
    let absence = format!(
        "to forbid a {ty} after that step, end a pattern with an absence, which waits out its \
         `within`: `-> NOT {ty} where k == {root}.k within 10s`"
    );
    let earlier = steps
        .iter()
        .find_map(|s| s.alias.filter(|_| !s.negated && !s.ends_run));
    match earlier {
        Some(a) => format!(
            "compare with the alias of an earlier step, as in `.not({ty} where k == {a}.k)`; \
             {absence}"
        ),
        None => absence,
    }
}

/// What the operators after the last step read as `z.k`: an alias of a
/// step. The match carries no field of its own, so `z.k` reads nothing
/// unless `z` is one. An event type of the stream is refused (`A.x` read
/// nothing: a step is read through its alias), except in
/// `.trend_aggregate()`, whose `sum_trends(Reading.value)` reads the
/// `Reading` events. Any other name is refused where the checker knows the
/// names the event holds ([`super::given`]), and warned about here where it
/// does not.
fn check_after(v: &mut Validator, sequence: &Sequence<'_>) {
    let steps = &sequence.steps;
    let aliases: Vec<String> = steps
        .iter()
        .filter(|s| !s.negated)
        .filter_map(|s| s.alias.map(|a| format!("`{a}`")))
        .collect();
    let known = sequence.names_known.iter().zip(&sequence.given);
    for (&(op, expr, span), (&known, given)) in sequence.after.iter().zip(known) {
        let trend = op == ".trend_aggregate()";
        for root in sorted_roots(expr) {
            let is_type = steps.iter().any(|s| !s.negated && s.event_type == root);
            if steps.iter().any(|s| s.binds(root))
                || v.symbols.variables.contains_key(root)
                || given.iter().any(|(name, _)| *name == root)
                || (if is_type { trend } else { known && !trend })
            {
                continue;
            }
            let (severity, code, why, hint) = if is_type {
                (
                    Severity::Error,
                    UNBOUND_ALIAS,
                    format!("`{root}` is an event type, and a step is read through its alias"),
                    format!("end that step with `as x` and read `x.field`: `{root} as x`"),
                )
            } else {
                (
                    Severity::Warning,
                    UNDECLARED_FIELD,
                    format!("no step is named `{root}`, and the match has no field of its own"),
                    if aliases.is_empty() {
                        format!("end the step you mean with `as {root}`")
                    } else {
                        format!(
                            "the steps are read through their aliases: {}",
                            aliases.join(", ")
                        )
                    },
                )
            };
            v.emit_with_hint(
                severity,
                span,
                code,
                format!("`{op}` after the last step reads `{root}.`: {why}"),
                hint,
            );
        }
    }
}

/// The checks of a stream declaration.
pub(super) fn check_stream(
    v: &mut Validator,
    program: &Program,
    filters: &Filters<'_>,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let sequence = stream_steps(program, source, ops, op_spans, span);
    let mut aliases: Vec<&str> = match source {
        StreamSource::IdentWithAlias { alias, .. } => vec![alias.as_str()],
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => alias.iter().map(String::as_str).collect(),
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| s.alias.as_str()).collect(),
        _ => Vec::new(),
    };
    for op in ops {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            aliases.extend(clause.alias.as_deref());
        }
    }
    check_alias_prefixes(v, &aliases, span);
    let named =
        matches!(source, StreamSource::Ident(name) if v.symbols.patterns.contains_key(name));
    if !named {
        check_alias_again(v, &sequence.steps);
    }
    check_steps(v, filters, &sequence.steps);
    check_after(v, &sequence);
    check_first_of_field(v, &sequence);
    let taken = sequence.steps.iter();
    let taken: Vec<&str> = taken.map(|step| filters.source(step.event_type)).collect();
    check_partition_key(v, program, source, &taken, ops, op_spans, span);
    for &(_, expr, at) in &sequence.reads_match {
        check_types_compared(v, filters, &sequence.steps, None, expr, at);
    }
    check_pattern_reads(v, source, ops, op_spans, span);
    check_first_step(v, source, ops, span);
}

/// `.partition_by(k)`, `.partition_by(a.k)` and a pattern's `partition by k`
/// read `k` on each event of every step: the alias only names the step the
/// reader should think of. A step whose declared event has no field `k`
/// joins no partition, so no run takes its events (W035). `taken` are the
/// types of the events that the steps take.
fn check_partition_key(
    v: &mut Validator,
    program: &Program,
    source: &StreamSource,
    taken: &[&str],
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let from_pattern = match source {
        StreamSource::Ident(name) => program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl {
                name: n,
                partition_by: Some(key),
                ..
            } if n == name => Some((key, span)),
            _ => None,
        }),
        _ => None,
    };
    let keys = ops
        .iter()
        .enumerate()
        .filter_map(|(i, op)| match op {
            StreamOp::PartitionBy(key) => Some((key, op_spans.get(i).copied().unwrap_or(span))),
            _ => None,
        })
        .chain(from_pattern);
    for (key, at) in keys {
        let (written, field) = match key {
            Expr::Ident(f) => (f.clone(), f.as_str()),
            Expr::Member { expr, member } => match expr.as_ref() {
                Expr::Ident(a) => (format!("{a}.{member}"), member.as_str()),
                _ => continue,
            },
            _ => continue,
        };
        if every_event_has(field) {
            continue;
        }
        let mut warned: Vec<&str> = Vec::new();
        for &event_type in taken {
            let lacks =
                v.declared.contains(event_type) && v.declared.field(event_type, field).is_none();
            if !lacks || warned.contains(&event_type) {
                continue;
            }
            warned.push(event_type);
            v.emit_with_hint(
                Severity::Warning,
                at,
                "W035",
                format!(
                    "the partition key `{written}` is read as `{field}` on the events of every \
                     step, and event '{event_type}' has no field `{field}`: its events join no \
                     partition, so no run takes them"
                ),
                format!(
                    "an alias in the key only names the step to think of. Give '{event_type}' the \
                     field, or drop the key and correlate in the step's `where`"
                ),
            );
        }
    }
}

/// A sequence starts with an event type or a stream: the sequence compiler
/// takes no other first step, and dropped the `->` of `merge(A, B) -> C`,
/// which never fired.
fn check_first_step(v: &mut Validator, source: &StreamSource, ops: &[StreamOp], span: Span) {
    let starts_a_sequence = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    if !starts_a_sequence || !takes_no_step(source) {
        return;
    }
    let written = super::args::source_text(source);
    v.emit_with_hint(
        Severity::Error,
        span,
        SOURCE_AS_STEP,
        format!(
            "`{written}` is read as the first step of a sequence here: a sequence starts with an \
             event type or a stream"
        ),
        format!(
            "give it a stream of its own and start the sequence with it: `stream In = \
             {written}`, then `stream S = In as i -> ...`"
        ),
    );
}

/// A source that cannot be the first step of a sequence.
pub fn takes_no_step(source: &StreamSource) -> bool {
    matches!(
        source,
        StreamSource::Merge(_)
            | StreamSource::Join(_)
            | StreamSource::Timer(_)
            | StreamSource::FromConnector { .. }
    )
}

/// A named pattern is read as the whole source of a stream, `stream S = P`,
/// with operators after it. Read as a step, with an alias or beside other
/// sources, it was taken as an event type that never comes.
fn check_pattern_reads(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let mut misread: Vec<(&str, Span)> = Vec::new();
    let is_pattern = |name: &str| v.symbols.patterns.contains_key(name);
    match source {
        StreamSource::Ident(name) => {
            let arrow = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
            if arrow && is_pattern(name) {
                misread.push((name, span));
            }
        }
        other => {
            for name in super::at_load::source_names(other) {
                if is_pattern(name) {
                    misread.push((name, span));
                }
            }
        }
    }
    let at = |i: usize| op_spans.get(i).copied().unwrap_or(span);
    for (i, op) in ops.iter().enumerate() {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            if is_pattern(&clause.event_type) {
                misread.push((&clause.event_type, at(i)));
            }
        }
    }
    for (end, i) in ends(source, ops) {
        if is_pattern(&end.event_type) {
            misread.push((&end.event_type, i.map_or(span, at)));
        }
    }
    for (name, at) in misread {
        pattern_misread(v, name, at);
    }
}

fn pattern_misread(v: &mut Validator, name: &str, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        SOURCE_AS_STEP,
        format!(
            "pattern '{name}' is read as an event type here: a named pattern is read only as the \
             whole source of a stream"
        ),
        format!(
            "write `stream S = {name}` and the operators after it; to add a step, add it to \
             `pattern {name} = ...`"
        ),
    );
}

/// A match holds the fields of each step's event under `alias_field`, so
/// two aliases one of which is the other followed by `_` share names:
/// with `a` and `a_b`, `a.b_x` and `a_b.x` are both `a_b_x`, and the one
/// written last was read for both. Refused (E047).
///
/// A match holds numbers of its own under `match_count`, `match_duration_ms`
/// and `match_rate`: a step named `match` whose event has a field `count`,
/// `duration_ms` or `rate` gives it that name (W047).
fn check_alias_prefixes(v: &mut Validator, aliases: &[&str], span: Span) {
    if aliases.contains(&"match") {
        v.emit_with_hint(
            Severity::Warning,
            span,
            ALIAS_OF_THE_MATCH,
            "the alias `match` starts the names of the numbers of the match: `match_count` is \
             the field `count` of that step where its event has one"
                .to_string(),
            "rename it".to_string(),
        );
    }
    for short in aliases {
        let prefix = format!("{short}_");
        if let Some(long) = aliases.iter().find(|a| a.starts_with(&prefix)) {
            v.emit_with_hint(
                Severity::Error,
                span,
                ALIASES_COLLIDE,
                format!(
                    "aliases `{short}` and `{long}` collide: `{short}.{rest}_x` and `{long}.x` \
                     are one field of the match",
                    rest = &long[prefix.len()..]
                ),
                format!("rename `{long}` so that it does not start with `{prefix}`"),
            );
            return;
        }
    }
}

/// W036 on an alias that a step takes from one before it: `a.x` after
/// `A as a -> B as a` is that of `B`, though `first(a).x` is that of `A`. A
/// step whose `where` reads the alias compares its event with the one before,
/// `T as t -> T where x > t.x as t`, and nothing is said of it.
///
/// E057 where both are closures: `all A as a -> all B as a`.
fn check_alias_again(v: &mut Validator, steps: &[Step<'_>]) {
    for (i, step) in steps.iter().enumerate() {
        let Some(alias) = step.alias.filter(|_| !step.negated) else {
            continue;
        };
        let mut closures = steps[..i].iter().filter(|before| before.closure);
        if let Some(first) = closures.find(|before| step.closure && before.binds(alias)) {
            v.emit_with_hint(
                Severity::Error,
                step.span,
                TWO_CLOSURES,
                format!(
                    "`{alias}` names two closures, 'all {}' and 'all {}': `count({alias})` and \
                     `{alias}.x` can be of the events of either",
                    first.event_type, step.event_type
                ),
                "give each closure an alias of its own".to_string(),
            );
            continue;
        }
        let first = steps[..i].iter().rev().find(|before| before.binds(alias));
        let (Some(first), false) = (
            first,
            step.filter
                .is_some_and(|filter| filter.mentions_name(alias)),
        ) else {
            continue;
        };
        v.emit_with_hint(
            Severity::Warning,
            step.span,
            ALIAS_AGAIN,
            format!(
                "`{alias}` names two steps, '{}' and '{}': `{alias}.x` reads the event of the \
                 second",
                first.event_type, step.event_type
            ),
            "give each step an alias of its own".to_string(),
        );
    }
}

/// The steps of a pattern declaration: what each `where` reads, and no
/// step that names a pattern.
pub(super) fn check_pattern_decl(
    v: &mut Validator,
    filters: &Filters<'_>,
    expr: &SasePatternExpr,
    span: Span,
) {
    let items = expr.items();
    let aliases: Vec<&str> = items.iter().filter_map(|i| i.alias.as_deref()).collect();
    check_alias_prefixes(v, &aliases, span);
    for item in &items {
        let end = item.until.as_deref().map(|end| end.event_type.as_str());
        let name = item.event_type.trim_start_matches('!');
        for name in [Some(name), end].into_iter().flatten() {
            if v.symbols.patterns.contains_key(name) {
                pattern_misread(v, name, span);
            }
        }
    }
    if let Some(steps) = pattern_steps(expr, span) {
        // The alternatives of an `or` may share an alias.
        let in_a_row = |part: &SasePatternExpr| matches!(part, SasePatternExpr::Seq(_));
        if !matches!(expr, SasePatternExpr::FollowedBy(parts) if !parts.iter().all(in_a_row)) {
            check_alias_again(v, &steps);
        }
        check_steps(v, filters, &steps);
    }
}

/// The steps of a pattern that is a sequence, with their conditions. `None`
/// for an `and` or an `or`, whose branches bind no alias for each other.
fn pattern_steps(expr: &SasePatternExpr, span: Span) -> Option<Vec<Step<'_>>> {
    let (SasePatternExpr::FollowedBy(_) | SasePatternExpr::Seq(_)) = expr else {
        return None;
    };
    let items = expr.items().into_iter().zip(beside_each(expr, steps_of));
    let steps = items.flat_map(|(i, beside)| {
        let end = i.until.as_deref();
        let end = end.map(|end| Step::end(end, Rc::clone(&beside), span));
        let step = Step {
            event_type: i.event_type.trim_start_matches('!'),
            alias: i.alias.as_deref(),
            closure: matches!(i.kleene, Some(KleeneOp::Plus | KleeneOp::Star)),
            negated: i.event_type.starts_with('!'),
            until: false,
            ends_run: false,
            beside,
            filter: i.filter.as_ref(),
            moved: Vec::new(),
            span,
        };
        std::iter::once(step).chain(end)
    });
    Some(steps.collect())
}

/// Streams that read each other in a circle would pass an event round it
/// for ever. Refused, naming the circle.
pub(super) fn check_stream_circles(v: &mut Validator, program: &Program) {
    let Some(circle) = stream_circle(program) else {
        return;
    };
    let span = program
        .statements
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { name, .. } if *name == circle[0]))
        .map_or(Span::new(0, 0), |s| s.span);
    let hint =
        match circle.as_slice() {
            [only, _] if own_type(program, only).is_none() => format!(
                "a stream's events are read by its name: to read the `{only}` events, give the \
             stream another name"
            ),
            [_, _] => "an event would go round it for ever: emit another type, or read another"
                .to_string(),
            _ => "an event would go round it for ever: one of them must read something else"
                .to_string(),
        };
    v.emit_with_hint(
        Severity::Error,
        span,
        STREAM_CIRCLE,
        circle_message(program, &circle),
        hint,
    );
}

/// The most streams gone through from one to those it reads, for the type of its
/// events.
const READ_THROUGH: usize = 1_000;

/// W019 on the type a stream is declared with, `stream T: Stream<F> = ...`, when
/// no event of the stream has it: nothing reads that type.
pub(super) fn check_stream_types(v: &mut Validator, program: &Program) {
    // What each stream and each pattern reads, its steps included.
    let mut reads: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut typed = Vec::new();
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::StreamDecl {
                name,
                type_annotation,
                source,
                ops,
                ..
            } => {
                let mut read = source_names(source);
                read.extend(ops.iter().filter_map(|op| match op {
                    StreamOp::FollowedBy(step) => Some(step.event_type.as_str()),
                    _ => None,
                }));
                reads.insert(name, read);
                typed.extend(type_annotation.as_ref().map(|ty| (name, ty, stmt.span)));
            }
            Stmt::PatternDecl { name, expr, .. } => {
                let steps = expr.items().into_iter();
                reads.insert(name, steps.map(|step| step.event_type.as_str()).collect());
            }
            _ => {}
        }
    }
    if typed.is_empty() {
        return;
    }
    let results = stream_results(program);
    for (name, declared, span) in typed {
        let of = match declared {
            Type::Stream(of) => of,
            declared => declared,
        };
        let event = match of {
            Type::Named(event) => Some(event.as_str()),
            _ => None,
        };
        if matches!(of, Type::Any | Type::Unknown)
            || event.is_some_and(|ty| ty == "any" || has_events_of(name, ty, &reads, &results))
        {
            continue;
        }
        let read = match reads.get(name.as_str()).map(Vec::as_slice) {
            Some([read]) => format!("write `Stream<{read}>`, what it reads, or take the type out"),
            _ => "take the type out".to_string(),
        };
        let given = event.map_or_else(String::new, |event| {
            format!("; `.emit as {event}(...)` gives its results that type")
        });
        v.emit_with_hint(
            Severity::Warning,
            span,
            UNREAD_TYPE,
            format!(
                "stream '{name}' is declared `{declared}`, a type that none of its events has and \
                 that nothing reads"
            ),
            format!("{read}{given}"),
        );
    }
}

/// Whether the stream `name` has events of the type `event`: its results, what
/// it reads, or what the streams it reads do.
fn has_events_of(
    name: &str,
    event: &str,
    reads: &BTreeMap<&str, Vec<&str>>,
    results: &BTreeMap<&str, Results<'_>>,
) -> bool {
    let mut to_see = vec![name];
    let mut seen = BTreeSet::new();
    while let Some(name) = to_see.pop() {
        if name == event || seen.len() == READ_THROUGH {
            return true;
        }
        if !seen.insert(name) {
            continue;
        }
        match results.get(name) {
            Some(Results::Emitted(ty)) if *ty == event => return true,
            Some(Results::Made(made)) if made.contains_key(event) => return true,
            _ => {}
        }
        to_see.extend(reads.get(name).into_iter().flatten());
    }
    false
}

/// What the validator and the engine say of a circle [`stream_circle`]
/// found.
pub fn circle_message(program: &Program, circle: &[String]) -> String {
    match circle {
        [only, _] => match own_type(program, only) {
            Some(OwnType::Emitted(ty)) => {
                format!("stream '{only}' reads `{ty}`, the type it emits: its own events")
            }
            Some(OwnType::Made(ty, function)) => format!(
                "stream '{only}' reads `{ty}`, which function '{function}' emits in its \
                 `.process()`: its own events"
            ),
            None => format!("stream '{only}' reads its own name: its own events"),
        },
        _ => format!(
            "streams read each other in a circle: {}",
            circle.join(" -> ")
        ),
    }
}

/// The type of its own results a stream that reads them reads, when it is
/// not its name ([`own_type`]).
enum OwnType<'a> {
    /// The type its `.emit as` names.
    Emitted(&'a str),
    /// A type a function emits in its `.process()`, with that function.
    Made(&'a str, &'a str),
}

/// The type of its own results the stream `name` reads, when it is not its
/// name: the type of its `.emit as`, or a type it reads among those the
/// functions its `.process()` calls emit.
fn own_type<'a>(program: &'a Program, name: &str) -> Option<OwnType<'a>> {
    let results = stream_results(program);
    match results.get(name)? {
        Results::Name => None,
        Results::Emitted(ty) => Some(OwnType::Emitted(ty)),
        Results::Made(made) => {
            let patterns = named_patterns(program);
            let mut read = Vec::new();
            for stmt in &program.statements {
                if let Stmt::StreamDecl {
                    name: decl,
                    source,
                    ops,
                    ..
                } = &stmt.node
                {
                    if decl == name {
                        each_name_read(&patterns, source, ops, |r, _| read.push(r));
                    }
                }
            }
            made.iter()
                .find(|(ty, _)| {
                    **ty != name && (read.contains(*ty) || timer_of(program, ty) == Some(name))
                })
                .and_then(|(ty, functions)| Some(OwnType::Made(ty, functions.first()?)))
        }
    }
}

/// The stream whose `timer()` fires events of type `ty`: `Timer_S` is that
/// of `stream S = timer(...)`, which reads them.
fn timer_of<'a>(program: &'a Program, ty: &str) -> Option<&'a str> {
    let stream = ty.strip_prefix("Timer_")?;
    program.statements.iter().find_map(|stmt| match &stmt.node {
        Stmt::StreamDecl {
            name,
            source: StreamSource::Timer(_),
            ..
        } if name == stream => Some(name.as_str()),
        _ => None,
    })
}

/// A circle of streams, each reading what the one before it outputs, from
/// a stream back to itself; `None` when there is none. A stream whose source
/// is a `timer()` reads the type of the timer's events.
///
/// `[S, S]` is a stream that reads its own events. One depth-first search
/// over the whole program, which explores each stream once: its time grows
/// with the streams and what they read. A search from every stream along
/// every path doubled at each diamond.
pub fn stream_circle(program: &Program) -> Option<Vec<String>> {
    let (reads, outputs) = stream_reads(program);
    // The streams that read each name.
    let mut readers: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (&reader, names) in &reads {
        for &name in names {
            readers.entry(name).or_default().insert(reader);
        }
    }
    // The streams that read what `stream` outputs, in name order.
    let next = |stream: &str| -> std::vec::IntoIter<&str> {
        let mut targets: BTreeSet<&str> = BTreeSet::new();
        for out in &outputs[stream] {
            if let Some(r) = readers.get(out) {
                targets.extend(r.iter().copied());
            }
            targets.extend(timer_of(program, out));
        }
        targets.into_iter().collect::<Vec<_>>().into_iter()
    };
    // Three colours: a stream on `path` is being explored, one in `done`
    // was, with no circle through it. An edge back to the path closes a
    // circle.
    let mut done: BTreeSet<&str> = BTreeSet::new();
    for &start in reads.keys() {
        if done.contains(start) {
            continue;
        }
        let mut path = vec![start];
        let mut on_path: BTreeSet<&str> = BTreeSet::from([start]);
        let mut stack = vec![next(start)];
        while let Some(targets) = stack.last_mut() {
            match targets.next() {
                Some(target) if on_path.contains(target) => {
                    let from = path.iter().position(|s| *s == target).unwrap_or(0);
                    let mut circle: Vec<String> =
                        path[from..].iter().map(|s| s.to_string()).collect();
                    circle.push(target.to_string());
                    return Some(circle);
                }
                Some(target) if !done.contains(target) => {
                    path.push(target);
                    on_path.insert(target);
                    stack.push(next(target));
                }
                Some(_) => {}
                None => {
                    stack.pop();
                    if let Some(explored) = path.pop() {
                        on_path.remove(explored);
                        done.insert(explored);
                    }
                }
            }
        }
    }
    None
}

/// What each stream reads, by name, and the names its events carry, by
/// stream name ([`stream_reads`]).
pub(super) type StreamReads<'a> = (
    BTreeMap<&'a str, Vec<&'a str>>,
    BTreeMap<&'a str, Vec<&'a str>>,
);

/// The named patterns of a program, by name.
fn named_patterns(program: &Program) -> BTreeMap<&str, &SasePatternExpr> {
    program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::PatternDecl { name, expr, .. } => Some((name.as_str(), expr)),
            _ => None,
        })
        .collect()
}

/// Where a stream reads a name ([`each_name_read`]).
#[derive(Clone, Copy)]
enum Place<'a> {
    /// Its whole source: `stream R = S`.
    Source,
    /// Its source, with an alias or a filter, or from a connector.
    Aliased,
    /// A branch of its `merge()`.
    Merge,
    /// A branch of its `join()`.
    Join,
    /// A step of its sequence.
    Step,
    /// Its `.not()`.
    Not,
    /// A step of the named pattern it reads.
    Pattern(&'a str),
}

/// The names a stream reads, each given to `read` with where it reads it:
/// each name of its source, the types of the steps of a named pattern it
/// reads in the pattern's place, and the type of each step of its sequence
/// and of each `.not()`.
fn each_name_read<'a>(
    patterns: &BTreeMap<&'a str, &'a SasePatternExpr>,
    source: &'a StreamSource,
    ops: &'a [StreamOp],
    mut read: impl FnMut(&'a str, Place<'a>),
) {
    let sequence = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    let place = match source {
        StreamSource::Merge(_) => Place::Merge,
        StreamSource::Join(_) => Place::Join,
        StreamSource::Sequence(_) => Place::Step,
        _ if sequence => Place::Step,
        StreamSource::Ident(_) => Place::Source,
        _ => Place::Aliased,
    };
    for name in super::at_load::source_names(source) {
        match patterns.get(name) {
            Some(expr) => {
                for item in expr.items() {
                    let end = item.until.as_deref().map(|end| end.event_type.as_str());
                    let step = item.event_type.trim_start_matches('!');
                    for read_there in [Some(step), end].into_iter().flatten() {
                        read(read_there, Place::Pattern(name));
                    }
                }
            }
            None => read(name, place),
        }
    }
    for (end, _) in ends(source, ops) {
        read(&end.event_type, Place::Step);
    }
    for op in ops {
        match op {
            StreamOp::FollowedBy(clause) => read(&clause.event_type, Place::Step),
            StreamOp::Not(clause) => read(&clause.event_type, Place::Not),
            _ => {}
        }
    }
}

/// What each stream reads, by name, and the types its results carry: its
/// name, the type its `.emit as T` names, or the types the functions its
/// `.process()` calls `emit` ([`stream_results`]). A stream that reads a
/// named pattern reads the types of its steps.
pub(super) fn stream_reads(program: &Program) -> StreamReads<'_> {
    let patterns = named_patterns(program);
    let results = stream_results(program);
    // What each stream reads, and the types its results carry.
    let mut reads: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut outputs: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name, source, ops, ..
        } = &stmt.node
        else {
            continue;
        };
        let mut names = Vec::new();
        each_name_read(&patterns, source, ops, |read, _| names.push(read));
        let out = results
            .get(name.as_str())
            .map_or_else(|| vec![name.as_str()], |r| r.types(name));
        reads.insert(name, names);
        outputs.insert(name, out);
    }
    (reads, outputs)
}

/// The types the results of streams carry in place of their names
/// ([`stream_results`]): `.emit as Alert(...)` gives `Alert` events, and so
/// does a function that runs `emit Alert(...)` in a stream's `.process()`.
/// The streams that read `Alert` get them, and a host is told the stream
/// they came from. Refused: a type two streams give, or that is another
/// stream's name, whose events cannot be told apart, or a named pattern's
/// name, which a stream that reads it reads in its place; and a stream that
/// reads by its name a stream whose results do not carry it, which would
/// get nothing: as its source, a branch of a merge or a join, a step of its
/// sequence, a `.not()`, or a step of the named pattern it reads
/// ([`stream_reads`]). Its hint says what to read in that place.
pub(super) fn check_result_types(v: &mut Validator, program: &Program) {
    let (results, in_full) = stream_results_in_full(program);
    if results.values().all(|r| *r == Results::Name) {
        return;
    }
    let patterns = named_patterns(program);
    // The streams in the order they are declared, each once.
    let mut order: Vec<(&str, Span)> = Vec::new();
    for stmt in &program.statements {
        if let Stmt::StreamDecl { name, .. } = &stmt.node {
            if !order.iter().any(|(known, _)| known == name) {
                order.push((name, stmt.span));
            }
        }
    }
    // Each type given in place of a name, with the first stream that
    // gives it.
    let mut givers: BTreeMap<&str, &str> = BTreeMap::new();
    for &(stream, span) in &order {
        let Some(given) = results.get(stream).filter(|r| **r != Results::Name) else {
            continue;
        };
        for ty in given.types(stream) {
            match givers.get(ty) {
                Some(&first) => two_givers(v, span, (first, &results[first]), (stream, given), ty),
                None => {
                    givers.insert(ty, stream);
                }
            }
            // A type named like another stream or a named pattern: a
            // stream that reads the name reads that one.
            let named = if ty != stream && results.contains_key(ty) {
                Some(("stream", "their events cannot be told apart".to_string()))
            } else if patterns.contains_key(ty) {
                Some((
                    "pattern",
                    format!("a stream that reads `{ty}` reads the pattern"),
                ))
            } else {
                None
            };
            if let Some((what, why)) = named {
                let giver = match given {
                    Results::Made(made) => format!(
                        "{} `{ty}` in the `.process()` of '{stream}'",
                        functions_emit(made.get(ty))
                    ),
                    _ => format!("stream '{stream}' emits `as {ty}`"),
                };
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    TYPED_EMIT,
                    format!("{giver}, and '{ty}' is a {what}: {why}"),
                    format!("give the type or the {what} another name"),
                );
            }
        }
    }
    // The streams whose results do not carry their names, each with every
    // type they may carry: a stream that took one type of a function
    // another stream reached first is read in full, so that the message
    // names its types whatever the order the streams are written in.
    let misread: Vec<(&str, &Results<'_>)> = order
        .iter()
        .filter_map(|&(stream, _)| {
            let given = in_full.get(stream).or_else(|| results.get(stream))?;
            (!given.carries(stream, stream)).then_some((stream, given))
        })
        .collect();
    if misread.is_empty() {
        return;
    }
    let mut reads = Vec::new();
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name: reader,
            source,
            ops,
            ..
        } = &stmt.node
        else {
            continue;
        };
        reads.clear();
        each_name_read(&patterns, source, ops, |read, place| {
            reads.push((read, place));
        });
        for &(stream, given) in &misread {
            let Some(&(_, place)) = reads.iter().find(|(read, _)| *read == stream) else {
                continue;
            };
            let (message, hint) = read_by_name(reader, stream, given, place);
            v.emit_with_hint(Severity::Error, stmt.span, TYPED_EMIT, message, hint);
        }
    }
}

/// Two streams give `ty`: the second, `stream`, is refused.
fn two_givers(
    v: &mut Validator,
    span: Span,
    (first, first_gives): (&str, &Results<'_>),
    (stream, gives): (&str, &Results<'_>),
    ty: &str,
) {
    let (message, hint) = match (first_gives, gives) {
        (Results::Emitted(_), Results::Emitted(_)) => (
            format!(
                "stream '{stream}' emits `as {ty}`, as '{first}' does: an emitted event is \
                 told apart by its type, so one stream emits a type"
            ),
            format!(
                "emit `{first}` and `{stream}` with a plain `.emit(...)`, and `as {ty}` from \
                 one stream that reads both: `merge({first}, {stream})`"
            ),
        ),
        _ => (
            format!(
                "streams '{first}' and '{stream}' both give `{ty}` events ({}, and {}): an \
                 event is told apart by its type, so one stream gives a type",
                how_given(first, first_gives, ty),
                how_given(stream, gives, ty)
            ),
            "read what both read in one stream, with `merge()`, and call `.process()` there \
             once; or end one of them with `.emit(...)`, whose events carry its name"
                .to_string(),
        ),
    };
    v.emit_with_hint(Severity::Error, span, TYPED_EMIT, message, hint);
}

/// How the stream `stream` gives `ty`, for a message.
fn how_given(stream: &str, gives: &Results<'_>, ty: &str) -> String {
    match gives {
        Results::Made(made) => format!(
            "{} `{ty}` in the `.process()` of '{stream}'",
            functions_emit(made.get(ty))
        ),
        _ => format!("'{stream}' emits `as {ty}`"),
    }
}

/// "function 'f' emits", or "functions 'f' and 'g' emit".
fn functions_emit(functions: Option<&BTreeSet<&str>>) -> String {
    let names: Vec<String> = functions
        .into_iter()
        .flatten()
        .map(|f| format!("'{f}'"))
        .collect();
    match names.as_slice() {
        [one] => format!("function {one} emits"),
        _ => format!("functions {} emit", listed(&names, "and")),
    }
}

/// `items` one after the other: "a", "a and b", "a, b and c".
fn listed(items: &[String], last: &str) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [init @ .., tail] => format!("{} {last} {tail}", init.join(", ")),
    }
}

/// The message and the hint for `reader`, which reads by its name, at
/// `place`, the stream `stream`, whose results do not carry it. The hint
/// names the types to read in that place, and keeps what else `reader`
/// reads.
fn read_by_name(
    reader: &str,
    stream: &str,
    gives: &Results<'_>,
    place: Place<'_>,
) -> (String, String) {
    let (what, types) = match gives {
        Results::Made(made) if made.is_empty() => (
            "which gives no event: no function its `.process()` calls emits one".to_string(),
            Vec::new(),
        ),
        Results::Made(made) => {
            let types: Vec<String> = made.keys().map(|ty| format!("`{ty}`")).collect();
            let functions: BTreeSet<&str> = made.values().flatten().copied().collect();
            (
                format!(
                    "whose events are {} events, which {} in its `.process()`",
                    listed(&types, "and"),
                    functions_emit(Some(&functions))
                ),
                made.keys().copied().collect(),
            )
        }
        Results::Emitted(ty) => (
            format!("whose events are `{ty}` events (`.emit as {ty}`)"),
            vec![*ty],
        ),
        Results::Name => (String::new(), vec![stream]),
    };
    let quoted: Vec<String> = types.iter().map(|ty| format!("`{ty}`")).collect();
    let message = match place {
        Place::Pattern(pattern) => format!(
            "pattern '{pattern}', which stream '{reader}' reads, has a step that reads \
             '{stream}', {what}"
        ),
        _ => format!("stream '{reader}' reads '{stream}', {what}"),
    };
    // A merge takes every type the stream gives; the other places one.
    let hint = match (place, types.as_slice()) {
        (_, []) => no_event_hint(stream),
        (Place::Source, [ty]) => format!("read `{ty}`: `stream {reader} = {ty}`"),
        (Place::Source, _) => format!(
            "read the types it gives: `stream {reader} = merge({})`",
            types.join(", ")
        ),
        (Place::Merge, _) => format!(
            "in its `merge()`, read {} where it reads '{stream}'",
            listed(&quoted, "and")
        ),
        (place, _) => {
            let within = match place {
                Place::Join => "in its `join()`, ".to_string(),
                Place::Step => "in its sequence, ".to_string(),
                Place::Not => "in its `.not()`, ".to_string(),
                Place::Pattern(pattern) => format!("in pattern '{pattern}', "),
                Place::Source | Place::Aliased | Place::Merge => String::new(),
            };
            format!(
                "{within}read {} where it reads '{stream}'",
                listed(&quoted, "or")
            )
        }
    };
    (message, hint)
}

/// The hint for a stream read by its name whose `.process()` gives no
/// event.
fn no_event_hint(stream: &str) -> String {
    format!(
        "give '{stream}' events: `emit T(...)` in a function its `.process()` calls, or \
         `.emit(...)` after it"
    )
}

/// A name declared as a stream and as a pattern: a stream that reads it
/// read the stream on 0.11, and reads the pattern since a pattern declared
/// below is read (2b). Refused, naming both.
pub(super) fn check_stream_pattern_names(v: &mut Validator, program: &Program) {
    let mut streams: BTreeMap<&str, Span> = BTreeMap::new();
    for stmt in &program.statements {
        if let Stmt::StreamDecl { name, .. } = &stmt.node {
            streams.entry(name.as_str()).or_insert(stmt.span);
        }
    }
    for stmt in &program.statements {
        let Stmt::PatternDecl { name, .. } = &stmt.node else {
            continue;
        };
        let Some(&stream_span) = streams.get(name.as_str()) else {
            continue;
        };
        v.diagnostics.push(Diagnostic {
            severity: Severity::Error,
            span: stmt.span,
            message: format!(
                "'{name}' is declared as a stream and as a pattern: a stream that reads `{name}` \
                 reads one of them"
            ),
            code: Some(STREAM_AND_PATTERN),
            hint: Some("give the pattern or the stream another name".to_string()),
            related: vec![RelatedSpan {
                span: stream_span,
                message: format!("stream '{name}' is declared here"),
            }],
        });
    }
}
