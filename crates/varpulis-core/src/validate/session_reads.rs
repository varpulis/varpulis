//! A stream that closes on the clock reads no session window whose events
//! go on, through any chain of streams.
//!
//! A stream closes on the clock when it holds a time window, or a pattern
//! that time completes: a negated step (`-> NOT B`), or a closure that ends
//! the pattern under `.longest()` or `.subsets()`, the mode a closure whose
//! condition reads a field of its alias takes when none is written. The
//! check reads the pattern as the engine compiles it. A session window with no
//! `.aggregate()` after it passes each of its events on at its own time,
//! once its session closes. An event out of order within the gap before a
//! session's first event joins the session, so a chain of them takes it
//! back as far as where the session before it closed, whatever the clock:
//! nothing bounds how far behind the clock what such a window gives can
//! be. A window or a pattern below it would count those events late, or
//! wait for sessions that may never close. Such a program is refused when
//! it loads, by this validator and by the engine.
//!
//! With an `.aggregate()`, each session gives one result, at its last
//! instant, which the clock that closes the session has just passed. A
//! join below takes an event out of order by its own rule (its `lag:`), and
//! a count window or a stream that only emits does not close on the clock:
//! these read such a window as it is.

use std::collections::{BTreeMap, BTreeSet};

use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    BinOp, EmissionMode, Expr, FollowedByClause, Program, SasePatternExpr, SasePatternItem, Stmt,
    StreamOp, StreamSource, UnaryOp, WindowArgs,
};
use crate::span::Span;

/// A stream that closes on the clock reads a session window whose events
/// go on.
const SESSION_READ: &str = "E017";

/// Each stream that closes on the clock and reads, through any chain of
/// streams, a session window whose events go on: `(reader, session)`, by
/// reader name, each with the first such window by name.
pub fn session_reads(program: &Program) -> Vec<(String, String)> {
    // A program with no such window has nothing to look for, and the check
    // allocates nothing for it.
    if !program.statements.iter().any(
        |s| matches!(&s.node, Stmt::StreamDecl { source, ops, .. } if session_goes_on(source, ops)),
    ) {
        return Vec::new();
    }
    let patterns: BTreeMap<&str, &SasePatternExpr> = program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::PatternDecl { name, expr, .. } => Some((name.as_str(), expr)),
            _ => None,
        })
        .collect();
    let streams: BTreeMap<&str, (&StreamSource, &[StreamOp])> = program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::StreamDecl {
                name, source, ops, ..
            } => Some((name.as_str(), (source, ops.as_slice()))),
            _ => None,
        })
        .collect();
    let (reads, outputs) = super::names::stream_reads(program);
    // The streams whose events carry each name.
    let mut writers: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (&stream, names) in &outputs {
        for &name in names {
            writers.entry(name).or_default().push(stream);
        }
    }
    let mut found = Vec::new();
    for (&reader, &(source, ops)) in &streams {
        if !closes_on_the_clock(&patterns, source, ops) {
            continue;
        }
        // Every stream above the reader, through any chain of streams.
        let mut above: BTreeSet<&str> = BTreeSet::new();
        let mut todo = vec![reader];
        while let Some(stream) = todo.pop() {
            for name in reads.get(stream).into_iter().flatten() {
                for &writer in writers.get(name).into_iter().flatten() {
                    if above.insert(writer) {
                        todo.push(writer);
                    }
                }
            }
        }
        let session = above.into_iter().find(|&name| {
            name != reader
                && streams
                    .get(name)
                    .is_some_and(|&(source, ops)| session_goes_on(source, ops))
        });
        if let Some(session) = session {
            found.push((reader.to_string(), session.to_string()));
        }
    }
    found
}

/// What the validator and the engine say of a stream [`session_reads`]
/// found.
pub fn session_read_message(reader: &str, session: &str) -> String {
    format!(
        "stream '{reader}' closes on the clock and reads the session window of stream \
         '{session}', whose events go on: add an `.aggregate()` after that session window"
    )
}

/// Each stream that closes on the clock and reads a session window whose
/// events go on, refused.
pub(super) fn check_session_reads(v: &mut Validator, program: &Program) {
    let found = session_reads(program);
    if found.is_empty() {
        return;
    }
    let span_of = |stream: &str| {
        program
            .statements
            .iter()
            .find(|s| matches!(&s.node, Stmt::StreamDecl { name, .. } if name == stream))
            .map_or(Span::new(0, 0), |s| s.span)
    };
    for (reader, session) in found {
        v.diagnostics.push(Diagnostic {
            severity: Severity::Error,
            span: span_of(&reader),
            message: session_read_message(&reader, &session),
            code: Some(SESSION_READ),
            hint: Some(
                "a session window passes each of its events on when the session closes, at \
                 its own time, which can be any distance behind the clock; with an \
                 `.aggregate()`, each session gives one result, at its last instant. A join, \
                 a count window or a stream that only emits may read the session window as \
                 it is"
                    .to_string(),
            ),
            related: vec![RelatedSpan {
                span: span_of(&session),
                message: "the session window, whose events go on".to_string(),
            }],
        });
    }
}

/// Whether a stream closes on the clock: it holds a time window, a join's
/// window aside (how far apart the events of a match can be), or time
/// completes some of its pattern's matches.
fn closes_on_the_clock(
    patterns: &BTreeMap<&str, &SasePatternExpr>,
    source: &StreamSource,
    ops: &[StreamOp],
) -> bool {
    let time_window = !matches!(source, StreamSource::Join(_))
        && ops
            .iter()
            .any(|op| matches!(op, StreamOp::Window(w) if is_time_window(w)));
    time_window || time_completes(patterns, source, ops)
}

/// A window of event time, a size or a session gap, where a count window
/// counts a whole number of events.
fn is_time_window(w: &WindowArgs) -> bool {
    w.session_gap.is_some() || !matches!(super::args::literal(&w.duration), Some(Expr::Int(_)))
}

/// A session window whose events go on: no `.aggregate()` after it.
fn session_goes_on(source: &StreamSource, ops: &[StreamOp]) -> bool {
    if matches!(source, StreamSource::Join(_)) {
        return false;
    }
    ops.iter()
        .position(|op| matches!(op, StreamOp::Window(w) if w.session_gap.is_some()))
        .is_some_and(|at| {
            !ops[at + 1..]
                .iter()
                .any(|op| matches!(op, StreamOp::Aggregate(_)))
        })
}

/// Whether time completes some of a stream's matches, as the pattern engine
/// decides on the pattern it compiles of the stream (`completes_on_time`):
/// a negated step, or a closure that ends the pattern under `.longest()` or
/// `.subsets()` ([`Compiled::emits_at_end`]).
fn time_completes(
    patterns: &BTreeMap<&str, &SasePatternExpr>,
    source: &StreamSource,
    ops: &[StreamOp],
) -> bool {
    let Some(pattern) = Compiled::of(source, ops, &|name| patterns.get(name).copied()) else {
        return false;
    };
    // No step written in a stream is negated: a `.not()` cancels a run, and
    // time completes none.
    let negated = match &pattern {
        Compiled::Written { .. } => false,
        Compiled::Named { expr, .. } => expr
            .items()
            .iter()
            .any(|item| item.event_type.starts_with('!')),
    };
    negated || (pattern.ends_on_closure(&|_| true).is_some() && pattern.emits_at_end(ops))
}

/// The pattern the engine compiles of a stream (`compile_sase_detection`),
/// as E017 and E045 read it: the sequence written in the stream when it has
/// a `->` or a `sequence()` source, the named pattern its source names
/// otherwise. Any other stream has none.
pub(super) enum Compiled<'a> {
    /// The stream's source, then its `->` steps.
    Written {
        source: &'a StreamSource,
        clauses: Vec<&'a FollowedByClause>,
    },
    /// The named pattern the stream's source names.
    Named {
        name: &'a str,
        expr: &'a SasePatternExpr,
    },
}

/// A closure of a stream's pattern: a `->` step that is `all` or a trend
/// operator, or an item of a named pattern that repeats.
#[derive(Debug, Clone, Copy)]
pub(super) struct Closure<'a> {
    /// The name it reads, as written.
    pub(super) event_type: &'a str,
    pub(super) alias: Option<&'a str>,
    /// Its `where`.
    pub(super) filter: Option<&'a Expr>,
    /// Whether it is `.increasing()` or `.decreasing()`.
    pub(super) monotonic: bool,
}

impl<'a> From<&'a FollowedByClause> for Closure<'a> {
    fn from(clause: &'a FollowedByClause) -> Self {
        Self {
            event_type: &clause.event_type,
            alias: clause.alias.as_deref(),
            filter: clause.filter.as_ref(),
            monotonic: clause.monotonic.is_some(),
        }
    }
}

impl<'a> From<&'a SasePatternItem> for Closure<'a> {
    fn from(item: &'a SasePatternItem) -> Self {
        Self {
            event_type: &item.event_type,
            alias: item.alias.as_deref(),
            filter: item.filter.as_ref(),
            monotonic: item.monotonic.is_some(),
        }
    }
}

impl<'a> Compiled<'a> {
    /// The pattern the engine compiles of a stream, if any. `pattern` finds
    /// a named pattern by its name.
    pub(super) fn of(
        source: &'a StreamSource,
        ops: &'a [StreamOp],
        pattern: &dyn Fn(&str) -> Option<&'a SasePatternExpr>,
    ) -> Option<Self> {
        let clauses: Vec<&FollowedByClause> = ops
            .iter()
            .filter_map(|op| match op {
                StreamOp::FollowedBy(clause) => Some(clause),
                _ => None,
            })
            .collect();
        if !clauses.is_empty() || matches!(source, StreamSource::Sequence(_)) {
            return Some(Self::Written { source, clauses });
        }
        match source {
            StreamSource::Ident(name) => pattern(name).map(|expr| Self::Named { name, expr }),
            _ => None,
        }
    }

    /// The closure the pattern ends on that `pick` takes, if any: one after
    /// which the pattern accepts its run (`has_final_kleene`). A sequence
    /// written in a stream ends on its last `->` step. Its source ends it
    /// only when it has no `->`, and is then a `sequence()`, whose steps
    /// take one event each.
    pub(super) fn ends_on_closure(
        &self,
        pick: &dyn Fn(Closure<'a>) -> bool,
    ) -> Option<Closure<'a>> {
        match self {
            Self::Written { clauses, .. } => clauses
                .last()
                .filter(|clause| is_step_closure(clause))
                .map(|clause| Closure::from(*clause))
                .filter(|closure| pick(*closure)),
            Self::Named { expr, .. } => ends_on_closure(expr, None, pick),
        }
    }

    /// Whether the engine emits a match when its closure ends, as under
    /// `.longest()` or `.subsets()` (`resolved_emission_mode`): the mode
    /// written, or with none, `.longest()` when one of its closures is a
    /// trend, `.each()` otherwise.
    pub(super) fn emits_at_end(&self, ops: &[StreamOp]) -> bool {
        let written = ops.iter().rev().find_map(|op| match op {
            StreamOp::EmissionMode(mode) => Some(mode),
            _ => None,
        });
        match written {
            Some(mode) => !matches!(mode, EmissionMode::Each),
            None => self
                .closures()
                .into_iter()
                .any(|closure| self.is_trend(closure)),
        }
    }

    /// The closures that may be trends. A sequence written in a stream has
    /// one for each `->` step that is `all` or a trend operator. Its source
    /// is a closure for `all`, and never a trend: no condition of the
    /// source's own reads its alias, and a `.where()` before the first `->`
    /// that does is refused (E022).
    fn closures(&self) -> Vec<Closure<'a>> {
        match self {
            Self::Written { clauses, .. } => clauses
                .iter()
                .filter(|clause| is_step_closure(clause))
                .map(|clause| Closure::from(*clause))
                .collect(),
            Self::Named { expr, .. } => expr
                .items()
                .into_iter()
                .filter(|item| is_closure(item))
                .map(Closure::from)
                .collect(),
        }
    }

    /// Whether a closure of the pattern is a trend, as the engine finds one
    /// (`is_greedy`): it takes its events as an alias, with `.increasing()`
    /// or `.decreasing()`, or with a condition that reads that alias
    /// ([`condition_reads`]), which knows the aliases of the pattern's steps.
    pub(super) fn is_trend(&self, closure: Closure<'_>) -> bool {
        let aliases = self.aliases();
        let is_alias = |name: &str| aliases.contains(&name);
        closure.alias.is_some_and(|alias| {
            closure.monotonic
                || closure
                    .filter
                    .is_some_and(|filter| condition_reads(filter, alias, &is_alias))
        })
    }

    /// The aliases its steps take their events as, which a step's condition
    /// reads them by.
    fn aliases(&self) -> Vec<&'a str> {
        match self {
            Self::Written { source, clauses } => sequence_aliases(source, clauses),
            Self::Named { expr, .. } => expr
                .items()
                .into_iter()
                .filter_map(|item| item.alias.as_deref())
                .collect(),
        }
    }
}

/// The aliases the steps of a sequence written in a stream take their
/// events as, which a step's condition reads them by.
fn sequence_aliases<'a>(
    source: &'a StreamSource,
    clauses: &[&'a FollowedByClause],
) -> Vec<&'a str> {
    let mut aliases: Vec<&str> = clauses.iter().filter_map(|c| c.alias.as_deref()).collect();
    match source {
        StreamSource::Sequence(decl) => aliases.extend(decl.steps.iter().map(|s| s.alias.as_str())),
        StreamSource::IdentWithAlias { alias, .. } => aliases.push(alias),
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => aliases.extend(alias.as_deref()),
        _ => {}
    }
    aliases
}

/// The closure the pattern the engine compiles of `expr` ends on that
/// `pick` takes, if any: one after which the pattern accepts its run
/// (`has_final_kleene`). `before` is the one what precedes `expr` ends on,
/// which an empty sequence passes on.
fn ends_on_closure<'a>(
    expr: &'a SasePatternExpr,
    before: Option<Closure<'a>>,
    pick: &dyn Fn(Closure<'a>) -> bool,
) -> Option<Closure<'a>> {
    match expr {
        SasePatternExpr::Seq(items) => match items.last() {
            Some(item) => {
                Some(Closure::from(item)).filter(|closure| is_closure(item) && pick(*closure))
            }
            None => before,
        },
        SasePatternExpr::FollowedBy(parts) => parts
            .iter()
            .fold(before, |before, part| ends_on_closure(part, before, pick)),
        SasePatternExpr::Or(alternatives) => alternatives
            .iter()
            .find_map(|alternative| ends_on_closure(alternative, before, pick)),
        // Its operands are single events, and it ends in a state of its own.
        SasePatternExpr::And(_) => None,
    }
}

/// Whether the engine compiles an item of a named pattern as a closure: one
/// that repeats, unless it is negated, which the engine compiles as an
/// absence.
fn is_closure(item: &SasePatternItem) -> bool {
    item.kleene.is_some() && !item.event_type.starts_with('!')
}

/// Whether the engine compiles a `->` step as a closure: `all`, or a trend
/// operator, which takes each event that keeps the trend.
fn is_step_closure(clause: &FollowedByClause) -> bool {
    clause.match_all || clause.monotonic.is_some()
}

/// Whether the condition the engine makes of a step's `filter` reads the
/// event captured as `alias`, step for step with the engine: it splits a
/// top-level `and`, keeps a part that calls a function whole, and reads the
/// rest by its structure ([`structural_reads`]). An expression it keeps
/// whole reads the alias by [`Expr::reads_alias`], the engine's own test.
fn condition_reads(filter: &Expr, alias: &str, is_alias: &dyn Fn(&str) -> bool) -> bool {
    match filter {
        Expr::Binary {
            op: BinOp::And,
            left,
            right,
        } => condition_reads(left, alias, is_alias) || condition_reads(right, alias, is_alias),
        _ if filter.calls_a_function() => filter.reads_alias(alias),
        _ => structural_reads(filter, alias, is_alias),
    }
}

/// [`condition_reads`] for a part that calls no function. `and`, `or` and
/// `not` keep their structure. A field compared with a field of a step's
/// event (`x > b.x`) reads that step's alias alone; a field compared with
/// a literal (`b > 3`, a field named `b`) reads none. Any other part stays
/// an expression.
fn structural_reads(expr: &Expr, alias: &str, is_alias: &dyn Fn(&str) -> bool) -> bool {
    match expr {
        Expr::Binary {
            op: BinOp::And | BinOp::Or,
            left,
            right,
        } => structural_reads(left, alias, is_alias) || structural_reads(right, alias, is_alias),
        Expr::Binary {
            op: BinOp::Eq | BinOp::NotEq | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge,
            left,
            right,
        } => {
            let Expr::Ident(field) = left.as_ref() else {
                return expr.reads_alias(alias);
            };
            // `timestamp` stays an expression: the evaluator alone supplies
            // the event's time.
            if field == "timestamp"
                || matches!(right.as_ref(), Expr::Member { member, .. } if member == "timestamp")
            {
                return expr.reads_alias(alias);
            }
            match right.as_ref() {
                Expr::Member { expr: object, .. } => match object.as_ref() {
                    Expr::Ident(name) if is_alias(name) => name == alias,
                    _ => expr.reads_alias(alias),
                },
                Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Bool(_) => false,
                _ => expr.reads_alias(alias),
            }
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr: inner,
        } => structural_reads(inner, alias, is_alias),
        _ => expr.reads_alias(alias),
    }
}
