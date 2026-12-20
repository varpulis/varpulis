//! A stream that closes on the clock reads no session window and no count
//! window whose events go on, through any chain of streams.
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
//! be. A count window with no `.aggregate()` after it, sliding or not, by
//! key or not, passes each event it holds on at its own time when it gives
//! a result, and a window that does not fill, or a key that gets no more
//! events, holds its events for as long as the input goes on: nothing
//! bounds how far behind the clock what it gives can be either. A window
//! or a pattern below either would count those events late, complete
//! before them, or wait for sessions that may never close. Such a program
//! is refused when it loads, by this validator and by the engine.
//!
//! With an `.aggregate()`, each session gives one result, at its last
//! instant, which the clock that closes the session has just passed, and
//! each count window one result, at the time of the event that filled it.
//! A join below takes an event out of order by its own rule (its `lag:`), a
//! pattern that time does not complete takes events in the order they
//! arrive, and a count window or a stream that only emits does not close
//! on the clock: these read such a window as it is.

use std::collections::{BTreeMap, BTreeSet};

use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    BinOp, EmissionMode, Expr, FollowedByClause, Program, SasePatternExpr, SasePatternItem, Stmt,
    StreamOp, StreamSource, UnaryOp, WindowArgs,
};
use crate::span::Span;

/// A stream that closes on the clock reads a session window or a count
/// window whose events go on.
const SESSION_READ: &str = "E017";

/// A window whose events go on, with nothing to bound how far behind the
/// clock it gives them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unbounded {
    /// A session window: each event when its session closes.
    Session,
    /// A count window: each event it holds when it fills.
    Count,
    /// A sliding count window: each event it holds at each result.
    SlidingCount,
}

impl Unbounded {
    /// The window, as the messages name it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Session => "session window",
            Self::Count => "count window",
            Self::SlidingCount => "sliding count window",
        }
    }
}

/// A stream that closes on the clock and reads, through any chain of
/// streams, a window whose events go on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnboundedRead {
    /// The stream that closes on the clock.
    pub reader: String,
    /// The stream of the window, the first such above the reader by name.
    pub window: String,
    /// The window.
    pub kind: Unbounded,
}

impl UnboundedRead {
    /// What the validator and the engine say of it.
    pub fn message(&self) -> String {
        let (reader, window, kind) = (&self.reader, &self.window, self.kind.name());
        format!(
            "stream '{reader}' closes on the clock and reads the {kind} of stream \
             '{window}', whose events go on: add an `.aggregate()` after that {kind}"
        )
    }

    /// Why, and what may read such a window.
    fn hint(&self) -> String {
        let (reader, window, kind) = (&self.reader, &self.window, self.kind.name());
        match self.kind {
            Unbounded::Session => "a session window passes each of its events on when the session \
                 closes, at its own time, which can be any distance behind the clock; with an \
                 `.aggregate()`, each session gives one result, at its last instant. A join, a \
                 count window or a stream that only emits may read the session window as it is"
                .to_string(),
            Unbounded::Count | Unbounded::SlidingCount => format!(
                "the {kind} of stream '{window}' passes each event it holds on when it gives a \
                 result, at the event's own time, which can be any distance behind the clock: \
                 a window that does not fill holds its events for as long as the input goes \
                 on, and stream '{reader}' would count them late or give its results without \
                 them. With an `.aggregate()` after the {kind}, each result is one event, at \
                 the time of the event that filled it. A join, a pattern that time does not \
                 complete, a count window or a stream that only emits may read the {kind} as \
                 it is"
            ),
        }
    }
}

/// Each stream that closes on the clock and reads, through any chain of
/// streams, a session window or a count window whose events go on, by
/// reader name, each with the first such window by name.
pub fn unbounded_reads(program: &Program) -> Vec<UnboundedRead> {
    reads_of(program, |_| true)
}

/// The reads of session windows alone, as `(reader, session)`.
///
/// Each stream that closes on the clock and reads, through any chain of
/// streams, a session window whose events go on, by reader name, each with
/// the first such window by name. The count windows' are in
/// [`unbounded_reads`].
pub fn session_reads(program: &Program) -> Vec<(String, String)> {
    reads_of(program, |kind| kind == Unbounded::Session)
        .into_iter()
        .map(|read| (read.reader, read.window))
        .collect()
}

/// What the validator and the engine say of a stream [`session_reads`]
/// found.
pub fn session_read_message(reader: &str, session: &str) -> String {
    UnboundedRead {
        reader: reader.to_string(),
        window: session.to_string(),
        kind: Unbounded::Session,
    }
    .message()
}

/// What [`unbounded_reads`] gives, of the windows `keep` takes.
fn reads_of(program: &Program, keep: fn(Unbounded) -> bool) -> Vec<UnboundedRead> {
    // A program with no such window has nothing to look for, and the check
    // allocates nothing for it.
    if !program.statements.iter().any(
        |s| matches!(&s.node, Stmt::StreamDecl { source, ops, .. } if goes_on(source, ops).is_some_and(keep)),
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
    // The streams above each stream: the writers of the names it reads.
    let parents: BTreeMap<&str, Vec<&str>> = reads
        .iter()
        .map(|(&stream, names)| {
            let above = names
                .iter()
                .flat_map(|name| writers.get(name).into_iter().flatten().copied())
                .collect();
            (stream, above)
        })
        .collect();
    let windows: BTreeMap<&str, Unbounded> = streams
        .iter()
        .filter_map(|(&name, &(source, ops))| {
            Some((name, goes_on(source, ops).filter(|&kind| keep(kind))?))
        })
        .collect();
    let mut first = BTreeMap::new();
    let mut found = Vec::new();
    for (&reader, &(source, ops)) in &streams {
        if !closes_on_the_clock(&patterns, source, ops) {
            continue;
        }
        if let Some((window, kind)) = first_above(reader, &parents, &windows, &mut first) {
            found.push(UnboundedRead {
                reader: reader.to_string(),
                window: window.to_string(),
                kind,
            });
        }
    }
    found
}

/// The first stream by name above `stream`, through any chain of streams,
/// whose window's events go on, with that window.
///
/// Each stream's is worked out once, from those of the streams it reads,
/// and kept in `first`: the work grows with the reads of the program, not
/// with its readers times the streams above each. In a circle, which the
/// load refuses first (E042), a stream met again on the way up adds nothing,
/// and a stream that reads its own events is not the window above itself.
fn first_above<'a>(
    stream: &'a str,
    parents: &BTreeMap<&'a str, Vec<&'a str>>,
    windows: &BTreeMap<&'a str, Unbounded>,
    first: &mut BTreeMap<&'a str, Option<(&'a str, Unbounded)>>,
) -> Option<(&'a str, Unbounded)> {
    let above = |name: &str| parents.get(name).into_iter().flatten().copied();
    let mut on_the_way: BTreeSet<&str> = BTreeSet::new();
    // Each stream, and whether the streams above it are worked out.
    let mut todo = vec![(stream, false)];
    while let Some((name, ready)) = todo.pop() {
        if first.contains_key(name) {
            continue;
        }
        if !ready {
            if on_the_way.insert(name) {
                todo.push((name, true));
                todo.extend(above(name).map(|parent| (parent, false)));
            }
            continue;
        }
        let best = above(name)
            .filter(|&parent| parent != name)
            .flat_map(|parent| {
                let own = windows.get(parent).map(|&kind| (parent, kind));
                own.into_iter().chain(first.get(parent).copied().flatten())
            })
            .min_by_key(|&(name, _)| name);
        first.insert(name, best);
    }
    first.get(stream).copied().flatten()
}

/// Each stream that closes on the clock and reads a session window or a
/// count window whose events go on, refused.
pub(super) fn check_session_reads(v: &mut Validator, program: &Program) {
    let found = unbounded_reads(program);
    if found.is_empty() {
        return;
    }
    let spans: BTreeMap<&str, Span> = program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::StreamDecl { name, .. } => Some((name.as_str(), s.span)),
            _ => None,
        })
        .collect();
    let span_of = |stream: &str| spans.get(stream).copied().unwrap_or(Span::new(0, 0));
    for read in found {
        v.diagnostics.push(Diagnostic {
            severity: Severity::Error,
            span: span_of(&read.reader),
            message: read.message(),
            code: Some(SESSION_READ),
            hint: Some(read.hint()),
            related: vec![RelatedSpan {
                span: span_of(&read.window),
                message: format!("the {}, whose events go on", read.kind.name()),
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

/// The window of a stream whose events go on, with no `.aggregate()`
/// after it, when nothing bounds how far behind the clock it gives them: a
/// session window, or a count window, sliding or not. A join's `.window()`
/// is how far apart the events of a match can be.
fn goes_on(source: &StreamSource, ops: &[StreamOp]) -> Option<Unbounded> {
    if matches!(source, StreamSource::Join(_)) {
        return None;
    }
    ops.iter().enumerate().find_map(|(at, op)| {
        let StreamOp::Window(w) = op else {
            return None;
        };
        let kind = if w.session_gap.is_some() {
            Unbounded::Session
        } else if is_time_window(w) {
            return None;
        } else if w.sliding.is_some() {
            Unbounded::SlidingCount
        } else {
            Unbounded::Count
        };
        (!ops[at + 1..]
            .iter()
            .any(|op| matches!(op, StreamOp::Aggregate(_))))
        .then_some(kind)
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
