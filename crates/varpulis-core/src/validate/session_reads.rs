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
/// `.subsets()`. With no mode written, a pattern takes `.longest()` when one
/// of its closures is a trend ([`is_trend`]), `.each()` otherwise.
///
/// The engine reads the sequence written in the stream when the stream has
/// a `->` or a `sequence()` source, and the named pattern its source names
/// otherwise; any other stream has no pattern.
fn time_completes(
    patterns: &BTreeMap<&str, &SasePatternExpr>,
    source: &StreamSource,
    ops: &[StreamOp],
) -> bool {
    let clauses: Vec<&FollowedByClause> = ops
        .iter()
        .filter_map(|op| match op {
            StreamOp::FollowedBy(clause) => Some(clause),
            _ => None,
        })
        .collect();
    // Whether a step is negated, whether the pattern ends on a closure, and
    // whether a closure is a trend.
    let (negated, ends_in_closure, trend) = if !clauses.is_empty()
        || matches!(source, StreamSource::Sequence(_))
    {
        // The source, a closure for `all`, then the `->` steps, a closure
        // each for `all` or a trend operator; none is negated. No
        // condition of the source's own reads its alias: a `.where()`
        // before the first `->` that does is refused (E022).
        let aliases = sequence_aliases(source, &clauses);
        let is_alias = |name: &str| aliases.contains(&name);
        let closure = |clause: &FollowedByClause| clause.match_all || clause.monotonic.is_some();
        (
            false,
            clauses.last().is_some_and(|clause| closure(clause)),
            clauses.iter().any(|clause| {
                closure(clause)
                    && is_trend(
                        clause.alias.as_deref(),
                        clause.monotonic.is_some(),
                        clause.filter.as_ref(),
                        &is_alias,
                    )
            }),
        )
    } else {
        let Some(expr) = (match source {
            StreamSource::Ident(name) => patterns.get(name.as_str()),
            _ => None,
        }) else {
            return false;
        };
        let items = expr.items();
        let is_alias = |name: &str| items.iter().any(|item| item.alias.as_deref() == Some(name));
        (
            items.iter().any(|item| item.event_type.starts_with('!')),
            ends_on_closure(expr, false),
            items.iter().any(|item| {
                is_closure(item)
                    && is_trend(
                        item.alias.as_deref(),
                        item.monotonic.is_some(),
                        item.filter.as_ref(),
                        &is_alias,
                    )
            }),
        )
    };
    let written = ops.iter().rev().find_map(|op| match op {
        StreamOp::EmissionMode(mode) => Some(mode),
        _ => None,
    });
    let at_end = match written {
        Some(mode) => !matches!(mode, EmissionMode::Each),
        None => trend,
    };
    negated || (ends_in_closure && at_end)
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

/// Whether the pattern the engine compiles of `expr` ends on a closure: one
/// after which the pattern accepts its run (`has_final_kleene`). `before`
/// says whether what precedes `expr` ends on one, which an empty sequence
/// passes on.
fn ends_on_closure(expr: &SasePatternExpr, before: bool) -> bool {
    match expr {
        SasePatternExpr::Seq(items) => items.last().map_or(before, is_closure),
        SasePatternExpr::FollowedBy(parts) => parts
            .iter()
            .fold(before, |before, part| ends_on_closure(part, before)),
        SasePatternExpr::Or(alternatives) => alternatives
            .iter()
            .any(|alternative| ends_on_closure(alternative, before)),
        // Its operands are single events, and it ends in a state of its own.
        SasePatternExpr::And(_) => false,
    }
}

/// Whether the engine compiles an item of a named pattern as a closure: one
/// that repeats, unless it is negated, which the engine compiles as an
/// absence.
fn is_closure(item: &SasePatternItem) -> bool {
    item.kleene.is_some() && !item.event_type.starts_with('!')
}

/// Whether a closure is a trend, as the engine finds one (`is_greedy`): it
/// takes its events as an alias, with `.increasing()` or `.decreasing()`,
/// or with a condition that reads that alias ([`condition_reads`]).
/// `is_alias` says which names the pattern's steps take their events as.
fn is_trend(
    alias: Option<&str>,
    monotonic: bool,
    filter: Option<&Expr>,
    is_alias: &dyn Fn(&str) -> bool,
) -> bool {
    alias.is_some_and(|alias| {
        monotonic || filter.is_some_and(|filter| condition_reads(filter, alias, is_alias))
    })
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
