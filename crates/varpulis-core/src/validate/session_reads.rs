//! A stream that closes on the clock reads no session window whose events
//! go on, through any chain of streams.
//!
//! A stream closes on the clock when it holds a time window, or a pattern
//! that time completes: a negated step (`-> NOT B`), or a closure that ends
//! the pattern under `.longest()` or `.subsets()`. A session window with no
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
    EmissionMode, Expr, KleeneOp, Program, SasePatternExpr, Stmt, StreamOp, StreamSource,
    WindowArgs,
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

/// Whether time completes some of a stream's matches: a negated step, or a
/// closure that ends the pattern under `.longest()` or `.subsets()`. With
/// no mode written, a pattern takes `.longest()` when one of its closures
/// is a trend (`.increasing()`, `.decreasing()`, a `where` that reads the
/// closure's own alias), `.each()` otherwise.
fn time_completes(
    patterns: &BTreeMap<&str, &SasePatternExpr>,
    source: &StreamSource,
    ops: &[StreamOp],
) -> bool {
    let reads_itself = |filter: Option<&Expr>, alias: Option<&str>| {
        filter.zip(alias).is_some_and(|(f, a)| f.mentions_name(a))
    };
    // Whether a step is negated, whether the last step is a closure, and
    // whether a closure is a trend.
    let (negated, ends_in_closure, trend) = match source {
        StreamSource::Ident(name) if patterns.contains_key(name.as_str()) => {
            let expr = patterns[name.as_str()];
            let closure =
                |kleene: &Option<KleeneOp>| matches!(kleene, Some(KleeneOp::Plus | KleeneOp::Star));
            let items = expr.items();
            (
                items.iter().any(|item| item.event_type.starts_with('!')),
                super::at_load::last_step(expr).is_some_and(|item| closure(&item.kleene)),
                items.iter().any(|item| {
                    closure(&item.kleene)
                        && (item.monotonic.is_some()
                            || reads_itself(item.filter.as_ref(), item.alias.as_deref()))
                }),
            )
        }
        _ => {
            // A sequence written in the stream: its source, then its `->`
            // steps, none of them negated.
            let clauses: Vec<_> = ops
                .iter()
                .filter_map(|op| match op {
                    StreamOp::FollowedBy(clause) => Some(clause),
                    _ => None,
                })
                .collect();
            let source_closure = matches!(source, StreamSource::AllWithAlias { .. });
            let sequence = !clauses.is_empty()
                || ops
                    .iter()
                    .any(|op| matches!(op, StreamOp::Not(_) | StreamOp::Within(_)));
            if !sequence {
                return false;
            }
            (
                false,
                clauses
                    .last()
                    .map_or(source_closure, |clause| clause.match_all),
                clauses.iter().any(|clause| {
                    clause.match_all
                        && (clause.monotonic.is_some()
                            || reads_itself(clause.filter.as_ref(), clause.alias.as_deref()))
                }),
            )
        }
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
