//! A stream that closes on the clock reads no session window and no count
//! window of more than one event whose events go on, through any chain of
//! streams.
//!
//! A stream closes on the clock when it holds a time window, or a pattern
//! that time completes: a negated step (`-> NOT B`), or a closure that ends
//! the pattern under `.longest()` or `.subsets()`, the mode a closure whose
//! condition reads a field of its alias takes when none is written. The
//! check reads the pattern as the engine compiles it. An outer join does
//! too: it gives an event alone once the clocks have passed the last instant
//! at which another can match it.
//!
//! A session window with no `.aggregate()` after it passes each of its
//! events on at its own time, once its session closes. An event out of
//! order within the gap before a session's first event joins the session,
//! so a chain of them takes it back as far as where the session before it
//! closed, whatever the clock: nothing bounds how far behind the clock what
//! such a window gives can be. A count window of more than one event with
//! no `.aggregate()` after it, sliding or not, by key or not, passes each
//! event it holds on at its own time when it gives a result, and a window
//! that does not fill, or a key that gets no more events, holds its events
//! for as long as the input goes on: nothing bounds how far behind the
//! clock what it gives can be either. A window, a pattern or an outer join
//! below either would count those events late, complete before them, or
//! wait for sessions that may never close.
//! Such a program is refused when it loads, by this validator and by the
//! engine. A count window of one event gives an event on only as it comes,
//! and holds none: any stream reads it.
//!
//! With an `.aggregate()`, each session gives one result, at its last
//! instant, which the clock that closes the session has just passed, and
//! each count window one result, at the time of the event that filled it.
//! An inner join below takes an event out of order by its own rule (its
//! `lag:`), a pattern that time does not complete takes events in the order
//! they arrive, and a count window or a stream that only emits does not close
//! on the clock: these read such a window as it is, in place of a stream
//! that closes on the clock. The walk goes on through them, so a stream
//! that closes on the clock below one of them is refused too.

use std::collections::BTreeMap;

use super::step_words::{Word, Worded};
use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    BinOp, EmissionMode, Expr, FollowedByClause, JoinType, Program, SasePatternExpr,
    SasePatternItem, Stmt, StreamOp, StreamSource, UnaryOp, UntilClause, WindowArgs,
};
use crate::event::every_event_has;
use crate::span::Span;

/// A stream that closes on the clock reads a session window or a count
/// window whose events go on.
const SESSION_READ: &str = "E017";

/// A window whose events go on, with nothing to bound how far behind the
/// clock it gives them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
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
        let why = match self.kind {
            Unbounded::Session => "a session window passes each of its events on when the \
                 session closes, at its own time, which can be any distance behind the clock"
                .to_string(),
            Unbounded::Count | Unbounded::SlidingCount => format!(
                "the {kind} of stream '{window}' passes each event it holds on when it gives a \
                 result, at the event's own time, which can be any distance behind the clock: \
                 a window that does not fill holds its events for as long as the input goes \
                 on, and stream '{reader}' would count them late or give its results without \
                 them"
            ),
        };
        match self.kind {
            Unbounded::Session => format!(
                "{why}; with an `.aggregate()`, each session gives one result, at its last \
                 instant. An inner join, a count window or a stream that only emits may read \
                 the session window as it is"
            ),
            Unbounded::Count | Unbounded::SlidingCount => format!(
                "{why}. With an `.aggregate()` after the {kind}, each result is one event, at \
                 the time of the event that filled it. In place of stream '{reader}', an inner \
                 join, a pattern that time does not complete, a count window or a stream that \
                 only emits may read the {kind} itself"
            ),
        }
    }
}

/// Each read E017 refuses, by reader name.
///
/// Each stream that closes on the clock and reads, through any chain of
/// streams, a session window or a count window whose events go on, with the
/// first such window by name, the stream itself left out.
pub fn unbounded_reads(program: &Program) -> Vec<UnboundedRead> {
    reads_of(program, |_| true)
}

/// The reads of session windows alone, as `(reader, session)`.
///
/// Each stream that closes on the clock and reads, through any chain of
/// streams, a session window whose events go on, by reader name, each with
/// the first such window by name, the stream itself left out. The count
/// windows' are in [`unbounded_reads`]. A stream's window is the first with
/// no `.aggregate()` after it: on a stream with two windows, which the
/// load refuses (E012), that can be a session window after an aggregated
/// one.
pub fn session_reads(program: &Program) -> Vec<(String, String)> {
    reads_of(program, |kind| kind == Unbounded::Session)
        .into_iter()
        .map(|read| (read.reader, read.window))
        .collect()
}

/// What the validator and the engine say of a stream [`session_reads`]
/// found, as [`UnboundedRead::message`] does.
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
    // Each stream by its place in name order, and the places of the streams
    // it reads: the writers of the names it reads.
    let names: Vec<&str> = streams.keys().copied().collect();
    let place: BTreeMap<&str, usize> = names.iter().enumerate().map(|(at, &n)| (n, at)).collect();
    let parents: Vec<Vec<usize>> = names
        .iter()
        .map(|name| {
            reads
                .get(name)
                .into_iter()
                .flatten()
                .flat_map(|read| writers.get(read).into_iter().flatten())
                .filter_map(|writer| place.get(writer).copied())
                .collect()
        })
        .collect();
    let windows: Vec<Option<Unbounded>> = streams
        .values()
        .map(|&(source, ops)| goes_on(source, ops).filter(|&kind| keep(kind)))
        .collect();
    let first = first_above_each(&parents, &windows);
    let mut found = Vec::new();
    for (at, (&reader, &(source, ops))) in streams.iter().enumerate() {
        if !closes_on_the_clock(&patterns, source, ops) {
            continue;
        }
        let Some(window) = first[at] else {
            continue;
        };
        let Some(kind) = windows[window] else {
            continue;
        };
        found.push(UnboundedRead {
            reader: reader.to_string(),
            window: names[window].to_string(),
            kind,
        });
    }
    found
}

/// For each stream, by its place in name order, the first stream by name
/// above it, through any chain of streams, whose window's events go on
/// (`windows`), the stream itself left out; `parents` gives the places of
/// the streams each reads.
///
/// The streams of a circle, which the load refuses first (E042), each read
/// all the others and themselves. Each circle is worked out once, as one
/// step of the chain, from the circles above it, which come first (the
/// strongly connected components of Tarjan's algorithm): the work grows
/// with the reads of the program.
fn first_above_each(parents: &[Vec<usize>], windows: &[Option<Unbounded>]) -> Vec<Option<usize>> {
    const UNMET: usize = usize::MAX;
    let n = parents.len();
    // The order each stream is met in, the earliest met that it reaches
    // back to, the streams met and not yet in a circle, and the circle of
    // each stream.
    let (mut met, mut low) = (vec![UNMET; n], vec![0; n]);
    let (mut open, mut is_open) = (Vec::new(), vec![false; n]);
    let mut circle_of = vec![UNMET; n];
    // Each circle's streams, a circle after those above it.
    let mut circles: Vec<Vec<usize>> = Vec::new();
    let mut count = 0;
    for root in 0..n {
        if met[root] != UNMET {
            continue;
        }
        // The streams on the way up, each with the next of its parents.
        let mut way = vec![(root, 0)];
        (met[root], low[root]) = (count, count);
        count += 1;
        open.push(root);
        is_open[root] = true;
        while let Some(&(stream, next)) = way.last() {
            if let Some(&parent) = parents[stream].get(next) {
                if let Some(top) = way.last_mut() {
                    top.1 += 1;
                }
                if met[parent] == UNMET {
                    (met[parent], low[parent]) = (count, count);
                    count += 1;
                    open.push(parent);
                    is_open[parent] = true;
                    way.push((parent, 0));
                } else if is_open[parent] {
                    low[stream] = low[stream].min(met[parent]);
                }
                continue;
            }
            way.pop();
            if let Some(&(below, _)) = way.last() {
                low[below] = low[below].min(low[stream]);
            }
            if low[stream] == met[stream] {
                let mut members = Vec::new();
                while let Some(member) = open.pop() {
                    is_open[member] = false;
                    circle_of[member] = circles.len();
                    members.push(member);
                    if member == stream {
                        break;
                    }
                }
                circles.push(members);
            }
        }
    }
    // For each circle, its first two streams whose events go on, and the
    // first such above it, through the circles it reads.
    let mut own: Vec<[Option<usize>; 2]> = Vec::with_capacity(circles.len());
    let mut up: Vec<Option<usize>> = Vec::with_capacity(circles.len());
    for (id, members) in circles.iter().enumerate() {
        let mut held: Vec<usize> = members
            .iter()
            .copied()
            .filter(|&m| windows[m].is_some())
            .collect();
        held.sort_unstable();
        let above = members
            .iter()
            .flat_map(|&m| &parents[m])
            .map(|&parent| circle_of[parent])
            .filter(|&circle| circle != id)
            .flat_map(|circle| [own[circle][0], up[circle]])
            .flatten()
            .min();
        own.push([held.first().copied(), held.get(1).copied()]);
        up.push(above);
    }
    (0..n)
        .map(|stream| {
            let id = circle_of[stream];
            // The others of its circle, which it reads: a stream is not the
            // window above itself.
            let others = own[id].into_iter().flatten().find(|&m| m != stream);
            others.into_iter().chain(up[id]).min()
        })
        .collect()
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
/// completes some of its pattern's matches, or it is an outer join, which
/// gives alone the events that nothing can match any more.
fn closes_on_the_clock(
    patterns: &BTreeMap<&str, &SasePatternExpr>,
    source: &StreamSource,
    ops: &[StreamOp],
) -> bool {
    let join = match source {
        StreamSource::Join(clauses) => clauses.first().map(|clause| clause.join_type),
        _ => None,
    };
    if join.is_some_and(|kind| kind != JoinType::Inner) {
        return true;
    }
    let time_window = join.is_none()
        && ops
            .iter()
            .any(|op| matches!(op, StreamOp::Window(w) if is_time_window(w)));
    time_window || time_completes(patterns, source, ops)
}

/// A window of event time, a size or a session gap, where a count window
/// counts a whole number of events.
fn is_time_window(w: &WindowArgs) -> bool {
    w.session_gap.is_some() || super::args::count(&w.duration).is_none()
}

/// The window of a stream whose events go on, with no `.aggregate()`
/// after it, when nothing bounds how far behind the clock it gives them: a
/// session window, or a count window of more than one event, sliding or
/// not. A count window of one event gives an event on only as it comes,
/// and holds none. A join's `.window()` is how far apart the events of a
/// match can be. On a stream with two windows, which the load refuses
/// (E012), the first with no `.aggregate()` after it counts.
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
        } else if is_time_window(w) || super::args::count(&w.duration) == Some(1) {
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
/// `.subsets()` ([`Compiled::emits_at_end`]). Before a closure that ends at an event,
/// `A -> all B until C`, the engine waits for either of the two, in a step that is negated:
/// it has none where the pattern starts with the closure.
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
    let negated =
        match &pattern {
            Compiled::Written { clauses, .. } => clauses.iter().any(|step| step.until.is_some()),
            Compiled::Named { expr, .. } => expr.items().iter().enumerate().any(|(i, item)| {
                item.event_type.starts_with('!') || (i > 0 && item.until.is_some())
            }),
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
    /// Whether `strict` comes after its `all`: it ends at the first event that it refuses.
    pub(super) all_strict: bool,
    /// The event that ends it, `until C`.
    pub(super) until: Option<&'a UntilClause>,
}

impl Closure<'_> {
    /// Its words, as [`all_of`] gives them.
    pub(super) fn written(&self) -> String {
        all_of(self.event_type, self.all_strict)
    }
}

/// A closure of `event_type`, as its program writes it: `all B`, `all strict B`.
pub(super) fn all_of(event_type: &str, all_strict: bool) -> String {
    let strict = if all_strict { "strict " } else { "" };
    format!("all {strict}{event_type}")
}

impl<'a> From<&'a FollowedByClause> for Closure<'a> {
    fn from(clause: &'a FollowedByClause) -> Self {
        Self {
            event_type: &clause.event_type,
            alias: clause.alias.as_deref(),
            filter: clause.filter.as_ref(),
            monotonic: clause.monotonic.is_some(),
            all_strict: clause.all_strict,
            until: clause.until.as_deref(),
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
            all_strict: item.all_strict,
            until: item.until.as_deref(),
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

    /// The closure that the pattern starts with, if it does.
    pub(super) fn starts_on_closure(&self) -> Option<Closure<'a>> {
        match self {
            Self::Written {
                source:
                    StreamSource::AllWithAlias {
                        name,
                        alias,
                        all_strict,
                        until,
                    },
                ..
            } => Some(Closure {
                event_type: name,
                alias: alias.as_deref(),
                filter: None,
                monotonic: false,
                all_strict: *all_strict,
                until: until.as_deref(),
            }),
            Self::Written { .. } => None,
            Self::Named { expr, .. } => starts_on_closure(expr),
        }
    }

    /// The first step that `word` stands before, if any.
    pub(super) fn step_after(&self, word: Word) -> Option<Worded<'a>> {
        let has_it = |step: &Worded<'_>| step.has(word);
        match self {
            Self::Written { source, clauses } => {
                let steps = clauses.iter().map(|clause| Worded::from(*clause));
                Worded::source(source).into_iter().chain(steps).find(has_it)
            }
            Self::Named { expr, .. } => {
                let items = expr.items().into_iter();
                items.map(Worded::from).find(has_it)
            }
        }
    }

    /// Whether `strict` stands before each step that a match waits for: at the next event
    /// that the pattern reads, it goes on or it is over.
    pub(super) fn is_strict_at_each_step(&self) -> bool {
        let steps = match self {
            Self::Written { source, clauses } => {
                let one = !matches!(source, StreamSource::Sequence(decl) if decl.steps.len() > 1);
                one && clauses.iter().all(|clause| clause.strict)
            }
            Self::Named { expr, .. } => is_strict_at_each_step(expr, false),
        };
        steps && self.starts_on_closure().is_none()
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
            None => self.has_a_trend(),
        }
    }

    /// Whether one of its closures is a trend ([`Self::is_trend`]).
    pub(super) fn has_a_trend(&self) -> bool {
        self.closures()
            .into_iter()
            .any(|closure| self.is_trend(closure))
    }

    /// The closures that may be trends. A sequence written in a stream has
    /// one for each `->` step that is `all` or a trend operator. Its source
    /// is a closure for `all`, and never a trend: no condition of the
    /// source's own reads its alias, and a `.where()` before the first `->`
    /// that does is refused (E022).
    pub(super) fn closures(&self) -> Vec<Closure<'a>> {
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
    /// (`is_greedy`): it has `.increasing()` or `.decreasing()`, or a
    /// condition that reads the closure's own alias ([`condition_reads`]),
    /// which knows the aliases of the pattern's steps.
    pub(super) fn is_trend(&self, closure: Closure<'_>) -> bool {
        let aliases = self.aliases();
        let is_alias = |name: &str| aliases.contains(&name);
        let own = closure.alias.zip(closure.filter);
        closure.monotonic
            || own.is_some_and(|(alias, filter)| condition_reads(filter, alias, &is_alias))
    }

    /// Whether the pattern ends on `closure`, one of its own.
    pub(super) fn ends_on(&self, closure: Closure<'_>) -> bool {
        let itself = |of: Closure<'_>| of.event_type.as_ptr() == closure.event_type.as_ptr();
        self.ends_on_closure(&itself).is_some()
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

/// The closure that `expr` starts with, if it does.
fn starts_on_closure(expr: &SasePatternExpr) -> Option<Closure<'_>> {
    match expr {
        SasePatternExpr::Seq(items) => {
            let first = items.first().filter(|item| is_closure(item))?;
            Some(Closure::from(first))
        }
        SasePatternExpr::FollowedBy(parts) => starts_on_closure(parts.first()?),
        SasePatternExpr::Or(alternatives) => alternatives.iter().find_map(starts_on_closure),
        SasePatternExpr::And(_) => None,
    }
}

/// Whether `strict` stands before each step of `expr` that comes after another, which its first
/// one does if `after`. An absence is no step, and an `and` waits for the event of an operand
/// whatever comes before it.
fn is_strict_at_each_step(expr: &SasePatternExpr, after: bool) -> bool {
    match expr {
        SasePatternExpr::Seq(items) => items.iter().enumerate().all(|(at, item)| {
            let follows = after || at > 0;
            !follows || item.strict || item.event_type.starts_with('!')
        }),
        SasePatternExpr::FollowedBy(parts) => {
            let mut parts = parts.iter().enumerate();
            parts.all(|(at, part)| is_strict_at_each_step(part, after || at > 0))
        }
        SasePatternExpr::Or(alternatives) => {
            let mut alternatives = alternatives.iter();
            alternatives.all(|alternative| is_strict_at_each_step(alternative, after))
        }
        SasePatternExpr::And(_) => false,
    }
}

/// Whether the engine compiles an item of a named pattern as a closure: one
/// that repeats, unless it is negated, which the engine compiles as an
/// absence.
pub(super) fn is_closure(item: &SasePatternItem) -> bool {
    item.kleene.is_some() && !item.event_type.starts_with('!')
}

/// Whether the engine compiles a `->` step as a closure: `all`, or a trend
/// operator, which takes each event that keeps the trend.
pub(super) fn is_step_closure(clause: &FollowedByClause) -> bool {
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
            // The event's time and its type stay an expression: the
            // evaluator alone reads them.
            if every_event_has(field)
                || matches!(right.as_ref(), Expr::Member { member, .. } if every_event_has(member))
            {
                return expr.reads_alias(alias);
            }
            match right.literal() {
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
