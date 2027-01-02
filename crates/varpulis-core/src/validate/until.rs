//! The event that ends a closure, `until C` after it. In `A -> all B until C` the closure
//! takes no B from the first C past the A, and that C is not in the match.
//!
//! What is no closure has nothing for `until` to end, and some closures end by themselves: a
//! trend, and each one of a pattern under `.strict()`. One that every event of its own would end
//! holds none that a closure is for.

use std::cell::LazyCell;

use super::session_reads::{is_closure, is_step_closure, Closure, Compiled};
use super::step_words::{trend, Refusal, Trend, Worded};
use super::{Severity, Validator};
use crate::ast::{
    Program, SasePatternExpr, SelectionMode, Stmt, StreamOp, StreamSource, UntilClause,
};
use crate::span::Span;

/// An `until` after a step whose end it does not say, or that says it in two ways.
pub(super) const ENDS_NOTHING: &str = "E096";

/// How to end a closure at the first of several events.
pub(super) const EITHER: &str = "To end it at whichever of several events comes first, name a \
    stream of them, `stream End = merge(C, D)`, and write `all B until End`";

/// The events that end the closures of a sequence written in a stream, each with the place of
/// its closure among `ops` (`None`: the source).
pub(super) fn ends<'a>(
    source: &'a StreamSource,
    ops: &'a [StreamOp],
) -> impl Iterator<Item = (&'a UntilClause, Option<usize>)> {
    let of_the_source = match source {
        StreamSource::AllWithAlias { until, .. } => until.as_deref(),
        _ => None,
    };
    let of_the_steps = ops.iter().enumerate().filter_map(|(at, op)| match op {
        StreamOp::FollowedBy(step) => step.until.as_deref().map(|end| (end, Some(at))),
        _ => None,
    });
    let of_the_source = of_the_source.into_iter().map(|end| (end, None));
    of_the_source.chain(of_the_steps)
}

/// E096 on each `until` of the named pattern `expr` that is after a step whose end it does not
/// say.
pub(super) fn check_pattern(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    let pattern = Compiled::Named { name: "", expr };
    for item in expr.items() {
        let Some(end) = item.until.as_deref() else {
            continue;
        };
        let trend = is_closure(item).then(|| trend(&pattern, Closure::from(item)));
        let refused = refusal(Worded::from(item), end, trend.flatten());
        if let Some((message, hint)) = refused {
            v.emit_with_hint(Severity::Error, span, ENDS_NOTHING, message, hint);
        }
    }
}

/// E096 on each `until` written in a stream after a step whose end it does not say, or in a
/// `.not()`, and on the `.strict()` of a stream whose sequence has one: each of its closures
/// has an end by it.
pub(super) fn check_stream(
    v: &mut Validator,
    program: &Program,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let at = |i: usize| op_spans.get(i).copied().unwrap_or(span);
    let declared = |name: &str| {
        program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl { name: n, expr, .. } if n == name => Some(expr),
            _ => None,
        })
    };
    let pattern = LazyCell::new(|| Compiled::of(source, ops, &declared));
    let first = match source {
        StreamSource::AllWithAlias { until, .. } => until.as_deref(),
        _ => None,
    };
    let refused = first.zip(Worded::source(source));
    let refused = refused.and_then(|(end, step)| refusal(step, end, None));
    if let Some((message, hint)) = refused {
        v.emit_with_hint(Severity::Error, span, ENDS_NOTHING, message, hint);
    }
    for (i, op) in ops.iter().enumerate() {
        let refused = match op {
            StreamOp::FollowedBy(step) => step.until.as_deref().and_then(|end| {
                let pattern = pattern.as_ref().filter(|_| is_step_closure(step));
                let trend = pattern.and_then(|pattern| trend(pattern, Closure::from(step)));
                refusal(Worded::from(step), end, trend)
            }),
            StreamOp::Not(clause) => clause.until.as_deref().map(|end| {
                let end = &end.event_type;
                (
                    format!("`.not({} until {end})`", clause.event_type),
                    format!(
                        "a `.not()` cancels a match at the first event that it names: remove \
                         `until {end}`"
                    ),
                )
            }),
            StreamOp::SelectionMode(SelectionMode::Strict) => {
                let closure = pattern.as_ref().and_then(first_with_an_end);
                closure.map(|(closure, end)| {
                    (
                        format!("`.strict()` on a sequence with `{closure} until {end}`"),
                        "under `.strict()` a closure ends at the first event that it does not \
                         take: remove one of the two"
                            .to_string(),
                    )
                })
            }
            _ => None,
        };
        if let Some((message, hint)) = refused {
            v.emit_with_hint(Severity::Error, at(i), ENDS_NOTHING, message, hint);
        }
    }
}

/// What is refused of the `.where()` at `ops[i]`, before a `->`, where the step that it follows
/// is a closure with an `until`: it can be read as the condition of either.
pub(super) fn a_where(source: &StreamSource, ops: &[StreamOp], i: usize) -> Option<Refusal> {
    let step = ops[..i].iter().rev().find_map(|op| match op {
        StreamOp::FollowedBy(step) => Some(step),
        _ => None,
    });
    let closure = match step {
        Some(step) => is_step_closure(step).then(|| Closure::from(step)),
        None => Compiled::of(source, ops, &|_| None)?.starts_on_closure(),
    }?;
    let end = &closure.until?.event_type;
    let alias = closure.alias.map(|alias| format!(" as {alias}"));
    let written = format!(
        "{} where …{} until {end}",
        closure.written(),
        alias.unwrap_or_default()
    );
    let place = match step {
        Some(_) => format!("write `{written}`"),
        // That of a stream has none.
        None => {
            format!("name the pattern, where it has a place: `pattern P = {written} -> …`")
        }
    };
    Some((
        format!(
            "`.where(…)` after `until {end}` can be read as the condition of the closure or as \
             that of its end"
        ),
        format!("for its end, write `until {end} where …`. For the closure, {place}"),
    ))
}

/// The first closure of `pattern` that ends at an event, as it is written, and that event.
fn first_with_an_end(pattern: &Compiled<'_>) -> Option<(String, String)> {
    let mut closures = pattern
        .starts_on_closure()
        .into_iter()
        .chain(pattern.closures());
    closures.find_map(|closure| Some((closure.written(), closure.until?.event_type.clone())))
}

/// What is refused of `until end` after `step`: why, and what to write. `trend`: where the step
/// stands, if it is one. Of `each all B`, the two words are refused already (E095).
fn refusal(step: Worded<'_>, end: &UntilClause, trend: Option<Trend>) -> Option<Refusal> {
    let name = step.name;
    let UntilClause {
        event_type: end,
        filter,
    } = end;
    if step.absent {
        return Some((
            format!("`until {end}` on `NOT {name}`"),
            format!(
                "an absence is watched until the step after it comes: write `NOT {name} -> {end}`"
            ),
        ));
    }
    if let Some(trend) = trend {
        let why = match trend {
            Trend::Last => "a trend ends at the first event of its group that does not continue it",
            Trend::Before => {
                "a trend that does not end the pattern skips the events that do not continue it"
            }
        };
        return Some((
            format!("`until {end}` on a trend of `{name}`"),
            format!("{why}: remove `until {end}`"),
        ));
    }
    if step.all {
        return (name == end && filter.is_none()).then(|| {
            (
                format!("every `{name}` ends `all {name} until {end}`"),
                format!(
                    "say which of them does, `all {name} until {end} where …`; for one `{name}`, \
                     write `{name}`"
                ),
            )
        });
    }
    if step.each {
        return Some((
            format!("`each` and `until {end}` on `{name}`"),
            format!(
                "with `each {name}` the match goes on from each `{name}` by itself: write `all \
                 {name} until {end}`, or, in a named pattern, `NOT {end} -> each {name}` for each \
                 `{name}` before the first `{end}`"
            ),
        ));
    }
    Some(on_no_closure(Some(name), end))
}

/// What the parser says of an `until` that follows no step of a sequence, or that it reads in a
/// form that says nothing: the checker sees none of them.
///
/// `until` after `name`, which takes one event. `None`: after a source that is not one type.
pub fn on_no_closure(name: Option<&str>, end: &str) -> Refusal {
    match name {
        Some(name) => (
            format!("`until {end}` after `{name}`, which is no closure"),
            format!(
                "`until` ends a closure: write `all {name} until {end}` for each `{name}` before \
                 the first `{end}`, or `{name} -> {end}` for one `{name}`, then `{end}`"
            ),
        ),
        None => (
            format!("`until {end}` after a source that is no closure"),
            format!("`until` ends a closure, as in `A as a -> all B as b until {end}`"),
        ),
    }
}

/// `until` twice after one closure, `until first until second`.
pub fn twice(first: &str, second: &str) -> Refusal {
    (
        "`until` is written once after a closure".to_string(),
        format!(
            "remove one. To end at whichever of `{first}` and `{second}` comes first, name a \
             stream of both, `stream End = merge({first}, {second})`, and write `until End`"
        ),
    )
}

/// `until end as alias`.
pub fn with_an_alias(end: &str, alias: &str) -> Refusal {
    (
        format!("`as {alias}` after `until {end}`: that event is not in the match"),
        format!(
            "remove it, and write the step to have the event: `until {end} -> {end} as {alias}`. \
             An alias of the closure comes before `until`"
        ),
    )
}

/// `until word name`, `word` being one that stands before a step: `until NOT C`.
pub fn before_a_word(word: &str, name: &str) -> Refusal {
    (
        format!("`until` stands before the event that ends the closure, without `{word}`"),
        format!("write `until {name}`, with its condition after it: `until {name} where …`"),
    )
}

/// `until` after a group of steps, `(A -> all B) until end`.
pub fn after_a_group(end: &str) -> Refusal {
    (
        format!("`until {end}` after a group"),
        format!("write it right after the closure that it ends: `all B until {end}`"),
    )
}

/// `until (C or D)`.
pub fn before_a_group() -> Refusal {
    (
        "`until` stands before one event, not before a group".to_string(),
        "to end at whichever of several comes first, name a stream of them, `stream End = \
         merge(C, D)`, and write `until End`"
            .to_string(),
    )
}

/// `until` after a step of `sequence(…)`.
pub fn among_the_steps_of_a_call(end: &str) -> Refusal {
    (
        "`until` is not read in `sequence(…)`".to_string(),
        format!("write the steps with `->`: `A as a -> all B as b until {end}`"),
    )
}
