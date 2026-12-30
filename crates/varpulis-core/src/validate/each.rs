//! The word `each` before a step (`A -> each B`): every event that the step takes
//! continues the match, where a step takes the first alone. It goes before a step that
//! takes one event and follows another.

use super::session_reads::Compiled;
use super::{Severity, Validator};
use crate::ast::*;
use crate::span::Span;

/// `each` before a step that it does not go with.
const NOT_THERE: &str = "E095";
/// `each` before the first event of a pattern, or of a stream: the parser says that.
pub const BEFORE_THE_FIRST: &str =
    "`each` before the first event: every one starts a match already";
/// What to write.
pub const AFTER_A_STEP: &str =
    "remove it, or write it before a step that follows another: in `A -> each B`, every B \
     that follows continues the match";
/// `each` before a group of steps, `A -> each (B or C)`: the parser says that too, and
/// what follows.
pub const BEFORE_A_GROUP: &str = "`each` stands before one event, not before a group";
/// What to write.
pub const BEFORE_AN_EVENT: &str =
    "write it before an event: `A -> each B -> C` for a sequence, and one pattern for each \
     event of an `or`, `A -> each B` and `A -> each C`";
/// `each each`, before a type of another name.
pub const TWICE: &str = "`each` is written once before a step";
/// What to write.
pub const ONCE: &str = "remove one: in `A -> each B`, every B that follows continues the match";

/// `each` among the steps of `sequence(…)`, after its first: the parser says that. Before
/// the first it says [`BEFORE_THE_FIRST`].
pub const NOT_IN_SEQUENCE: &str = "`each` is not read in `sequence(…)`";
/// What to write.
pub const WITH_ARROWS: &str = "write the steps with `->`: `A as a -> each B as b`";

/// `each` before the absence of `name` among the steps of a stream, which has none there:
/// why it is refused and what to write. The parser says that.
pub fn before_an_absence_in_a_stream(name: &str) -> (String, String) {
    (
        on_an_absence(name),
        format!(
            "remove `each`: `.not({name})` after the steps watches the whole match, and a named \
             pattern watches one gap (`pattern P = A -> NOT {name} -> C`)"
        ),
    )
}

/// `each` on `NOT name`.
fn on_an_absence(name: &str) -> String {
    format!("`each` on `NOT {name}`")
}

/// Where an item of a named pattern stands, for the word `each` before it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    /// It starts the pattern.
    First,
    /// It is the first step of an alternative of an `or`.
    Alternative,
    /// It is an operand of an `and`.
    Operand,
    /// It follows a step.
    After,
}

/// E095 on each `each` of a named pattern that is before a step that it does not go with.
pub(super) fn check_pattern(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    check_items(v, expr, span, Place::First);
}

/// [`check_pattern`], of a part that stands at `place`.
fn check_items(v: &mut Validator, expr: &SasePatternExpr, span: Span, place: Place) {
    match expr {
        SasePatternExpr::Seq(items) => {
            for (i, item) in items.iter().enumerate().filter(|(_, item)| item.each) {
                let place = if i == 0 { place } else { Place::After };
                let absent = item.event_type.strip_prefix('!');
                let name = absent.unwrap_or(&item.event_type);
                let closure = item.kleene.is_some().then_some(item.monotonic.is_some());
                let refused = beside(name, absent.is_some(), closure).or(match place {
                    Place::After => None,
                    Place::First => Some((BEFORE_THE_FIRST.to_string(), AFTER_A_STEP.to_string())),
                    Place::Alternative => Some((
                        format!("`each {name}` starts an alternative of an `or`"),
                        format!(
                            "an `or` is over once an event has taken one of its alternatives: \
                             remove `each`, or write a stream for each alternative \
                             (`A -> each {name}`)"
                        ),
                    )),
                    Place::Operand => Some((
                        format!("`each {name}` inside an `and`"),
                        "an `and` takes one event for each of its operands, in any order: remove \
                         `each`"
                            .to_string(),
                    )),
                });
                if let Some((message, hint)) = refused {
                    v.emit_with_hint(Severity::Error, span, NOT_THERE, message, hint);
                }
            }
        }
        SasePatternExpr::FollowedBy(parts) => {
            for (i, part) in parts.iter().enumerate() {
                check_items(v, part, span, if i == 0 { place } else { Place::After });
            }
        }
        SasePatternExpr::Or(alternatives) => {
            let place = match place {
                Place::After => Place::Alternative,
                other => other,
            };
            for alternative in alternatives {
                check_items(v, alternative, span, place);
            }
        }
        SasePatternExpr::And(operands) => {
            for operand in operands {
                check_items(v, operand, span, Place::Operand);
            }
        }
    }
}

/// What `each` says beside another word on one step, that of the type `name`: why it is
/// refused and what to write. `closure`: whether the step is one, and a trend.
fn beside(name: &str, absent: bool, closure: Option<bool>) -> Option<(String, String)> {
    if absent {
        return Some((
            on_an_absence(name),
            format!(
                "an absence takes no event: remove `each`, or write it before the step after \
                 the absence (`A -> NOT {name} -> each C`)"
            ),
        ));
    }
    let trend = closure?;
    Some(if trend {
        (
            format!("`each` on a trend of `{name}`"),
            "a trend holds its events in one match: remove `each`".to_string(),
        )
    } else {
        (
            format!("`each` and `all` on `{name}`"),
            format!(
                "keep one: with `each {name}` the match goes on from each `{name}` by itself, \
                 and `all {name}` is a closure, which holds those that it took"
            ),
        )
    })
}

/// E095 on the steps and the `.not()`s written in a stream that `each` does not go with,
/// and on the `.strict()` or `.stnm()` of a stream whose sequence has the word.
pub(super) fn check_stream(
    v: &mut Validator,
    program: &Program,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let at = |i: usize| op_spans.get(i).copied().unwrap_or(span);
    for (i, op) in ops.iter().enumerate() {
        let refused = match op {
            StreamOp::FollowedBy(clause) if clause.each => {
                let trend = clause.monotonic.is_some();
                let closure = (clause.match_all || trend).then_some(trend);
                beside(&clause.event_type, false, closure)
            }
            StreamOp::Not(clause) if clause.each => Some((
                format!("`.not(each {})`", clause.event_type),
                "a `.not()` cancels a match at the first event that it names: remove `each`"
                    .to_string(),
            )),
            _ => None,
        };
        if let Some((message, hint)) = refused {
            v.emit_with_hint(Severity::Error, at(i), NOT_THERE, message, hint);
        }
    }
    let one_way = ops.iter().enumerate().find_map(|(i, op)| match op {
        StreamOp::SelectionMode(SelectionMode::Strict) => Some((
            i,
            ".strict()",
            "each step takes the event right after the one before it",
        )),
        StreamOp::SelectionMode(SelectionMode::Stnm) => {
            Some((i, ".stnm()", "each event has one place in one match"))
        }
        _ => None,
    });
    let Some((i, name, says)) = one_way else {
        return;
    };
    let declared = |name: &str| {
        program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl { name: n, expr, .. } if n == name => Some(expr),
            _ => None,
        })
    };
    let pattern = Compiled::of(source, ops, &declared);
    let of_each = pattern.and_then(|pattern| pattern.step_of_each());
    if let Some(step) = of_each {
        v.emit_with_hint(
            Severity::Error,
            at(i),
            NOT_THERE,
            format!("`{name}` on a sequence with `each {step}`"),
            format!("under `{name}` {says}: remove one of the two"),
        );
    }
}
