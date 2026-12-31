//! The words before a step. With `each` (`A -> each B`), every event that the step takes
//! continues the match, where a step takes the first alone. With `strict`
//! (`A -> strict B`), the step takes the event that comes right after the last one that the
//! match took, among those that the pattern reads, or the match is over. Both go before a
//! step that takes one event and follows another.

use super::session_reads::Compiled;
use super::{Severity, Validator};
use crate::ast::*;
use crate::span::Span;

/// A word before a step that it does not go with.
const NOT_THERE: &str = "E095";

/// A word that stands before a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Word {
    /// `A -> each B`.
    Each,
    /// `A -> strict B`.
    Strict,
}

/// Why a word is refused, and what to write.
pub type Refusal = (String, String);

/// What the parser says of a word that stands before no step of one event: it reads the word
/// there, and the checker sees none.
impl Word {
    /// The word called `name`, if it is one.
    pub fn named(name: &str) -> Option<Self> {
        [Self::Each, Self::Strict]
            .into_iter()
            .find(|word| word.name() == name)
    }

    /// The word, as it is written.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Each => "each",
            Self::Strict => "strict",
        }
    }

    /// Before the first event of a pattern, or of a stream.
    pub fn before_the_first(self) -> Refusal {
        let (says, meaning) = (self.name(), self.in_a_sequence());
        let why = match self {
            Self::Each => "`each` before the first event: every one starts a match already",
            Self::Strict => "`strict` before the first event, which comes after none",
        };
        (
            why.to_string(),
            format!(
                "remove it, or write it before a step that follows another: in `A -> {says} B`, \
                 {meaning}"
            ),
        )
    }

    /// Before a group of steps, `A -> each (B or C)`.
    pub fn before_a_group(self) -> Refusal {
        let says = self.name();
        // One pattern for each event of the `or`. `strict` reads the types that its pattern
        // names: each names the other's too.
        let one_each = match self {
            Self::Each => "`A -> each B` and `A -> each C`",
            Self::Strict => "`A -> NOT C -> strict B` and `A -> NOT B -> strict C`",
        };
        (
            format!("`{says}` stands before one event, not before a group"),
            format!(
                "write it before an event: `A -> {says} B -> C` for a sequence, and one pattern \
                 for each event of an `or`, {one_each}"
            ),
        )
    }

    /// Twice before a step, `each each`, before a type of another name.
    pub fn twice(self) -> Refusal {
        let (says, meaning) = (self.name(), self.in_a_sequence());
        (
            format!("`{says}` is written once before a step"),
            format!("remove one: in `A -> {says} B`, {meaning}"),
        )
    }

    /// Among the steps of `sequence(…)`, after its first. Before the first it is
    /// [`Self::before_the_first`].
    pub fn among_the_steps_of_a_call(self) -> Refusal {
        let says = self.name();
        (
            format!("`{says}` is not read in `sequence(…)`"),
            format!("write the steps with `->`: `A as a -> {says} B as b`"),
        )
    }

    /// Before the absence of `name` among the steps of a stream, which has none there.
    pub fn before_an_absence_in_a_stream(self, name: &str) -> Refusal {
        let says = self.name();
        (
            self.on_an_absence(name),
            format!(
                "remove `{says}`: `.not({name})` after the steps watches the whole match, and a \
                 named pattern watches one gap (`pattern P = A -> NOT {name} -> C`)"
            ),
        )
    }

    /// On `NOT name`.
    fn on_an_absence(self, name: &str) -> String {
        format!("`{}` on `NOT {name}`", self.name())
    }

    /// What it says of B in `A -> B`.
    const fn in_a_sequence(self) -> &'static str {
        match self {
            Self::Each => "every B that follows continues the match",
            Self::Strict => "the event right after A is a B, or the match is over",
        }
    }
}

/// Where an item of a named pattern stands, for the word before it.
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

/// E095 on each word of a named pattern that is before a step that it does not go with.
pub(super) fn check_pattern(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    check_items(v, expr, span, Place::First);
}

/// [`check_pattern`], of a part that stands at `place`.
fn check_items(v: &mut Validator, expr: &SasePatternExpr, span: Span, place: Place) {
    match expr {
        SasePatternExpr::Seq(items) => {
            for (i, item) in items.iter().enumerate() {
                let place = if i == 0 { place } else { Place::After };
                let absent = item.event_type.strip_prefix('!');
                let name = absent.unwrap_or(&item.event_type);
                let closure = item.kleene.is_some().then_some(item.monotonic.is_some());
                let words = (item.each, item.strict);
                let refused = refusals(name, words, |word| {
                    let beside = beside(word, name, absent.is_some(), closure);
                    beside.or_else(|| at_the_place(word, name, place))
                });
                for (message, hint) in refused {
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

/// What is refused of the words before a step of the type `name`, whose tree says whether it
/// has `each` and `strict`: what `alone` says of each, or else that the two go together.
fn refusals(
    name: &str,
    (each, strict): (bool, bool),
    alone: impl Fn(Word) -> Option<Refusal>,
) -> Vec<Refusal> {
    let words = [(Word::Each, each), (Word::Strict, strict)];
    let there = words.into_iter().filter(|(_, there)| *there);
    let mut refused: Vec<Refusal> = there.filter_map(|(word, _)| alone(word)).collect();
    if refused.is_empty() && each && strict {
        refused.push((
            format!("`each` and `strict` on `{name}`"),
            format!(
                "keep one: `each {name}` takes every `{name}` that follows, and `strict {name}` \
                 the one event that comes right after"
            ),
        ));
    }
    refused
}

/// What `word` says before a step of the type `name` that stands at `place`: why it is refused
/// there, and what to write.
fn at_the_place(word: Word, name: &str, place: Place) -> Option<Refusal> {
    let says = word.name();
    match place {
        Place::After => None,
        Place::First => Some(word.before_the_first()),
        Place::Alternative => Some((
            format!("`{says} {name}` starts an alternative of an `or`"),
            match word {
                Word::Each => format!(
                    "an `or` is over once an event has taken one of its alternatives: remove \
                     `each`, or write a stream for each alternative (`A -> each {name}`)"
                ),
                Word::Strict => format!(
                    "an `or` waits for any of its alternatives: remove `strict`, or write one \
                     pattern for each, with the types of the others in a `NOT` \
                     (`pattern P = A -> NOT {} -> strict {name}`)",
                    another(name)
                ),
            },
        )),
        Place::Operand => Some((
            format!("`{says} {name}` inside an `and`"),
            format!(
                "an `and` takes one event for each of its operands, in any order: remove `{says}`"
            ),
        )),
    }
}

/// A type other than `name`, for the program that a hint shows.
fn another(name: &str) -> &'static str {
    if name == "C" {
        "B"
    } else {
        "C"
    }
}

/// What `word` says beside another word on one step, that of the type `name`: why it is
/// refused and what to write. `closure`: whether the step is one, and a trend.
fn beside(word: Word, name: &str, absent: bool, closure: Option<bool>) -> Option<Refusal> {
    let says = word.name();
    if absent {
        return Some((
            word.on_an_absence(name),
            format!(
                "an absence takes no event: remove `{says}`, or write it before the step after \
                 the absence (`A -> NOT {name} -> {says} {}`)",
                another(name)
            ),
        ));
    }
    let trend = closure?;
    Some(if trend {
        let why = match word {
            Word::Each => "a trend holds its events in one match",
            Word::Strict => {
                "a trend ends at the first event of its group that does not continue it"
            }
        };
        (
            format!("`{says}` on a trend of `{name}`"),
            format!("{why}: remove `{says}`"),
        )
    } else {
        (
            format!("`{says}` and `all` on `{name}`"),
            match word {
                Word::Each => format!(
                    "keep one: with `each {name}` the match goes on from each `{name}` by \
                     itself, and `all {name}` is a closure, which holds those that it took"
                ),
                Word::Strict => format!(
                    "keep one: `strict {name}` takes the one event that comes right after, and \
                     `all {name}` is a closure, which takes those that follow"
                ),
            },
        )
    })
}

/// E095 on the steps and the `.not()`s written in a stream that a word before them does not go
/// with, and on the `.strict()` or `.stnm()` of a stream whose sequence has one.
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
            StreamOp::FollowedBy(clause) => {
                let trend = clause.monotonic.is_some();
                let closure = (clause.match_all || trend).then_some(trend);
                let name = &clause.event_type;
                refusals(name, (clause.each, clause.strict), |word| {
                    beside(word, name, false, closure)
                })
            }
            StreamOp::Not(clause) => {
                let name = &clause.event_type;
                refusals(name, (clause.each, clause.strict), |word| {
                    let says = word.name();
                    let hint = format!(
                        "a `.not()` cancels a match at the first event that it names: remove \
                         `{says}`"
                    );
                    Some((format!("`.not({says} {name})`"), hint))
                })
            }
            _ => continue,
        };
        for (message, hint) in refused {
            v.emit_with_hint(Severity::Error, at(i), NOT_THERE, message, hint);
        }
    }
    // The mode of the stream, and the words that it leaves nothing to say.
    let mode = ops.iter().enumerate().find_map(|(i, op)| match op {
        StreamOp::SelectionMode(SelectionMode::Strict) => Some((
            i,
            ".strict()",
            &[Word::Each, Word::Strict][..],
            "each step takes the event right after the one before it",
        )),
        StreamOp::SelectionMode(SelectionMode::Stnm) => Some((
            i,
            ".stnm()",
            &[Word::Each][..],
            "each event has one place in one match",
        )),
        _ => None,
    });
    let Some((i, mode, words, says)) = mode else {
        return;
    };
    let declared = |name: &str| {
        program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl { name: n, expr, .. } if n == name => Some(expr),
            _ => None,
        })
    };
    let Some(pattern) = Compiled::of(source, ops, &declared) else {
        return;
    };
    for &word in words {
        let Some(step) = pattern.step_after(word) else {
            continue;
        };
        v.emit_with_hint(
            Severity::Error,
            at(i),
            NOT_THERE,
            format!("`{mode}` on a sequence with `{} {step}`", word.name()),
            format!("under `{mode}` {says}: remove one of the two"),
        );
    }
}
