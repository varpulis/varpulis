//! The words before a step. With `each` (`A -> each B`), every event that the step takes
//! continues the match, where a step takes the first alone. With `strict`
//! (`A -> strict B`), the step takes the event that comes right after the last one that the
//! match took, among those that the pattern reads, or the match is over. Both go before a
//! step that takes one event and follows another.
//!
//! `strict` goes with a closure too, on either side of its `all`: `A -> strict all B` says it
//! of the first event that the closure takes, and `A -> all strict B` of each that it takes
//! after that one. What follows another in the closure alone, the second can be said of the
//! first step of a pattern.

use std::cell::LazyCell;

use super::session_reads::{all_of, is_closure, is_step_closure, Closure, Compiled};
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

    /// Before the `all` of a closure that is the first step of a pattern, or of a stream.
    pub fn before_the_first_closure(self) -> Refusal {
        let (why, hint) = self.before_the_first();
        match self {
            Self::Each => (why, hint),
            Self::Strict => (
                why,
                "remove it, or write it after `all`: in `all strict B`, each B past the first \
                 comes right after the one before it"
                    .to_string(),
            ),
        }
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

/// A step, with the words before it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Worded<'a> {
    /// The type of its event.
    pub(super) name: &'a str,
    /// Whether it is the absence of one, `NOT name`.
    pub(super) absent: bool,
    /// Whether it is a closure: `all name`, or a trend operator with `all` or without it.
    pub(super) all: bool,
    /// Whether it has a trend operator, `name.increasing(…)`.
    monotonic: bool,
    pub(super) each: bool,
    strict: bool,
    /// `strict` after `all`.
    all_strict: bool,
}

impl<'a> From<&'a FollowedByClause> for Worded<'a> {
    fn from(clause: &'a FollowedByClause) -> Self {
        Self {
            name: &clause.event_type,
            absent: false,
            all: is_step_closure(clause),
            monotonic: clause.monotonic.is_some(),
            each: clause.each,
            strict: clause.strict,
            all_strict: is_step_closure(clause) && clause.all_strict,
        }
    }
}

impl<'a> From<&'a SasePatternItem> for Worded<'a> {
    fn from(item: &'a SasePatternItem) -> Self {
        let absent = item.event_type.strip_prefix('!');
        Self {
            name: absent.unwrap_or(&item.event_type),
            absent: absent.is_some(),
            all: item.kleene.is_some(),
            monotonic: item.monotonic.is_some(),
            each: item.each,
            strict: item.strict,
            all_strict: item.kleene.is_some() && item.all_strict,
        }
    }
}

impl<'a> Worded<'a> {
    /// The step that the source of a sequence written in a stream is, where it can have a
    /// word: `all strict name`.
    pub(super) const fn source(source: &'a StreamSource) -> Option<Self> {
        match source {
            StreamSource::AllWithAlias {
                name, all_strict, ..
            } => Some(Self {
                name: name.as_str(),
                absent: false,
                all: true,
                monotonic: false,
                each: false,
                strict: false,
                all_strict: *all_strict,
            }),
            _ => None,
        }
    }

    /// Whether `word` stands before it, on either side of its `all`.
    pub(super) const fn has(&self, word: Word) -> bool {
        match word {
            Word::Each => self.each,
            Word::Strict => self.strict || self.all_strict,
        }
    }

    /// `word` and the step, as its program writes them: `strict B`, `all strict B`. A trend
    /// operator may have no `all`: it is said where `strict` comes after it.
    fn written(&self, word: Word) -> String {
        let step = if self.all && (self.all_strict || !self.monotonic) {
            all_of(self.name, self.all_strict)
        } else {
            self.name.to_string()
        };
        match word {
            Word::Strict if !self.strict => step,
            word => format!("{} {step}", word.name()),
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
    let pattern = Compiled::Named { name: "", expr };
    check_items(v, &pattern, expr, span, Place::First);
}

/// [`check_pattern`], of a part of `pattern` that stands at `place`.
fn check_items(
    v: &mut Validator,
    pattern: &Compiled<'_>,
    expr: &SasePatternExpr,
    span: Span,
    place: Place,
) {
    match expr {
        SasePatternExpr::Seq(items) => {
            for (i, item) in items.iter().enumerate() {
                let place = if i == 0 { place } else { Place::After };
                let step = Worded::from(item);
                let refused = refusals(step, |word| {
                    let trend = is_closure(item).then(|| trend(pattern, Closure::from(item)));
                    let beside = beside(word, step, trend.flatten());
                    beside.or_else(|| at_the_place(word, step, place))
                });
                for (message, hint) in refused {
                    v.emit_with_hint(Severity::Error, span, NOT_THERE, message, hint);
                }
            }
        }
        SasePatternExpr::FollowedBy(parts) => {
            for (i, part) in parts.iter().enumerate() {
                let place = if i == 0 { place } else { Place::After };
                check_items(v, pattern, part, span, place);
            }
        }
        SasePatternExpr::Or(alternatives) => {
            let place = match place {
                Place::After => Place::Alternative,
                other => other,
            };
            for alternative in alternatives {
                check_items(v, pattern, alternative, span, place);
            }
        }
        SasePatternExpr::And(operands) => {
            for operand in operands {
                check_items(v, pattern, operand, span, Place::Operand);
            }
        }
    }
}

/// What is refused of the words before `step`: what `alone` says of each, or else that the two
/// go together.
fn refusals(step: Worded<'_>, alone: impl Fn(Word) -> Option<Refusal>) -> Vec<Refusal> {
    let name = step.name;
    let words = [Word::Each, Word::Strict].into_iter();
    let there = words.filter(|word| step.has(*word));
    let mut refused: Vec<Refusal> = there.filter_map(alone).collect();
    if refused.is_empty() && step.each && step.strict {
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

/// What `word` says before `step`, which stands at `place`: why it is refused there, and what
/// to write. After `all` it says nothing of what comes before the step.
fn at_the_place(word: Word, step: Worded<'_>, place: Place) -> Option<Refusal> {
    let (says, name, written) = (word.name(), step.name, step.written(word));
    if word == Word::Strict && !step.strict {
        return None;
    }
    match place {
        Place::After => None,
        Place::First if step.all => Some(word.before_the_first_closure()),
        Place::First => Some(word.before_the_first()),
        Place::Alternative => Some((
            format!("`{written}` starts an alternative of an `or`"),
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
            format!("`{written}` inside an `and`"),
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

/// Where a trend stands in its pattern.
#[derive(Clone, Copy)]
pub(super) enum Trend {
    /// The pattern ends on it.
    Last,
    /// Something follows it.
    Before,
}

/// Where `closure` stands in `pattern`, if it is a trend.
pub(super) fn trend(pattern: &Compiled<'_>, closure: Closure<'_>) -> Option<Trend> {
    pattern.is_trend(closure).then(|| {
        if pattern.ends_on(closure) {
            Trend::Last
        } else {
            Trend::Before
        }
    })
}

/// What `word` says beside another word on `step`: why it is refused and what to write.
/// `trend`: where the step stands, if it is one.
fn beside(word: Word, step: Worded<'_>, trend: Option<Trend>) -> Option<Refusal> {
    let (says, name) = (word.name(), step.name);
    if step.absent {
        return Some((
            word.on_an_absence(name),
            format!(
                "an absence takes no event: remove `{says}`, or write it before the step after \
                 the absence (`A -> NOT {name} -> {says} {}`)",
                another(name)
            ),
        ));
    }
    if let Some(trend) = trend {
        let hint = match (word, trend) {
            (Word::Each, _) => "a trend holds its events in one match: remove `each`",
            (Word::Strict, Trend::Last) => {
                "a trend ends at the first event of its group that does not continue it: remove \
                 `strict`"
            }
            (Word::Strict, Trend::Before) => {
                "a trend that does not end the pattern skips the events that do not continue it: \
                 remove `strict`, or write `.strict()` for the whole sequence"
            }
        };
        return Some((format!("`{says}` on a trend of `{name}`"), hint.to_string()));
    }
    (word == Word::Each && step.all).then(|| {
        (
            format!("`each` and `all` on `{name}`"),
            format!(
                "keep one: with `each {name}` the match goes on from each `{name}` by itself, \
                 and `all {name}` is a closure, which holds those that it took"
            ),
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
    let declared = |name: &str| {
        program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl { name: n, expr, .. } if n == name => Some(expr),
            _ => None,
        })
    };
    // Asked for where there is a word, or a mode that may leave one nothing to say.
    let pattern = LazyCell::new(|| Compiled::of(source, ops, &declared));
    for (i, op) in ops.iter().enumerate() {
        let refused = match op {
            StreamOp::FollowedBy(clause) => {
                let step = Worded::from(clause);
                refusals(step, |word| {
                    let pattern = pattern.as_ref().filter(|_| is_step_closure(clause));
                    let trend = pattern.and_then(|pattern| trend(pattern, Closure::from(clause)));
                    beside(word, step, trend)
                })
            }
            StreamOp::Not(clause) => {
                let name = &clause.event_type;
                refusals(Worded::from(clause), |word| {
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
    let Some(pattern) = &*pattern else {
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
            format!("`{mode}` on a sequence with `{}`", step.written(word)),
            format!("under `{mode}` {says}: remove one of the two"),
        );
    }
}
