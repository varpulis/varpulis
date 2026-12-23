//! What the engine reads once, at load, is honoured as written or refused.
//!
//! A stream's operators are read when the program loads. Some were read in
//! one form only and replaced by a default in every other (`.within(5)`
//! became five minutes), some were read once when written twice (the last
//! `.within()` won), and some meant nothing where they were written and were
//! dropped (`.strict()` on a stream with no sequence). Each is refused here,
//! with what the engine accepts; `Program::compile` runs this validator, so
//! the engine refuses the same program with the same message.

use std::collections::HashMap;
use std::rc::Rc;

use super::args::{self, NotADuration};
use super::builtins::{AGGREGATE_REQUIRES_FIELD, AGGREGATE_REQUIRES_TWO_ARGS};
use super::session_reads::{Closure, Compiled};
use super::{constants, Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    AggItem, Arg, EmissionMode, Expr, SasePatternExpr, SasePatternItem, SelectionMode, Stmt,
    StreamOp, StreamSource, WindowArgs,
};
use crate::span::Span;

/// A duration argument the engine cannot read at load.
const NOT_A_DURATION: &str = "E061";
/// A window size or slide the engine does not run.
const BAD_WINDOW: &str = "E013";
/// An operator written twice where the engine reads one.
const WRITTEN_TWICE: &str = "E015";
/// An operator with no meaning on a stream with no sequence.
const NO_SEQUENCE: &str = "E020";
/// An operator written before `->` that would act on the match.
const BEFORE_ARROW: &str = "E022";
/// An operator written after `.emit()`, which acts on nothing it outputs.
const AFTER_EMIT: &str = "E023";
/// An argument the operator does not read.
const UNKNOWN_ARG: &str = "E080";
/// An argument outside the range its operator reads.
const OUT_OF_RANGE: &str = "E081";
/// A stream whose results go nowhere.
const NOT_OUTPUT: &str = "W004";
/// A closure, or an absence, whose match nothing brings.
const NEVER_ENDS: &str = "E045";
/// A sequence whose starts nothing ends but the step they wait for.
const NO_BOUND: &str = "W045";
/// An operator or a type that would act on nothing the stream reads.
const NOT_APPLIED: &str = "E024";

/// The most windows of one stream that hold the same event. Each of them
/// closes with a result of its own, so the work for one event grows with
/// their number.
const MAX_WINDOWS_OF_AN_EVENT: u64 = 100_000;

/// What a duration argument accepts, for a hint.
const DURATION_FORMS: &str =
    "a duration literal (`5s`, `1m`), a `const` that holds one, or arithmetic on them (`2 * 5s`)";

/// `expr`, the argument of `written` (`.within({})`, where `{}` stands for
/// the argument), as the engine reads it at load, or refused (E061).
pub(super) fn duration(v: &mut Validator, expr: &Expr, written: &str, span: Span) -> Option<u64> {
    refuse_unless_duration(v, expr, written, DURATION_FORMS, span)
}

fn refuse_unless_duration(
    v: &mut Validator,
    expr: &Expr,
    written: &str,
    accepts: &str,
    span: Span,
) -> Option<u64> {
    let why = match args::duration_ns(expr) {
        Ok(ns) => return Some(ns),
        Err(NotADuration::Name(name)) if constants::is_read(v, &name, span) => return None,
        Err(why) => why,
    };
    let what = written.replace("{}", "...");
    let written = written.replace("{}", &args::render(expr));
    let (message, hint) = match &why {
        NotADuration::Name(name) => match v.symbols.variables.get(name).map(|var| var.mutable) {
            Some(true) => (
                format!("`{written}`: `{name}` is a `var`, whose value can change"),
                format!(
                    "`{what}` is read once, when the program loads: declare `{name}` with \
                     `const {name} = ...`"
                ),
            ),
            // The parser puts the value of a constant in the place of its name,
            // but where something closer has that name.
            Some(false) => (
                format!("`{written}`: `{name}` is not the constant of that name there"),
                format!("rename one of the two; `{what}` takes {accepts}"),
            ),
            None => (
                format!("`{written}`: `{name}` is not a constant: a field has a value per event"),
                format!("`{what}` is read once, when the program loads; it takes {accepts}"),
            ),
        },
        _ => (
            format!("`{written}`: {why}"),
            format!("`{what}` takes {accepts}"),
        ),
    };
    v.emit_with_hint(Severity::Error, span, NOT_A_DURATION, message, hint);
    None
}

/// The checks of one stream declaration, the stream `name`.
pub(super) fn check_stream(
    v: &mut Validator,
    program: &crate::ast::Program,
    name: &str,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let span_of = |i: usize| op_spans.get(i).copied().unwrap_or(span);
    let reads_pattern = matches!(source, StreamSource::Ident(name) if v.symbols.patterns.contains_key(name))
        && !ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    // `all B as b` on its own is a closure, a pattern of one step.
    let has_sequence = matches!(
        source,
        StreamSource::Sequence(_) | StreamSource::AllWithAlias { .. }
    ) || reads_pattern
        || ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    let first_emit = ops
        .iter()
        .position(|op| matches!(op, StreamOp::Emit { .. }));

    if let StreamSource::Join(clauses) = source {
        join_window(v, ops, op_spans, span);
        join_keys(v, program, name, clauses, ops, op_spans, span);
        join_ops(v, ops, op_spans, span);
    } else if let Some(i) = ops.iter().position(|op| matches!(op, StreamOp::On(_))) {
        v.emit_with_hint(
            Severity::Error,
            span_of(i),
            super::join::JOIN_ON,
            "`.on()` keys a join, and this stream reads none".to_string(),
            "remove `.on()`, or join the streams: `join(A, B).on(A.k == B.k)`".to_string(),
        );
    }

    if let Some(i) = ops
        .iter()
        .position(|op| matches!(op, StreamOp::AllowedLateness(_)))
    {
        lateness_on_events(v, program, source, ops, span, span_of(i));
    }

    // `all A as a` with no `->` is not a pattern: the stream read each `A`
    // as a plain stream does, and `count(a)` or `a.x` had no value.
    if let StreamSource::AllWithAlias { name, alias } = source {
        if !ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) {
            let a = alias.as_deref().unwrap_or("a");
            v.emit_with_hint(
                Severity::Error,
                span,
                NO_SEQUENCE,
                format!("`all {name}` on a stream with no `->` has no meaning"),
                format!(
                    "a closure on its own is a named pattern: `pattern P = all {name} as {a} \
                     within 1m`, then `stream T = P`. In a stream it is a step of a sequence: \
                     `X as x -> all {name} as {a}`. To read each `{name}`, write `{name} as {a}`"
                ),
            );
        }
    }

    if let StreamSource::Sequence(decl) = source {
        for step in &decl.steps {
            if step.timeout.is_some() {
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    NO_SEQUENCE,
                    format!(
                        "the `.within()` of step `{}` inside `sequence(...)` is not read",
                        step.alias
                    ),
                    "a sequence takes one bound, counted from its first event: write \
                     `.within(...)` after `sequence(...)`"
                        .to_string(),
                );
            }
        }
    }

    let mut first: Vec<(&'static str, String, Span)> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        let op_span = span_of(i);
        if let Some((kind, name)) = read_once(op) {
            if let Some((_, earlier, earlier_span)) = first.iter().find(|(k, ..)| *k == kind) {
                written_twice(v, kind, earlier, *earlier_span, &name, op_span);
            } else {
                first.push((kind, name, op_span));
            }
        }
        match op {
            StreamOp::Window(w) => window(v, w, matches!(source, StreamSource::Join(_)), op_span),
            StreamOp::Watermark(named) => {
                for arg in named.iter().filter(|arg| arg.name == "out_of_order") {
                    duration(v, &arg.value, ".watermark(out_of_order: {})", op_span);
                }
            }
            StreamOp::Aggregate(items) => aggregate_args(v, items, op_span),
            StreamOp::Enrich(spec) => enrich_args(v, spec, op_span),
            StreamOp::Not(clause) if !has_sequence => {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    NO_SEQUENCE,
                    format!(
                        "`.not({})` on a stream with no sequence has no meaning",
                        clause.event_type
                    ),
                    "`.not()` ends the runs of a sequence (`A as a -> B as b .not(C)`); \
                     to drop events, use `.where()`"
                        .to_string(),
                );
            }
            StreamOp::SelectionMode(_) | StreamOp::EmissionMode(_) if !has_sequence => {
                let name = read_once(op).map(|(_, n)| n).unwrap_or_default();
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    NO_SEQUENCE,
                    format!("`{name}` on a stream with no sequence has no meaning"),
                    "it says how a sequence's runs choose and emit their events: write it \
                     on a stream with `->`, or remove it"
                        .to_string(),
                );
            }
            _ => {}
        }
        if let StreamOp::Where(condition) = op {
            if last_arrow.is_some_and(|last| i < last) {
                where_before_arrow(v, source, ops, i, condition, op_span);
            }
        }
        if first_emit.is_some_and(|at| i > at) {
            after_emit(v, op, op_span, has_sequence);
        }
        if last_arrow.is_some_and(|last| i < last) {
            if let Some(name) = acts_on_events(op) {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    BEFORE_ARROW,
                    format!("`{name}` is written before `->`: it would act on the match"),
                    "the operators of a sequence stream act on the match, after its last \
                     step: write it after the last step. To filter a step, write `.where()` \
                     right after it, or `A where x > 5 -> B`"
                        .to_string(),
                );
            }
        }
    }
}

/// An operator after `.emit()`. The stream outputs each event `.emit()`
/// makes as it makes it, so what follows acts on nothing the stream
/// outputs: a `.where()` there filtered nothing, and a second `.emit()`
/// sent a second event. What acts on the emitted event as a side effect
/// (`.to()`, `.print()`, `.log()`, `.alert()`) is accepted, and
/// so is what the engine reads once wherever it is written (`.within()`,
/// the modes, `.context()`), `.partition_by()` included in a sequence,
/// whose runs it partitions. Elsewhere `.partition_by()` after `.emit()`
/// partitions nothing: a window before it counted every key together.
fn after_emit(v: &mut Validator, op: &StreamOp, span: Span, has_sequence: bool) {
    let name = match op {
        StreamOp::Emit { .. } => {
            v.emit_with_hint(
                Severity::Error,
                span,
                AFTER_EMIT,
                "`.emit()` is written twice: the stream would output the event of each".to_string(),
                "keep one `.emit()`, after the operators that compute what it emits".to_string(),
            );
            return;
        }
        StreamOp::Where(_) => ".where()",
        StreamOp::Select(_)
        | StreamOp::Window(_)
        | StreamOp::Aggregate(_)
        | StreamOp::Having(_)
        | StreamOp::Process(_)
        | StreamOp::Score(_)
        | StreamOp::TrendAggregate(_)
        | StreamOp::Pattern(_)
        | StreamOp::On(_)
        | StreamOp::Enrich(_) => acts_on_events(op).unwrap_or("this operator"),
        StreamOp::PartitionBy(_) if !has_sequence => ".partition_by()",
        // `.to()`, `.print()`, `.log()` and `.alert()` act on the emitted
        // events; `.within()`, `.not()`, the modes and the other settings
        // hold wherever they are written; the rest is refused wherever it
        // is (E090).
        _ => return,
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        AFTER_EMIT,
        format!(
            "`{name}` after `.emit()` acts on nothing the stream outputs: the stream outputs \
             each event `.emit()` makes, as it makes it"
        ),
        "write it before `.emit()`. After `.emit()` come `.to()`, `.print()`, `.log()` \
         and `.alert()`, which act on the emitted events"
            .to_string(),
    );
}

/// A closure that ends the pattern (`A -> all B as b`) ends when its
/// `within` passes; under `.strict()` at the first event it refuses; and
/// for a trend (`.increasing()`, `.decreasing()`, a `where` that reads its
/// own alias) at the first event of its type that breaks it. With none of
/// these nothing ends it (E045): under `.longest()` or `.subsets()` the
/// stream never emits, and under `.each()` every run stays open, so once
/// the engine holds as many as it may, it drops each new start.
///
/// The check reads the pattern as the engine compiles it, as E017 does
/// ([`Compiled`]), and refuses what the engine refuses when it loads
/// (`closure_never_ends`). A stream's `.within()` bounds the sequence
/// written in it, and a named pattern's `within` the pattern: the message
/// and its hint name the one that applies. A `.strict()` closure refuses
/// no event when it has no condition and the pattern reads no type but its
/// own, in its steps and its `.not()`s. A step written in the stream, or a
/// `.not()`, that names a stream which only filters reads
/// that stream's source, with its filter ([`only_filters`]).
///
/// An absence that ends a named pattern (`A -> NOT B`) is a match once the
/// `within` has passed with no `B`: with none, the stream never emits (E045),
/// which is said once, at the pattern.
/// Any other sequence that nothing bounds is warned about (W045), but for one
/// under `.strict()`, whose runs end at the first event that does not follow.
pub(super) fn check_closure_end<'p>(
    v: &mut Validator,
    program: &'p crate::ast::Program,
    source: &'p StreamSource,
    ops: &'p [StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let declared = |name: &str| {
        program.statements.iter().find_map(|s| match &s.node {
            Stmt::PatternDecl {
                name: n,
                expr,
                within,
                ..
            } if n == name => Some((expr, within.is_some(), s.span)),
            _ => None,
        })
    };
    let Some(pattern) = Compiled::of(source, ops, &|name| declared(name).map(|(expr, ..)| expr))
    else {
        return;
    };
    let bounded = match &pattern {
        Compiled::Written { .. } => ops.iter().any(|op| matches!(op, StreamOp::Within(_))),
        Compiled::Named { name, .. } => declared(name).is_some_and(|(_, within, _)| within),
    };
    if bounded {
        return;
    }
    if let Compiled::Named { name, expr } = &pattern {
        if let Some(absent) = ending_absence(expr) {
            let span = declared(name).map_or(span, |(.., at)| at);
            let mut said = v.diagnostics.iter();
            if said.any(|d| d.code == Some(NEVER_ENDS) && d.span == span) {
                return;
            }
            v.emit_with_hint(
                Severity::Error,
                span,
                NEVER_ENDS,
                format!(
                    "`pattern {name} = ...` ends with `NOT {absent}` and has no `within`: an \
                     absence is known once a time has passed with no `{absent}`, so the stream \
                     never emits"
                ),
                format!(
                    "add `within 5m` to `pattern {name} = ...`: the match comes out when it passes"
                ),
            );
            return;
        }
    }
    // What a name a step or a `.not()` of the stream reads: the type, and
    // whether it adds a condition.
    let validator: &Validator = v;
    let resolved =
        |name: &'p str| only_filters(validator, program, name, span).unwrap_or((name, false));
    // A named pattern's items read their names as written.
    let reads = |closure: Closure<'p>| match &pattern {
        Compiled::Written { .. } => resolved(closure.event_type),
        Compiled::Named { .. } => (closure.event_type, false),
    };
    // The types the pattern reads: its states' and its `.not()`s' (`None`:
    // a source whose type this check cannot name).
    let mut read: Vec<Option<&str>> = ops
        .iter()
        .filter_map(|op| match op {
            StreamOp::Not(clause) => Some(Some(resolved(&clause.event_type).0)),
            _ => None,
        })
        .collect();
    match &pattern {
        Compiled::Written { source, clauses } => {
            match source {
                StreamSource::Sequence(decl) => {
                    read.extend(decl.steps.iter().map(|step| Some(step.event_type.as_str())));
                }
                StreamSource::Ident(name)
                | StreamSource::IdentWithAlias { name, .. }
                | StreamSource::IdentWithFilterAndAlias { name, .. }
                | StreamSource::AllWithAlias { name, .. } => read.push(Some(resolved(name).0)),
                // Any other starts no sequence, which E041 refuses; the
                // closure after it is read as written, its source as a type
                // this check cannot name.
                _ => read.push(None),
            }
            read.extend(
                clauses
                    .iter()
                    .map(|clause| Some(resolved(&clause.event_type).0)),
            );
        }
        Compiled::Named { expr, .. } => {
            read.extend(
                state_items(expr)
                    .into_iter()
                    .map(|item| Some(item.event_type.as_str())),
            );
        }
    }
    let selection = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::SelectionMode(_)));
    let strict =
        selection.filter(|&at| matches!(ops[at], StreamOp::SelectionMode(SelectionMode::Strict)));
    // Under `.strict()`, a closure refuses an event its condition refuses,
    // and one of another type the pattern reads.
    let refuses_none = |closure: Closure<'p>| {
        let (event_type, filtered) = reads(closure);
        closure.filter.is_none()
            && !closure.monotonic
            && !filtered
            && read.iter().all(|t| *t == Some(event_type))
    };
    let Some(closure) = pattern.ends_on_closure(&|closure| {
        !pattern.is_trend(closure) && (strict.is_none() || refuses_none(closure))
    }) else {
        if strict.is_none() {
            no_bound(v, &pattern, ops, op_spans, span);
        }
        return;
    };
    let event_type = closure.event_type;
    let only_type = reads(closure).0;
    let emits_at_end = pattern.emits_at_end(ops);
    let mode = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::EmissionMode(_)));
    let written = mode
        .or(strict)
        .and_then(|at| read_once(&ops[at]))
        .map(|(_, n)| format!("`{n}` on `all {event_type}`"))
        .unwrap_or_else(|| format!("`all {event_type}`"));
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    let at = mode.or(strict).or(last_arrow);
    let why = if strict.is_some() {
        format!(
            "under `.strict()` the closure ends at the first event it refuses, and it refuses \
             none: it has no condition and the pattern reads no type but `{only_type}`"
        )
    } else {
        "nothing ends the closure".to_string()
    };
    let result = if emits_at_end {
        "so the stream never emits"
    } else {
        "so its runs never close: once the engine holds as many as it may, it drops each new \
         start"
    };
    // The bound that applies: a named pattern takes its `within` in its
    // declaration, and a `.within()` on the stream is not read (E020).
    let (none, add, with) = match &pattern {
        Compiled::Written { .. } => (
            "with no `.within()`".to_string(),
            "add `.within(...)`".to_string(),
            "a `.within()`",
        ),
        Compiled::Named { name, .. } => (
            format!("with no `within` in `pattern {name} = ...`"),
            format!("add `within ...` to `pattern {name} = ...`"),
            "a `within`",
        ),
    };
    v.emit_with_hint(
        Severity::Error,
        at.and_then(|at| op_spans.get(at)).copied().unwrap_or(span),
        NEVER_ENDS,
        format!("{written}, which ends the pattern, {none}: {why}, {result}"),
        if emits_at_end {
            format!(
                "the match comes out when the closure's `within` passes: {add}. Or use \
                 `.each()`, which emits one match each time the closure takes an event, with \
                 {with} too"
            )
        } else {
            format!("{add}: each run ends when it passes")
        },
    );
}

/// The type of the absence that ends `expr`, `B` in `A -> NOT B`. An absence
/// inside an `and` or an `or` is refused (E035).
fn ending_absence(expr: &SasePatternExpr) -> Option<&str> {
    match expr {
        SasePatternExpr::Seq(items) => items.last()?.event_type.strip_prefix('!'),
        SasePatternExpr::FollowedBy(parts) => ending_absence(parts.last()?),
        SasePatternExpr::And(_) | SasePatternExpr::Or(_) => None,
    }
}

/// Whether a match of `expr` takes more than one event.
fn takes_several(expr: &SasePatternExpr) -> bool {
    match expr {
        SasePatternExpr::Seq(items) => items.len() > 1,
        SasePatternExpr::FollowedBy(parts) | SasePatternExpr::And(parts) => {
            parts.len() > 1 || parts.iter().any(takes_several)
        }
        SasePatternExpr::Or(parts) => parts.iter().any(takes_several),
    }
}

/// W045 on a `pattern` with no bound in time. A start waits for its next step
/// as long as the engine runs, and the engine holds so many: past that number,
/// the program sees no new start. A trend is held once per group, whatever the
/// events that start it.
fn no_bound(
    v: &mut Validator,
    pattern: &Compiled<'_>,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let (several, none, add) = match pattern {
        Compiled::Written { source, clauses } => (
            !clauses.is_empty()
                || matches!(source, StreamSource::Sequence(decl) if decl.steps.len() > 1),
            "the sequence has no `.within()`".to_string(),
            "add `.within(5m)`".to_string(),
        ),
        Compiled::Named { name, expr } => (
            takes_several(expr),
            format!("`pattern {name} = ...` has no `within`"),
            format!("add `within 5m` to `pattern {name} = ...`"),
        ),
    };
    if !several || pattern.has_a_trend() {
        return;
    }
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    v.emit_with_hint(
        Severity::Warning,
        last_arrow
            .and_then(|at| op_spans.get(at))
            .copied()
            .unwrap_or(span),
        NO_BOUND,
        format!(
            "{none}: a start that no later step completes is kept, and once the engine holds as \
             many as it may, it drops each new start"
        ),
        format!("{add}, the longest time from the first step to the last"),
    );
}

/// The items of a named pattern the engine compiles as states that take an
/// event, whose types `closure_never_ends` reads: all but a negated item,
/// whose state waits for none, and the operands of an `and`, which the
/// `and`'s own state holds.
fn state_items(expr: &SasePatternExpr) -> Vec<&SasePatternItem> {
    match expr {
        SasePatternExpr::Seq(items) => items
            .iter()
            .filter(|item| !item.event_type.starts_with('!'))
            .collect(),
        SasePatternExpr::FollowedBy(parts) | SasePatternExpr::Or(parts) => {
            parts.iter().flat_map(state_items).collect()
        }
        SasePatternExpr::And(_) => Vec::new(),
    }
}

/// A `.where()` written before a `->`, at `ops[i]`, reads the events of
/// the step it follows: it is that step's condition, as in
/// `A where x > 5 -> B` and `-> B where x > 5 as b`, and reads that step's
/// fields and the aliases of the steps before it. One that reads the step's
/// own alias or a later one is refused: the step is judged before its own
/// event is bound to its alias, and before a later step's event is bound.
/// So is one after a source that is not a step taking a condition
/// (`merge(...)`, `sequence(...)`).
fn where_before_arrow(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    i: usize,
    condition: &Expr,
    span: Span,
) {
    // The steps in order, by event type and alias; the source is step 0.
    let source_step: Option<(&str, Option<&str>)> = match source {
        StreamSource::Ident(name) => Some((name.as_str(), None)),
        StreamSource::IdentWithAlias { name, alias } => Some((name.as_str(), Some(alias.as_str()))),
        StreamSource::IdentWithFilterAndAlias { name, alias, .. }
        | StreamSource::AllWithAlias { name, alias } => Some((name.as_str(), alias.as_deref())),
        _ => None,
    };
    let mut steps = vec![source_step.unwrap_or(("", None))];
    let mut aliases: Vec<(&str, usize)> = match source {
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| (s.alias.as_str(), 0)).collect(),
        _ => source_step
            .and_then(|(_, a)| a)
            .map(|a| (a, 0))
            .into_iter()
            .collect(),
    };
    for op in ops {
        if let StreamOp::FollowedBy(clause) = op {
            aliases.extend(clause.alias.as_deref().map(|a| (a, steps.len())));
            steps.push((&clause.event_type, clause.alias.as_deref()));
        }
    }
    let at = ops[..i]
        .iter()
        .filter(|op| matches!(op, StreamOp::FollowedBy(_)))
        .count();
    let event_type = steps[at].0;
    // An alias bound before the step is read as the step's own `where`
    // reads it.
    if let Some(&(alias, bound_at)) = aliases
        .iter()
        .find(|(a, bound_at)| *bound_at >= at && condition.mentions_name(a))
    {
        let (message, hint) = if bound_at == at {
            (
                format!(
                    "`.where()` before `->` filters step '{event_type}' and reads `{alias}`, \
                     that step's own alias"
                ),
                "the step's event is not bound to its alias while it is judged: write its \
                 fields bare, `.where(x > 5)`"
                    .to_string(),
            )
        } else {
            (
                format!(
                    "`.where()` before `->` filters step '{event_type}' and reads `{alias}`, \
                     which a later step binds"
                ),
                format!(
                    "`{alias}` is not bound while '{event_type}' is judged: write the condition \
                     in the `where` of its step, `-> {} where ... as {alias}`, or in a \
                     `.where()` after the last step",
                    steps[bound_at].0
                ),
            )
        };
        v.emit_with_hint(Severity::Error, span, BEFORE_ARROW, message, hint);
    } else if at == 0 && source_step.is_none() {
        v.emit_with_hint(
            Severity::Error,
            span,
            BEFORE_ARROW,
            format!(
                "`.where()` before `->` filters the step it follows, and `{}` is not a step \
                 that takes a condition",
                args::source_text(source)
            ),
            "write the condition in the `where` of a step, or in a `.where()` after the last \
             step"
                .to_string(),
        );
    }
}

/// The operators the engine reads once per stream, by kind, with the name
/// a message gives.
fn read_once(op: &StreamOp) -> Option<(&'static str, String)> {
    Some(match op {
        StreamOp::Within(_) => ("within", ".within()".to_string()),
        StreamOp::PartitionBy(_) => ("partition", ".partition_by()".to_string()),
        StreamOp::Watermark(_) => ("watermark", ".watermark()".to_string()),
        StreamOp::AllowedLateness(_) => ("lateness", ".allowed_lateness()".to_string()),
        StreamOp::SelectionMode(mode) => (
            "selection",
            match mode {
                SelectionMode::Strict => ".strict()",
                SelectionMode::Stnm => ".stnm()",
                SelectionMode::Stam => ".stam()",
            }
            .to_string(),
        ),
        StreamOp::EmissionMode(mode) => (
            "emission",
            match mode {
                EmissionMode::Each => ".each()",
                EmissionMode::Longest => ".longest()",
                EmissionMode::Subsets => ".subsets()",
            }
            .to_string(),
        ),
        _ => return None,
    })
}

fn written_twice(
    v: &mut Validator,
    kind: &str,
    earlier: &str,
    earlier_span: Span,
    name: &str,
    span: Span,
) {
    let (message, hint) = match kind {
        "selection" => (
            format!("`{name}` after `{earlier}`: a stream has one selection mode"),
            "keep the one you mean".to_string(),
        ),
        "emission" => (
            format!("`{name}` after `{earlier}`: a stream has one emission mode"),
            "keep the one you mean".to_string(),
        ),
        "within" => (
            "`.within()` is written twice on one stream".to_string(),
            "a sequence takes one bound, counted from its first event: keep one `.within()`"
                .to_string(),
        ),
        _ => (
            format!("`{name}` is written twice on one stream"),
            format!("the engine reads one `{name}`: keep the one you mean"),
        ),
    };
    v.diagnostics.push(Diagnostic {
        severity: Severity::Error,
        span,
        message,
        code: Some(WRITTEN_TWICE),
        hint: Some(hint),
        related: vec![RelatedSpan {
            span: earlier_span,
            message: format!("`{earlier}` is here"),
        }],
    });
}

/// The name of an operator that acts on the events that reach it, or
/// `None` for one that sets how the stream runs (`.within()`, a mode, a
/// partition), for `.where()`, which before a `->` filters the step it
/// follows, and for `.forecast()`, refused wherever it is (E090).
fn acts_on_events(op: &StreamOp) -> Option<&'static str> {
    Some(match op {
        StreamOp::Where(_)
        | StreamOp::FollowedBy(_)
        | StreamOp::Not(_)
        | StreamOp::Within(_)
        | StreamOp::PartitionBy(_)
        | StreamOp::Watermark(_)
        | StreamOp::AllowedLateness(_)
        | StreamOp::SelectionMode(_)
        | StreamOp::EmissionMode(_)
        | StreamOp::Context(_)
        | StreamOp::Forecast => return None,
        StreamOp::Emit { .. } => ".emit()",
        StreamOp::Select(_) => ".select()",
        StreamOp::Window(_) => ".window()",
        StreamOp::Aggregate(_) => ".aggregate()",
        StreamOp::Having(_) => ".having()",
        StreamOp::Print(_) => ".print()",
        StreamOp::Log(_) => ".log()",
        StreamOp::Tap(_) => ".tap()",
        StreamOp::To { .. } | StreamOp::ToExpr(_) => ".to()",
        StreamOp::Process(_) => ".process()",
        StreamOp::Alert(_) => ".alert()",
        StreamOp::Score(_) => ".score()",
        StreamOp::TrendAggregate(_) => ".trend_aggregate()",
        StreamOp::Pattern(_) => ".pattern()",
        StreamOp::On(_) => ".on()",
        StreamOp::Enrich(_) => ".enrich()",
        _ => "this operator",
    })
}

/// Whether `w` is a duration and nothing more, as a join reads.
fn of_a_join(w: &WindowArgs) -> bool {
    let by_count = args::count(&w.duration).is_some();
    w.session_gap.is_none() && w.sliding.is_none() && !by_count
}

/// A join matches two events stamped at most its window apart, in the time
/// they carry, and reads nothing else of the window but its lag: a join
/// without a time window, or with a count, a session gap or a slide, is
/// refused.
fn join_window(v: &mut Validator, ops: &[StreamOp], op_spans: &[Span], span: Span) {
    let window = ops.iter().enumerate().find_map(|(i, op)| match op {
        StreamOp::Window(w) => Some((op_spans.get(i).copied().unwrap_or(span), w)),
        _ => None,
    });
    let at = match window {
        None => span,
        Some((_, w)) if of_a_join(w) => return,
        Some((at, _)) => at,
    };
    v.emit_with_hint(
        Severity::Error,
        at,
        BAD_WINDOW,
        "a join needs a time window, `.window(<duration>)`: two events match when they are \
         stamped at most that far apart"
            .to_string(),
        "write `.window(5m)` after `join(...)`, with the time a match may span; a join reads \
         no count, slide or session gap"
            .to_string(),
    );
}

/// A join's sources and `.on()`, as the engine reads them, or refused
/// (E016): see [`super::join`]. A source with no operator, declared above the
/// join, is read at the events it reads itself; one declared below, by its
/// name.
fn join_keys(
    v: &mut Validator,
    program: &crate::ast::Program,
    name: &str,
    clauses: &[crate::ast::JoinClause],
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    use super::join;
    let patterns = &v.symbols.patterns;
    let read_of = |source: &str| {
        join::declared_read(&program.statements, source, &|read| {
            patterns.contains_key(read)
        })
    };
    let source_of = |source: &str| {
        read_of(source).map(|read| join::Read {
            plain: read.plain && declared_above(program, source, name),
            ..read
        })
    };
    // Read for the hint of a refusal alone.
    let names = std::cell::OnceCell::new();
    let taken = |name: &str| names.get_or_init(|| names_in(program)).contains(name);
    let at = ops
        .iter()
        .position(|op| matches!(op, StreamOp::On(_)))
        .and_then(|i| op_spans.get(i).copied())
        .unwrap_or(span);
    // Each finding, with its place, its severity, its code and its hint.
    let mut found: Vec<(Span, Severity, &'static str, String, String)> = Vec::new();
    let mut refuse = |at: Span, code: &'static str, message: String, hint: String| {
        found.push((at, Severity::Error, code, message, hint));
    };
    let keys = join::sides(name, clauses, ops, &source_of, &taken)
        .map_err(|sides| (span, sides))
        .and_then(|()| {
            join::keys_or_hint(clauses, ops, &source_of, &taken).map_err(|keys| (at, keys))
        });
    match &keys {
        Err((at, refused)) => refuse(
            *at,
            join::JOIN_ON,
            refused.message.clone(),
            refused.hint.clone(),
        ),
        // The result gives a source's fields under the names `.on()` takes
        // for it, and no other: a name `.on()` refuses as ambiguous reads
        // none of them.
        Ok(_) => {
            for (i, op) in ops.iter().enumerate() {
                let Some((_, exprs)) = super::names::op_exprs(op) else {
                    continue;
                };
                let mut roots = Vec::new();
                for e in exprs {
                    super::names::member_roots(e, &mut roots);
                }
                if let Some(ambiguous) = roots
                    .iter()
                    .find_map(|name| join::ambiguous(clauses, &source_of, name))
                {
                    let at = op_spans.get(i).copied().unwrap_or(span);
                    refuse(at, join::JOIN_ON, ambiguous.message, ambiguous.hint);
                }
            }
        }
    }
    // A stream with no operator passes the events it reads as they come: its
    // own `.watermark()` and `.allowed_lateness()` say nothing of the join.
    for clause in clauses {
        let source = &clause.source;
        let Some(read) = read_of(source).filter(|read| read.plain) else {
            continue;
        };
        let settings = program.statements.iter().find_map(|stmt| match &stmt.node {
            Stmt::StreamDecl { name, ops, .. } if name == source => Some(ops),
            _ => None,
        });
        for setting in settings.into_iter().flatten().filter_map(|op| match op {
            StreamOp::Watermark(_) => Some(".watermark()"),
            StreamOp::AllowedLateness(_) => Some(".allowed_lateness()"),
            _ => None,
        }) {
            refuse(
                span,
                NOT_APPLIED,
                format!(
                    "`{setting}` on `{source}` would not apply to this join: `{source}` has no \
                     operator, so the join takes `{}` events as they come",
                    read.reads
                ),
                format!(
                    "declare `{setting}` on the join, after `join(...)`, where it applies to \
                     every source"
                ),
            );
        }
    }
    // A key the events of its source do not declare, as in `.partition_by()`.
    // `timestamp` is the time of the event, which every event has.
    for (source, field) in keys
        .iter()
        .flatten()
        .filter(|(_, field)| field != "timestamp")
    {
        let event =
            only_filters(v, program, source, span).map_or(source.as_str(), |(read, _)| read);
        let declared = v.declared.names(event);
        if declared.is_empty() || declared.contains(&field.as_str()) {
            continue;
        }
        found.push((
            at,
            Severity::Warning,
            "W035",
            format!("unknown field '{field}' in .on()"),
            format!(
                "available fields of '{event}': {}{}",
                declared.join(", "),
                super::suggest::did_you_mean(field, &declared)
            ),
        ));
    }
    for (at, severity, code, message, hint) in found {
        v.emit_with_hint(severity, at, code, message, hint);
    }
}

/// Whether the stream `name` is declared above the stream `below`: the engine
/// loads the streams in the order they are written.
fn declared_above(program: &crate::ast::Program, name: &str, below: &str) -> bool {
    program
        .statements
        .iter()
        .find_map(|stmt| match &stmt.node {
            Stmt::StreamDecl { name: declared, .. } if declared == name => Some(true),
            Stmt::StreamDecl { name: declared, .. } if declared == below => Some(false),
            _ => None,
        })
        .unwrap_or(false)
}

/// The names `program` declares, reads or gives events: a stream a hint
/// writes takes another.
fn names_in(program: &crate::ast::Program) -> std::collections::BTreeSet<&str> {
    let (reads, results) = super::names::stream_reads(program);
    let mut names: std::collections::BTreeSet<&str> = program
        .statements
        .iter()
        .filter_map(|stmt| match &stmt.node {
            Stmt::StreamDecl { name, .. }
            | Stmt::EventDecl { name, .. }
            | Stmt::PatternDecl { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    names.extend(reads.values().chain(results.values()).flatten().copied());
    names
}

/// What the engine runs on a join's matches: each match goes through
/// `.where()`, `.select()`, `.emit()`, `.to()`, `.process()` and `.alert()`.
/// Any other operator on the join is refused (E016): it reads the matches
/// from another stream. The join's `.window()` says how far apart the events
/// of a match can be, and no window gathers its matches.
fn join_ops(v: &mut Validator, ops: &[StreamOp], op_spans: &[Span], span: Span) {
    const RUNS: &str =
        "a join runs `.where()`, `.select()`, `.emit()`, `.to()`, `.process()` and `.alert()` on \
         each match";
    const NOT_RUN: &str = "a join does not run it";
    const READ_IT: &str = "for another operator, read the join from another stream";
    for (i, op) in ops.iter().enumerate() {
        let (name, why, hint) = match op {
            StreamOp::Aggregate(_) => (
                ".aggregate()",
                "it would aggregate each match alone: no window gathers the matches, and the \
                 join's `.window()` says how far apart the events of one can be",
                "to aggregate the matches, read the join from a stream with a time window: \
                 `stream Totals = Matches.window(5m).aggregate(n: count())`, where `Matches` is \
                 the join",
            ),
            StreamOp::PartitionBy(_) => (
                ".partition_by()",
                "`.on()` keys the join, and no window gathers its matches",
                "to partition the matches, read the join from another stream",
            ),
            StreamOp::Print(_) => (".print()", NOT_RUN, READ_IT),
            StreamOp::Log(_) => (".log()", NOT_RUN, READ_IT),
            StreamOp::Pattern(_) => (".pattern()", NOT_RUN, READ_IT),
            _ => continue,
        };
        v.emit_with_hint(
            Severity::Error,
            op_spans.get(i).copied().unwrap_or(span),
            super::join::JOIN_ON,
            format!("`{name}` on a join: {why}"),
            format!("{RUNS}; {hint}"),
        );
    }
}

/// The arguments of `.enrich()` read once, at load: the timeout and the
/// cache's time to live. The timeout was 5 seconds and the cache off when
/// they were not duration literals.
fn enrich_args(v: &mut Validator, spec: &crate::ast::EnrichSpec, span: Span) {
    if let Some(e) = &spec.timeout {
        if duration(v, e, ".enrich(..., timeout: {})", span) == Some(0) {
            v.emit_with_hint(
                Severity::Error,
                span,
                OUT_OF_RANGE,
                format!(
                    "`.enrich(..., timeout: {})`: every lookup would time out",
                    args::render(e)
                ),
                "it takes a duration above zero".to_string(),
            );
        }
    }
    if let Some(e) = &spec.cache_ttl {
        duration(v, e, ".enrich(..., cache_ttl: {})", span);
    }
}

/// `.allowed_lateness()` drops the input events that come too late, before
/// the stream reads them. What another stream emits is not one: on a
/// stream that reads another stream (its source, a branch of a merge, a
/// step of its sequence, a `.not()`, a step of the named pattern it reads),
/// it would not apply to what that stream sends, so it is refused (E024).
///
/// The stream's own sequence is the exception. There a step or a `.not()`
/// that names a stream which only filters an event type reads that type,
/// with the stream's `.where()`, as the engine compiles it (`filters_only`
/// in its compilation): the lateness drops a late event of that type, as
/// it does when the filter is written in the step. A named pattern's steps
/// are not: there the late event was counted and matched anyway.
///
/// On a join it is the join's own, for the events of each of its sources,
/// whatever they are: how far behind it reads their clocks.
fn lateness_on_events(
    v: &mut Validator,
    program: &crate::ast::Program,
    source: &StreamSource,
    ops: &[StreamOp],
    stream_at: Span,
    span: Span,
) {
    // A `->` makes the stream's source the first step of its sequence. The
    // engine also takes a `.not()` or a `.within()` for one, which E020
    // refuses on a stream with no `->`.
    let sequence = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    // Each name the stream reads, and how.
    let own = if sequence {
        Input::OwnStep
    } else {
        Input::Emitted
    };
    let mut inputs: Vec<(&str, Input)> = match source {
        StreamSource::Ident(name)
        | StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. }
        | StreamSource::AllWithAlias { name, .. } => vec![(name.as_str(), own)],
        StreamSource::Merge(decls) => decls
            .iter()
            .map(|d| (d.source.as_str(), Input::Emitted))
            .collect(),
        StreamSource::Join(_) => return,
        StreamSource::Sequence(decl) => decl
            .steps
            .iter()
            .map(|s| (s.event_type.as_str(), Input::Emitted))
            .collect(),
        StreamSource::FromConnector { .. } | StreamSource::Timer(_) => Vec::new(),
    };
    for op in ops {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            inputs.push((clause.event_type.trim_start_matches('!'), Input::OwnStep));
        }
    }
    // The steps of a named pattern the stream reads.
    if let StreamSource::Ident(name) = source {
        for s in &program.statements {
            if let Stmt::PatternDecl { name: n, expr, .. } = &s.node {
                if n == name {
                    inputs.extend(
                        expr.items()
                            .into_iter()
                            .map(|item| (item.event_type.trim_start_matches('!'), Input::Emitted)),
                    );
                }
            }
        }
    }
    let Some((stream, _)) = inputs.into_iter().find(|(name, input)| {
        v.symbols.streams.contains_key(*name)
            && match input {
                Input::OwnStep => !filters_an_event_type(v, program, name, stream_at),
                Input::Emitted => true,
            }
    }) else {
        return;
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        NOT_APPLIED,
        format!(
            "`.allowed_lateness()` would not apply here: it drops input events, and what the \
             stream `{stream}` emits is not one"
        ),
        format!(
            "declare `.allowed_lateness()` on the stream that reads the input events, \
             `{stream}` or one above it"
        ),
    );
}

/// How a stream reads a name among its inputs, for E024.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Input {
    /// A step or a `.not()` of the stream's own sequence.
    OwnStep,
    /// What the stream named so emits: a merge branch, a `sequence()` step,
    /// a named pattern's step, or the source of a stream with no `->`.
    Emitted,
}

/// Whether the stream `name`, declared above `stream_at`, does nothing but
/// filter an event type, once: then a step of a sequence that names it
/// reads that type with its filter, as the engine reads it.
fn filters_an_event_type(
    v: &Validator,
    program: &crate::ast::Program,
    name: &str,
    stream_at: Span,
) -> bool {
    only_filters(v, program, name, stream_at)
        .is_some_and(|(from, _)| !v.symbols.streams.contains_key(from))
}

/// What a step of a sequence, or a `.not()`, that names the stream `name`
/// reads, when that stream is declared above `stream_at` and does nothing
/// but filter, once: the name its source reads, and whether it filters.
/// The engine reads such a step at that name, with the stream's filter
/// (`filters_only` in its compilation). It resolves a step's name against
/// the streams it has loaded, the ones declared above; one declared below
/// is read by what it emits, as is a stream that reads a named pattern,
/// which compiles the pattern. A stream name is declared once (E002).
fn only_filters<'p>(
    v: &Validator,
    program: &'p crate::ast::Program,
    name: &str,
    stream_at: Span,
) -> Option<(&'p str, bool)> {
    program.statements.iter().find_map(|s| {
        let Stmt::StreamDecl {
            name: declared,
            source,
            ops,
            ..
        } = &s.node
        else {
            return None;
        };
        if declared != name || s.span.start >= stream_at.start {
            return None;
        }
        filter_of(v, source, ops)
    })
}

/// [`only_filters`], of a stream by its `source` and its `ops`.
fn filter_of<'p>(
    v: &Validator,
    source: &'p StreamSource,
    ops: &[StreamOp],
) -> Option<(&'p str, bool)> {
    let (from, mut filters) = match source {
        StreamSource::Ident(from)
        | StreamSource::IdentWithAlias { name: from, .. }
        | StreamSource::FromConnector {
            event_type: from, ..
        } => (from, 0),
        StreamSource::IdentWithFilterAndAlias { name: from, .. } => (from, 1),
        _ => return None,
    };
    for op in ops {
        match op {
            StreamOp::Where(_) => filters += 1,
            // Settings, which the engine compiles to no operator of
            // the stream. `.partition_by()` is one where nothing after
            // it reads its key: only a window, an aggregate or a
            // sequence does, and each of those returns None here (N1
            // of the recheck of #333).
            StreamOp::Context(_)
            | StreamOp::Watermark(_)
            | StreamOp::AllowedLateness(_)
            | StreamOp::PartitionBy(_) => {}
            _ => return None,
        }
    }
    (filters <= 1 && !v.symbols.patterns.contains_key(from.as_str()))
        .then_some((from.as_str(), filters == 1))
}

/// E024 on a stream that only filters, when the `event` that has its name
/// declares a `float` that its events would not hold. It gives the events of
/// its source as they come, and a step of a sequence and a join read them at
/// that source: they are those of the first stream up the chain that does
/// more, or of the type at its end.
pub(super) fn check_floats_of_filters(v: &mut Validator, program: &crate::ast::Program) {
    let filters = program
        .statements
        .iter()
        .filter_map(|stmt| match &stmt.node {
            Stmt::StreamDecl {
                name, source, ops, ..
            } => Some((name.as_str(), filter_of(v, source, ops)?.0, stmt.span)),
            _ => None,
        });
    let filters: Vec<_> = filters.collect();
    let reads = filters.iter().map(|(name, from, _)| (*name, *from));
    let mut reads: HashMap<&str, &str> = reads.collect();
    let declared = Rc::clone(&v.declared);
    for (name, _, span) in filters {
        // Each stream on the way then reads the end of the chain. One read
        // twice is in a circle (E042).
        let (mut from, mut chain) = (name, Vec::new());
        while let Some(next) = reads.remove(from) {
            chain.push(from);
            from = next;
        }
        reads.extend(chain.into_iter().map(|stream| (stream, from)));
        let not_held = declared.names(name).into_iter().find_map(|field| {
            let ty = declared.field(name, field)?;
            (!declared.floats.is_held(field, name, from)).then(|| format!("{field}: {ty}"))
        });
        if let Some(field) = not_held {
            v.emit_with_hint(
                Severity::Error,
                span,
                NOT_APPLIED,
                format!(
                    "`{field}` of `event {name}` would not apply to the stream `{name}`, which \
                     gives the events of `{from}` as they come"
                ),
                format!("declare it with the same type in `event {from}`: `{field}`"),
            );
        }
    }
}

/// A window's size, slide and session gap, and a join's lag, which the
/// engine reads at load.
fn window(v: &mut Validator, w: &WindowArgs, on_join: bool, span: Span) {
    if let Some(lag) = &w.lag {
        if on_join {
            // Zero or more: `lag: 0s` gives the join one clock.
            duration(v, lag, ".window(N, lag: {})", span);
        } else {
            v.emit_with_hint(
                Severity::Error,
                span,
                UNKNOWN_ARG,
                format!(
                    "`lag: {}` is a join's argument: `.window()` reads it on a join only",
                    args::render(lag)
                ),
                "write it on a join, where it lets a source run behind the newest: \
                 `join(A, B).on(A.k == B.k).window(1m, lag: 5m)`. For a window to wait for late \
                 events, add `.watermark(out_of_order: 30s)`"
                    .to_string(),
            );
        }
    }
    if let Some(policy) = &w.policy {
        v.emit_with_hint(
            Severity::Error,
            span,
            UNKNOWN_ARG,
            format!(
                "`.window()` does not read `policy: {}`",
                args::render(policy)
            ),
            "`.window()` reads a size, `sliding:` and `session:`, and `lag:` on a join. A \
             window closes on the events' time; to wait for late events, add \
             `.watermark(out_of_order: 30s)`"
                .to_string(),
        );
    }
    // A join refuses a count, a slide and a session gap ([`join_window`]).
    if on_join && !of_a_join(w) {
        return;
    }
    if let Some(gap) = &w.session_gap {
        if duration(v, gap, ".window(session: {})", span) == Some(0) {
            zero(v, ".window(session: {})", gap, "a session gap", span);
        }
        return;
    }
    if let Some(size) = args::count(&w.duration) {
        // A count window (`100`, `5 * 2`); its size is checked with the
        // other E013s.
        match w.sliding.as_ref().map(|slide| (slide, args::count(slide))) {
            Some((slide, Some(n))) if n > size && size > 0 => slides_past(v, w, slide, span),
            None | Some((_, Some(1..))) => {}
            Some((Expr::Ident(name), _)) if constants::is_read(v, name, span) => {}
            Some((slide, _)) => {
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    BAD_WINDOW,
                    format!(
                        "`.window(N, sliding: {})`: a count window slides by a whole number of \
                         events above zero",
                        args::render(slide)
                    ),
                    "write `.window(100, sliding: 10)`, or give the window a duration: \
                     `.window(5m, sliding: 1m)`"
                        .to_string(),
                );
            }
        }
        return;
    }
    let size = refuse_unless_duration(
        v,
        &w.duration,
        ".window({})",
        "a duration (`5s`, a `const` that holds one, `2 * 5s`) for a time window, or a \
         whole number of events (`100`)",
        span,
    );
    if size == Some(0) {
        zero(v, ".window({})", &w.duration, "a window", span);
    }
    if let Some(slide) = &w.sliding {
        let step = duration(v, slide, ".window(N, sliding: {})", span);
        if step == Some(0) {
            zero(v, ".window(N, sliding: {})", slide, "a slide", span);
        }
        if let (Some(size), Some(step)) = (size, step) {
            if step > size {
                slides_past(v, w, slide, span);
            } else if step > 0 && size.div_ceil(step) > MAX_WINDOWS_OF_AN_EVENT {
                let least = size.div_ceil(MAX_WINDOWS_OF_AN_EVENT);
                v.emit_with_hint(
                    Severity::Error,
                    span,
                    BAD_WINDOW,
                    format!(
                        "`.window({}, sliding: {})` puts each event in {} windows, and the most \
                         is {MAX_WINDOWS_OF_AN_EVENT}",
                        args::render(&w.duration),
                        args::render(slide),
                        size.div_ceil(step)
                    ),
                    format!(
                        "slide by `{}` or more",
                        args::render(&Expr::Duration(least))
                    ),
                );
            }
        }
    }
}

/// E013 on a window that slides by more than its size.
fn slides_past(v: &mut Validator, w: &WindowArgs, slide: &Expr, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        BAD_WINDOW,
        format!(
            "`.window({}, sliding: {})`: a slide longer than the window would leave the events \
             between two windows out of every one",
            args::render(&w.duration),
            args::render(slide)
        ),
        "make the slide at most the window's size; a slide equal to it gives back-to-back \
         windows, as `.window(5s)` does"
            .to_string(),
    );
}

/// `written` is the operator as written, `{}` standing for `expr`.
fn zero(v: &mut Validator, written: &str, expr: &Expr, what: &str, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        BAD_WINDOW,
        format!(
            "`{}`: {what} of zero length",
            written.replace("{}", &args::render(expr))
        ),
        "give it a length above zero".to_string(),
    );
}

/// The arguments of an aggregate function, which the engine reads at load
/// and used to drop when it did not expect them: `sum(field: x)` was 0.
fn aggregate_args(v: &mut Validator, items: &[AggItem], span: Span) {
    for item in items {
        let mut calls = Vec::new();
        aggregate_calls(&item.expr, &mut calls);
        // E071 and E072 speak of an item's call short of its arguments, and
        // the message below of a named argument: one message each.
        let item_call = matches!(item.expr, Expr::Call { .. });
        for (name, call_args) in calls {
            let named = call_args.iter().any(|a| matches!(a, Arg::Named(..)));
            let short = item_call
                && ((AGGREGATE_REQUIRES_FIELD.contains(&name) && call_args.is_empty())
                    || (AGGREGATE_REQUIRES_TWO_ARGS.contains(&name) && call_args.len() < 2));
            if !named && !short {
                aggregate_arity(v, name, call_args, span);
            }
            for arg in call_args {
                if let Arg::Named(arg_name, _) = arg {
                    v.emit_with_hint(
                        Severity::Error,
                        span,
                        UNKNOWN_ARG,
                        format!("`{name}()` does not read the named argument `{arg_name}:`"),
                        format!(
                            "an aggregate takes its arguments in order: `{name}(x)`{}",
                            if matches!(name, "percentile" | "ema") {
                                format!(
                                    ", `{name}(x, {})`",
                                    if name == "ema" { "12" } else { "0.95" }
                                )
                            } else {
                                String::new()
                            }
                        ),
                    );
                }
            }
        }
    }
}

/// The aggregate calls of an `.aggregate()` item, arithmetic between them
/// included (`last(x) - ema(x, 9)`).
pub(super) fn aggregate_calls<'a>(expr: &'a Expr, out: &mut Vec<(&'a str, &'a [Arg])>) {
    match expr {
        Expr::Call { func, args } => {
            if let Expr::Ident(name) = func.as_ref() {
                out.push((name.as_str(), args.as_slice()));
            }
        }
        Expr::Binary { left, right, .. } => {
            aggregate_calls(left, out);
            aggregate_calls(right, out);
        }
        Expr::Unary { expr, .. } => aggregate_calls(expr, out),
        _ => {}
    }
}

/// How many arguments an aggregate reads, and the range of the second one.
/// `percentile(x, 95)` was the median, `ema(x, 2.0)` was `ema(x, 12)`, a
/// third argument was dropped, and `count(distinct(x, y))` counted `x`.
fn aggregate_arity(v: &mut Validator, name: &str, args: &[Arg], span: Span) {
    let positional: Vec<&Expr> = args
        .iter()
        .filter_map(|a| match a {
            Arg::Positional(e) => Some(e),
            Arg::Named(..) => None,
        })
        .collect();
    let written = format!(
        "{name}({})",
        positional
            .iter()
            .map(|e| args::render(e))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let reads: &[usize] = match name {
        "count" => &[0, 1],
        "ema" | "percentile" => &[2],
        "sum" | "avg" | "min" | "max" | "last" | "first" | "stddev" | "count_distinct"
        | "median" | "p50" | "p95" | "p99" => &[1],
        // Not an aggregate this check knows: E070 speaks of it.
        _ => return,
    };
    if !reads.contains(&positional.len()) {
        let takes = match name {
            "count" => "`count()` or `count(x)`".to_string(),
            "ema" => "`ema(x, 12)`: a value and a period".to_string(),
            "percentile" => "`percentile(x, 0.95)`: a value and a quantile".to_string(),
            _ => format!("`{name}(x)`: one value"),
        };
        v.emit_with_hint(
            Severity::Error,
            span,
            UNKNOWN_ARG,
            format!(
                "`{written}` does not take {} argument{}",
                positional.len(),
                if positional.len() == 1 { "" } else { "s" }
            ),
            format!("it takes {takes}"),
        );
        return;
    }
    match (name, positional.as_slice()) {
        ("count", [Expr::Call { func, args: inner }])
            if matches!(func.as_ref(), Expr::Ident(f) if f == "distinct") && inner.len() != 1 =>
        {
            v.emit_with_hint(
                Severity::Error,
                span,
                UNKNOWN_ARG,
                format!("`{written}`: `distinct()` takes one value"),
                "count the distinct values of one field or expression: `count(distinct(x))`"
                    .to_string(),
            );
        }
        (_, [_, second]) => second_argument(v, name, second, &written, span),
        _ => {}
    }
}

/// The second argument of `percentile` and of `ema`, a number the engine
/// reads as it loads the program, in the range the function takes (E081).
/// `written` is the call, in an `.aggregate()` or on the events of a step.
pub(super) fn second_argument(
    v: &mut Validator,
    name: &str,
    second: &Expr,
    written: &str,
    span: Span,
) {
    // Said at its declaration.
    if matches!(second, Expr::Ident(name) if constants::is_read(v, name, span)) {
        return;
    }
    // `95 / 100` is 0, and the quantile of 0 is the least of the values.
    let cut = constants::cut_argument(v, name, second, span).filter(|_| name == "percentile");
    if let Some((cut, named)) = cut {
        let mut meant = named.clone();
        if let (Expr::Binary { right: meant, .. }, Expr::Binary { right, .. }) = (&mut meant, &cut)
        {
            if let Some(by) = args::number(right) {
                **meant = Expr::Float(by);
            }
        }
        let value = args::literal(&cut).unwrap_or(cut);
        let message = format!(
            "`{written}`: {} is {}, since two integers divide as integers",
            super::kinds::quoted(&named),
            args::render(&value)
        );
        let hint = format!("write {}", super::kinds::quoted(&meant));
        v.emit_with_hint(Severity::Error, span, OUT_OF_RANGE, message, hint);
        return;
    }
    let number = args::number(second);
    let (what, usage) = match name {
        "percentile" if !number.is_some_and(|q| (0.0..=1.0).contains(&q)) => (
            "the quantile is a number from 0 to 1",
            "write the 95th percentile `percentile(x, 0.95)`",
        ),
        "ema" if !number.is_some_and(|n| n >= 1.0 && n.fract() == 0.0) => (
            "the period is a whole number of events above zero",
            "write `ema(x, 12)`",
        ),
        _ => return,
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        OUT_OF_RANGE,
        format!("`{written}`: {what}, written as a number or a `const`"),
        usage.to_string(),
    );
}

/// A stream with no `.emit()` and no `.to()` that no other stream reads:
/// what it computes is not output, whatever closes its windows. A warning,
/// since it loads and runs.
pub(super) fn check_unread_streams(v: &mut Validator, program: &crate::ast::Program) {
    let mut read: Vec<&str> = Vec::new();
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::StreamDecl { source, ops, .. } => {
                read.extend(source_names(source));
                for op in ops {
                    if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
                        read.push(&clause.event_type);
                    }
                }
            }
            Stmt::PatternDecl { expr, .. } => {
                for item in expr.items() {
                    read.push(item.event_type.trim_start_matches('!'));
                }
            }
            _ => {}
        }
    }
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name, source, ops, ..
        } = &stmt.node
        else {
            continue;
        };
        // `stream Orders = Order.from(Bus, ...)` brings the bus's events in:
        // the streams that read `Order` get them.
        if matches!(source, StreamSource::FromConnector { .. }) {
            continue;
        }
        let delivers = ops.iter().any(|op| {
            matches!(
                op,
                StreamOp::Emit { .. }
                    | StreamOp::To { .. }
                    | StreamOp::Print(_)
                    | StreamOp::Log(_)
                    | StreamOp::Tap(_)
                    | StreamOp::Alert(_)
                    | StreamOp::Process(_)
            )
        });
        if !delivers && !read.contains(&name.as_str()) {
            v.emit_with_hint(
                Severity::Warning,
                stmt.span,
                NOT_OUTPUT,
                format!(
                    "stream '{name}' has no `.emit()` and no `.to()`, and no stream reads it: \
                     its results are not output"
                ),
                "end it with `.emit(...)` to name what it outputs, or `.to(...)` to send it"
                    .to_string(),
            );
        }
    }
}

/// A stream that reads a named pattern partitioned by one key
/// (`pattern P = ... partition by user`) and partitions by another
/// (`.partition_by(account)`): the engine runs one key, and the pattern's
/// replaced the stream's with no word. Refused (E015) unless the two are the
/// same key.
pub(super) fn check_pattern_partitions(v: &mut Validator, program: &crate::ast::Program) {
    let keys: Vec<(&str, &Expr, Span)> = program
        .statements
        .iter()
        .filter_map(|stmt| match &stmt.node {
            Stmt::PatternDecl {
                name,
                partition_by: Some(key),
                ..
            } => Some((name.as_str(), key, stmt.span)),
            _ => None,
        })
        .collect();
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            source: StreamSource::Ident(read),
            ops,
            op_spans,
            ..
        } = &stmt.node
        else {
            continue;
        };
        let Some(&(pattern, pattern_key, pattern_span)) =
            keys.iter().find(|(name, ..)| name == read)
        else {
            continue;
        };
        for (i, op) in ops.iter().enumerate() {
            let StreamOp::PartitionBy(key) = op else {
                continue;
            };
            if partition_field(key) == partition_field(pattern_key) {
                continue;
            }
            v.diagnostics.push(Diagnostic {
                severity: Severity::Error,
                span: op_spans.get(i).copied().unwrap_or(stmt.span),
                message: format!(
                    "`.partition_by({})` on a stream that reads pattern '{pattern}', which is \
                     partitioned by `{}`: the engine runs one key",
                    args::render(key),
                    args::render(pattern_key)
                ),
                code: Some(WRITTEN_TWICE),
                hint: Some(format!(
                    "keep one: the pattern's `partition by {}`, or this `.partition_by()` with \
                     the pattern's removed",
                    args::render(pattern_key)
                )),
                related: vec![RelatedSpan {
                    span: pattern_span,
                    message: format!("pattern '{pattern}' is declared here"),
                }],
            });
        }
    }
}

/// The field a partition key reads: `user` for `user` and for `a.user`,
/// which the engine reads as the same field of every event.
fn partition_field(key: &Expr) -> String {
    match key {
        Expr::Member { expr, member } if matches!(expr.as_ref(), Expr::Ident(_)) => member.clone(),
        other => args::render(other),
    }
}

/// The names a stream source reads.
pub(super) fn source_names(source: &StreamSource) -> Vec<&str> {
    match source {
        StreamSource::Ident(name)
        | StreamSource::IdentWithAlias { name, .. }
        | StreamSource::IdentWithFilterAndAlias { name, .. }
        | StreamSource::AllWithAlias { name, .. } => vec![name.as_str()],
        StreamSource::FromConnector { event_type, .. } => vec![event_type.as_str()],
        StreamSource::Merge(inline) => inline.iter().map(|s| s.source.as_str()).collect(),
        StreamSource::Join(clauses) => clauses.iter().map(|c| c.source.as_str()).collect(),
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| s.event_type.as_str()).collect(),
        StreamSource::Timer(_) => Vec::new(),
    }
}
