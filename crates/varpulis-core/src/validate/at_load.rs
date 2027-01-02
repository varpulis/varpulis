//! What the engine reads once, at load, is honoured as written or refused.
//!
//! A stream's operators are read when the program loads. Some were read in
//! one form only and replaced by a default in every other (`.within(5)`
//! became five minutes), some were read once when written twice (the last
//! `.within()` won), and some meant nothing where they were written and were
//! dropped (`.strict()` on a stream with no sequence). Each is refused here,
//! with what the engine accepts; `Program::compile` runs this validator, so
//! the engine refuses the same program with the same message.

use std::rc::Rc;

use super::args::{self, NotADuration};
use super::builtins::{AGGREGATE_REQUIRES_FIELD, AGGREGATE_REQUIRES_TWO_ARGS};
use super::filters::Filters;
use super::session_reads::{all_of, Closure, Compiled};
use super::shapes::Shapes;
use super::step_words::Word;
use super::until::{self, ends};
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
/// `.latest()` where it cannot keep the match that is meant.
pub(super) const NOT_THE_LATEST: &str = "E094";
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
        Ok(ns) => {
            constants::warn_of_a_cut(v, expr, written, span);
            return Some(ns);
        }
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
            // The parser puts a constant in the place of its name, but where
            // something closer has that name.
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
#[allow(clippy::too_many_arguments)]
pub(super) fn check_stream<'p>(
    v: &mut Validator,
    program: &'p crate::ast::Program,
    shapes: &Shapes<'p>,
    name: &str,
    source: &'p StreamSource,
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
        join_keys(v, program, shapes, name, clauses, ops, op_spans, span);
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
        lateness_on_events(v, program, &shapes.filters, source, ops, span_of(i));
    }

    // `all A as a` with no `->` is not a pattern: the stream read each `A`
    // as a plain stream does, and `count(a)` or `a.x` had no value.
    if let StreamSource::AllWithAlias {
        name,
        alias,
        all_strict,
        until,
    } = source
    {
        if !ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) {
            let a = alias.as_deref().unwrap_or("a");
            let all = all_of(name, *all_strict);
            let end = until
                .as_ref()
                .map(|end| format!(" until {}", end.event_type));
            let end = end.unwrap_or_default();
            v.emit_with_hint(
                Severity::Error,
                span,
                NO_SEQUENCE,
                format!("`{all}{end}` on a stream with no `->` has no meaning"),
                format!(
                    "a closure on its own is a named pattern: `pattern P = {all} as {a}{end} \
                     within 1m`, then `stream T = P`. In a stream it is a step of a sequence: \
                     `X as x -> {all} as {a}{end}`. To read each `{name}`, write `{name} as {a}`"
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
            StreamOp::SelectionMode(_) | StreamOp::EmissionMode(_) | StreamOp::Latest
                if !has_sequence =>
            {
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
/// and its hint name the one that applies. A `.strict()` closure, or one with
/// `strict` after its `all`, refuses no event when it has no condition and the
/// pattern reads no type but its own, in its steps, its absences and its
/// `.not()`s. A step, or a `.not()`, that names a stream which only filters reads
/// that stream's source, through its conditions ([`Filters`]). One with an `until` ends at
/// that event.
///
/// An absence that ends a named pattern (`A -> NOT B`) is a match once the
/// `within` has passed with no `B`: with none, the stream never emits (E045),
/// which is said once, at the pattern.
/// Any other sequence that nothing bounds is warned about (W045), but for one
/// under `.strict()`, or with `strict` before each step, whose runs end at the
/// first event that does not follow.
pub(super) fn check_closure_end<'p>(
    v: &mut Validator,
    program: &'p crate::ast::Program,
    filters: &Filters<'p>,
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
    // The types the pattern reads, each step, absence and `.not()` at its
    // source (`None`: a source whose type this check cannot name).
    let resolved = |name: &'p str| filters.source(name);
    let mut read: Vec<Option<&str>> = ops
        .iter()
        .filter_map(|op| match op {
            StreamOp::Not(clause) => Some(Some(resolved(&clause.event_type))),
            _ => None,
        })
        .collect();
    match &pattern {
        Compiled::Written { source, clauses } => {
            match source {
                StreamSource::Sequence(decl) => {
                    read.extend(
                        decl.steps
                            .iter()
                            .map(|step| Some(resolved(&step.event_type))),
                    );
                }
                StreamSource::Ident(name)
                | StreamSource::IdentWithAlias { name, .. }
                | StreamSource::IdentWithFilterAndAlias { name, .. }
                | StreamSource::AllWithAlias { name, .. } => read.push(Some(resolved(name))),
                // Any other starts no sequence, which E041 refuses; the
                // closure after it is read as written, its source as a type
                // this check cannot name.
                _ => read.push(None),
            }
            read.extend(
                clauses
                    .iter()
                    .map(|clause| Some(resolved(&clause.event_type))),
            );
            read.extend(ends(source, ops).map(|(end, _)| Some(resolved(&end.event_type))));
        }
        Compiled::Named { expr, .. } => {
            let types = expr.items().into_iter().flat_map(types_of);
            read.extend(types.map(|name| Some(resolved(name))));
        }
    }
    let selection = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::SelectionMode(_)));
    let strict =
        selection.filter(|&at| matches!(ops[at], StreamOp::SelectionMode(SelectionMode::Strict)));
    // Under `.strict()`, and with `strict` after its `all`, a closure ends at the
    // first event that it refuses: one its condition refuses, or one of another
    // type the pattern reads.
    let ends_at_another = |closure: Closure<'p>| strict.is_some() || closure.all_strict;
    let refuses_none = |closure: Closure<'p>| {
        let event_type = resolved(closure.event_type);
        let through = filters.way(closure.event_type);
        closure.filter.is_none()
            && !closure.monotonic
            && through.iter().all(|filter| filter.conditions.is_empty())
            && read.iter().all(|t| *t == Some(event_type))
    };
    let Some(closure) = pattern.ends_on_closure(&|closure| {
        closure.until.is_none()
            && !pattern.is_trend(closure)
            && (!ends_at_another(closure) || refuses_none(closure))
    }) else {
        if strict.is_none() {
            no_bound(v, &pattern, ops, op_spans, span);
        }
        return;
    };
    let only_type = resolved(closure.event_type);
    let emits_at_end = pattern.emits_at_end(ops);
    let mode = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::EmissionMode(_)));
    let all = closure.written();
    let written = mode
        .or(strict)
        .and_then(|at| read_once(&ops[at]))
        .map(|(_, n)| format!("`{n}` on `{all}`"))
        .unwrap_or_else(|| format!("`{all}`"));
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    let at = mode.or(strict).or(last_arrow);
    let why = if ends_at_another(closure) {
        let under = strict.map_or("", |_| "under `.strict()` ");
        format!(
            "{under}the closure ends at the first event it refuses, and it refuses \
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

/// E094 on a `.latest()` that has nothing to choose from, or that would keep the last
/// event alone of the closure that the pattern starts with.
///
/// It keeps one match for each event that completes some. Time completes those of a
/// pattern that ends with an absence, or with a closure whose match comes when it is over,
/// each at its own deadline. An event can end such a closure too: under `.strict()`, with
/// `strict` after its `all`, and a trend. And each event of a closure that starts a pattern
/// begins a match, the last of them with that event alone.
pub(super) fn check_latest(
    v: &mut Validator,
    program: &crate::ast::Program,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let Some(at) = ops.iter().position(|op| matches!(op, StreamOp::Latest)) else {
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
    let absent = match &pattern {
        Compiled::Named { expr, .. } => ending_absence(expr),
        Compiled::Written { .. } => None,
    };
    let by_time = match absent {
        Some(absent) => Some((
            format!("ends with `NOT {absent}`"),
            "remove it: each start that nothing answers gives its own match",
        )),
        None => pattern
            .ends_on_closure(&|_| pattern.emits_at_end(ops))
            .map(|closure| {
                (
                    format!("ends with `{}`", closure.written()),
                    "remove it, or write `.each()`: each event of the closure then completes a \
                     match",
                )
            }),
    };
    // Under `.stnm()` the events that a run takes begin none.
    let one_role = ops.contains(&StreamOp::SelectionMode(SelectionMode::Stnm));
    let closure = pattern.starts_on_closure().filter(|_| !one_role);
    let (message, hint) = match (by_time, closure) {
        (Some((ends, hint)), _) => (
            format!(
                "`.latest()` keeps one match for each event that completes some, and time can \
                 complete those of a pattern that {ends}, each at its own deadline"
            ),
            hint,
        ),
        (None, Some(closure)) => (
            format!(
                "`.latest()` on a pattern that starts with `{}` would keep the last `{}` alone: \
                 each begins a match of its own, with those that follow it",
                closure.written(),
                closure.event_type,
            ),
            "write `.stnm()` in its place: an event that a match holds begins no other, and \
             `.longest()` gives each match once",
        ),
        (None, None) => return,
    };
    let span = op_spans.get(at).copied().unwrap_or(span);
    v.emit_with_hint(
        Severity::Error,
        span,
        NOT_THE_LATEST,
        message,
        hint.to_string(),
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
/// the program sees no new start. So does one whose last closure waits for the event
/// that ends it. A trend is held once per group, whatever the events that start it.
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
    // One with `strict` after its `all` ends at the first event that it refuses.
    let last = pattern.ends_on_closure(&|closure| !closure.all_strict);
    let end = last.and_then(|closure| closure.until);
    let waits = several && !pattern.is_strict_at_each_step();
    if !waits && end.is_none() || pattern.has_a_trend() {
        return;
    }
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));
    let kept = match (pattern.step_after(Word::Each), end) {
        (Some(step), _) => {
            let step = step.name;
            format!("a start waits for each `{step}` that comes, and is kept")
        }
        (None, Some(end)) => format!("a start that no `{}` ends is kept", end.event_type),
        (None, None) => "a start that no later step completes is kept".to_string(),
    };
    v.emit_with_hint(
        Severity::Warning,
        last_arrow
            .and_then(|at| op_spans.get(at))
            .copied()
            .unwrap_or(span),
        NO_BOUND,
        format!(
            "{none}: {kept}, and once the engine holds as many as it may, it drops each new start"
        ),
        format!("{add}, the longest time from the first step to the last"),
    );
}

/// A `.where()` written before a `->`, at `ops[i]`, reads the events of
/// the step it follows: it is that step's condition, as in
/// `A where x > 5 -> B` and `-> B where x > 5 as b`, and reads that step's
/// fields and the aliases of the steps before it. One that reads the step's
/// own alias or a later one is refused: the step is judged before its own
/// event is bound to its alias, and before a later step's event is bound.
/// So is one after a source that is not a step taking a condition
/// (`merge(...)`, `sequence(...)`), and one after the `until` of a closure,
/// which two conditions can precede.
fn where_before_arrow(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    i: usize,
    condition: &Expr,
    span: Span,
) {
    if let Some((message, hint)) = until::a_where(source, ops, i) {
        v.emit_with_hint(Severity::Error, span, until::ENDS_NOTHING, message, hint);
        return;
    }
    // The steps in order, by event type and alias; the source is step 0.
    let source_step: Option<(&str, Option<&str>)> = match source {
        StreamSource::Ident(name) => Some((name.as_str(), None)),
        StreamSource::IdentWithAlias { name, alias } => Some((name.as_str(), Some(alias.as_str()))),
        StreamSource::IdentWithFilterAndAlias { name, alias, .. }
        | StreamSource::AllWithAlias { name, alias, .. } => Some((name.as_str(), alias.as_deref())),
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
            let whole = if v.declared.contains(event_type) {
                format!(", and `{event_type}`, its type, for the event itself")
            } else {
                String::new()
            };
            (
                format!(
                    "`.where()` before `->` filters step '{event_type}' and reads `{alias}`, \
                     that step's own alias"
                ),
                format!(
                    "the step's event is not bound to its alias while it is judged: write its \
                     fields bare, `.where(x > 5)`{whole}"
                ),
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
        StreamOp::Latest => ("latest", ".latest()".to_string()),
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
        | StreamOp::Latest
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
/// (E016): see [`super::join`].
#[allow(clippy::too_many_arguments)]
fn join_keys<'p>(
    v: &mut Validator,
    program: &'p crate::ast::Program,
    shapes: &Shapes<'p>,
    name: &str,
    clauses: &'p [crate::ast::JoinClause],
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    use super::join;
    let source_of = |source: &str| shapes.reads.get(source);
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
    // A stream with no operator passes the events it reads as they come, those
    // of another such stream too: its own `.watermark()` and
    // `.allowed_lateness()` say nothing of the join.
    for read in clauses.iter().filter_map(|c| source_of(&c.source)) {
        let Some(source) = &read.sets else {
            continue;
        };
        let settings = program.statements.iter().find_map(|stmt| match &stmt.node {
            Stmt::StreamDecl { name, ops, .. } if name == source => Some(ops),
            _ => None,
        });
        for setting in settings.into_iter().flatten().filter_map(join::set_on_time) {
            refuse(
                span,
                NOT_APPLIED,
                format!(
                    "`{setting}` on `{source}` would not apply to this join: `{source}` has no \
                     operator, so the join takes `{}` events as they come",
                    read.takes
                ),
                format!(
                    "declare `{setting}` on the join, after `join(...)`, where it applies to \
                     every source"
                ),
            );
        }
    }
    // A key that no event of its source is known to have: a type of the outside
    // is declared without it. One that no event can have is refused (E055).
    for (clause, (source, field)) in clauses.iter().zip(keys.iter().flatten()) {
        let read = shapes.event(&clause.source);
        if !read.gives(field) || !read.lacks(field) {
            continue;
        }
        // One that only filters gives events of its type, wherever it is
        // declared, and those of its own name where that is declared too.
        let event = if v.declared.contains(source) {
            source.as_str()
        } else {
            shapes.filters.source(source)
        };
        let names = read.names_known();
        let declared: Vec<&str> = names.iter().map(String::as_str).collect();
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
/// stream that reads another stream (its source, a branch of a merge), it
/// would not apply to what that stream sends, so it is refused (E024).
///
/// A step of a sequence or of a named pattern, or a `.not()`, that names a
/// stream which only filters an event type reads the events of that type
/// ([`Filters::source`]): the lateness drops a late one, as it does when the
/// filter is written in the step.
///
/// On a join it is the join's own, for the events of each of its sources,
/// whatever they are: how far behind it reads their clocks.
fn lateness_on_events(
    v: &mut Validator,
    program: &crate::ast::Program,
    filters: &Filters<'_>,
    source: &StreamSource,
    ops: &[StreamOp],
    span: Span,
) {
    // The names of the streams it reads the results of, and those of its
    // steps and its `.not()`s. A `->` makes its source the first step. The
    // engine also takes a `.not()` or a `.within()` for one, which E020
    // refuses on a stream with no `->`.
    let (mut read, mut steps): (Vec<&str>, Vec<&str>) = (Vec::new(), Vec::new());
    match source {
        StreamSource::Join(_) => return,
        StreamSource::Merge(_) => read = source_names(source),
        StreamSource::Sequence(_) => steps = source_names(source),
        StreamSource::FromConnector { .. } | StreamSource::Timer(_) => {}
        _ if ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) => {
            steps = source_names(source);
        }
        _ => read = source_names(source),
    }
    for op in ops {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            steps.push(clause.event_type.trim_start_matches('!'));
        }
    }
    steps.extend(ends(source, ops).map(|(end, _)| end.event_type.as_str()));
    // The steps of a named pattern the stream reads.
    if let StreamSource::Ident(name) = source {
        for s in &program.statements {
            if let Stmt::PatternDecl { name: n, expr, .. } = &s.node {
                if n == name {
                    steps.extend(expr.items().into_iter().flat_map(types_of));
                }
            }
        }
    }
    let given = |name: &str| v.symbols.streams.contains_key(name);
    let mut emitted = read.into_iter().filter(|name| given(name));
    let mut steps = steps.into_iter().filter(|name| given(filters.source(name)));
    let Some(stream) = emitted.next().or_else(|| steps.next()) else {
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

/// E024 on a stream that only filters, when the `event` that has its name
/// declares a `float` that its events would not hold. It gives the events of
/// its source as they come, and a step of a sequence and a join read them at
/// that source: they are those of the first stream up the chain that does
/// more, or of the type at its end.
///
/// One with a second condition, or an operator that passes the events on,
/// makes its results with that `float`: it does more than filter
/// ([`Filters`]).
pub(super) fn check_floats_of_filters(
    v: &mut Validator,
    program: &crate::ast::Program,
    filters: &Filters<'_>,
) {
    let declared = Rc::clone(&v.declared);
    if declared.floats.is_empty() {
        return;
    }
    for stmt in &program.statements {
        let Stmt::StreamDecl { name, .. } = &stmt.node else {
            continue;
        };
        if filters.get(name).is_none() {
            continue;
        }
        let from = filters.source(name);
        let not_held = declared.names(name).into_iter().find_map(|field| {
            let ty = declared.field(name, field)?;
            (!declared.floats.is_held(field, name, from)).then(|| format!("{field}: {ty}"))
        });
        if let Some(field) = not_held {
            v.emit_with_hint(
                Severity::Error,
                stmt.span,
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
        constants::warn_of_a_cut(v, &w.duration, ".window({})", span);
        if let Some(slide) = &w.sliding {
            constants::warn_of_a_cut(v, slide, ".window(N, sliding: {})", span);
        }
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

/// The arguments of an aggregate function, which the engine reads at load:
/// one it does not expect, as in `sum(field: x)`, is refused.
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
    let cut = constants::cut_in(v, second).filter(|_| name == "percentile");
    if let Some((cut, _)) = cut {
        let message = format!(
            "`{written}`: {} is {}, since two integers divide as integers",
            super::kinds::quoted(cut),
            args::render(&args::literal(cut).unwrap_or_else(|| cut.clone()))
        );
        let hint = format!("write {}", super::kinds::quoted(&constants::exact(cut)));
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
                read.extend(ends(source, ops).map(|(end, _)| end.event_type.as_str()));
            }
            Stmt::PatternDecl { expr, .. } => {
                read.extend(expr.items().into_iter().flat_map(types_of));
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

/// The types that an item of a named pattern reads, or the streams: that of its event, which is
/// written `!X` for an absence, and that of the event that ends its closure.
fn types_of(item: &SasePatternItem) -> impl Iterator<Item = &str> {
    let end = item.until.as_deref().map(|end| end.event_type.as_str());
    std::iter::once(item.event_type.trim_start_matches('!')).chain(end)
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
