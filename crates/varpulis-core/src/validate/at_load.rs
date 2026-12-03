//! What the engine reads once, at load, is honoured as written or refused.
//!
//! A stream's operators are read when the program loads. Some were read in
//! one form only and replaced by a default in every other (`.within(5)`
//! became five minutes), some were read once when written twice (the last
//! `.within()` won), and some meant nothing where they were written and were
//! dropped (`.strict()` on a stream with no sequence). Each is refused here,
//! with what the engine accepts; `Program::compile` runs this validator, so
//! the engine refuses the same program with the same message.

use super::args::{self, NotADuration};
use super::{Diagnostic, RelatedSpan, Severity, Validator};
use crate::ast::{
    AggItem, Arg, EmissionMode, Expr, SelectionMode, Stmt, StreamOp, StreamSource, WindowArgs,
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
/// An argument the operator does not read.
const UNKNOWN_ARG: &str = "E080";
/// A stream whose results go nowhere.
const NOT_OUTPUT: &str = "W004";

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
        Err(why) => why,
    };
    let what = written.replace("{}", "...");
    let hint = match &why {
        NotADuration::Name(name) => format!(
            "`{what}` is read once, when the program loads; it takes {accepts}. \
             If `{name}` is a `var`, declare it with `const {name} = ...`"
        ),
        _ => format!("`{what}` takes {accepts}"),
    };
    v.emit_with_hint(
        Severity::Error,
        span,
        NOT_A_DURATION,
        format!("`{}`: {why}", written.replace("{}", &args::render(expr))),
        hint,
    );
    None
}

/// The checks of one stream declaration.
pub(super) fn check_stream(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let span_of = |i: usize| op_spans.get(i).copied().unwrap_or(span);
    let reads_pattern =
        matches!(source, StreamSource::Ident(name) if v.symbols.patterns.contains_key(name));
    // `all B as b` on its own is a closure, a pattern of one step.
    let has_sequence = matches!(
        source,
        StreamSource::Sequence(_) | StreamSource::AllWithAlias { .. }
    ) || reads_pattern
        || ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    let last_arrow = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)));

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
            StreamOp::Window(w) => window(v, w, op_span),
            StreamOp::Watermark(named) => {
                let mut seen: Vec<&str> = Vec::new();
                for arg in named {
                    if seen.contains(&arg.name.as_str()) {
                        v.emit_with_hint(
                            Severity::Error,
                            op_span,
                            UNKNOWN_ARG,
                            format!("`.watermark()` is given `{}:` twice", arg.name),
                            "give each argument once".to_string(),
                        );
                    }
                    seen.push(&arg.name);
                    if arg.name == "out_of_order" {
                        duration(v, &arg.value, ".watermark(out_of_order: {})", op_span);
                    }
                }
            }
            StreamOp::Aggregate(items) => aggregate_args(v, items, op_span),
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
        let first_arrow = ops
            .iter()
            .position(|op| matches!(op, StreamOp::FollowedBy(_)));
        if let (StreamOp::Where(condition), Some(first)) = (op, first_arrow) {
            let alias = match source {
                StreamSource::IdentWithAlias { alias, .. } => Some(alias),
                StreamSource::IdentWithFilterAndAlias { alias, .. } => alias.as_ref(),
                _ => None,
            };
            if let Some(alias) = alias.filter(|a| i < first && condition.mentions_name(a)) {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    BEFORE_ARROW,
                    format!(
                        "`.where()` before `->` reads `{alias}`, the alias of the step it filters"
                    ),
                    "the step's event is not bound to its alias while it is judged: write its \
                     fields bare, `.where(x > 5)`"
                        .to_string(),
                );
            }
        }
        if last_arrow.is_some_and(|last| i < last) {
            if let Some(name) = acts_on_events(op) {
                v.emit_with_hint(
                    Severity::Error,
                    op_span,
                    BEFORE_ARROW,
                    format!("`{name}` is written before `->`: it would act on the match"),
                    "the operators of a sequence stream act on the match, after its last \
                     step: write it after the last step. To filter a step, `.where()` before \
                     the first `->` or `A where x > 5 -> B` does"
                        .to_string(),
                );
            }
        }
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
/// partition), and for `.where()`, which before the first `->` filters the
/// first step.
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
        | StreamOp::Context(_) => return None,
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
        StreamOp::Forecast(_) => ".forecast()",
        StreamOp::TrendAggregate(_) => ".trend_aggregate()",
        StreamOp::Pattern(_) => ".pattern()",
        StreamOp::On(_) => ".on()",
        StreamOp::Enrich(_) => ".enrich()",
        _ => "this operator",
    })
}

/// A window's size, slide and session gap, which the engine reads at load.
fn window(v: &mut Validator, w: &WindowArgs, span: Span) {
    if let Some(policy) = &w.policy {
        v.emit_with_hint(
            Severity::Error,
            span,
            UNKNOWN_ARG,
            format!(
                "`.window()` does not read `policy: {}`",
                args::render(policy)
            ),
            "`.window()` reads a size, `sliding:` and `session:`. A window closes on the \
             events' time; to wait for late events, add `.watermark(out_of_order: 30s)`"
                .to_string(),
        );
    }
    if let Some(gap) = &w.session_gap {
        if duration(v, gap, ".window(session: {})", span) == Some(0) {
            zero(v, ".window(session: {})", gap, "a session gap", span);
        }
        return;
    }
    if let Expr::Int(_) = &w.duration {
        // A count window; its size is checked with the other E013s.
        match &w.sliding {
            None => {}
            Some(Expr::Int(n)) if *n > 0 => {}
            Some(slide) => {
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
        if duration(v, slide, ".window(N, sliding: {})", span) == Some(0) {
            zero(v, ".window(N, sliding: {})", slide, "a slide", span);
        }
    }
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
        for (name, call_args) in calls {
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
fn aggregate_calls<'a>(expr: &'a Expr, out: &mut Vec<(&'a str, &'a [Arg])>) {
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

/// A stream with no `.emit()` and no `.to()` that no other stream reads:
/// what it computes is not output, except a window still open when the
/// input ends, which the end-of-input flush sends. A warning, since it
/// loads and runs.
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
                     its results are not output, except a window still open when the input ends"
                ),
                "end it with `.emit(...)` to name what it outputs, or `.to(...)` to send it"
                    .to_string(),
            );
        }
    }
}

/// The names a stream source reads.
fn source_names(source: &StreamSource) -> Vec<&str> {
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
