//! The names a program reads: the aliases in a step's `where`, the named
//! patterns, and the streams that read each other.
//!
//! Each of these loaded and never fired, or stopped on its way:
//! - a step's `where` that reads an alias it cannot have, which never
//!   passes (one that may be a field the event carries is warned about);
//! - a named pattern read as a step, with an alias or beside other
//!   sources, which was taken as an event type that never comes;
//! - streams that read each other in a circle, whose events went round
//!   until a depth cap of ten dropped them, and dropped the events of any
//!   chain longer than ten with them.
//!
//! They are refused here; the load runs this validator first.

use super::{Severity, Validator};
use crate::ast::{Arg, Expr, KleeneOp, Program, SasePatternExpr, Stmt, StreamOp, StreamSource};
use crate::span::Span;

/// A step's `where` reads an alias it cannot have.
const UNBOUND_ALIAS: &str = "E039";
/// A step's `where` reads a name that is neither an alias nor a field its
/// declared event lists (as `check_expr_field_refs` warns for `alias.field`).
const UNDECLARED_FIELD: &str = "W034";
/// A named pattern read other than as the whole source of a stream.
const PATTERN_READ: &str = "E041";
/// Streams that read each other in a circle.
const STREAM_CIRCLE: &str = "E042";
/// `.emit as T` where its events cannot be told apart, or read by the
/// emitting stream's name.
const TYPED_EMIT: &str = "E043";

/// One step of a sequence, in order.
struct Step<'a> {
    event_type: &'a str,
    alias: Option<&'a str>,
    /// A closure (`all B as b`) reads its own alias: the last event it took.
    closure: bool,
    filter: Option<&'a Expr>,
    span: Span,
}

/// The steps of a stream with a sequence, its source first.
fn stream_steps<'a>(
    source: &'a StreamSource,
    ops: &'a [StreamOp],
    op_spans: &[Span],
    span: Span,
) -> Vec<Step<'a>> {
    let has_arrow = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
    let mut steps = Vec::new();
    let first = |event_type, alias, closure, filter| Step {
        event_type,
        alias,
        closure,
        filter,
        span,
    };
    match source {
        StreamSource::Ident(name) if has_arrow => steps.push(first(name, None, false, None)),
        StreamSource::IdentWithAlias { name, alias } if has_arrow => {
            steps.push(first(name, Some(alias), false, None));
        }
        StreamSource::IdentWithFilterAndAlias {
            name,
            filter,
            alias,
        } if has_arrow => steps.push(first(name, alias.as_deref(), false, Some(filter))),
        StreamSource::AllWithAlias { name, alias } => {
            steps.push(first(name, alias.as_deref(), true, None));
        }
        StreamSource::Sequence(decl) => {
            for step in &decl.steps {
                steps.push(first(
                    &step.event_type,
                    Some(&step.alias),
                    false,
                    step.filter.as_ref(),
                ));
            }
        }
        _ if !has_arrow => return steps,
        _ => {}
    }
    for (i, op) in ops.iter().enumerate() {
        if let StreamOp::FollowedBy(clause) = op {
            steps.push(Step {
                event_type: &clause.event_type,
                alias: clause.alias.as_deref(),
                closure: clause.match_all,
                filter: clause.filter.as_ref(),
                span: op_spans.get(i).copied().unwrap_or(span),
            });
        }
    }
    steps
}

/// The names whose member `expr` reads, `z` in `z.k`, outside lambdas,
/// whose parameters are their own.
fn member_roots<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) {
    match expr {
        Expr::Member { expr, .. } | Expr::OptionalMember { expr, .. } => match expr.as_ref() {
            Expr::Ident(root) => out.push(root),
            inner => member_roots(inner, out),
        },
        Expr::Binary { left, right, .. } => {
            member_roots(left, out);
            member_roots(right, out);
        }
        Expr::Unary { expr, .. } => member_roots(expr, out),
        Expr::Index { expr, index } => {
            member_roots(expr, out);
            member_roots(index, out);
        }
        Expr::Call { func, args } => {
            member_roots(func, out);
            for arg in args {
                let (Arg::Positional(e) | Arg::Named(_, e)) = arg;
                member_roots(e, out);
            }
        }
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            member_roots(cond, out);
            member_roots(then_branch, out);
            member_roots(else_branch, out);
        }
        Expr::Coalesce { expr, default } => {
            member_roots(expr, out);
            member_roots(default, out);
        }
        Expr::Array(items) => items.iter().for_each(|e| member_roots(e, out)),
        _ => {}
    }
}

/// What a step's `where` may read as `z.k`: an alias an earlier step binds,
/// its own alias in a closure, or a field `z` of its own event. Refused:
/// the step's own alias elsewhere (never bound while the step is judged),
/// an alias a later step binds, and an event type of the stream. Any other
/// name reads the field `k` of a map field `z` (types.md, "Nested Field
/// Access"): an event carries fields its declaration does not list, so it
/// loads as written, with a warning where the event is declared without
/// `z`.
fn check_steps(v: &mut Validator, steps: &[Step<'_>]) {
    for (i, step) in steps.iter().enumerate() {
        let Some(filter) = step.filter else {
            continue;
        };
        let mut roots = Vec::new();
        member_roots(filter, &mut roots);
        roots.sort_unstable();
        roots.dedup();
        let fields: Option<Vec<String>> = v
            .symbols
            .event_field_names(step.event_type)
            .map(<[String]>::to_vec);
        for root in roots {
            let is_field = fields.as_ref().is_some_and(|f| f.iter().any(|f| f == root));
            if is_field || steps[..i].iter().any(|s| s.alias == Some(root)) {
                continue;
            }
            let own = step.alias == Some(root);
            if own && step.closure {
                continue;
            }
            let (severity, code, why, hint) = if own {
                (
                    Severity::Error,
                    UNBOUND_ALIAS,
                    format!(
                        "`{root}` is its own alias, which is not bound while its event is judged"
                    ),
                    format!(
                        "write the event's fields bare: `k == a.k`, not `{root}.k == a.k`. Only a \
                         closure (`all B where x > {root}.x as {root}`) reads its own alias: the \
                         last event it took"
                    ),
                )
            } else if steps[i + 1..].iter().any(|s| s.alias == Some(root)) {
                (
                    Severity::Error,
                    UNBOUND_ALIAS,
                    format!("`{root}` is bound by a later step"),
                    "a step reads the aliases of the steps before it: compare in the later step"
                        .to_string(),
                )
            } else if steps.iter().any(|s| s.event_type == root) {
                (
                    Severity::Error,
                    UNBOUND_ALIAS,
                    format!("`{root}` is an event type, and a step is read through its alias"),
                    format!("end that step with `as x` and read `x.field`: `{root} as x`"),
                )
            } else if fields.is_some() {
                (
                    Severity::Warning,
                    UNDECLARED_FIELD,
                    format!(
                        "no step before it is named `{root}`, and '{}' declares no field `{root}`",
                        step.event_type
                    ),
                    format!(
                        "if `{root}` is a step, end it with `as {root}`; if it is a field of '{}', \
                         declare it",
                        step.event_type
                    ),
                )
            } else {
                continue;
            };
            v.emit_with_hint(
                severity,
                step.span,
                code,
                format!(
                    "the `where` of step '{}' reads `{root}.`: {why}",
                    step.event_type
                ),
                hint,
            );
        }
    }
}

/// The checks of a stream declaration.
pub(super) fn check_stream(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let steps = stream_steps(source, ops, op_spans, span);
    check_steps(v, &steps);
    check_pattern_reads(v, source, ops, op_spans, span);
}

/// A named pattern is read as the whole source of a stream, `stream S = P`,
/// with operators after it. Read as a step, with an alias or beside other
/// sources, it was taken as an event type that never comes.
fn check_pattern_reads(
    v: &mut Validator,
    source: &StreamSource,
    ops: &[StreamOp],
    op_spans: &[Span],
    span: Span,
) {
    let mut misread: Vec<(&str, Span)> = Vec::new();
    let is_pattern = |name: &str| v.symbols.patterns.contains_key(name);
    match source {
        StreamSource::Ident(name) => {
            let arrow = ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)));
            if arrow && is_pattern(name) {
                misread.push((name, span));
            }
        }
        other => {
            for name in super::at_load::source_names(other) {
                if is_pattern(name) {
                    misread.push((name, span));
                }
            }
        }
    }
    for (i, op) in ops.iter().enumerate() {
        if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
            if is_pattern(&clause.event_type) {
                misread.push((&clause.event_type, op_spans.get(i).copied().unwrap_or(span)));
            }
        }
    }
    for (name, at) in misread {
        pattern_misread(v, name, at);
    }
}

fn pattern_misread(v: &mut Validator, name: &str, span: Span) {
    v.emit_with_hint(
        Severity::Error,
        span,
        PATTERN_READ,
        format!(
            "pattern '{name}' is read as an event type here: a named pattern is read only as the \
             whole source of a stream"
        ),
        format!(
            "write `stream S = {name}` and the operators after it; to add a step, add it to \
             `pattern {name} = ...`"
        ),
    );
}

/// The steps of a pattern declaration: what each `where` reads, and no
/// step that names a pattern.
pub(super) fn check_pattern_decl(v: &mut Validator, expr: &SasePatternExpr, span: Span) {
    let items = expr.items();
    for item in &items {
        let name = item.event_type.trim_start_matches('!');
        if v.symbols.patterns.contains_key(name) {
            pattern_misread(v, name, span);
        }
    }
    // In order for a sequence only: the branches of an `and` or an `or`
    // bind no alias for each other.
    if let SasePatternExpr::FollowedBy(_) | SasePatternExpr::Seq(_) = expr {
        let steps: Vec<Step<'_>> = items
            .iter()
            .map(|i| Step {
                event_type: i.event_type.trim_start_matches('!'),
                alias: i.alias.as_deref(),
                closure: matches!(i.kleene, Some(KleeneOp::Plus | KleeneOp::Star)),
                filter: i.filter.as_ref(),
                span,
            })
            .collect();
        check_steps(v, &steps);
    }
}

/// Streams that read each other in a circle would pass an event round it
/// for ever. Refused, naming the circle.
pub(super) fn check_stream_circles(v: &mut Validator, program: &Program) {
    let Some(circle) = stream_circle(program) else {
        return;
    };
    let span = program
        .statements
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { name, .. } if *name == circle[0]))
        .map_or(Span::new(0, 0), |s| s.span);
    v.emit_with_hint(
        Severity::Error,
        span,
        STREAM_CIRCLE,
        format!(
            "streams read each other in a circle: {}",
            circle.join(" -> ")
        ),
        "an event would go round it for ever: one of them must read something else".to_string(),
    );
}

/// A circle of streams, each reading what the one before it outputs, from
/// a stream back to itself; `None` when there is none.
pub fn stream_circle(program: &Program) -> Option<Vec<String>> {
    use std::collections::BTreeMap;
    let patterns: BTreeMap<&str, &SasePatternExpr> = program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::PatternDecl { name, expr, .. } => Some((name.as_str(), expr)),
            _ => None,
        })
        .collect();
    // What each stream reads, and the types its events carry.
    let mut reads: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut outputs: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name, source, ops, ..
        } = &stmt.node
        else {
            continue;
        };
        let mut names: Vec<String> = Vec::new();
        for read in super::at_load::source_names(source) {
            match patterns.get(read) {
                Some(expr) => names.extend(
                    expr.items()
                        .iter()
                        .map(|i| i.event_type.trim_start_matches('!').to_string()),
                ),
                None => names.push(read.to_string()),
            }
        }
        let mut out = vec![name.as_str()];
        for op in ops {
            match op {
                StreamOp::FollowedBy(clause) | StreamOp::Not(clause) => {
                    names.push(clause.event_type.clone());
                }
                StreamOp::Emit {
                    output_type: Some(t),
                    ..
                } => out = vec![t.as_str()],
                _ => {}
            }
        }
        reads.insert(name, names);
        outputs.insert(name, out);
    }
    // Depth first from each stream, along "its output is read by".
    let next = |stream: &str| -> Vec<&str> {
        let outs = &outputs[stream];
        reads
            .iter()
            .filter(|(_, names)| names.iter().any(|n| outs.contains(&n.as_str())))
            .map(|(reader, _)| *reader)
            .collect()
    };
    for &start in reads.keys() {
        let mut path = vec![start];
        let mut stack = vec![next(start).into_iter()];
        while let Some(targets) = stack.last_mut() {
            match targets.next() {
                Some(target) if target == start => {
                    let mut circle: Vec<String> = path.iter().map(|s| s.to_string()).collect();
                    circle.push(start.to_string());
                    return Some(circle);
                }
                Some(target) if !path.contains(&target) => {
                    path.push(target);
                    stack.push(next(target).into_iter());
                }
                Some(_) => {}
                None => {
                    stack.pop();
                    path.pop();
                }
            }
        }
    }
    None
}

/// The `.emit as T` of each stream, in order: (stream, type, span).
fn typed_emits(program: &Program) -> Vec<(&str, &str, Span)> {
    program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::StreamDecl { name, ops, .. } => ops.iter().find_map(|op| match op {
                StreamOp::Emit {
                    output_type: Some(t),
                    ..
                } => Some((name.as_str(), t.as_str(), s.span)),
                _ => None,
            }),
            _ => None,
        })
        .collect()
}

/// The types `.emit as T` names, each with the stream that emits it.
///
/// An emitted event of type `T` came from that stream. The validator
/// refuses a type two streams emit, and one that is also a stream's name,
/// so each type has one stream.
pub fn emitted_types(program: &Program) -> std::collections::BTreeMap<String, String> {
    typed_emits(program)
        .into_iter()
        .map(|(stream, ty, _)| (ty.to_string(), stream.to_string()))
        .collect()
}

/// `.emit as Alert(...)` emits `Alert` events: the streams that read
/// `Alert` get them, and a host is told the stream it came from. Refused:
/// a type two streams emit, or that is also a stream's name, whose events
/// cannot be told apart, and a stream that reads the emitting stream by its
/// name, which would get nothing.
pub(super) fn check_typed_emits(v: &mut Validator, program: &Program) {
    let typed = typed_emits(program);
    if typed.is_empty() {
        return;
    }
    let streams: Vec<&str> = program
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::StreamDecl { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    for (i, (stream, ty, span)) in typed.iter().enumerate() {
        if let Some((first, _, _)) = typed[..i].iter().find(|(_, t, _)| t == ty) {
            v.emit_with_hint(
                Severity::Error,
                *span,
                TYPED_EMIT,
                format!(
                    "stream '{stream}' emits `as {ty}`, as '{first}' does: an emitted event is \
                     told apart by its type, so one stream emits a type"
                ),
                format!(
                    "emit `{first}` and `{stream}` with a plain `.emit(...)`, and `as {ty}` from \
                     one stream that reads both: `merge({first}, {stream})`"
                ),
            );
        }
        if ty != stream && streams.contains(ty) {
            v.emit_with_hint(
                Severity::Error,
                *span,
                TYPED_EMIT,
                format!(
                    "stream '{stream}' emits `as {ty}`, and '{ty}' is a stream: their events \
                     cannot be told apart"
                ),
                "give the type or the stream another name".to_string(),
            );
        }
    }
    for stmt in &program.statements {
        let Stmt::StreamDecl {
            name: reader,
            source,
            ops,
            ..
        } = &stmt.node
        else {
            continue;
        };
        let mut reads = super::at_load::source_names(source);
        for op in ops {
            if let StreamOp::FollowedBy(clause) | StreamOp::Not(clause) = op {
                reads.push(&clause.event_type);
            }
        }
        for (stream, ty, _) in &typed {
            if reads.contains(stream) {
                v.emit_with_hint(
                    Severity::Error,
                    stmt.span,
                    TYPED_EMIT,
                    format!(
                        "stream '{reader}' reads '{stream}', whose events are `{ty}` events \
                         (`.emit as {ty}`)"
                    ),
                    format!("read `{ty}`: `stream {reader} = {ty}`"),
                );
            }
        }
    }
}
