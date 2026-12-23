//! What a stream declaration says, read once, at load.
//!
//! The validator (`varpulis_core::validate`) refuses, with a line and what is
//! accepted, every argument the engine cannot read; `Program::compile` runs
//! it before loading. This is the engine's own guard for a host that loads a
//! program without validating it: a duration argument is evaluated with the
//! validator's rule ([`duration_ns`]) or the load is refused. None falls back
//! to a default, as five minutes, one minute or zero used to.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_core::ast::{
    Arg, BinOp, Expr, NamedArg, SasePatternExpr, SasePatternItem, StreamOp, StreamSource,
    WindowArgs,
};
use varpulis_core::validate::args::{count, duration_ns, render, source_text};
use varpulis_core::validate::filters::Filters;

use super::compiler::DerivedStreamInfo;
use super::error::EngineError;
use super::evaluator::{calls_only_builtins, through};
use super::types::UserFunction;
use crate::sequence::SequenceContext;

/// `source` and `ops` with every duration argument evaluated, and each
/// `.where()` written before a `->` made the condition of the step it
/// follows.
pub(super) fn resolve(
    stream: &str,
    source: &StreamSource,
    ops: &[StreamOp],
) -> Result<(StreamSource, Vec<StreamOp>), EngineError> {
    // `written` is the operator as written, `{}` standing for the argument.
    let at = |written: &str, expr: &Expr| -> Result<Expr, EngineError> {
        duration_ns(expr).map(Expr::Duration).map_err(|why| {
            EngineError::Compilation(format!(
                "stream '{stream}': `{}`: {why}",
                written.replace("{}", &render(expr))
            ))
        })
    };
    let mut source = source.clone();
    if let StreamSource::Timer(decl) = &mut source {
        decl.interval = at("timer({})", &decl.interval)?;
        if let Some(delay) = decl.initial_delay.as_mut() {
            **delay = at("timer(..., initial_delay: {})", delay)?;
        }
    }
    let mut out = Vec::with_capacity(ops.len());
    for op in ops {
        out.push(match op {
            StreamOp::Within(e) => StreamOp::Within(at(".within({})", e)?),
            StreamOp::AllowedLateness(e) => {
                StreamOp::AllowedLateness(at(".allowed_lateness({})", e)?)
            }
            StreamOp::Watermark(args) => StreamOp::Watermark(
                args.iter()
                    .map(|arg| {
                        Ok(NamedArg {
                            name: arg.name.clone(),
                            value: if arg.name == "out_of_order" {
                                at(".watermark(out_of_order: {})", &arg.value)?
                            } else {
                                arg.value.clone()
                            },
                        })
                    })
                    .collect::<Result<_, EngineError>>()?,
            ),
            StreamOp::Window(w) => StreamOp::Window(window(
                stream,
                w,
                matches!(source, StreamSource::Join(_)),
                &at,
            )?),
            other => other.clone(),
        });
    }
    step_conditions(stream, &mut source, &mut out)?;
    completing_conditions(&source, &mut out);
    read_plain_alias(&mut source, &mut out);
    // A sequence starts with an event type or a stream: the sequence
    // compiler takes no other first step, and dropped the `->`.
    if varpulis_core::validate::names::takes_no_step(&source)
        && out.iter().any(|op| matches!(op, StreamOp::FollowedBy(_)))
    {
        return Err(EngineError::Compilation(format!(
            "stream '{stream}': `{}` is read as the first step of a sequence: a sequence starts \
             with an event type or a stream",
            source_text(&source)
        )));
    }
    Ok((source, out))
}

/// The alias of the source of a stream with no `->`, which names the event
/// the stream reads: `A as a .where(a.x > 5)` reads the event's `x`.
fn plain_alias<'a>(source: &'a StreamSource, ops: &[StreamOp]) -> Option<&'a str> {
    if ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) {
        return None;
    }
    match source {
        StreamSource::IdentWithAlias { alias, .. }
        | StreamSource::IdentWithFilterAndAlias {
            alias: Some(alias), ..
        } => Some(alias),
        _ => None,
    }
}

/// What the expressions of a stream are evaluated in, once it is resolved.
/// A function they call, and the text of an `.alert()`, read the alias of its
/// source.
pub(super) fn context(source: &StreamSource, ops: &[StreamOp]) -> SequenceContext<'static> {
    let written = |alias: &str| SequenceContext {
        source: Some(alias.into()),
        ..SequenceContext::default()
    };
    SequenceContext {
        as_written: plain_alias(source, ops).map(|alias| Arc::new(written(alias))),
        ..SequenceContext::default()
    }
}

/// What the expressions of the stream read through that alias, read of the
/// event ([`read_alias_as_event`]).
fn read_plain_alias(source: &mut StreamSource, ops: &mut [StreamOp]) {
    let Some(alias) = plain_alias(source, ops).map(str::to_string) else {
        return;
    };
    if let StreamSource::IdentWithFilterAndAlias { filter, .. } = source {
        read_alias_as_event(filter, &alias);
    }
    for op in ops.iter_mut() {
        for e in op.expressions_mut() {
            read_alias_as_event(e, &alias);
        }
    }
}

/// The fields `e` reads as `alias.f`.
fn alias_fields(e: &Expr, alias: &str) -> Vec<String> {
    let mut out = Vec::new();
    collect_alias_fields(e, alias, &mut out);
    out
}

fn collect_alias_fields(e: &Expr, alias: &str, out: &mut Vec<String>) {
    match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } => {
            if matches!(&**expr, Expr::Ident(a) if a == alias) {
                out.push(member.clone());
            } else {
                collect_alias_fields(expr, alias, out);
            }
        }
        Expr::Binary { left, right, .. } => {
            collect_alias_fields(left, alias, out);
            collect_alias_fields(right, alias, out);
        }
        Expr::Unary { expr, .. } => collect_alias_fields(expr, alias, out),
        Expr::Call { func, args } => {
            collect_alias_fields(func, alias, out);
            for arg in args {
                match arg {
                    Arg::Positional(x) | Arg::Named(_, x) => collect_alias_fields(x, alias, out),
                }
            }
        }
        Expr::Index { expr, index } => {
            collect_alias_fields(expr, alias, out);
            collect_alias_fields(index, alias, out);
        }
        Expr::Slice { expr, start, end } => {
            collect_alias_fields(expr, alias, out);
            for bound in [start, end].into_iter().flatten() {
                collect_alias_fields(bound, alias, out);
            }
        }
        Expr::Array(items) => items
            .iter()
            .for_each(|x| collect_alias_fields(x, alias, out)),
        Expr::Map(entries) => entries
            .iter()
            .for_each(|(_, x)| collect_alias_fields(x, alias, out)),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            collect_alias_fields(cond, alias, out);
            collect_alias_fields(then_branch, alias, out);
            collect_alias_fields(else_branch, alias, out);
        }
        Expr::Coalesce { expr, default } => {
            collect_alias_fields(expr, alias, out);
            collect_alias_fields(default, alias, out);
        }
        Expr::Range { start, end, .. } => {
            collect_alias_fields(start, alias, out);
            collect_alias_fields(end, alias, out);
        }
        Expr::Lambda { body, .. } => collect_alias_fields(body, alias, out),
        Expr::Block { stmts, result } => {
            for (_, _, value, _) in stmts {
                collect_alias_fields(value, alias, out);
            }
            collect_alias_fields(result, alias, out);
        }
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}
    }
}

/// `alias.f` in `e` made `f`, the field of the event.
///
/// Not where a lambda parameter or a block's `let` takes the alias's name:
/// there `alias` names it. One that takes the name of a field read through
/// the alias (`x => a.x + x`) would take that read once it is `x`: it is
/// renamed first, with its uses, to a name no program can write. The
/// rewrite skipped such a lambda, so `a.x` had no value in it.
fn read_alias_as_event(e: &mut Expr, alias: &str) {
    let field = match e {
        Expr::Member { expr, member } | Expr::OptionalMember { expr, member } if matches!(&**expr, Expr::Ident(a) if a == alias) => {
            Some(member.clone())
        }
        _ => None,
    };
    if let Some(field) = field {
        *e = Expr::Ident(field);
        return;
    }
    let go = |x: &mut Expr| read_alias_as_event(x, alias);
    match e {
        Expr::Binary { left, right, .. } => {
            go(left);
            go(right);
        }
        Expr::Unary { expr, .. }
        | Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. } => go(expr),
        Expr::Call { func, args } => {
            go(func);
            for arg in args {
                match arg {
                    Arg::Positional(x) | Arg::Named(_, x) => go(x),
                }
            }
        }
        Expr::Index { expr, index } => {
            go(expr);
            go(index);
        }
        Expr::Slice { expr, start, end } => {
            go(expr);
            for bound in [start, end].into_iter().flatten() {
                go(bound);
            }
        }
        Expr::Array(items) => items.iter_mut().for_each(go),
        Expr::Map(entries) => entries.iter_mut().for_each(|(_, x)| go(x)),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            go(cond);
            go(then_branch);
            go(else_branch);
        }
        Expr::Coalesce { expr, default } => {
            go(expr);
            go(default);
        }
        Expr::Range { start, end, .. } => {
            go(start);
            go(end);
        }
        Expr::Lambda { params, body } => {
            if params.iter().any(|p| p == alias) {
                return;
            }
            let fields = alias_fields(body, alias);
            for p in params.iter_mut() {
                if fields.contains(p) {
                    let fresh = unwritable(p);
                    rename_free(body, p, &fresh);
                    *p = fresh;
                }
            }
            go(body);
        }
        Expr::Block { stmts, result } => {
            let mut fields = alias_fields(result, alias);
            for (_, _, value, _) in stmts.iter() {
                fields.extend(alias_fields(value, alias));
            }
            for i in 0..stmts.len() {
                // A `let`'s value reads what is bound before it.
                go(&mut stmts[i].2);
                let name = stmts[i].0.clone();
                if name == alias {
                    // From here on `alias` names the `let`.
                    return;
                }
                if fields.contains(&name) {
                    let fresh = unwritable(&name);
                    rename_in_tail(&mut stmts[i + 1..], result, &name, &fresh);
                    stmts[i].0 = fresh;
                }
            }
            go(result);
        }
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}
    }
}

/// A name for `name` that no program can write, so no field and no other
/// name takes it.
fn unwritable(name: &str) -> String {
    format!("{name}'")
}

/// `from` made `to` in the statements of a block after the `let` that
/// binds `from`, and in its result, up to a `let` that binds `from` again.
fn rename_in_tail(
    stmts: &mut [(String, Option<varpulis_core::Type>, Expr, bool)],
    result: &mut Expr,
    from: &str,
    to: &str,
) {
    for (name, _, value, _) in stmts.iter_mut() {
        rename_free(value, from, to);
        if name.as_str() == from {
            return;
        }
    }
    rename_free(result, from, to);
}

/// The reads of the name `from` in `e` made reads of `to`: not inside a
/// lambda that binds `from` again, nor after a block's `let` that does,
/// nor the name of a function a call makes.
fn rename_free(e: &mut Expr, from: &str, to: &str) {
    let go = |x: &mut Expr| rename_free(x, from, to);
    match e {
        Expr::Ident(name) => {
            if name.as_str() == from {
                *name = to.to_string();
            }
        }
        Expr::Binary { left, right, .. } => {
            go(left);
            go(right);
        }
        Expr::Unary { expr, .. }
        | Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. } => go(expr),
        Expr::Call { func, args } => {
            if !matches!(**func, Expr::Ident(_)) {
                go(func);
            }
            for arg in args {
                match arg {
                    Arg::Positional(x) | Arg::Named(_, x) => go(x),
                }
            }
        }
        Expr::Index { expr, index } => {
            go(expr);
            go(index);
        }
        Expr::Slice { expr, start, end } => {
            go(expr);
            for bound in [start, end].into_iter().flatten() {
                go(bound);
            }
        }
        Expr::Array(items) => items.iter_mut().for_each(go),
        Expr::Map(entries) => entries.iter_mut().for_each(|(_, x)| go(x)),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            go(cond);
            go(then_branch);
            go(else_branch);
        }
        Expr::Coalesce { expr, default } => {
            go(expr);
            go(default);
        }
        Expr::Range { start, end, .. } => {
            go(start);
            go(end);
        }
        Expr::Lambda { params, body } => {
            if !params.iter().any(|p| p == from) {
                go(body);
            }
        }
        Expr::Block { stmts, result } => {
            for (name, _, value, _) in stmts.iter_mut() {
                go(value);
                if name.as_str() == from {
                    return;
                }
            }
            go(result);
        }
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => {}
    }
}

/// A window's size, slide and session gap evaluated, and a join's lag, zero
/// or more; or the load refused.
fn window(
    stream: &str,
    w: &WindowArgs,
    on_join: bool,
    at: &impl Fn(&str, &Expr) -> Result<Expr, EngineError>,
) -> Result<WindowArgs, EngineError> {
    let refuse =
        |message: String| EngineError::Compilation(format!("stream '{stream}': {message}"));
    let lag = match &w.lag {
        None => None,
        Some(lag) if on_join => Some(at(".window(N, lag: {})", lag)?),
        Some(lag) => {
            return Err(refuse(format!(
                "`lag: {}` is a join's argument: `.window()` reads it on a join only",
                render(lag)
            )))
        }
    };
    if let Some(policy) = &w.policy {
        return Err(refuse(format!(
            ".window() does not read `policy: {}`",
            render(policy)
        )));
    }
    // A duration above zero, or the load is refused.
    let above_zero = |written: &str, what: &str, expr: &Expr| match at(written, expr)? {
        Expr::Duration(0) => Err(refuse(format!(
            "`{}`: {what} of zero length",
            written.replace("{}", &render(expr))
        ))),
        e => Ok(e),
    };
    if let Some(gap) = &w.session_gap {
        let gap = above_zero(".window(session: {})", "a session gap", gap)?;
        return Ok(WindowArgs {
            duration: gap.clone(),
            sliding: None,
            policy: None,
            session_gap: Some(gap),
            lag,
        });
    }
    if let Some(size) = count(&w.duration) {
        // A count window (`100`, `5 * 2`), which slides by a count of
        // events.
        let sliding = match &w.sliding {
            None => None,
            Some(slide) => match count(slide) {
                Some(n @ 1..) => Some(Expr::Int(n)),
                _ => {
                    return Err(refuse(format!(
                        ".window(N, sliding: {}): a count window slides by a whole number of \
                         events above zero",
                        render(slide)
                    )))
                }
            },
        };
        return Ok(WindowArgs {
            duration: Expr::Int(size),
            sliding,
            policy: None,
            session_gap: None,
            lag,
        });
    }
    let duration = above_zero(".window({})", "a window", &w.duration)?;
    let sliding = w
        .sliding
        .as_ref()
        .map(|s| above_zero(".window(N, sliding: {})", "a slide", s))
        .transpose()?;
    if let (Expr::Duration(size), Some(Expr::Duration(step)), Some(slide)) =
        (&duration, &sliding, &w.sliding)
    {
        if step > size {
            return Err(refuse(format!(
                "`.window({}, sliding: {})`: a slide longer than the window would leave the \
                 events between two windows out of every one",
                render(&w.duration),
                render(slide)
            )));
        }
    }
    Ok(WindowArgs {
        duration,
        sliding,
        policy: None,
        session_gap: None,
        lag,
    })
}

/// A `.where()` written before a `->` reads the events of the step it
/// follows, so it is that step's condition: `A.where(x > 5) -> B` is
/// `A where x > 5 -> B`, and `-> B as b .where(x > 5) -> C` is
/// `-> B where x > 5 as b -> C`. Applied after the match, as it was, it read
/// fields the match does not have and never passed.
///
/// It reads the aliases of the steps before it, as the step's own `where`
/// does. One that reads the step's own alias or a later one is refused, as
/// the validator refuses it (E022): the step is judged before its event, or
/// a later step's, is bound. So is one after a source that takes no
/// condition (`merge(...)`). An `all` first
/// step has no place for a condition in the syntax tree: its `.where()`
/// stays before the first `->`, and the sequence compiler gives it to the
/// step.
fn step_conditions(
    stream: &str,
    source: &mut StreamSource,
    ops: &mut Vec<StreamOp>,
) -> Result<(), EngineError> {
    let Some(last_arrow) = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)))
    else {
        return Ok(());
    };
    // The aliases the source binds: those of the steps before the first `->`.
    let bound_first: Vec<String> = match &*source {
        StreamSource::IdentWithAlias { alias, .. } => vec![alias.clone()],
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => alias.iter().cloned().collect(),
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| s.alias.clone()).collect(),
        _ => Vec::new(),
    };
    let mut aliases = bound_first.clone();
    for op in ops.iter() {
        if let StreamOp::FollowedBy(clause) = op {
            aliases.extend(clause.alias.iter().cloned());
        }
    }
    let refuse = |why: String| {
        EngineError::Compilation(format!("stream '{stream}': `.where()` before `->` {why}"))
    };
    let mut kept: Vec<StreamOp> = Vec::with_capacity(ops.len());
    // The index in `kept` of the `->` step the next operator follows, if
    // it follows one.
    let mut step: Option<usize> = None;
    // The aliases of the steps before the one the next `.where()` follows,
    // which it reads as that step's own `where` does; and that step's.
    let mut earlier: Vec<String> = Vec::new();
    let mut own: Vec<String> = bound_first;
    for (i, op) in std::mem::take(ops).into_iter().enumerate() {
        let condition = match op {
            StreamOp::Where(condition) if i < last_arrow => condition,
            StreamOp::FollowedBy(clause) => {
                earlier.append(&mut own);
                own.extend(clause.alias.iter().cloned());
                kept.push(StreamOp::FollowedBy(clause));
                step = Some(kept.len() - 1);
                continue;
            }
            other => {
                kept.push(other);
                continue;
            }
        };
        if let Some(alias) = aliases
            .iter()
            .find(|a| condition.mentions_name(a) && !earlier.contains(a))
        {
            return Err(refuse(format!(
                "filters the step it follows and reads `{alias}`, which that step or a later \
                 one binds: write the condition in the later step's `where`, or after the last \
                 step"
            )));
        }
        if let Some(StreamOp::FollowedBy(clause)) = step.and_then(|k| kept.get_mut(k)) {
            clause.filter = Some(and(clause.filter.take(), condition));
            continue;
        }
        match source {
            StreamSource::Ident(name) => {
                *source = StreamSource::IdentWithFilterAndAlias {
                    name: std::mem::take(name),
                    filter: condition,
                    alias: None,
                };
            }
            StreamSource::IdentWithAlias { name, alias } => {
                *source = StreamSource::IdentWithFilterAndAlias {
                    name: std::mem::take(name),
                    filter: condition,
                    alias: Some(std::mem::take(alias)),
                };
            }
            StreamSource::IdentWithFilterAndAlias { filter, .. } => {
                *filter = and(Some(std::mem::replace(filter, Expr::Null)), condition);
            }
            StreamSource::AllWithAlias { .. } => kept.push(StreamOp::Where(condition)),
            _ => {
                return Err(refuse(
                    "filters the step it follows, and the stream's source is not a step that \
                     takes a condition: write the condition in a step's `where`, or after the \
                     last step"
                        .to_string(),
                ))
            }
        }
    }
    *ops = kept;
    Ok(())
}

/// A `.where()` after the last step that compares the last step's event
/// with the steps before it decides which event completes the run, as that
/// step's own `where` does. Applied to the match, it came too late: a run
/// closes with the event that completes it, so
/// `Login as l -> Transfer as t .where(t.user == l.user)` lost the user's
/// transfer after another user's.
///
/// Only a condition the step's event can answer moves: one that reads the
/// last step's alias, the aliases of the steps, literals and functions of
/// them, after a step that takes one event, with no operator that acts on
/// the match before it. Any other (a bare name, `count(b)`, `b.LEN`,
/// `match_count`, a condition after a closure) still filters the match.
///
/// A stream that reads a named pattern has its own rule,
/// [`completing_pattern`].
fn completing_conditions(source: &StreamSource, ops: &mut Vec<StreamOp>) {
    let Some(last_arrow) = ops
        .iter()
        .rposition(|op| matches!(op, StreamOp::FollowedBy(_)))
    else {
        return;
    };
    let StreamOp::FollowedBy(last) = &ops[last_arrow] else {
        return;
    };
    let Some(own) = last.alias.clone() else {
        return;
    };
    if last.match_all || last.monotonic.is_some() || last.event_type.starts_with('!') {
        return;
    }
    // Each step's alias.
    let mut aliases: Vec<String> = match source {
        StreamSource::IdentWithAlias { alias, .. } => vec![alias.clone()],
        StreamSource::IdentWithFilterAndAlias { alias, .. }
        | StreamSource::AllWithAlias { alias, .. } => alias.iter().cloned().collect(),
        StreamSource::Sequence(decl) => decl.steps.iter().map(|s| s.alias.clone()).collect(),
        _ => Vec::new(),
    };
    for op in ops.iter() {
        if let StreamOp::FollowedBy(clause) = op {
            aliases.extend(clause.alias.clone());
        }
    }
    let moved = take_completing(ops, last_arrow + 1, &own, &aliases);
    if let (Some(condition), StreamOp::FollowedBy(last)) = (moved, &mut ops[last_arrow]) {
        last.filter = Some(and(last.filter.take(), condition));
    }
}

/// [`completing_conditions`] for a stream that reads a named pattern: a
/// `.where()` after the pattern that compares its last step's event with
/// the steps before it decides which event completes the run, for this
/// stream. `pattern P = Login as l -> Transfer as t within 1m` read by
/// `stream S = P .where(t.user == l.user)` lost the user's transfer after
/// another user's, as an inline sequence did.
///
/// The pattern with the condition on its last step, which this stream
/// compiles in place of the declaration; None when no condition moves. The
/// last step is an item that takes one event, at the end of a sequence.
pub(super) fn completing_pattern(
    pattern: &SasePatternExpr,
    ops: &mut Vec<StreamOp>,
) -> Option<SasePatternExpr> {
    if ops.iter().any(|op| matches!(op, StreamOp::FollowedBy(_))) {
        return None;
    }
    let aliases: Vec<String> = pattern
        .items()
        .into_iter()
        .filter_map(|item| item.alias.clone())
        .collect();
    let mut pattern = pattern.clone();
    let last = last_step(&mut pattern)?;
    let own = last.alias.clone()?;
    if last.kleene.is_some() || last.monotonic.is_some() || last.event_type.starts_with('!') {
        return None;
    }
    let condition = take_completing(ops, 0, &own, &aliases)?;
    last.filter = Some(and(last.filter.take(), condition));
    Some(pattern)
}

/// The item that ends `pattern`, when a sequence ends it: none after an
/// `and` or an `or`.
fn last_step(pattern: &mut SasePatternExpr) -> Option<&mut SasePatternItem> {
    match pattern {
        SasePatternExpr::Seq(items) => items.last_mut(),
        SasePatternExpr::FollowedBy(parts) => last_step(parts.last_mut()?),
        SasePatternExpr::And(_) | SasePatternExpr::Or(_) => None,
    }
}

/// The conditions on `own`'s event that the `.where()`s from `ops[from]` on
/// write, taken out of `ops`: up to the first operator that acts on the
/// match, or a condition on `own` the step's event cannot answer. `aliases`
/// are the steps' aliases.
fn take_completing(
    ops: &mut Vec<StreamOp>,
    from: usize,
    own: &str,
    aliases: &[String],
) -> Option<Expr> {
    let mut moved: Option<Expr> = None;
    let mut i = from;
    while i < ops.len() {
        match &ops[i] {
            StreamOp::Where(condition) if condition.mentions_name(own) => {
                match on_the_step(condition, own, aliases) {
                    Some(on_step) => {
                        moved = Some(and(moved, on_step));
                        ops.remove(i);
                        continue;
                    }
                    None => break,
                }
            }
            StreamOp::Where(_)
            | StreamOp::Within(_)
            | StreamOp::PartitionBy(_)
            | StreamOp::Not(_)
            | StreamOp::Watermark(_)
            | StreamOp::AllowedLateness(_)
            | StreamOp::SelectionMode(_)
            | StreamOp::EmissionMode(_)
            | StreamOp::Context(_) => {}
            _ => break,
        }
        i += 1;
    }
    moved
}

/// `condition`, read on the event of the step whose alias is `own`: its
/// `own.k` the event's field `k`. None when it reads anything else than
/// the steps' `aliases`, literals and functions of them.
fn on_the_step(condition: &Expr, own: &str, aliases: &[String]) -> Option<Expr> {
    // `alias.member`, which `condition` is. `timestamp` and `event_type`
    // read bare on the event are its own, as the match carries them under
    // `own.timestamp` and `own.event_type`. `LEN` is no event's: a match
    // knows how many events a step took.
    let field = |alias: &str, member: &str| -> Option<Expr> {
        if member == "LEN" || !aliases.iter().any(|a| a == alias) {
            return None;
        }
        Some(if alias == own {
            Expr::Ident(member.into())
        } else {
            condition.clone()
        })
    };
    let on = |e: &Expr| on_the_step(e, own, aliases).map(Box::new);
    Some(match condition {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_) => condition.clone(),
        Expr::Ident(name) => {
            let (alias, member) = name.split_once('.')?;
            if member.contains('.') {
                return None;
            }
            field(alias, member)?
        }
        Expr::Member { expr, member } => match expr.as_ref() {
            Expr::Ident(alias) if !alias.contains('.') => field(alias, member)?,
            _ => return None,
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: on(left)?,
            right: on(right)?,
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: *op,
            expr: on(expr)?,
        },
        Expr::Coalesce { expr, default } => Expr::Coalesce {
            expr: on(expr)?,
            default: on(default)?,
        },
        Expr::Range {
            start,
            end,
            inclusive,
        } => Expr::Range {
            start: on(start)?,
            end: on(end)?,
            inclusive: *inclusive,
        },
        Expr::Array(items) => Expr::Array(
            items
                .iter()
                .map(|item| on_the_step(item, own, aliases))
                .collect::<Option<_>>()?,
        ),
        Expr::Map(entries) => Expr::Map(
            entries
                .iter()
                .map(|(key, value)| Some((key.clone(), on_the_step(value, own, aliases)?)))
                .collect::<Option<_>>()?,
        ),
        // The entry of a constant that a field names, `LIMITS[t.country]`: the
        // constant is written there. An index of a field stays on the match.
        Expr::Index { expr, index } if matches!(**expr, Expr::Array(_) | Expr::Map(_)) => {
            Expr::Index {
                expr: on(expr)?,
                index: on(index)?,
            }
        }
        Expr::Call { func, args } => {
            let Expr::Ident(name) = func.as_ref() else {
                return None;
            };
            // A function of one value; `min` and `max` of one are aggregates.
            let of_values = SCALAR_FUNCTIONS.contains(&name.as_str())
                || (matches!(name.as_str(), "min" | "max") && args.len() > 1);
            if !of_values {
                return None;
            }
            Expr::Call {
                func: func.clone(),
                args: args
                    .iter()
                    .map(|arg| match arg {
                        Arg::Positional(value) => {
                            on_the_step(value, own, aliases).map(Arg::Positional)
                        }
                        Arg::Named(..) => None,
                    })
                    .collect::<Option<_>>()?,
            }
        }
        // These filter the match (docs/guides/sase-patterns.md): what a field
        // holds, read by an index, a slice or `?.`, a branch, and what binds
        // names of its own, which may be those of the steps.
        Expr::Index { .. }
        | Expr::Slice { .. }
        | Expr::OptionalMember { .. }
        | Expr::If { .. }
        | Expr::Lambda { .. }
        | Expr::Block { .. } => return None,
    })
}

/// What a step that names the stream `name` reads in its place, when that
/// stream only filters: the events of the source at the end of its way, that
/// each condition on the way lets through ([`Filters`]). `functions`: those
/// of the program.
pub(super) fn read_through(
    filters: &Filters<'_>,
    functions: &FxHashMap<String, UserFunction>,
    name: &str,
) -> Option<DerivedStreamInfo> {
    let way = filters.way(name);
    let source = way.first()?.source;
    let mut conditions = Vec::new();
    for (at, filter) in way.iter().enumerate() {
        // The lateness drops input events, which the first stream alone reads.
        if at == 0 && filter.allows_lateness() {
            conditions.push(through::in_time_for(filter.stream));
        }
        let alias = filter.alias.unwrap_or_default();
        // The events a stream gives have its name for type.
        let event_type = if at == 0 { "" } else { filter.source };
        for condition in &filter.conditions {
            let mut condition = (*condition).clone();
            if !alias.is_empty() {
                read_alias_as_event(&mut condition, alias);
            }
            let calls = !calls_only_builtins(&condition, functions);
            let reads_type = condition.mentions_name("event_type");
            let own =
                (!alias.is_empty() && calls) || (!event_type.is_empty() && (calls || reads_type));
            conditions.push(if own {
                through::read_by(alias, event_type, condition)
            } else {
                condition
            });
        }
    }
    Some(DerivedStreamInfo {
        event_type: source.to_string(),
        filter: all_of(&mut conditions.into_iter()),
    })
}

/// `conditions` as one, each read where those before it hold. A long list
/// nests no deeper than its halves.
fn all_of(conditions: &mut dyn ExactSizeIterator<Item = Expr>) -> Option<Expr> {
    fn first(count: usize, conditions: &mut dyn Iterator<Item = Expr>) -> Option<Expr> {
        if count < 2 {
            return conditions.next();
        }
        let left = first(count / 2, conditions);
        let right = first(count - count / 2, conditions)?;
        Some(and(left, right))
    }
    let count = conditions.len();
    first(count, conditions)
}

/// The functions a moved condition may call: of the values they are given,
/// whatever the event or the match.
const SCALAR_FUNCTIONS: &[&str] = &[
    "abs",
    "sqrt",
    "floor",
    "ceil",
    "round",
    "log",
    "log10",
    "exp",
    "pow",
    "clamp",
    "len",
    "trim",
    "lower",
    "lowercase",
    "upper",
    "uppercase",
    "contains",
    "starts_with",
    "ends_with",
    "regex_match",
    "replace",
    "substring",
    "to_string",
    "to_int",
    "to_float",
    "is_null",
    "coalesce",
];

/// `earlier and condition`, or `condition` alone.
pub(super) fn and(earlier: Option<Expr>, condition: Expr) -> Expr {
    match earlier {
        None => condition,
        Some(earlier) => Expr::Binary {
            op: BinOp::And,
            left: Box::new(earlier),
            right: Box::new(condition),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(vpl: &str) -> (StreamSource, Vec<StreamOp>) {
        let program = varpulis_parser::parse(vpl).unwrap();
        match &program.statements[0].node {
            varpulis_core::ast::Stmt::StreamDecl { source, ops, .. } => {
                (source.clone(), ops.clone())
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_constant_duration_is_evaluated() {
        let (source, ops) =
            parse("stream S = A as a -> B as b\n    .within(2 * 5s)\n    .emit(x: 1)\n");
        let (_, ops) = resolve("S", &source, &ops).unwrap();
        assert!(ops.contains(&StreamOp::Within(Expr::Duration(10_000_000_000))));
    }

    #[test]
    fn a_number_is_not_a_duration() {
        let (source, ops) = parse("stream S = A as a -> B as b\n    .within(5)\n    .emit(x: 1)\n");
        let err = resolve("S", &source, &ops).unwrap_err().to_string();
        assert!(err.contains("`.within(5)`"), "{err}");
    }

    /// A circle among the streams is refused by the engine itself, behind
    /// the validator, which refuses it first: with no depth cap, an event
    /// would go round it for ever.
    #[test]
    fn a_circle_of_streams_is_refused_at_load() {
        let program = varpulis_parser::parse(
            "stream S1 = S2\n    .where(x > 0)\nstream S2 = S1\n    .where(x > 0)\n",
        )
        .unwrap();
        let err = crate::engine::Engine::new_sync()
            .load_unchecked(&program)
            .unwrap_err()
            .to_string();
        assert!(err.contains("circle: S1 -> S2 -> S1"), "{err}");
    }

    /// The engine's own guard, behind the validator (E017): a stream that
    /// closes on the clock reads no session window whose events go on,
    /// through any chain of streams. With an `.aggregate()` after the
    /// session window, the program loads.
    #[test]
    fn a_stream_on_the_clock_over_a_session_window_whose_events_go_on_is_refused_at_load() {
        const VISITS: &str = "stream Visits = Click\n    .window(session: 5m)\n";
        for (vpl, reader) in [
            (
                format!("{VISITS}stream W = Visits\n    .window(1m)\n    .aggregate(n: count())\n"),
                "W",
            ),
            (
                format!(
                    "{VISITS}stream F = Visits\n    .emit(u: u)\nstream W = F\n    \
                     .window(1m, sliding: 30s)\n    .aggregate(n: count())\n"
                ),
                "W",
            ),
        ] {
            let program = varpulis_parser::parse(&vpl).unwrap();
            assert!(
                crate::engine::Engine::validate(None, &program).is_err(),
                "{vpl}"
            );
            let err = crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!(
                    "stream '{reader}' closes on the clock and reads the session window of \
                     stream 'Visits'"
                )),
                "{vpl}: {err}"
            );
        }
        let program = varpulis_parser::parse(
            "stream Visits = Click\n    .window(session: 5m)\n    .aggregate(n: count())\n    \
             .emit(n: n)\nstream W = Visits\n    .window(1m)\n    .aggregate(m: sum(n))\n",
        )
        .unwrap();
        crate::engine::Engine::new_sync()
            .load_unchecked(&program)
            .unwrap();
    }

    /// The same guard for a count window whose events go on, sliding or
    /// not, by key or not: each stream that closes on the clock below it,
    /// read by the name of its stream or the type of its `.emit as`,
    /// directly or through a stream that only emits, a type a stream emits,
    /// a type a `.process()` makes, a join or a count window, is refused by
    /// the validator, by the load and by the guard alone, each naming the
    /// reader and the window. With an `.aggregate()` after the count window,
    /// or below it a stream that does not close on the clock, the program
    /// loads; below a count window of one event, which holds none, every
    /// reader loads.
    #[test]
    fn a_stream_on_the_clock_over_a_count_window_whose_events_go_on_is_refused_at_load() {
        const DECL: &str = "event Click:\n    u: str\n    x: int\nevent Buy:\n    u: str\n    \
                            x: int\nevent Hit:\n    u: str\n    x: int\nevent Seen:\n    u: str\n    \
                            x: int\nevent Made:\n    u: str\n    x: int\n\
                            fn made(u: str, x: int):\n    emit Made(u: u, x: x)\n";
        const COUNTS: [(&str, &str); 4] = [
            ("    .window(10)\n", "count window"),
            ("    .window(10, sliding: 2)\n", "sliding count window"),
            ("    .partition_by(u)\n    .window(10)\n", "count window"),
            (
                "    .partition_by(u)\n    .window(10, sliding: 2)\n",
                "sliding count window",
            ),
        ];
        // Each reads `{T}`, as the stream `R`.
        const ON_THE_CLOCK: [&str; 8] = [
            "stream R = {T}\n    .partition_by(u)\n    .window(session: 1m)\n    .aggregate(n: count())\n",
            "stream R = {T}\n    .window(1m)\n    .aggregate(n: count())\n",
            "stream R = {T}\n    .partition_by(u)\n    .window(1m, sliding: 30s)\n    .aggregate(n: count())\n",
            "stream R = {T}\n    .watermark(out_of_order: 1h)\n    .window(1m)\n    .aggregate(n: count())\n",
            "pattern Gap = Buy as b -> NOT {T} where u == b.u within 10m\nstream R = Gap\n    .emit(u: b.u)\n",
            "pattern Gap = {T} as v -> NOT Buy where u == v.u within 10m\nstream R = Gap\n    .emit(u: v.u)\n",
            "stream R = {T} as first\n    -> all {T} where x >= first.x as v\n    .within(10m)\n    .longest()\n    .emit(u: first.u)\n",
            "stream R = {T} as first\n    -> {T}.increasing(x) as v\n    .within(10m)\n    .emit(u: first.u)\n",
        ];
        // `.allowed_lateness()` judges the events of a type only.
        const LATENESS: &str =
            "stream R = {T}\n    .window(1m)\n    .allowed_lateness(1h)\n    .aggregate(n: count())\n";
        const IN_ARRIVAL_ORDER: [&str; 6] = [
            "stream R = join({T}, Buy)\n    .on({T}.u == Buy.u)\n    .window(1m)\n    .emit(u: Buy.u)\n",
            "stream R = join({T}, Buy)\n    .on({T}.u == Buy.u)\n    .window(1m, lag: 1h)\n    .emit(u: Buy.u)\n",
            "stream R = {T} as v\n    -> Buy where u == v.u as b\n    .within(10m)\n    .emit(u: v.u)\n",
            "stream R = Buy as b\n    -> {T} where u == b.u as v\n    .within(10m)\n    .emit(u: v.u)\n",
            "stream R = {T}\n    .window(3)\n    .aggregate(n: count())\n",
            "stream R = {T}\n    .where(x > 1)\n    .emit(u: u)\n",
        ];
        // What lies between the window, read as `{W}`, and the reader: the
        // text, the name the reader reads, and whether it is a type.
        const CHAINS: [(&str, &str, bool); 6] = [
            ("", "{W}", false),
            // The events a `.process()` makes keep the type their `emit`
            // names.
            ("stream P = {W}\n    .process(made(u, x))\n", "Made", false),
            (
                "stream F = {W}\n    .where(u != \"bot\")\n    .emit(u: u, x: x)\n",
                "F",
                false,
            ),
            (
                "stream E = {W}\n    .emit as Seen(u: u, x: x)\n",
                "Seen",
                true,
            ),
            (
                "stream J = join({W}, Buy)\n    .on({W}.u == Buy.u)\n    .window(1m)\n    \
                 .emit(u: {W}.u, x: Buy.x)\n",
                "J",
                false,
            ),
            (
                "stream C = {W}\n    .window(3)\n    .aggregate(u: last(u), x: sum(x))\n",
                "C",
                false,
            ),
        ];
        let parse =
            |vpl: &str| varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let mut refused = 0;
        for (count, window) in COUNTS {
            // By the name of its stream, and by the type of its `.emit as`.
            for (emit, w) in [("", "Visits"), ("    .emit as Hit(u: u, x: x)\n", "Hit")] {
                let above = format!("{DECL}stream Visits = Click\n{count}{emit}");
                for (chain, read, is_type) in CHAINS {
                    let read = read.replace("{W}", w);
                    let is_type = is_type || read == "Hit";
                    let lateness = is_type.then_some(LATENESS);
                    for reader in ON_THE_CLOCK.into_iter().chain(lateness) {
                        let vpl = format!(
                            "{above}{}{}",
                            chain.replace("{W}", w),
                            reader.replace("{T}", &read)
                        );
                        let program = parse(&vpl);
                        let named = format!(
                            "stream 'R' closes on the clock and reads the {window} of stream \
                             'Visits', whose events go on: add an `.aggregate()` after that \
                             {window}"
                        );
                        let checked = crate::engine::Engine::validate(Some(&vpl), &program)
                            .unwrap_err()
                            .to_string();
                        assert!(
                            checked.contains("E017") && checked.contains(&named),
                            "{vpl}: {checked}"
                        );
                        let loaded = crate::engine::Engine::new_sync()
                            .load(&program)
                            .unwrap_err()
                            .to_string();
                        assert!(
                            loaded.contains("E017") && loaded.contains(&named),
                            "{vpl}: {loaded}"
                        );
                        let guarded = crate::engine::Engine::new_sync()
                            .load_unchecked(&program)
                            .unwrap_err()
                            .to_string();
                        assert!(guarded.contains(&named), "{vpl}: {guarded}");
                        refused += 1;
                    }
                }
                for reader in IN_ARRIVAL_ORDER {
                    let vpl = format!("{above}{}", reader.replace("{T}", w));
                    let program = parse(&vpl);
                    crate::engine::Engine::new_sync()
                        .load(&program)
                        .unwrap_or_else(|e| panic!("{vpl}: {e}"));
                }
            }
            let counted = format!(
                "{DECL}stream Visits = Click\n{count}    .aggregate(u: last(u), x: sum(x))\n"
            );
            for reader in ON_THE_CLOCK.into_iter().chain(IN_ARRIVAL_ORDER) {
                let vpl = format!("{counted}{}", reader.replace("{T}", "Visits"));
                let program = parse(&vpl);
                crate::engine::Engine::new_sync()
                    .load(&program)
                    .unwrap_or_else(|e| panic!("{vpl}: {e}"));
                crate::engine::Engine::new_sync()
                    .load_unchecked(&program)
                    .unwrap_or_else(|e| panic!("{vpl}: {e}"));
            }
        }
        assert_eq!(refused, 4 * 2 * 6 * 8 + 4 * 3);
        let mut loaded = 0;
        for one in [
            "    .window(1)\n",
            "    .window(1, sliding: 1)\n",
            "    .partition_by(u)\n    .window(1)\n",
        ] {
            for (emit, w) in [("", "Visits"), ("    .emit as Hit(u: u, x: x)\n", "Hit")] {
                let above = format!("{DECL}stream Visits = Click\n{one}{emit}");
                for (chain, read, is_type) in CHAINS {
                    let read = read.replace("{W}", w);
                    let lateness = (is_type || read == "Hit").then_some(LATENESS);
                    for reader in ON_THE_CLOCK.into_iter().chain(lateness) {
                        let vpl = format!(
                            "{above}{}{}",
                            chain.replace("{W}", w),
                            reader.replace("{T}", &read)
                        );
                        let program = parse(&vpl);
                        crate::engine::Engine::validate(Some(&vpl), &program)
                            .unwrap_or_else(|e| panic!("{vpl}: {e}"));
                        crate::engine::Engine::new_sync()
                            .load(&program)
                            .unwrap_or_else(|e| panic!("{vpl}: {e}"));
                        crate::engine::Engine::new_sync()
                            .load_unchecked(&program)
                            .unwrap_or_else(|e| panic!("{vpl}: {e}"));
                        loaded += 1;
                    }
                }
            }
        }
        assert_eq!(loaded, 3 * 2 * 6 * 8 + 3 * 3);
    }

    /// The engine's own guards, behind the validator, which refuses each
    /// program first (E081, E072, E035).
    #[test]
    fn the_engine_refuses_what_it_cannot_compute_behind_the_validator() {
        for (vpl, refused) in [
            (
                "stream S = Reading\n    .window(5)\n    .aggregate(p: percentile(value, 95))\n",
                "cannot compute `p`",
            ),
            (
                "stream S = Reading\n    .window(5)\n    .aggregate(p: percentile(value))\n",
                "cannot compute `p`",
            ),
            (
                "stream S = Reading\n    .window(5)\n    .aggregate(e: ema(value, 0.3))\n",
                "cannot compute `e`",
            ),
            (
                "event A:\n    id: int\nevent B:\n    id: int\nevent C:\n    id: int\nevent D:\n    \
                 id: int\npattern P = ((A as a -> B as b) or C as c) and D as d within 1m\n\
                 stream S = P\n    .emit(d: d.id)\n",
                "pattern 'P'",
            ),
        ] {
            let program = varpulis_parser::parse(vpl).unwrap();
            assert!(crate::engine::Engine::validate(None, &program).is_err(), "{vpl}");
            let err = crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .unwrap_err()
                .to_string();
            assert!(err.contains(refused), "{vpl}: {err}");
        }
    }

    /// A join whose `.on()` does not give each source one key is refused by
    /// the engine itself, behind the validator, which refuses it first
    /// (E016), and so is an `.on()` on a stream that is no join.
    #[test]
    fn the_engine_refuses_a_join_it_would_not_key_as_written() {
        const STREAMS: &str = "stream L = LeftEvent\nstream R = RightEvent\n";
        for (vpl, refused) in [
            (
                format!("{STREAMS}stream J = join(L, R)\n    .window(1m)\n"),
                "stream 'J': a join with no `.on()`",
            ),
            (
                format!(
                    "{STREAMS}stream J = join(L, R)\n    .on(L.a == R.a and L.b == R.b)\n    \
                     .window(1m)\n"
                ),
                "`L` is keyed by two fields",
            ),
            (
                format!("{STREAMS}stream J = join(L, R)\n    .on(L.k == R.k or L.j == R.j)\n    .window(1m)\n"),
                "is not an equality",
            ),
            (
                "stream A = Order\nstream B = Order\nstream J = join(A, B)\n    .on(A.id == B.id)\n    \
                 .window(1m)\n"
                    .to_string(),
                "`A` and `B` both read `Order` events",
            ),
            (
                "stream J = join(Order, B)\n    .on(Order.id == B.id)\n    .window(1m)\n\
                 stream B = Order\n"
                    .to_string(),
                "`Order` and `B` both read `Order` events",
            ),
            (
                "stream S = LeftEvent\n    .on(LeftEvent.k == RightEvent.k)\n".to_string(),
                "stream 'S': `.on()` keys a join, and this stream reads none",
            ),
        ] {
            let program = varpulis_parser::parse(&vpl).unwrap();
            assert!(crate::engine::Engine::validate(None, &program).is_err(), "{vpl}");
            let err = crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .unwrap_err()
                .to_string();
            assert!(err.contains(refused), "{vpl}: {err}");
        }
        // The engine names a source by what its stream reads, as `check`
        // does, and keys each source by its own field: the stream is declared
        // above the join or below it.
        let join = "stream J = join(L, R)\n    .on(LeftEvent.k == R.zone)\n    .window(1m)\n";
        for vpl in [format!("{STREAMS}{join}"), format!("{join}{STREAMS}")] {
            let program = varpulis_parser::parse(&vpl).unwrap();
            assert!(
                crate::engine::Engine::validate(None, &program).is_ok(),
                "{vpl}"
            );
            let mut engine = crate::engine::Engine::new_sync();
            engine.load_unchecked(&program).unwrap();
            let keys = engine.streams["J"]
                .join_buffer
                .as_ref()
                .expect("a join buffer")
                .join_keys();
            assert_eq!(keys.get("L").map(String::as_str), Some("k"), "{vpl}");
            assert_eq!(keys.get("R").map(String::as_str), Some("zone"), "{vpl}");
        }
    }

    /// The engine's own guard, behind the validator (E080, E061): `lag:` on
    /// a window that is not a join's is refused, and so is a lag below zero
    /// or with no unit. A join takes a lag of zero or more, and one window
    /// when it sets none.
    #[test]
    fn the_engine_reads_lag_on_a_join_only() {
        const JOIN: &str = "stream J = join(A, B)\n    .on(A.k == B.k)\n";
        for (vpl, refused) in [
            (
                "stream S = A\n    .window(5m, lag: 1m)\n    .aggregate(n: count())\n".to_string(),
                "stream 'S': `lag: 1m` is a join's argument",
            ),
            (
                "stream S = A\n    .window(100, lag: 1m)\n    .aggregate(n: count())\n".to_string(),
                "stream 'S': `lag: 1m` is a join's argument",
            ),
            (
                "stream S = A\n    .window(session: 5m, lag: 1m)\n    .aggregate(n: count())\n"
                    .to_string(),
                "stream 'S': `lag: 1m` is a join's argument",
            ),
            (
                format!("{JOIN}    .window(1m, lag: -1m)\n"),
                "stream 'J': `.window(N, lag: -1m)`: a duration cannot be below zero",
            ),
            (
                format!("{JOIN}    .window(1m, lag: 5)\n"),
                "stream 'J': `.window(N, lag: 5)`: a number with no unit",
            ),
        ] {
            let program = varpulis_parser::parse(&vpl).unwrap();
            assert!(
                crate::engine::Engine::validate(None, &program).is_err(),
                "{vpl}"
            );
            let err = crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .unwrap_err()
                .to_string();
            assert!(err.contains(refused), "{vpl}: {err}");
        }
        for (window, lag) in [
            ("1m", chrono::Duration::minutes(1)),
            ("1m, lag: 5m", chrono::Duration::minutes(5)),
            ("1m, lag: 0s", chrono::Duration::zero()),
            (
                "1m, lag: 9223372036854775807ns",
                chrono::Duration::nanoseconds(i64::MAX),
            ),
        ] {
            let program =
                varpulis_parser::parse(&format!("{JOIN}    .window({window})\n")).unwrap();
            assert!(
                crate::engine::Engine::validate(None, &program).is_ok(),
                "{window}"
            );
            let mut engine = crate::engine::Engine::new_sync();
            engine.load_unchecked(&program).unwrap();
            let join = engine.streams["J"]
                .join_buffer
                .as_ref()
                .expect("a join buffer");
            assert_eq!(
                join.window_and_lag(),
                (chrono::Duration::minutes(1), lag),
                "{window}"
            );
        }
    }

    /// The engine's own guard, behind the validator (E061): a topic that is
    /// the topic of no event is refused, in a `connector`, a `.from()` and a
    /// `.to()`.
    #[test]
    fn a_topic_no_event_has_is_refused_by_the_engine_too() {
        const BUS: &str = "connector Bus = nats(url: \"nats://h\")\n";
        for (vpl, refused) in [
            (
                "connector Own = nats(topic: 5s)\n".to_string(),
                "connector 'Own': `topic: 5s`: a duration is not a topic",
            ),
            (
                format!("{BUS}stream S = T.from(Bus, topic: null)\n    .emit(n: n)\n"),
                "stream 'S': `topic: null`: null is not a topic",
            ),
            (
                format!("{BUS}const N = 3\nstream S = T\n    .to(Bus, topic: \"x-\" + N)\n"),
                "stream 'S': `topic: \"x-\" + 3`: `+` joins strings, and `3` is not one",
            ),
            (
                "connector Own = nats(topic: \"in.\" + T.k)\n".to_string(),
                "connector 'Own': `topic: \"in.\" + T.k`: `T.k` is read on an event, and there \
                 is none here",
            ),
            (
                format!("{BUS}stream S = T.from(Bus, topic: T.k)\n    .emit(n: n)\n"),
                "stream 'S': `topic: T.k`: `T.k` is read on an event, and there is none here",
            ),
            (
                format!("{BUS}stream S = T\n    .to(Bus, topic: upper(k))\n"),
                "stream 'S': `topic: upper(k)`: a topic reads names, and does not compute \
                 `upper(k)`",
            ),
        ] {
            let program = varpulis_parser::parse(&vpl).unwrap();
            assert!(
                crate::engine::Engine::validate(None, &program).is_err(),
                "{vpl}"
            );
            let err = crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .unwrap_err()
                .to_string();
            assert!(err.contains(refused), "{vpl}: {err}");
        }
    }

    /// The engine's own guard, behind the validator (E045): a closure that
    /// ends the pattern under `.longest()` with no `.within()` never emits.
    #[test]
    fn a_closure_nothing_ends_is_refused_by_the_engine_too() {
        let load = |vpl: &str| {
            let program = varpulis_parser::parse(vpl).unwrap();
            crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .map_err(|e| e.to_string())
        };
        for vpl in [
            "stream S = A as a -> all B as b\n    .longest()\n    .emit(n: count(b))\n",
            "stream S = A as a -> all B as b\n    .emit(n: count(b))\n",
            "stream S = A as a -> all B as b\n    .stnm()\n    .emit(n: count(b))\n",
            "stream S = B as first -> all B as b\n    .strict()\n    .emit(n: count(b))\n",
            "pattern P = A as a -> all B as b\nstream S = P\n    .emit(x: a.x)\n",
        ] {
            let err = load(vpl).expect_err(vpl);
            assert!(err.contains("nothing ends it"), "{err}\n{vpl}");
        }
        for vpl in [
            "stream S = A as a -> all B as b\n    .within(5s)\n    .longest()\n    \
             .emit(n: count(b))\n",
            "stream S = A as a -> all B as b\n    .strict()\n    .longest()\n    \
             .emit(n: count(b))\n",
            "stream S = B as first -> all B where x > 0 as b\n    .strict()\n    \
             .emit(n: count(b))\n",
            "stream S = B as first -> all B as b\n    .strict()\n    .not(C)\n    \
             .emit(n: count(b))\n",
            "stream S = A as a -> all B.increasing(x) as b\n    .emit(n: count(b))\n",
        ] {
            if let Err(e) = load(vpl) {
                panic!("{e}\n{vpl}");
            }
        }
    }

    #[test]
    fn a_load_refuses_what_check_refuses() {
        let program = varpulis_parser::parse(crate::engine::REFUSED_BY_CHECK).unwrap();
        let engine = || crate::engine::Engine::new_sync();
        assert!(
            engine().load_unchecked(&program).is_ok(),
            "the engine alone takes it"
        );
        let err = engine().load(&program).unwrap_err().to_string();
        assert!(err.contains("error[E020]"), "{err}");
        let err = engine()
            .load_with_source(crate::engine::REFUSED_BY_CHECK, &program)
            .unwrap_err()
            .to_string();
        assert!(err.contains("2:5: error[E020]"), "{err}");
    }

    #[test]
    fn a_where_before_the_arrow_becomes_the_first_step_condition() {
        let (source, ops) = parse("stream S = A.where(x > 5) -> B as b\n    .emit(x: b.x)\n");
        let (source, ops) = resolve("S", &source, &ops).unwrap();
        assert!(
            matches!(&source, StreamSource::IdentWithFilterAndAlias { name, .. } if name == "A"),
            "{source:?}"
        );
        assert!(!ops.iter().any(|op| matches!(op, StreamOp::Where(_))));
    }

    #[test]
    fn a_where_before_a_later_arrow_becomes_that_step_condition() {
        let (source, ops) = parse(
            "stream S = A as a -> B as b\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n",
        );
        let (_, ops) = resolve("S", &source, &ops).unwrap();
        let steps: Vec<_> = ops
            .iter()
            .filter_map(|op| match op {
                StreamOp::FollowedBy(clause) => Some((clause.event_type.as_str(), &clause.filter)),
                _ => None,
            })
            .collect();
        assert!(
            matches!(steps.as_slice(), [("B", Some(_)), ("C", None)]),
            "{steps:?}"
        );
        assert!(!ops.iter().any(|op| matches!(op, StreamOp::Where(_))));
    }

    #[test]
    fn an_all_first_step_keeps_its_where_for_the_sequence_compiler() {
        let (source, ops) =
            parse("stream S = all A as a\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n");
        let (source, ops) = resolve("S", &source, &ops).unwrap();
        assert!(
            matches!(source, StreamSource::AllWithAlias { .. }),
            "{source:?}"
        );
        assert!(matches!(ops.first(), Some(StreamOp::Where(_))), "{ops:?}");
    }

    /// The engine's own guards, behind the validator (E013): a slide longer
    /// than its window, and a join with no time window or with another kind
    /// of window, which the join buffer would not read.
    #[test]
    fn a_long_slide_and_a_join_without_a_time_window_are_refused_by_the_engine_too() {
        let load = |vpl: &str| {
            let program = varpulis_parser::parse(vpl).unwrap();
            crate::engine::Engine::new_sync()
                .load_unchecked(&program)
                .map_err(|e| e.to_string())
        };
        let err = load(
            "stream S = Reading\n    .window(2s, sliding: 5s)\n    .aggregate(n: count())\n    \
             .emit(n: n)\n",
        )
        .unwrap_err();
        assert!(err.contains("a slide longer than the window"), "{err}");
        load(
            "stream S = Reading\n    .window(5s, sliding: 5s)\n    .aggregate(n: count())\n    \
             .emit(n: n)\n",
        )
        .unwrap();
        for window in [
            "",
            "\n    .window(100)",
            "\n    .window(5m, sliding: 1m)",
            "\n    .window(session: 5m)",
        ] {
            let err = load(&format!(
                "stream S = join(A, B)\n    .on(A.k == B.k){window}\n    .emit(k: A.k)\n"
            ))
            .unwrap_err();
            assert!(
                err.contains("a join needs a time window"),
                "{window:?}: {err}"
            );
        }
        load("stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(5m)\n    .emit(k: A.k)\n")
            .unwrap();
    }

    #[test]
    fn a_pattern_stream_with_another_key_is_refused_at_load() {
        // The engine's own guard, behind the validator: the pattern's key
        // replaced the stream's.
        let program = varpulis_parser::parse(
            "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
             .partition_by(account)\n    .emit(x: b.x)\n",
        )
        .unwrap();
        let err = crate::Engine::new_sync()
            .load_unchecked(&program)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`.partition_by(account)`"), "{err}");
    }

    #[test]
    fn a_where_before_an_arrow_reads_the_aliases_of_earlier_steps() {
        let (source, ops) = parse(
            "stream S = A as a -> B as b\n    .where(x > a.x)\n    -> C as c\n    .emit(x: c.x)\n",
        );
        let (_, ops) = resolve("S", &source, &ops).unwrap();
        let filter = ops.iter().find_map(|op| match op {
            StreamOp::FollowedBy(clause) if clause.event_type == "B" => clause.filter.as_ref(),
            _ => None,
        });
        assert!(filter.is_some_and(|f| f.mentions_name("a")), "{ops:?}");
        assert!(
            !ops.iter().any(|op| matches!(op, StreamOp::Where(_))),
            "{ops:?}"
        );
    }

    #[test]
    fn a_where_before_an_arrow_that_reads_an_alias_is_refused() {
        for vpl in [
            "stream S = A as a\n    .where(b.x > 5)\n    -> B as b\n    .emit(x: b.x)\n",
            "stream S = A as a\n    .where(a.x > 5)\n    -> B as b\n    .emit(x: b.x)\n",
            "stream S = A as a -> B as b\n    .where(b.x > 5)\n    -> C as c\n    .emit(x: c.x)\n",
            "stream S = merge(A, B)\n    .where(x > 5)\n    -> C as c\n    .emit(x: c.x)\n",
        ] {
            let (source, ops) = parse(vpl);
            let err = resolve("S", &source, &ops).unwrap_err().to_string();
            assert!(err.contains("`.where()` before `->`"), "{err}");
        }
    }

    /// A load refuses `.forecast()` (E090). So does the engine's own guard,
    /// behind the validator: it has nothing to run one with.
    #[test]
    fn a_forecast_is_refused_by_the_load_and_by_the_engine_behind_it() {
        let program = varpulis_parser::parse(
            "stream S = A as a -> B as b\n    .within(5m)\n    .forecast(confidence: 0.7)\n    \
             .emit(x: b.x)\n",
        )
        .unwrap();
        let load = crate::Engine::new_sync().load(&program);
        let guard = crate::Engine::new_sync().load_unchecked(&program);
        for (refused, says) in [
            (load, "error[E090] .forecast() is not available"),
            (guard, "unsupported stream operation: .forecast()"),
        ] {
            let err = refused.unwrap_err().to_string();
            assert!(err.contains(says), "{err}");
        }
    }
}
