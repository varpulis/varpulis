//! The types a stream's results carry.
//!
//! A stream's results carry its name; after `.emit as T(...)`, `T`; and
//! when they are the events the functions its last `.process()` calls build
//! with `emit X(...)`, the type each `emit` names. A stream reads another's
//! results by the types they carry; a host is told the stream each of its
//! outputs comes from, whatever its type. The validator, the engine's load
//! and its graph of streams take these types from [`stream_results`].
//!
//! The types a `.process()` may give are those the `emit` statements name
//! in the functions its expression calls by name, and in the functions
//! those call, through any chain of calls, read from the program's text:
//! an `emit` that never runs counts too.

use std::collections::{BTreeMap, BTreeSet};

use crate::ast::{Arg, Expr, Program, Stmt, StreamOp};

/// What the results of a stream carry ([`stream_results`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Results<'a> {
    /// The stream's name: the events of its `.emit()`, its `.aggregate()`
    /// or its sequence, or the events it reads, passed on under its name.
    Name,
    /// The type its `.emit as T(...)` names.
    Emitted(&'a str),
    /// The events the functions its last `.process()` calls build with an
    /// `emit` statement, when no operator after it builds others in their
    /// place: each keeps the type its `emit` names. By type, the functions
    /// whose `emit` names it; empty when no function it reaches emits.
    Made(BTreeMap<&'a str, BTreeSet<&'a str>>),
}

impl<'a> Results<'a> {
    /// The types the results of the stream `name` may carry, in name
    /// order.
    pub fn types(&self, name: &'a str) -> Vec<&'a str> {
        match self {
            Self::Name => vec![name],
            Self::Emitted(ty) => vec![ty],
            Self::Made(made) => made.keys().copied().collect(),
        }
    }

    /// Whether the results of the stream `name` may carry `ty`.
    pub fn carries(&self, name: &str, ty: &str) -> bool {
        match self {
            Self::Name => name == ty,
            Self::Emitted(emitted) => *emitted == ty,
            Self::Made(made) => made.contains_key(ty),
        }
    }

    /// Whether they are the events a `.process()` makes, which keep the
    /// types their `emit` names.
    pub const fn made(&self) -> bool {
        matches!(self, Self::Made(_))
    }
}

/// What a function's body builds and calls.
#[derive(Default)]
pub(super) struct Body<'a> {
    /// The types its `emit` statements name, in order.
    emits: Vec<&'a str>,
    /// The functions of the program it calls by name, in order.
    pub(super) calls: Vec<&'a str>,
    /// A type it may give through some chain of calls, with the function
    /// whose `emit` names it; `None` when no `emit` is reached.
    gives: Option<(&'a str, &'a str)>,
}

/// What the results of each stream carry, by stream name.
///
/// Each `.process()` whose events are the stream's results is followed
/// from the functions its expression calls, through the functions they
/// call that reach an `emit`. A function that one stream's `.process()`
/// reached is not followed again for another: the second takes one type
/// the function may give, which the first gives too, and the validator
/// refuses a type two streams give (E043). So each function is read once,
/// and the work grows with the program's text. For its messages, the
/// validator reads in full the results of a stream that took one type
/// that way.
pub fn stream_results(program: &Program) -> BTreeMap<&str, Results<'_>> {
    read_results(program, false).0
}

/// [`stream_results`], and what the results of each stream that took one
/// type of a function another stream's `.process()` reached first carry
/// in full: every type the functions its `.process()` reaches may give,
/// each with the functions whose `emit` names it, whatever the order the
/// streams are written in. Such a program is refused (E043), and the
/// validator's message for a stream that reads one of these streams by
/// its name names each type it may carry. The second map is empty when no
/// function is reached by two streams, as in every program that loads;
/// otherwise each function two streams reach is followed once more, from
/// it, to the functions it reaches.
pub(crate) fn stream_results_in_full(
    program: &Program,
) -> (BTreeMap<&str, Results<'_>>, BTreeMap<&str, Results<'_>>) {
    read_results(program, true)
}

/// [`stream_results_in_full`]; the second map stays empty unless
/// `in_full`.
fn read_results(
    program: &Program,
    in_full: bool,
) -> (BTreeMap<&str, Results<'_>>, BTreeMap<&str, Results<'_>>) {
    let mut bodies = function_bodies(program);
    mark_what_gives(&mut bodies);
    let mut claimed: BTreeMap<&str, &str> = BTreeMap::new();
    let mut by_stream = BTreeMap::new();
    // By stream, the functions it reached that another stream had reached
    // first.
    let mut shared: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for stmt in &program.statements {
        let Stmt::StreamDecl { name, ops, .. } = &stmt.node else {
            continue;
        };
        // A name declared again: its last declaration counts, as in
        // `by_stream`.
        shared.remove(name.as_str());
        // The operator that builds the events the stream outputs, in the
        // order they run: a sequence and `.trend_aggregate()` run first,
        // wherever they are written, and the operators not named here
        // keep the type of the events they pass on.
        let mut results = Results::Name;
        let mut process = None;
        for op in ops {
            match op {
                StreamOp::Emit {
                    output_type: Some(ty),
                    ..
                } => results = Results::Emitted(ty),
                StreamOp::Emit {
                    output_type: None, ..
                }
                | StreamOp::Aggregate(_) => results = Results::Name,
                StreamOp::Process(expr) => {
                    results = Results::Made(BTreeMap::new());
                    process = Some(expr);
                }
                _ => {}
            }
        }
        if let (Results::Made(made), Some(expr)) = (&mut results, process) {
            let mut taken = Vec::new();
            follow(name, expr, &bodies, &mut claimed, made, &mut taken);
            if !taken.is_empty() {
                shared.insert(name.as_str(), taken);
            }
        }
        by_stream.insert(name.as_str(), results);
    }
    let mut full = BTreeMap::new();
    if in_full {
        // What each function two streams reach may give, read once.
        let mut gives: BTreeMap<&str, BTreeMap<&str, BTreeSet<&str>>> = BTreeMap::new();
        for (stream, taken) in shared {
            let Some(Results::Made(made)) = by_stream.get(stream) else {
                continue;
            };
            let mut every = made.clone();
            for function in taken {
                let types = gives
                    .entry(function)
                    .or_insert_with(|| reached_from(function, &bodies));
                for (&ty, by) in types.iter() {
                    every.entry(ty).or_default().extend(by.iter().copied());
                }
            }
            full.insert(stream, Results::Made(every));
        }
    }
    (by_stream, full)
}

/// Add to `made` the types the `emit` statements reachable from `expr`
/// name, each with its function, for the stream `stream`. A function
/// another stream reached first gives one type it may give, and goes on
/// `taken`.
fn follow<'a>(
    stream: &'a str,
    expr: &'a Expr,
    bodies: &BTreeMap<&'a str, Body<'a>>,
    claimed: &mut BTreeMap<&'a str, &'a str>,
    made: &mut BTreeMap<&'a str, BTreeSet<&'a str>>,
    taken: &mut Vec<&'a str>,
) {
    let mut todo = Vec::new();
    calls(expr, &mut todo);
    while let Some(name) = todo.pop() {
        let Some(body) = bodies.get(name) else {
            continue;
        };
        let Some((ty, by)) = body.gives else {
            continue;
        };
        match claimed.get(name) {
            Some(&first) if first == stream => continue,
            Some(_) => {
                made.entry(ty).or_default().insert(by);
                taken.push(name);
                continue;
            }
            None => {
                claimed.insert(name, stream);
            }
        }
        for ty in &body.emits {
            made.entry(ty).or_default().insert(name);
        }
        todo.extend(body.calls.iter().copied());
    }
}

/// The types the `emit` statements reachable from the function `name`
/// name, through any chain of calls, each with the functions whose `emit`
/// names it.
fn reached_from<'a>(
    name: &'a str,
    bodies: &BTreeMap<&'a str, Body<'a>>,
) -> BTreeMap<&'a str, BTreeSet<&'a str>> {
    let mut types: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![name];
    while let Some(name) = todo.pop() {
        let Some(body) = bodies.get(name) else {
            continue;
        };
        // A function that reaches no `emit` calls none that does.
        if body.gives.is_none() || !seen.insert(name) {
            continue;
        }
        for &ty in &body.emits {
            types.entry(ty).or_default().insert(name);
        }
        todo.extend(body.calls.iter().copied());
    }
    types
}

/// The functions of the program that reach an `emit`, through any chain of
/// calls, each with the one whose `emit` it is.
pub(super) fn functions_that_emit(program: &Program) -> BTreeMap<&str, &str> {
    let mut bodies = function_bodies(program);
    mark_what_gives(&mut bodies);
    let emitting = bodies.into_iter();
    emitting
        .filter_map(|(name, body)| Some((name, body.gives?.1)))
        .collect()
}

/// Each function's body, by name: a name declared twice reads both.
pub(super) fn function_bodies(program: &Program) -> BTreeMap<&str, Body<'_>> {
    let mut bodies: BTreeMap<&str, Body<'_>> = BTreeMap::new();
    for stmt in &program.statements {
        if let Stmt::FnDecl { name, body, .. } = &stmt.node {
            let read = bodies.entry(name.as_str()).or_default();
            for s in body {
                statement(&s.node, read);
            }
        }
    }
    // A name no function of the program has is a built-in.
    let names: BTreeSet<&str> = bodies.keys().copied().collect();
    for body in bodies.values_mut() {
        body.calls.retain(|c| names.contains(c));
    }
    bodies
}

/// Set [`Body::gives`] of each function: from each function with an
/// `emit`, back to every function that calls it, through any chain.
fn mark_what_gives<'a>(bodies: &mut BTreeMap<&'a str, Body<'a>>) {
    let mut callers: BTreeMap<&'a str, Vec<&'a str>> = BTreeMap::new();
    for (&name, body) in bodies.iter() {
        for &callee in &body.calls {
            callers.entry(callee).or_default().push(name);
        }
    }
    let mut todo: Vec<&'a str> = Vec::new();
    for (&name, body) in bodies.iter_mut() {
        if let Some(&ty) = body.emits.first() {
            body.gives = Some((ty, name));
            todo.push(name);
        }
    }
    while let Some(name) = todo.pop() {
        let Some(gives) = bodies.get(name).and_then(|b| b.gives) else {
            continue;
        };
        for &caller in callers.get(name).into_iter().flatten() {
            if let Some(body) = bodies.get_mut(caller) {
                if body.gives.is_none() {
                    body.gives = Some(gives);
                    todo.push(caller);
                }
            }
        }
    }
}

/// Read into `body` the `emit` statements of `stmt` and the names it
/// calls, at any depth.
fn statement<'a>(stmt: &'a Stmt, body: &mut Body<'a>) {
    match stmt {
        Stmt::Emit { event_type, fields } => {
            body.emits.push(event_type);
            for field in fields {
                calls(&field.value, &mut body.calls);
            }
        }
        Stmt::VarDecl { value, .. }
        | Stmt::ConstDecl { value, .. }
        | Stmt::Assignment { value, .. }
        | Stmt::Expr(value)
        | Stmt::Return(Some(value)) => calls(value, &mut body.calls),
        Stmt::If {
            cond,
            then_branch,
            elif_branches,
            else_branch,
        } => {
            calls(cond, &mut body.calls);
            for s in then_branch {
                statement(&s.node, body);
            }
            for (cond, branch) in elif_branches {
                calls(cond, &mut body.calls);
                for s in branch {
                    statement(&s.node, body);
                }
            }
            for s in else_branch.iter().flatten() {
                statement(&s.node, body);
            }
        }
        Stmt::For {
            iter, body: inner, ..
        } => {
            calls(iter, &mut body.calls);
            for s in inner {
                statement(&s.node, body);
            }
        }
        Stmt::While { cond, body: inner } => {
            calls(cond, &mut body.calls);
            for s in inner {
                statement(&s.node, body);
            }
        }
        // A declaration inside a body does not run, and the other
        // statements call nothing.
        _ => {}
    }
}

/// Push on `out` each name `expr` calls as a function, `f(...)`, at any
/// depth, lambdas' bodies included.
pub(super) fn calls<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) {
    match expr {
        Expr::Null
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Str(_)
        | Expr::Duration(_)
        | Expr::Timestamp(_)
        | Expr::Ident(_) => {}
        Expr::Array(items) => items.iter().for_each(|e| calls(e, out)),
        Expr::Map(entries) => entries.iter().for_each(|(_, e)| calls(e, out)),
        Expr::Binary { left, right, .. } => {
            calls(left, out);
            calls(right, out);
        }
        Expr::Unary { expr, .. }
        | Expr::Member { expr, .. }
        | Expr::OptionalMember { expr, .. } => calls(expr, out),
        Expr::Index { expr, index } => {
            calls(expr, out);
            calls(index, out);
        }
        Expr::Slice { expr, start, end } => {
            calls(expr, out);
            start.iter().chain(end.iter()).for_each(|e| calls(e, out));
        }
        Expr::Call { func, args } => {
            match func.as_ref() {
                Expr::Ident(name) => out.push(name),
                other => calls(other, out),
            }
            for arg in args {
                match arg {
                    Arg::Positional(e) | Arg::Named(_, e) => calls(e, out),
                }
            }
        }
        Expr::Lambda { body, .. } => calls(body, out),
        Expr::If {
            cond,
            then_branch,
            else_branch,
        } => {
            calls(cond, out);
            calls(then_branch, out);
            calls(else_branch, out);
        }
        Expr::Coalesce { expr, default } => {
            calls(expr, out);
            calls(default, out);
        }
        Expr::Range { start, end, .. } => {
            calls(start, out);
            calls(end, out);
        }
        Expr::Block { stmts, result } => {
            for (_, _, e, _) in stmts {
                calls(e, out);
            }
            calls(result, out);
        }
    }
}
