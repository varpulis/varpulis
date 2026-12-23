//! The events that the functions of a program are called for.
//!
//! The body of a function reads its parameters, the names it binds, the
//! constants of the program, and else the fields of the event it is called
//! for: `return Payment.id is null` in the `.where()` of a join. So the names
//! of a body are read of each match it is called for, and one that none of
//! them gives is refused ([`super::given`]). A function called where nothing
//! says what the event holds, or for no match of a join, is not looked at.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::rc::Rc;

use super::results::{calls, function_bodies};
use super::shapes::{Reads, Shape, Shapes};
use super::Validator;
use crate::ast::{Expr, Program, Stmt, StreamOp};
use crate::span::{Span, Spanned};

/// The events a function is called for, each with the place of a call.
pub(super) type Events<'p> = Vec<(Rc<Shape<'p>>, Span)>;

/// What an expression in the body of a function is read for.
#[derive(Clone, Copy)]
pub(super) struct CalledFor<'a, 'p> {
    /// The events the function is called for.
    pub(super) events: &'a Events<'p>,
    /// The names that the loops around the expression bind: a pass reads what
    /// the one before gave them, and no field of the event.
    pub(super) again: &'a HashSet<&'a str>,
}

/// Where a function is called.
#[derive(Clone)]
enum Call<'p> {
    /// On this event, at this place.
    On(Rc<Shape<'p>>, Span),
    /// In the condition of a step, which reads the steps before it too.
    InAStep,
}

#[derive(Default)]
struct Called<'p> {
    events: Events<'p>,
    /// The same, to have each once.
    seen: BTreeSet<*const Shape<'p>>,
    in_a_step: bool,
}

impl<'p> Called<'p> {
    /// Whether `call` is a new one.
    fn add(&mut self, call: &Call<'p>) -> bool {
        match call {
            Call::On(event, span) => {
                let new = self.seen.insert(Rc::as_ptr(event));
                if new {
                    self.events.push((Rc::clone(event), *span));
                }
                new
            }
            Call::InAStep => !std::mem::replace(&mut self.in_a_step, true),
        }
    }
}

/// The events that each function of `program` is called for, by its name: by
/// the operators of the streams, and by the functions these call. Those of a
/// function called for the match of a join, and in the condition of no step.
pub(super) fn for_events<'p>(
    v: &Validator,
    program: &'p Program,
    shapes: &Shapes<'p>,
) -> BTreeMap<&'p str, Events<'p>> {
    let bodies = function_bodies(program);
    if bodies.is_empty() {
        return BTreeMap::new();
    }
    let called_in = |e: &'p Expr| {
        let mut names = Vec::new();
        calls(e, &mut names);
        names.retain(|name| bodies.contains_key(name));
        names
    };
    let mut todo: Vec<(&'p str, Call<'p>)> = Vec::new();
    for stmt in &program.statements {
        match &stmt.node {
            Stmt::StreamDecl {
                name,
                source,
                ops,
                op_spans,
                ..
            } => {
                let of_the_ops = ops.iter().flat_map(StreamOp::expressions);
                let mut all = source.expressions().into_iter().chain(of_the_ops);
                if all.all(|e| called_in(e).is_empty()) {
                    continue;
                }
                let reads = shapes.stream(v, name, source, ops);
                let of_the_source = reads.source.iter().map(|(e, reads)| (*e, reads, stmt.span));
                let of_the_ops = ops.iter().zip(&reads.ops).enumerate();
                let of_the_ops = of_the_ops.flat_map(|(i, (op, reads))| {
                    let span = op_spans.get(i).copied().unwrap_or(stmt.span);
                    op.expressions().into_iter().map(move |e| (e, reads, span))
                });
                for (e, reads, span) in of_the_source.chain(of_the_ops) {
                    let call = match reads {
                        Reads::Event(event) | Reads::Item(event) => {
                            Call::On(Rc::clone(event), span)
                        }
                        Reads::Step(_) => Call::InAStep,
                        // Refused where it is.
                        Reads::AtLoad => continue,
                    };
                    let functions = called_in(e).into_iter();
                    todo.extend(functions.map(|function| (function, call.clone())));
                }
            }
            Stmt::PatternDecl { expr, .. } => {
                let filters = expr
                    .items()
                    .into_iter()
                    .filter_map(|item| item.filter.as_ref());
                let functions = filters.flat_map(called_in);
                todo.extend(functions.map(|function| (function, Call::InAStep)));
            }
            _ => {}
        }
    }
    // A function is called for the events of each function that calls it.
    let mut called: BTreeMap<&'p str, Called<'p>> = BTreeMap::new();
    while let Some((function, call)) = todo.pop() {
        if called.entry(function).or_default().add(&call) {
            let callees = bodies[function].calls.iter();
            todo.extend(callees.map(|callee| (*callee, call.clone())));
        }
    }
    let of_a_join = |events: &Events<'p>| events.iter().any(|(event, _)| event.is_of_a_join());
    called
        .into_iter()
        .filter(|(_, called)| !called.in_a_step && of_a_join(&called.events))
        .map(|(function, mut called)| {
            called.events.sort_by_key(|(_, span)| span.start);
            (function, called.events)
        })
        .collect()
}

/// The names that the `body` of a loop gives a value.
pub(super) fn bound(body: &[Spanned<Stmt>]) -> Vec<&str> {
    let mut names: Vec<&str> = Vec::new();
    let mut todo = vec![body];
    while let Some(statements) = todo.pop() {
        for statement in statements {
            match &statement.node {
                Stmt::VarDecl { name, .. }
                | Stmt::ConstDecl { name, .. }
                | Stmt::Assignment { name, .. } => names.push(name),
                Stmt::For { var, body, .. } => {
                    names.push(var);
                    todo.push(body);
                }
                Stmt::While { body, .. } => todo.push(body),
                Stmt::If {
                    then_branch,
                    elif_branches,
                    else_branch,
                    ..
                } => {
                    todo.push(then_branch);
                    todo.extend(elif_branches.iter().map(|(_, branch)| &**branch));
                    todo.extend(else_branch.as_deref());
                }
                _ => {}
            }
        }
    }
    names
}
