//! The events that the functions of a program are called for.
//!
//! The body of a function reads its parameters, the names it binds, the
//! constants of the program, and else the fields of the event it is called
//! for: `return Payment.id is null` in the `.where()` of a join. So the names
//! of a body are read of each match it is called for, and one that none of
//! them gives is refused ([`super::given`]). Of a function called where nothing
//! says what the event holds, or for no match of a join, the aliases of the
//! steps that its events have are known, and nothing else.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::rc::Rc;

use super::calls::{At, Mode};
use super::results::{calls, function_bodies};
use super::shapes::{Reads, Shape, Shapes, StepReads};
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
    /// In the condition of a step at this place, which reads the steps before it
    /// too.
    InAStep(StepReads<'p>, Span),
}

/// The aliases that the matches which a function is called for are read by.
#[derive(Default)]
pub(super) struct Aliases<'p> {
    /// Those of their steps.
    pub(super) steps: BTreeSet<&'p str>,
    /// Those of the sources that give them, `m` in `M as m`.
    pub(super) sources: BTreeSet<&'p str>,
    /// The names of the events themselves: such an alias, a type, a stream.
    pub(super) events: BTreeSet<&'p str>,
}

/// The calls of a function.
#[derive(Default)]
pub(super) struct Called<'p> {
    pub(super) function: &'p str,
    events: Events<'p>,
    pub(super) aliases: Aliases<'p>,
    /// The conditions of steps that call it, each with the place of a call.
    conditions: Vec<(StepReads<'p>, Span)>,
    /// The address of each of the events and of the steps kept above, with the
    /// place of the step judged, to have each once.
    seen: BTreeSet<(*const (), usize)>,
}

impl<'p> Called<'p> {
    /// The events it is called for, where one is the match of a join, and it
    /// is called in the condition of no step.
    pub(super) fn events_of_joins(&self) -> Option<&Events<'p>> {
        let mut events = self.events.iter();
        let of_a_join = events.any(|(event, _)| event.is_of_a_join());
        (of_a_join && self.conditions.is_empty()).then_some(&self.events)
    }

    /// The place `at`, in the body, on each event and in each condition of a step
    /// that the function is called for, with the place of the call.
    pub(super) fn each<'a>(&'a self, at: At<'a, 'p>) -> impl Iterator<Item = (At<'a, 'p>, Span)> {
        let events = self.events.iter();
        let events = events.map(|(event, call)| (Mode::Event(event), *call));
        let steps = self.conditions.iter();
        let steps = steps.map(|(step, call)| (Mode::Step(step), *call));
        let each = events.chain(steps);
        each.map(move |(mode, call)| (at.reading(mode), call))
    }

    /// Whether `call` is a new one.
    fn add(&mut self, call: &Call<'p>) -> bool {
        match call {
            Call::On(event, span) => {
                let new = self.seen.insert((Rc::as_ptr(event).cast(), 0));
                if new {
                    self.aliases.steps.extend(event.aliases());
                    self.aliases.sources.extend(event.alias);
                    self.aliases.events.extend(event.names_of_itself());
                    self.events.push((Rc::clone(event), *span));
                }
                new
            }
            Call::InAStep(step, span) => {
                let new = self.seen.insert((Rc::as_ptr(&step.steps).cast(), step.at));
                if new {
                    self.aliases.steps.extend(step.aliases());
                    self.aliases.events.extend(step.event.names_of_itself());
                    self.conditions.push((step.clone(), *span));
                }
                new
            }
        }
    }
}

/// The calls of each function of `program`, by its name: by the operators of
/// the streams, and by the functions these call.
pub(super) fn of_functions<'p>(
    v: &Validator,
    program: &'p Program,
    shapes: &Shapes<'p>,
) -> BTreeMap<&'p str, Called<'p>> {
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
                let reads = &reads;
                let of_the_ops = ops.iter().enumerate().flat_map(|(i, op)| {
                    let span = op_spans.get(i).copied().unwrap_or(stmt.span);
                    let all = op.expressions().into_iter();
                    all.map(move |e| (e, reads.of_the(e, i), span))
                });
                for (e, reads, span) in of_the_source.chain(of_the_ops) {
                    let call = match reads {
                        Reads::Event(event) | Reads::Item(event) => {
                            Call::On(Rc::clone(event), span)
                        }
                        Reads::Step(step) => Call::InAStep(step.clone(), span),
                        // Refused where it is.
                        Reads::AtLoad => continue,
                    };
                    let functions = called_in(e).into_iter();
                    todo.extend(functions.map(|function| (function, call.clone())));
                }
            }
            Stmt::PatternDecl {
                expr, partition_by, ..
            } => {
                for (condition, reads) in shapes.pattern(expr, partition_by.as_ref()) {
                    if let Reads::Step(step) = reads {
                        let call = Call::InAStep(step, stmt.span);
                        let functions = called_in(condition).into_iter();
                        todo.extend(functions.map(|function| (function, call.clone())));
                    }
                }
            }
            _ => {}
        }
    }
    // A function is called for the events of each function that calls it: of
    // the first call first, for the place that a message shows.
    todo.reverse();
    let mut called: BTreeMap<&'p str, Called<'p>> = BTreeMap::new();
    while let Some((function, call)) = todo.pop() {
        let calls = called.entry(function).or_default();
        calls.function = function;
        if calls.add(&call) {
            let callees = bodies[function].calls.iter();
            todo.extend(callees.map(|callee| (*callee, call.clone())));
        }
    }
    called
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
