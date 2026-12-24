//! The names under which a program may have a duration or a date that it makes.
//!
//! What comes from outside is a text or a number there, whatever its type declares: an
//! operator reads it as a time ([`crate::beside`]), and it stays what it is. A duration or
//! a date is one that the program writes out, or that an operator makes of a field declared
//! so. What the program gives a name to may be one from there on: a field of an `.emit()`,
//! a variable, what a function gives. A name says so wherever it is read.

use std::collections::{HashMap, HashSet};

use super::builtins;
use super::values::is_arithmetic;
use crate::ast::{Arg, Expr, Field, Program, SelectItem, Stmt, StreamOp};
use crate::span::Spanned;
use crate::types::Type;

#[derive(Default)]
pub(super) struct MadeTimes {
    /// The fields that an event or a type declares to hold a time.
    declared: HashSet<String>,
    /// The functions of the program, any of which may give one.
    functions: HashSet<String>,
    /// The names that may stand for one, and the functions that may give one.
    names: HashSet<String>,
}

/// What an expression reads.
#[derive(Default)]
struct Reads<'e> {
    names: Vec<&'e str>,
    calls: Vec<&'e str>,
    /// It writes a duration or a date.
    a_time: bool,
    /// It adds, or computes otherwise.
    computes: bool,
}

impl<'e> Reads<'e> {
    fn of(e: &'e Expr) -> Self {
        let mut reads = Self::default();
        reads.add(e);
        reads
    }

    fn add(&mut self, e: &'e Expr) {
        let e = e.literal();
        match e {
            Expr::Duration(_) | Expr::Timestamp(_) => self.a_time = true,
            Expr::Ident(name) => name.split('.').for_each(|name| self.reads(name)),
            // `e["wait"]`, `get(e, "wait")`.
            Expr::Str(name) => self.reads(name),
            Expr::Member { member, .. } | Expr::OptionalMember { member, .. } => {
                self.reads(member);
            }
            Expr::Binary { op, .. } if is_arithmetic(*op) => self.computes = true,
            Expr::Call { func, .. } => {
                if let Expr::Ident(name) = func.as_ref() {
                    self.calls.push(name);
                }
            }
            _ => {}
        }
        e.each_child(&mut |part| self.add(part));
    }

    /// `name`, and those that it may be a match's name for: `a_wait` is the `wait` of `a`.
    fn reads(&mut self, name: &'e str) {
        self.names.push(name);
        let after = name.match_indices('_').map(|(at, _)| &name[at + 1..]);
        self.names.extend(after);
    }
}

impl MadeTimes {
    pub(super) fn of(program: &Program) -> Self {
        let mut made = Self::default();
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::EventDecl { fields, .. } | Stmt::TypeDecl { fields, .. } => {
                    let times = fields.iter().filter(|field| holds_a_time(&field.ty));
                    made.declared
                        .extend(times.map(|Field { name, .. }| name.clone()));
                }
                Stmt::FnDecl { name, .. } => {
                    made.functions.insert(name.clone());
                }
                _ => {}
            }
        }

        // What each name is given: what the expression reads, and the names given it.
        let mut given: Vec<(Reads<'_>, &str)> = Vec::new();
        for stmt in &program.statements {
            match &stmt.node {
                Stmt::StreamDecl { ops, .. } => {
                    let items = ops.iter().flat_map(items);
                    given.extend(items.map(|(name, e)| (Reads::of(e), name)));
                }
                Stmt::VarDecl { name, value, .. }
                | Stmt::ConstDecl { name, value, .. }
                | Stmt::Assignment { name, value } => given.push((Reads::of(value), name)),
                // Any expression of a function may be what it gives, and what it emits.
                Stmt::FnDecl { name, body, .. } => {
                    for stmt in body {
                        let mut read = |e, _| given.push((Reads::of(e), name));
                        stmt.node.each_expr(stmt.span, &mut read);
                    }
                    let reads = |_: &str| Reads {
                        calls: vec![name],
                        ..Reads::default()
                    };
                    let mut emitted = Vec::new();
                    emits(body, &mut emitted);
                    given.extend(emitted.into_iter().map(|field| (reads(field), field)));
                }
                _ => {}
            }
        }
        // And what it is called with.
        program.each_expr(&mut |e, _| {
            if let Expr::Call { func, args } = e {
                if let Expr::Ident(name) = func.as_ref() {
                    for Arg::Positional(e) | Arg::Named(_, e) in args {
                        given.push((Reads::of(e), name));
                    }
                }
            }
        });
        made.follow(given);
        made
    }

    /// Follow each name that may stand for one to those that are given it.
    fn follow(&mut self, given: Vec<(Reads<'_>, &str)>) {
        let mut todo = Vec::new();
        let mut read_by: HashMap<&str, Vec<&str>> = HashMap::new();
        for (reads, name) in &given {
            if self.is_one(reads) {
                todo.push(*name);
            }
            for read in reads.names.iter().chain(&reads.calls) {
                read_by.entry(read).or_default().push(name);
            }
        }
        while let Some(name) = todo.pop() {
            if self.names.insert(name.to_string()) {
                todo.extend(read_by.get(name).into_iter().flatten());
            }
        }
    }

    /// Whether the value of `e`, or a part of it, may be a duration or a date.
    pub(super) fn may_be_in(&self, e: &Expr) -> bool {
        self.is_one(&Reads::of(e))
    }

    fn is_one(&self, reads: &Reads<'_>) -> bool {
        let any =
            |names: &[&str], of: &HashSet<String>| names.iter().any(|name| of.contains(*name));
        // One that the host gives is not known.
        let is_known =
            |name: &&str| self.functions.contains(*name) || builtins::signature(name).is_some();
        reads.a_time
            || (reads.computes && any(&reads.names, &self.declared))
            || any(&reads.names, &self.names)
            || any(&reads.calls, &self.names)
            || !reads.calls.iter().all(is_known)
    }
}

/// The names that `op` gives, each with its value.
fn items(op: &StreamOp) -> Vec<(&str, &Expr)> {
    match op {
        StreamOp::Emit { fields, .. } => {
            let fields = fields.iter();
            fields.map(|field| (&*field.name, &field.value)).collect()
        }
        StreamOp::Select(items) => {
            let given = items.iter().filter_map(|item| match item {
                SelectItem::Alias(name, e) => Some((&**name, e)),
                SelectItem::Field(_) => None,
            });
            given.collect()
        }
        StreamOp::Aggregate(items) => {
            let items = items.iter();
            items.map(|item| (&*item.alias, &item.expr)).collect()
        }
        StreamOp::TrendAggregate(items) => {
            let given = items.iter();
            let given = given.filter_map(|item| Some((&*item.alias, item.arg.as_ref()?)));
            given.collect()
        }
        StreamOp::PartitionBy(key) => vec![("_partition", key)],
        _ => Vec::new(),
    }
}

/// The names of the fields of what `body` emits.
fn emits<'p>(body: &'p [Spanned<Stmt>], names: &mut Vec<&'p str>) {
    for stmt in body {
        match &stmt.node {
            Stmt::Emit { fields, .. } => names.extend(fields.iter().map(|field| &*field.name)),
            Stmt::If {
                then_branch,
                elif_branches,
                else_branch,
                ..
            } => {
                emits(then_branch, names);
                for (_, branch) in elif_branches {
                    emits(branch, names);
                }
                emits(else_branch.as_deref().unwrap_or_default(), names);
            }
            Stmt::For { body, .. } | Stmt::While { body, .. } => emits(body, names),
            _ => {}
        }
    }
}

/// Whether a value of type `ty` may be read as a time, or hold one that is. What a name
/// stands for is not looked at.
fn holds_a_time(ty: &Type) -> bool {
    match ty {
        Type::Timestamp | Type::Duration | Type::Named(_) | Type::Record(_) => true,
        Type::Array(ty) | Type::Optional(ty) | Type::Stream(ty) => holds_a_time(ty),
        Type::Map(key, ty) => holds_a_time(key) || holds_a_time(ty),
        Type::Tuple(types) => types.iter().any(holds_a_time),
        _ => false,
    }
}
