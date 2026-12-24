//! The operations of which a side is a field that the program declares
//! `timestamp` or `duration`, and the trends of such a field.
//!
//! Such a field stays as it comes: a text goes out as that text, and a function
//! reads it as one. An operator beside it, `contains` among them, reads what is
//! declared ([`crate::beside`]). The checks find which operations have such a side,
//! as only they know which event a name reads, and the program is then written so
//! ([`Expr::OfTimes`]) for the engine.

use std::collections::HashMap;

use crate::ast::{Expr, MonotonicOp, Program, Stmt, StreamOp};
use crate::beside::Time;

/// What was found.
#[derive(Default)]
pub(super) struct Found {
    /// The operations, by where their left side is.
    operations: HashMap<usize, [Option<Time>; 2]>,
    /// The trends, by where the name of their field is.
    trends: HashMap<usize, Time>,
}

/// The left side of an operation: of a `contains`, the value that it looks for.
fn left_of(operation: &Expr) -> Option<&Expr> {
    match operation {
        Expr::Binary { left, .. } => Some(left),
        operation => operation.searched().map(|(value, _)| value),
    }
}

/// Where `left`, the left side of an operation, is. It stays there when the
/// operation moves.
fn place(left: &Expr) -> usize {
    std::ptr::from_ref(left) as usize
}

/// Where the name of the field of `trend` is. It stays there when the trend moves.
fn place_of(trend: &MonotonicOp) -> usize {
    trend.field().as_ptr() as usize
}

impl Found {
    /// Keep that the sides of the operation that has `left` are `declared` so.
    pub(super) fn keep(&mut self, left: &Expr, declared: [Option<Time>; 2]) {
        self.operations.insert(place(left), declared);
    }

    /// Keep that the field of `trend`, `.increasing(x)`, is `declared` so.
    pub(super) fn keep_trend(&mut self, trend: &MonotonicOp, declared: Time) {
        self.trends.insert(place_of(trend), declared);
    }

    /// Write each operation and each trend kept as one on times.
    pub(super) fn write(&mut self, program: &mut Program) {
        self.write_operations(program);
        self.write_trends(program);
    }

    /// The keys of a join are values, and are compared as such: its `.on()` keeps
    /// its operations.
    fn write_operations(&mut self, program: &mut Program) {
        if self.operations.is_empty() {
            return;
        }
        for stmt in &program.statements {
            let Stmt::StreamDecl { ops, .. } = &stmt.node else {
                continue;
            };
            for op in ops {
                if let StreamOp::On(condition) = op {
                    self.forget(condition);
                }
            }
        }
        let mut written = 0;
        program.each_expr_mut(&mut |e| {
            // The operation of one that a check before this one wrote, seen first.
            if let Expr::OfTimes { operation, .. } = e {
                if matches!(**operation, Expr::OfTimes { .. }) {
                    *e = std::mem::replace(&mut **operation, Expr::Null);
                }
            }
            let Some(left) = left_of(e) else {
                return;
            };
            if let Some(declared) = self.operations.get(&place(left)) {
                let declared = *declared;
                let operation = Box::new(std::mem::replace(e, Expr::Null));
                *e = Expr::OfTimes {
                    operation,
                    declared,
                };
                written += 1;
            }
        });
        let kept = self.operations.len();
        debug_assert_eq!(written, kept, "one kept is one of the program");
    }

    fn write_trends(&self, program: &mut Program) {
        if self.trends.is_empty() {
            return;
        }
        let mut written = 0;
        let mut write = |trend: &mut MonotonicOp| {
            if let Some(declared) = self.trends.get(&place_of(trend)) {
                *trend = MonotonicOp::OfTimes {
                    field: trend.field().to_string(),
                    rises: trend.rises(),
                    declared: *declared,
                };
                written += 1;
            }
        };
        for stmt in &mut program.statements {
            match &mut stmt.node {
                Stmt::StreamDecl { ops, .. } => {
                    for op in ops {
                        if let StreamOp::FollowedBy(step) = op {
                            step.monotonic.iter_mut().for_each(&mut write);
                        }
                    }
                }
                Stmt::PatternDecl { expr, .. } => {
                    let items = expr.items_mut().into_iter();
                    items.for_each(|item| item.monotonic.iter_mut().for_each(&mut write));
                }
                _ => {}
            }
        }
        let kept = self.trends.len();
        debug_assert_eq!(written, kept, "one kept is one of the program");
    }

    fn forget(&mut self, e: &Expr) {
        if let Some(left) = left_of(e) {
            self.operations.remove(&place(left));
        }
        e.each_child(&mut |child| self.forget(child));
    }
}
