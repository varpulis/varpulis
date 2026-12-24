//! The operations of which a side is a field that the program declares
//! `timestamp` or `duration`.
//!
//! Such a field stays as it comes: a text goes out as that text, and a function
//! reads it as one. An operator beside it reads what is declared
//! ([`crate::beside`]). The checks find which operations have such a side, as
//! only they know which event a name reads, and the program is then written so
//! ([`Expr::OfTimes`]) for the engine.

use std::collections::HashMap;

use crate::ast::{Expr, Program, Stmt, StreamOp};
use crate::beside::Time;

/// The operations found, by where their left side is.
#[derive(Default)]
pub(super) struct Found(HashMap<usize, [Option<Time>; 2]>);

/// Where `left`, the left side of an operation, is. It stays there when the
/// operation moves.
fn place(left: &Expr) -> usize {
    std::ptr::from_ref(left) as usize
}

impl Found {
    /// Keep that the sides of the operation that has `left` are `declared` so.
    pub(super) fn keep(&mut self, left: &Expr, declared: [Option<Time>; 2]) {
        self.0.insert(place(left), declared);
    }

    /// Write each operation kept as one on times. The keys of a join are values, and
    /// are compared as such: its `.on()` keeps its operations.
    pub(super) fn write(&mut self, program: &mut Program) {
        if self.0.is_empty() {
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
            let Expr::Binary { left, .. } = &*e else {
                return;
            };
            if let Some(declared) = self.0.get(&place(left)) {
                let declared = *declared;
                let operation = Box::new(std::mem::replace(e, Expr::Null));
                *e = Expr::OfTimes {
                    operation,
                    declared,
                };
                written += 1;
            }
        });
        debug_assert_eq!(written, self.0.len(), "one kept is one of the program");
    }

    fn forget(&mut self, e: &Expr) {
        if let Expr::Binary { left, .. } = e {
            self.0.remove(&place(left));
        }
        e.each_child(&mut |child| self.forget(child));
    }
}
