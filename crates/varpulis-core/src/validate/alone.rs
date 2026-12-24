//! What a program reads by a name alone, `o` in `is_valid(o)`: a field of the
//! event at hand, or the event that the name stands for, the one that the
//! step `o` took.
//!
//! The walk of the checks ([`super::given`]) sees each name where it stands,
//! with what is known there of the event it is read on, and says which of the
//! two it is. [`Alone`] keeps that by the place of the name in memory, and
//! writes the program for the engine with each name that is an event written
//! as one, `o.` with no name after the dot, which no program can write. So
//! the checks and the engine go by one rule, and all that looks for the steps
//! an expression reads by `o.x` finds a whole event as it finds a field.

use std::collections::HashMap;

use crate::ast::{Expr, Program, SelectItem, Stmt, StreamOp};
use crate::event_time::is_reserved;

/// The names of a program that are no field of the event at hand.
#[derive(Default)]
pub(super) struct Alone {
    read: HashMap<usize, Read>,
}

/// What such a name is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Read {
    /// The event that it names, wherever the event is held.
    Named,
    /// The event at hand.
    AtHand,
    /// In the body of a function, the event for some of the events that it is
    /// called for, and a field of the others.
    NamedOrField,
}

/// The place of a name of the program: its text is nowhere else.
fn place(name: &str) -> usize {
    name.as_ptr() as usize
}

impl Alone {
    /// Keep that `name` is read so.
    pub(super) fn keep(&mut self, name: &str, read: Read) {
        self.read.insert(place(name), read);
    }

    fn of(&self, name: &str) -> Option<Read> {
        self.read.get(&place(name)).copied()
    }

    /// Write the events that `program`, the one the names were read in, reads
    /// by a name alone.
    pub(super) fn write(&self, program: &mut Program) {
        if self.read.is_empty() {
            return;
        }
        program.each_expr_mut(&mut |e| self.write_one(e));
        let streams = program.statements.iter_mut();
        let ops = streams.filter_map(|stmt| match &mut stmt.node {
            Stmt::StreamDecl { ops, .. } => Some(ops),
            _ => None,
        });
        // `.select(o)` names its field by its place, and holds no expression.
        for op in ops.flatten() {
            let StreamOp::Select(items) = op else {
                continue;
            };
            for item in items {
                let SelectItem::Field(name) = item else {
                    continue;
                };
                if self.of(name).is_some() {
                    let given = name.clone();
                    let mut e = Expr::Ident(std::mem::take(name));
                    self.write_one(&mut e);
                    *item = SelectItem::Alias(given, e);
                }
            }
        }
    }

    /// Write `e`, of which what it holds is written.
    fn write_one(&self, e: &mut Expr) {
        // `o["x"]` is the field `x` of the event.
        if let Expr::Index { expr, index } = e {
            if let (true, Expr::Str(key)) = (is_an_event(expr), &**index) {
                if !is_reserved(key) {
                    let member = key.to_string();
                    let expr = std::mem::replace(expr, Box::new(Expr::Null));
                    *e = Expr::Member { expr, member };
                }
            }
            return;
        }
        let (Expr::Ident(name)
        | Expr::Member { member: name, .. }
        | Expr::OptionalMember { member: name, .. }) = &*e
        else {
            return;
        };
        let Some(read) = self.of(name) else {
            return;
        };
        let named = match read {
            Read::AtHand => Expr::Ident(String::new()),
            Read::Named | Read::NamedOrField => std::mem::replace(e, Expr::Null),
        };
        let (expr, member) = (Box::new(named), String::new());
        *e = if read == Read::NamedOrField {
            Expr::OptionalMember { expr, member }
        } else {
            Expr::Member { expr, member }
        };
    }
}

/// Whether `e` is an event, read by its name alone, as the engine loads it.
fn is_an_event(e: &Expr) -> bool {
    matches!(e, Expr::Member { member, .. } if member.is_empty())
}
