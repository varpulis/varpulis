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

/// The names of a program that are no field of the event at hand.
#[derive(Default)]
pub(super) struct Alone {
    read: HashMap<usize, Read>,
    /// Those in the braces of a text, by the place of the text: where each
    /// ends.
    texts: HashMap<usize, Vec<usize>>,
}

/// What follows a name in the braces of a text where the name is an event:
/// `{o}` is loaded as `{o\0}`.
#[doc(hidden)]
pub const IN_A_TEXT: char = '\0';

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
    /// The event at hand, before a dot: `J.Order` is `Order`.
    Nothing,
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

    /// Whether `name` is kept as an event.
    pub(super) fn is_kept(&self, name: &str) -> bool {
        self.of(name).is_some()
    }

    /// What was kept of `name`, which is forgotten.
    pub(super) fn take(&mut self, name: &str) -> Option<Read> {
        self.read.remove(&place(name))
    }

    /// Keep that the name that ends at `end` in the braces of `text` is an
    /// event.
    pub(super) fn keep_in(&mut self, text: &str, end: usize) {
        let ends = self.texts.entry(place(text)).or_default();
        if !ends.contains(&end) {
            ends.push(end);
        }
    }

    fn of(&self, name: &str) -> Option<Read> {
        self.read.get(&place(name)).copied()
    }

    /// Write the events that `program`, the one the names were read in, reads
    /// by a name alone.
    pub(super) fn write(&self, program: &mut Program) {
        if self.read.is_empty() && self.texts.is_empty() {
            return;
        }
        program.each_expr_mut(&mut |e| self.write_one(e));
        for stmt in &mut program.statements {
            let Stmt::StreamDecl { ops, .. } = &mut stmt.node else {
                continue;
            };
            for op in ops {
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
    }

    fn write_one(&self, e: &mut Expr) {
        if let Expr::Str(text) = e {
            if let Some(ends) = self.texts.get(&place(text)) {
                let mut written = text.to_string();
                let mut ends = ends.clone();
                ends.sort_unstable();
                for end in ends.into_iter().rev() {
                    written.insert(end, IN_A_TEXT);
                }
                *text = written.into();
            }
            return;
        }
        // `J.Order`, where `J` is the match itself.
        if let Expr::Member { expr, member } | Expr::OptionalMember { expr, member } = e {
            if matches!(&**expr, Expr::Ident(of) if self.of(of) == Some(Read::Nothing)) {
                *e = Expr::Ident(std::mem::take(member));
            }
        }
        let (Expr::Ident(name)
        | Expr::Member { member: name, .. }
        | Expr::OptionalMember { member: name, .. }) = &*e
        else {
            return;
        };
        let (Some(read @ (Read::Named | Read::AtHand | Read::NamedOrField)), member) =
            (self.of(name), String::new())
        else {
            return;
        };
        let expr = Box::new(match read {
            Read::AtHand => Expr::Ident(String::new()),
            _ => std::mem::replace(e, Expr::Null),
        });
        *e = if read == Read::NamedOrField {
            Expr::OptionalMember { expr, member }
        } else {
            Expr::Member { expr, member }
        };
    }
}
