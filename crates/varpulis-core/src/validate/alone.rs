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
//! an expression reads by `o.x` finds a whole event as it finds a field. It
//! finds `o["x"]` too, which is written `o.x`.
//!
//! A step that reads its source through a stream `B` judges an event of another
//! type, which the engine finds under no name `B`: `B.x` is written so too, with
//! the event at hand before the name, `.B.` and then `x`.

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
    /// The event that the step of that alias took.
    Taken,
    /// Another event that it names, wherever the event is held.
    Named,
    /// The event at hand.
    AtHand,
    /// The event at hand before a dot, by a name that is not that of its type: `B`
    /// in `B.x`, where a step reads the stream `B` at its source.
    AtHandBy,
}

/// The place of a name of the program. It takes a `String`, which owns its text:
/// no other name of the program is there, and no other mark. A text that two
/// names shared would have one mark for both.
#[allow(clippy::ptr_arg)]
fn place(name: &String) -> usize {
    name.as_ptr() as usize
}

impl Alone {
    /// Keep that `name` is read so.
    pub(super) fn keep(&mut self, name: &String, read: Read) {
        self.read.insert(place(name), read);
    }

    fn of(&self, name: &String) -> Option<Read> {
        self.read.get(&place(name)).copied()
    }

    /// Write the events that `program`, the one the names were read in, reads
    /// by a name alone. Each name kept is one of it: a check that reads a copy of
    /// an expression keeps a name that is not there, and the engine would read a
    /// field for the event.
    pub(super) fn write(&self, program: &mut Program) {
        if self.read.is_empty() {
            return;
        }
        let mut written = 0;
        program.each_expr_mut(&mut |e| written += usize::from(self.write_one(e)));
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
                    written += usize::from(self.write_one(&mut e));
                    *item = SelectItem::Alias(given, e);
                }
            }
        }
        let kept = self.read.len();
        debug_assert_eq!(written, kept, "a name kept is one of the program");
    }

    /// Write `e`, of which what it holds is written. Whether it is a name kept.
    fn write_one(&self, e: &mut Expr) -> bool {
        // `o["x"]` is the field `x` of the event, and `o.x` where the step `o`
        // took it. `o.LEN` is how many events it took.
        if let Expr::Index { expr, index } = e {
            if let (Some(event), Expr::Str(key)) = (an_event(expr), index.literal()) {
                let by_one_name = matches!(&**event, Expr::Ident(_));
                if !is_reserved(key) && (by_one_name || &**key != "LEN") {
                    let is_a_step = matches!(&**event, Expr::Ident(name)
                        if &**key != "LEN" && self.of(name) == Some(Read::Taken));
                    let member = key.to_string();
                    let event = if is_a_step { event } else { expr };
                    let expr = std::mem::replace(event, Box::new(Expr::Null));
                    *e = Expr::Member { expr, member };
                }
            }
            return false;
        }
        let (Expr::Ident(name)
        | Expr::Member { member: name, .. }
        | Expr::OptionalMember { member: name, .. }) = &*e
        else {
            return false;
        };
        let Some(read) = self.of(name) else {
            return false;
        };
        let at_hand = Expr::Ident(String::new());
        let named = match read {
            Read::AtHand => at_hand,
            // `.B`, of which `x` is read as of an event of the type `B`.
            Read::AtHandBy => {
                let Expr::Ident(name) = e else {
                    return false;
                };
                let (expr, member) = (Box::new(at_hand), std::mem::take(name));
                Expr::Member { expr, member }
            }
            Read::Taken | Read::Named => std::mem::replace(e, Expr::Null),
        };
        let (expr, member) = (Box::new(named), String::new());
        *e = Expr::Member { expr, member };
        true
    }
}

/// The name of the event that `e` is, read by it alone, as the engine loads it.
fn an_event(e: &mut Expr) -> Option<&mut Box<Expr>> {
    match e {
        Expr::Member { expr, member } if member.is_empty() => Some(expr),
        _ => None,
    }
}
