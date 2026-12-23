//! The conditions of a stream that only filters, read by the steps that read
//! its source through it (`varpulis_core::validate::filters`).
//!
//! Such a step takes an event where the stream lets it through. Most of its
//! conditions read the fields of the event, which are the same for both. Two
//! things are the stream's own, and stay with the condition that may read
//! them, as a call that no program can write:
//!
//! - what the body of a function it calls may read: the alias of the
//!   stream's source, and the type of the events that source gives, which for
//!   a stream is its name ([`read_by`]);
//! - whether the event came too late for its `.allowed_lateness()`, which the
//!   dispatch judges before any stream reads the event ([`in_time_for`],
//!   [`Late`]).

use std::cell::RefCell;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_core::ast::{Arg, Expr};
use varpulis_core::{Event, Value};

use super::{eval_expr_with_functions, NO_BINDINGS};
use crate::engine::types::UserFunction;
use crate::sequence::SequenceContext;

/// The names of the two calls: no identifier VPL can spell.
const READ_BY: &str = "#read_by";
const IN_TIME: &str = "#in_time_for";

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        func: Box::new(Expr::Ident(name.to_string())),
        args: args.into_iter().map(Arg::Positional).collect(),
    }
}

/// `condition`, of a stream whose source has the `alias` and gives events of
/// the type `event_type`; an empty text for none, and for a type that is the
/// one of the event the step takes.
pub(in crate::engine) fn read_by(alias: &str, event_type: &str, condition: Expr) -> Expr {
    let text = |text: &str| Expr::Str(text.to_string());
    call(READ_BY, vec![text(alias), text(event_type), condition])
}

/// Whether the event at hand came in time for `stream`.
pub(in crate::engine) fn in_time_for(stream: &str) -> Expr {
    call(IN_TIME, vec![Expr::Str(stream.to_string())])
}

thread_local! {
    /// The streams that drop the event at hand for coming too late.
    static LATE_FOR: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// While it lives, the event at hand comes too late for some streams.
pub(in crate::engine) struct Late;

impl Late {
    /// Too late for `streams`.
    pub(in crate::engine) fn new(streams: &[String]) -> Self {
        LATE_FOR.with_borrow_mut(|late| late.extend_from_slice(streams));
        Self
    }
}

impl Drop for Late {
    fn drop(&mut self) {
        LATE_FOR.with_borrow_mut(Vec::clear);
    }
}

/// The value of a condition that a step takes from a stream, for `event`, as
/// the stream reads it.
pub(super) fn value(
    condition: &Expr,
    event: &Event,
    functions: &FxHashMap<String, UserFunction>,
) -> Option<Value> {
    let eval = |condition: &Expr, event: &Event, ctx: &SequenceContext<'_>| {
        NO_BINDINGS.with(|none| eval_expr_with_functions(condition, event, ctx, functions, none))
    };
    let kept = match condition {
        Expr::Call { func, args } => match func.as_ref() {
            Expr::Ident(name) => Some((name.as_str(), args.as_slice())),
            _ => None,
        },
        _ => None,
    };
    match kept {
        Some((IN_TIME, [Arg::Positional(Expr::Str(stream))])) => {
            let late = LATE_FOR.with_borrow(|late| late.contains(stream));
            Some(Value::Bool(!late))
        }
        Some((
            READ_BY,
            [Arg::Positional(Expr::Str(alias)), Arg::Positional(Expr::Str(event_type)), Arg::Positional(condition)],
        )) => {
            let written = |alias: &str| SequenceContext {
                source: Some(alias.into()),
                ..SequenceContext::default()
            };
            let ctx = SequenceContext {
                as_written: (!alias.is_empty()).then(|| Arc::new(written(alias))),
                ..SequenceContext::default()
            };
            if event_type.is_empty() {
                return eval(condition, event, &ctx);
            }
            let mut given = event.clone();
            given.event_type = event_type.as_str().into();
            eval(condition, &given, &ctx)
        }
        _ => eval(condition, event, SequenceContext::empty()),
    }
}
