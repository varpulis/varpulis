//! The walks through a value that the engine makes outside an expression.
//!
//! A comparison of two values, or the hash of one, goes through a list, a
//! map or a long text to its end, and a value that many hold is walked again
//! for each of them. Each walk here takes what it takes in an expression, a
//! step for each element it meets and for each 256 bytes of text, off an
//! evaluation of its own: off the input event's steps, then. Cut, it says
//! so, and what it was for has no value. A value that takes no walk
//! ([`Value::is_walked`]) asks for nothing.

use std::hash::{Hash, Hasher};

use rustc_hash::FxHashSet;
use varpulis_core::ast::BinOp;
use varpulis_core::PartitionKey;

use super::*;
use crate::aggregation::NO_VALUE;

/// `left op right`, a comparison that a sequence's step makes. `None` when it
/// was cut, which counts when `counted`.
#[cold]
pub(super) fn compare(left: &Value, right: &Value, op: CompareOp, counted: bool) -> Option<bool> {
    let op = match op {
        CompareOp::Eq => BinOp::Eq,
        CompareOp::NotEq => BinOp::NotEq,
        CompareOp::Lt => BinOp::Lt,
        CompareOp::Le => BinOp::Le,
        CompareOp::Gt => BinOp::Gt,
        CompareOp::Ge => BinOp::Ge,
    };
    let holds = || evaluation(None, || binary(op, left, right)?.as_bool());
    if counted {
        holds()
    } else {
        uncounted(holds)
    }
}

/// Pay for the walk that hashes `key`: whether it could be.
#[cold]
pub(super) fn hashes(key: &Value) -> bool {
    evaluation(None, || pay_hashed(key)).is_some()
}

/// The key that `event` has for `.partition_by(<field>)`, or for a join's
/// `.on()`. `None` when it has none there, and when the walk that hashes it is
/// cut.
#[inline]
pub(crate) fn key_of(event: &Event, field: &str) -> Option<PartitionKey> {
    PartitionKey::read_paid(event, field, hashes)
}

/// How many distinct values are among `values`, those of one field of `events`
/// events, as `==` compares them and without the nulls: how many hashes they
/// have.
///
/// From the first one that takes a walk, one evaluation hashes what is left,
/// with the steps that the matcher of a `.pattern()` has over as many events.
/// Cut, the count has no value.
pub(crate) fn count_distinct<'v>(values: impl Iterator<Item = &'v Value>, events: usize) -> Value {
    let mut values = values.filter(|value| !matches!(value, Value::Null));
    let mut hashes = FxHashSet::default();
    let mut file = |value: &Value| {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        hashes.insert(hasher.finish());
    };
    while let Some(value) = values.next() {
        if value.is_walked() {
            let _with = budget::enter_with(events);
            let mut left = std::iter::once(value).chain(&mut values);
            let filed = evaluation(None, || {
                left.try_for_each(|value| {
                    pay_hashed(value)?;
                    file(value);
                    Some(())
                })
            });
            if filed.is_none() {
                return NO_VALUE;
            }
            break;
        }
        file(value);
    }
    Value::Int(hashes.len() as i64)
}
