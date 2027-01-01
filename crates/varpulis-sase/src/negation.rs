//! Temporal negation support (NEG-01)

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::Event;

use super::and_op::NegationInfo;
use super::event_parts::{rest_holds, EventParts};
use super::types::{Predicate, SharedEvent};
use crate::clock::Timestamp;
use crate::ExprEvaluator;

/// Constraint for temporal negation that must be confirmed via timeout.
///
/// Non-exhaustive: the engine builds it from the negated step
/// (`until_next` was added for a step in the middle of a pattern), so code
/// outside this crate reads it and does not construct it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NegationConstraint {
    /// Event type that must NOT occur
    pub forbidden_type: String,
    /// Optional predicate for the forbidden event
    pub predicate: Option<Predicate>,
    /// Deadline after which negation is confirmed (processing time)
    pub deadline: Option<Timestamp>,
    /// Deadline in event-time (for watermark-based timeout)
    pub event_time_deadline: Option<DateTime<Utc>>,
    /// NFA state to transition to once negation is confirmed
    pub next_state: usize,
    /// The negated step has another step after it (`A -> NOT B -> C`): the
    /// constraint holds until the run takes that step, and no deadline
    /// confirms it. A trailing negated step (`A -> NOT B`) is the opposite:
    /// its deadline passing is what completes the match.
    pub until_next: bool,
    /// [`super::and_op::NegationInfo::asks_each`].
    pub(crate) asks_each: bool,
    /// [`super::and_op::NegationInfo::ends_the_closure`].
    pub(crate) ends_the_closure: bool,
}

impl NegationInfo {
    /// Whether the negated step forbids `event` to a run that holds `captured`, the
    /// parts of its condition that read the event alone being those the engine read
    /// once for the event (`EventParts`).
    pub(crate) fn forbids(
        &self,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        *event.event_type == self.forbidden_type
            && condition_holds(
                self.predicate.as_ref(),
                self.continue_state,
                event,
                captured,
                evaluator,
                parts,
            )
    }
}

/// Whether the condition `whole` of the negated step that confirms a run to `next`,
/// if it has one, holds for an event of the type that it forbids.
fn condition_holds(
    whole: Option<&Predicate>,
    next: usize,
    event: &Event,
    captured: &FxHashMap<String, SharedEvent>,
    evaluator: Option<&dyn ExprEvaluator>,
    parts: &EventParts,
) -> bool {
    whole.is_none()
        || rest_holds(
            parts.absence(next, whole, event, evaluator, true),
            event,
            captured,
            evaluator,
        )
}

impl NegationConstraint {
    /// Whether the event is one the constraint forbids
    /// ([`NegationInfo::forbids`]).
    pub(crate) fn violated_in(
        &self,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        *event.event_type == self.forbidden_type
            && condition_holds(
                self.predicate.as_ref(),
                self.next_state,
                event,
                captured,
                evaluator,
                parts,
            )
    }

    /// Check if this negation constraint is confirmed (deadline passed without violation)
    pub fn is_confirmed_processing_time(&self) -> bool {
        self.deadline.is_some_and(|d| Timestamp::now() > d)
    }

    /// Check if this negation constraint is confirmed via watermark
    pub fn is_confirmed_event_time(&self, watermark: DateTime<Utc>) -> bool {
        self.event_time_deadline.is_some_and(|d| watermark > d)
    }
}
