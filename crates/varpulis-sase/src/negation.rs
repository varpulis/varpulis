//! Temporal negation support (NEG-01)

use chrono::{DateTime, Utc};
use rustc_hash::FxHashMap;
use varpulis_core::Event;

use super::event_parts::{rest_holds, EventParts};
use super::predicate::takes;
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
}

impl NegationConstraint {
    /// Check if this constraint is violated by the given event
    pub fn is_violated_by(
        &self,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
        evaluator: Option<&dyn ExprEvaluator>,
    ) -> bool {
        if *event.event_type != self.forbidden_type {
            return false;
        }
        // If there's a predicate, check it; one that cannot judge the event
        // counts it (`SaseEngine::total_events_without_value`).
        match &self.predicate {
            Some(pred) => takes(pred, event, captured, evaluator),
            None => true, // No predicate means any event of this type violates
        }
    }

    /// [`Self::is_violated_by`], the parts of the forbidden event's
    /// condition that read the event alone being those the engine read once
    /// for the event (`EventParts`).
    pub(crate) fn violated_in(
        &self,
        event: &Event,
        captured: &FxHashMap<String, SharedEvent>,
        evaluator: Option<&dyn ExprEvaluator>,
        parts: &EventParts,
    ) -> bool {
        if *event.event_type != self.forbidden_type {
            return false;
        }
        match &self.predicate {
            Some(whole) => rest_holds(
                parts.absence(self.next_state, Some(whole), event, evaluator, true),
                event,
                captured,
                evaluator,
            ),
            None => true,
        }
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
