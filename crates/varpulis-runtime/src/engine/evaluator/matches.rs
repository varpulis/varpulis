//! What a match pays of its input event's budget (ADR-009).
//!
//! The matches that one event completes, or one deadline, are made one at a
//! time, and what holds each soon lets go of it: a `.where()` refuses it, an
//! `.emit()` makes an event of its own from it, the streams below have read it.
//! So a match pays its bytes for as long as something holds it, and its input
//! event has them back then ([`hold_match`]). The steps it takes do not come
//! back: they bound how many matches one event can give. Nor do the bytes of the
//! names that it gives to the fields of its events, which its input event makes
//! once for all of its matches that have them ([`keep_name`]).
//!
//! What a pattern, a join or a window keeps of it past that, a snapshot writes
//! out in full: it pays its full size, as any event that the engine makes does
//! ([`offer`], [`hold_whole`]), for as long as it is held. What goes out to the
//! host, or waits for the turn of a stream, does not come back
//! ([`keep_whole`]).

use std::sync::Arc;

use varpulis_core::parts::{Held, Part};

use super::super::budget::{self, Cut};
use super::{
    cut_for_input, emitted_size, full_size, named, names_counts, ALLOC, COUNTS, ENTRY, WALK,
};
use crate::event::SharedEvent;
use crate::Event;

/// What the input event pays for a match of `fields` fields at most, made of
/// `parts`, whose steps took `events` events: a step for itself, one for each
/// field and one for each event, and the bytes of its event and of its parts
/// for as long as something holds it. It shares its names ([`keep_name`]) and its
/// values: they are paid for where it goes whole.
///
/// `Err` when too little is left, of steps ([`Cut::Steps`]) or of bytes: the
/// match is not made.
pub(crate) fn hold_match(fields: usize, events: usize, parts: &[Part]) -> Result<Held, Cut> {
    let steps = (fields as u64).saturating_add(events as u64);
    let parts: usize = parts.iter().map(Part::size).sum();
    let bytes = emitted_size(fields).saturating_add(parts as u64);
    budget::lend(steps.saturating_add(1), bytes)
}

/// What a name takes beside its text: the counts of what shares it, its
/// allocation, and its entries in the two tables where the matches after find it
/// again ([`crate::field_names::StepNames`]).
const NAME: u64 = COUNTS + ALLOC + 2 * ENTRY;

/// Pay for a name of `text` bytes that the input event is to make for the fields
/// of its matches, for good: those that come after have it too. `false` when it
/// has too few bytes left: the name is not made.
pub(crate) fn keep_name(text: usize) -> bool {
    budget::keep(NAME.saturating_add(text as u64))
}

/// `event`, which a join has just made of the events it matches, pays as the
/// matches of a pattern do. `None` when its input event has too little left: the
/// result goes no further, and counts in [`super::calls_cut`].
pub(crate) fn hold_joined(event: Event) -> Option<Event> {
    let held = hold_match(event.data.len(), event.parts().len(), event.parts());
    paying(event, held)
}

/// `event`, which an `.aggregate()` has just made of the events of a window,
/// pays the bytes that the result of a join does ([`hold_joined`]), and no
/// step: a window gives a result at most for each of its events, and those
/// brought their steps, or paid for them as the matches that they are. So once
/// the steps have run out, it is given still, its fields without a value.
pub(crate) fn hold_aggregated(event: Event) -> Option<Event> {
    let held = budget::lend(0, emitted_size(event.data.len()));
    paying(event, held)
}

/// `event`, which pays `held`, and for its names beside: they may have been made
/// for it alone.
fn paying(event: Event, held: Result<Held, Cut>) -> Option<Event> {
    let names = event.data.keys().map(|name| name.len() as u64);
    let names = names.fold(names_counts(event.data.len()), u64::saturating_add);
    match held {
        Ok(held) if budget::lend_more(&held, names) => Some(event.paying(held)),
        _ => {
            cut_for_input(1);
            None
        }
    }
}

/// Pay for the whole of `event`, when it is a match, for as long as something
/// holds it: its names and its values written out in full come off the input
/// event's bytes beside its own, as those of an event that an evaluation emits
/// do. Any other event is paid for, or comes from the input.
///
/// To size it takes a step for each element and entry of its lists and maps,
/// and one for each 256 bytes of its texts. `false` when the input event has
/// too few left, or too few bytes: the match counts in [`super::calls_cut`],
/// and goes no further that way.
#[inline]
pub(crate) fn hold_whole(event: &Event) -> bool {
    let Some(held) = event.held().filter(|held| !held.is_whole()) else {
        return true;
    };
    let rest = pay_the_rest(event);
    rest.inspect(|&rest| held.make_whole(rest)).is_some()
}

/// Pay for the whole of `event`, as [`hold_whole`] does, for good: it goes out
/// of the engine, or can be in a snapshot before its input event is done.
#[inline]
pub(crate) fn keep_whole(event: &Event) -> bool {
    let whole = hold_whole(event);
    if let Some(held) = event.held().filter(|_| whole) {
        held.keep();
    }
    whole
}

/// Offer `event` to `read`, a pattern or a join, which may keep it past its
/// input event: a match pays for its whole meanwhile, and as long as it is held
/// when `read` kept it. `None`, and `read` not called, when the input event has
/// too little left for that ([`hold_whole`]).
pub(crate) fn offer<T>(event: SharedEvent, read: impl FnOnce(SharedEvent) -> T) -> Option<T> {
    let Some(held) = event.held().filter(|held| !held.is_whole()) else {
        return Some(read(event));
    };
    let rest = pay_the_rest(&event)?;
    let holders = Arc::strong_count(&event);
    let given = read(Arc::clone(&event));
    if Arc::strong_count(&event) > holders {
        held.make_whole(rest);
    } else {
        budget::give_back(rest);
    }
    Some(given)
}

/// Take what a match pays for its names and its values off the input event's
/// bytes: how much it is, `None` when too little is left, which counts in
/// [`super::calls_cut`].
fn pay_the_rest(event: &Event) -> Option<u64> {
    let own = names_counts(event.data.len()).saturating_add(event.event_type.len() as u64);
    let pay = &mut |items: usize, text: usize| match items + text / WALK {
        0 => true,
        steps => budget::spend(steps as u64),
    };
    let fields = event.data.iter().map(named);
    match full_size(fields, own, usize::MAX, budget::input_bytes(), pay) {
        Ok(bytes) if budget::keep(bytes) => Some(bytes),
        _ => {
            cut_for_input(1);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use varpulis_core::Value;

    use super::super::calls_cut;
    use super::*;
    use crate::engine::budget::Inputs;
    use crate::EvalBudget;

    const BUDGET: EvalBudget = EvalBudget::new(1_000, 10_000);

    /// What `run` takes of an input event's budget, steps and bytes, and how
    /// many cuts it counts.
    fn taken(run: impl FnOnce()) -> (u64, u64, u64) {
        let mut inputs = Inputs::new(BUDGET, 1);
        let input = inputs.add();
        let cuts = calls_cut();
        {
            let _input = inputs.lend(input);
            run();
        }
        let (steps, bytes) = inputs.left(input).left();
        let cuts = calls_cut() - cuts;
        (BUDGET.steps() - steps, BUDGET.bytes() - bytes, cuts)
    }

    /// A match of an event of a text of `text` bytes, and what it pays before
    /// it is whole.
    fn matched(text: usize) -> (SharedEvent, u64) {
        let event = Event::new("M").with_field("s", Value::from("x".repeat(text)));
        let held = hold_match(1, 2, &[]).unwrap();
        let bytes = held.bytes();
        assert_eq!(bytes, emitted_size(1));
        (Arc::new(event.paying(held)), bytes)
    }

    /// The names of the match, `M` and `s`, and its text, each a string of its
    /// own.
    const fn rest(text: u64) -> u64 {
        2 * 17 + 16 + text
    }

    #[test]
    fn a_match_pays_for_as_long_as_something_holds_it() {
        assert_eq!(taken(|| drop(matched(600))), (4, 0, 0));
        // Whole, it pays for its names and its text once, and has all back.
        let whole = || {
            let (event, own) = matched(600);
            let before = budget::input_bytes();
            assert!(hold_whole(&event) && hold_whole(&event));
            assert_eq!(before - budget::input_bytes(), rest(600));
            assert_eq!(event.held().unwrap().bytes(), own + rest(600));
        };
        assert_eq!(taken(whole), (6, 0, 0));
        // For good, nothing comes back.
        let kept = || assert!(keep_whole(&matched(600).0));
        assert_eq!(taken(kept), (6, emitted_size(1) + rest(600), 0));
        // Nor does anything to another input event.
        let mut held = None;
        let hold = || held = Some(matched(600).0);
        assert_eq!(taken(hold), (4, emitted_size(1), 0));
        assert_eq!(taken(|| drop(held.take())), (0, 0, 0));
    }

    #[test]
    fn a_match_offered_pays_for_its_whole_when_it_is_kept() {
        let mut runs = Vec::new();
        let read = |keeps: bool, runs: &mut Vec<SharedEvent>| {
            let (event, _) = matched(600);
            let read = |event| {
                assert!(budget::input_bytes() < BUDGET.bytes() - rest(600));
                if keeps {
                    runs.push(event);
                }
            };
            assert_eq!(offer(event, read), Some(()));
        };
        assert_eq!(taken(|| read(false, &mut runs)), (6, 0, 0));
        let whole = emitted_size(1) + rest(600);
        assert_eq!(taken(|| read(true, &mut runs)), (6, whole, 0));
        // Another reader of the same one pays nothing more.
        let again = || {
            let (event, _) = matched(600);
            for _ in 0..2 {
                offer(Arc::clone(&event), |event| runs.push(event)).unwrap();
            }
        };
        assert_eq!(taken(again), (6, whole, 0));
        // An event that is no match pays nothing.
        let event = Arc::new(Event::new("A"));
        assert_eq!(taken(|| offer(event, drop).unwrap()), (0, 0, 0));
    }

    #[test]
    fn a_match_past_what_is_left_goes_no_further_and_is_counted() {
        let too_long = || {
            let (event, _) = matched(9_900);
            assert!(!hold_whole(&event) && !keep_whole(&event));
            assert!(offer(event, |_| panic!("offered")).is_none());
        };
        assert_eq!(taken(too_long).1, 0);
        assert_eq!(taken(too_long).2, 3);
        let too_many = || {
            assert_eq!(hold_match(1_000, 0, &[]).unwrap_err(), Cut::Steps);
            assert_eq!(hold_match(200, 0, &[]).unwrap_err(), Cut::Bytes);
        };
        assert_eq!(taken(too_many), (201, 0, 0));
        let long = |n| Event::new("J").with_field("x".repeat(n), 1);
        let joined = || {
            assert!(hold_joined(long(9_900)).is_none());
            assert!(hold_joined(long(100)).is_some());
        };
        assert_eq!(taken(joined), (4, 0, 1));
        // What an aggregate gives takes its bytes, and none of the steps: there
        // are none left.
        let aggregated = || {
            assert!(budget::spend(BUDGET.steps()));
            assert!(hold_joined(long(100)).is_none());
            assert!(hold_aggregated(long(100)).is_some());
            assert!(hold_aggregated(long(9_900)).is_none());
        };
        assert_eq!(taken(aggregated), (1_000, 0, 2));
    }
}
