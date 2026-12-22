//! What a match is made of: the events its steps took, each step under its
//! name.
//!
//! A match has fields, those the pages name, and they go out with it. What a
//! program reads of a step beyond them, `count(b)` or `first(b).x`, is read
//! from the events of the step, which the match shares with whatever else
//! holds them. They stay in the engine: an output has the fields alone.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use smallvec::SmallVec;

use crate::event::{Event, SharedEvent};
use crate::Value;

/// A step of a match, by its name, and the events it took.
#[doc(hidden)]
#[derive(Clone)]
pub struct Part {
    name: Arc<str>,
    count: usize,
    /// All of its events in their order, or the first and the last of them
    /// where the program reads no other.
    held: SmallVec<[SharedEvent; 2]>,
}

impl Part {
    /// The step `name`, which took no event yet.
    pub fn new(name: Arc<str>) -> Self {
        Self {
            name,
            count: 0,
            held: SmallVec::new(),
        }
    }

    /// The step `name` as a snapshot holds it: it took `count` events, and
    /// `held` are those of them it holds.
    pub fn restored(name: Arc<str>, count: usize, held: Vec<SharedEvent>) -> Self {
        Self {
            name,
            count,
            held: held.into(),
        }
    }

    /// The step took `event`, after those it has. `whole`: all its events
    /// are read, and held; otherwise the first and the last.
    pub fn take(&mut self, event: SharedEvent, whole: bool) {
        self.count += 1;
        match &mut self.held[..] {
            [_, last] if !whole => *last = event,
            _ => self.held.push(event),
        }
    }

    /// The step's name.
    pub const fn name(&self) -> &Arc<str> {
        &self.name
    }

    /// How many events it took.
    pub const fn count(&self) -> usize {
        self.count
    }

    /// The first event it took.
    pub fn first(&self) -> Option<&SharedEvent> {
        self.held.first()
    }

    /// The last event it took.
    pub fn last(&self) -> Option<&SharedEvent> {
        self.held.last()
    }

    /// Its events in their order: all of them, or the first and the last
    /// when it took more and the program reads no other ([`Self::count`]
    /// tells).
    pub fn held(&self) -> &[SharedEvent] {
        &self.held
    }

    /// All its events, `None` when it holds the first and the last alone.
    pub fn all(&self) -> Option<&[SharedEvent]> {
        (self.held.len() == self.count).then_some(&self.held)
    }
}

/// Its name and how many events it took.
impl fmt::Debug for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.count)
    }
}

impl Event {
    /// The steps of the match this event is, in the pattern's order, one
    /// that took no event among them. None on any other event.
    #[doc(hidden)]
    pub fn parts(&self) -> &[Part] {
        self.parts.as_deref().map_or(&[], Vec::as_slice)
    }

    /// The step `name` of the match this event is.
    #[doc(hidden)]
    pub fn part(&self, name: &str) -> Option<&Part> {
        self.parts().iter().find(|part| *part.name == *name)
    }

    /// The match whose steps are `parts`.
    #[doc(hidden)]
    pub fn made_of(mut self, parts: Vec<Part>) -> Self {
        self.parts = (!parts.is_empty()).then(|| Arc::new(parts));
        self
    }

    /// The event with its fields alone, as it leaves the engine.
    #[doc(hidden)]
    pub fn drop_parts(&mut self) {
        self.parts = None;
    }

    /// What `name.member` reads, where the program binds no `name`:
    ///
    /// - of a step of a match, `LEN` is how many events it took, and any
    ///   other name what the last of them answers for it ([`Event::read`]);
    /// - else the field `name.member`;
    /// - else, on an event of the type `name`, what the event answers for
    ///   `member`;
    /// - else the entry `member` of the map in the field `name`.
    ///
    /// The name found first decides: a step whose last event has no such
    /// field has no value, whatever other field looks like it.
    #[doc(hidden)]
    pub fn member(&self, name: &str, member: &str) -> Option<Cow<'_, Value>> {
        self.member_with(name, member, |ty| Some(Value::str(ty)))
    }

    /// [`Self::member`], the text of an event's type built by `text`
    /// ([`Event::read_with`]).
    #[doc(hidden)]
    pub fn member_with(
        &self,
        name: &str,
        member: &str,
        text: impl FnOnce(&str) -> Option<Value>,
    ) -> Option<Cow<'_, Value>> {
        if let Some(part) = self.part(name) {
            if member == "LEN" {
                return Some(Cow::Owned(Value::Int(part.count as i64)));
            }
            return part.last()?.read_with(member, text);
        }
        if let Some(value) = self.get(&[name, ".", member].concat()) {
            return Some(Cow::Borrowed(value));
        }
        if *name == *self.event_type {
            return self.read_with(member, text);
        }
        match self.get(name)? {
            Value::Map(entries) => entries.get(member).map(Cow::Borrowed),
            _ => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use chrono::DateTime;

    use super::*;
    use crate::value::FxIndexMap;

    fn event(ty: &str, ms: i64, v: i64) -> SharedEvent {
        let at = DateTime::from_timestamp_millis(ms).unwrap();
        Arc::new(Event::new_at(ty, at).with_field("v", v))
    }

    fn step(name: &str, events: &[SharedEvent], whole: bool) -> Part {
        let mut part = Part::new(name.into());
        for event in events {
            part.take(Arc::clone(event), whole);
        }
        part
    }

    /// A step holds all its events where they are read, and otherwise its
    /// first and its last, however many it took.
    #[test]
    fn a_step_holds_what_is_read_of_it() {
        let events: Vec<SharedEvent> = (0..4).map(|n| event("B", n, n)).collect();
        for taken in 0..=events.len() {
            let taken = &events[..taken];
            let [ends, whole] = [false, true].map(|whole| step("b", taken, whole));
            for part in [&ends, &whole] {
                assert_eq!(part.count(), taken.len());
                assert!(part.first().map(Arc::as_ptr) == taken.first().map(Arc::as_ptr));
                assert!(part.last().map(Arc::as_ptr) == taken.last().map(Arc::as_ptr));
            }
            assert_eq!(whole.all().map(<[_]>::len), Some(taken.len()));
            assert_eq!(ends.all().is_some(), taken.len() < 3);
        }
    }

    /// The first of the four that has the name decides.
    #[test]
    fn a_member_is_read_where_its_name_leads() {
        let mut inside = FxIndexMap::default();
        inside.insert("v".into(), Value::Int(5));
        inside.insert("w".into(), Value::Int(6));
        let matched = Event::new_at("M", DateTime::from_timestamp_millis(9_000).unwrap())
            .with_field("v", 1i64)
            .with_field("b_w", 2i64)
            .with_field("o.v", 3i64)
            .with_field("b", Value::map(inside.clone()))
            .with_field("o", Value::map(inside.clone()))
            .with_field("M", Value::map(inside))
            .made_of(vec![
                step("a", &[event("A", 1_000, 7)], false),
                step("b", &[event("B", 2_000, 8), event("B", 3_000, 9)], false),
                step("c", &[], false),
            ]);
        let read = |name: &str, member: &str| matched.member(name, member).map(Cow::into_owned);
        for (name, member, value) in [
            ("a", "v", Some(Value::Int(7))),
            ("b", "v", Some(Value::Int(9))),
            ("b", "LEN", Some(Value::Int(2))),
            ("b", "timestamp", Some(Value::Int(3_000))),
            ("b", "event_type", Some(Value::str("B"))),
            // Neither the field `b_w` nor the map `b`: the step has the name.
            ("b", "w", None),
            ("c", "LEN", Some(Value::Int(0))),
            ("c", "v", None),
            ("c", "timestamp", None),
            ("o", "v", Some(Value::Int(3))),
            ("o", "w", Some(Value::Int(6))),
            ("o", "LEN", None),
            ("M", "v", Some(Value::Int(1))),
            ("M", "w", None),
            ("M", "timestamp", Some(Value::Int(9_000))),
            ("v", "v", None),
            ("x", "v", None),
        ] {
            assert_eq!(read(name, member), value, "{name}.{member}");
        }
    }

    /// The parts of a match go with a copy of it, and an output leaves them.
    #[test]
    fn a_copy_shares_the_parts_and_an_output_has_none() {
        let matched = Event::new("M").made_of(vec![step("a", &[event("A", 1, 7)], false)]);
        let mut copy = matched.clone();
        assert_eq!(copy.parts().len(), 1);
        copy.drop_parts();
        assert!(copy.parts().is_empty() && copy.part("a").is_none());
        assert_eq!(matched.member("a", "v").as_deref(), Some(&Value::Int(7)));
        assert!(Event::new("M").made_of(Vec::new()).parts.is_none());
        assert_eq!(format!("{:?}", matched.parts()), "[a: 1]");
    }
}
