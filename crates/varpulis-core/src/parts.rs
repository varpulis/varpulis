//! What a match is made of: the events its steps took, each step under its
//! name, or those of a join, each source under its names.
//!
//! A match has fields, those the pages name, and they go out with it. What a
//! program reads of a name beyond them, `count(b)`, `first(b).x` or
//! `Order.timestamp`, is read from its events, which the match shares with
//! whatever else holds them. They stay in the engine: an output has the
//! fields alone.
//!
//! With them, a match has what the engine counts for it as long as something
//! holds it ([`Held`]).

use std::borrow::Cow;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use smallvec::SmallVec;

use crate::event::{Event, SharedEvent};
use crate::Value;

/// What a match is made of, and what it pays for as long as it is there.
#[derive(Debug, Default)]
pub(crate) struct Made {
    parts: Vec<Part>,
    held: Option<Held>,
}

/// The bytes that a match pays as long as something holds it: they come back
/// as the last of its holders lets go of it.
#[doc(hidden)]
#[derive(Debug)]
pub struct Held {
    bytes: AtomicU64,
    /// Whether they are those of the match written out in full.
    whole: AtomicBool,
    /// Whose bytes they are, for `give_back`: the number of an input event.
    of: u64,
    give_back: fn(of: u64, bytes: u64),
}

impl Held {
    /// `bytes`, those of the input event `of`, which `give_back` gives back.
    pub const fn new(bytes: u64, of: u64, give_back: fn(of: u64, bytes: u64)) -> Self {
        Self {
            bytes: AtomicU64::new(bytes),
            whole: AtomicBool::new(false),
            of,
            give_back,
        }
    }

    /// The bytes that come back: none once they are kept.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// It pays `bytes` more.
    pub fn add(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Whether the match has paid for its names and its values too.
    pub fn is_whole(&self) -> bool {
        self.whole.load(Ordering::Relaxed)
    }

    /// It pays `bytes` more, for its names and its values.
    pub fn make_whole(&self, bytes: u64) {
        self.whole.store(true, Ordering::Relaxed);
        self.add(bytes);
    }

    /// Keep them: none comes back.
    pub fn keep(&self) {
        self.bytes.store(0, Ordering::Relaxed);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let bytes = *self.bytes.get_mut();
        if bytes > 0 {
            (self.give_back)(self.of, bytes);
        }
    }
}

/// A step of a sequence's match and the events it took, or a source of a
/// join's and its event.
#[doc(hidden)]
#[derive(Clone)]
pub struct Part {
    name: Arc<str>,
    kind: Kind,
    /// All of its events in their order, or the first and the last of them
    /// where the program reads no other. After them, the last event of a
    /// closure that took more than it counts ([`Self::ends_at`]).
    held: SmallVec<[SharedEvent; 2]>,
}

/// What a name of a match stands for.
#[derive(Clone)]
enum Kind {
    /// The events of a step, which took this many.
    Step(usize),
    /// The event of a source, which has this other name too.
    Source(Option<Arc<str>>),
}

impl Part {
    /// The step `name`, which took no event yet.
    pub fn step(name: Arc<str>) -> Self {
        Self::restored(name, 0, SmallVec::new())
    }

    /// The step `name` as a snapshot holds it: it took `count` events, and
    /// `held` are those of them it holds.
    pub fn restored(name: Arc<str>, count: usize, held: SmallVec<[SharedEvent; 2]>) -> Self {
        let kind = Kind::Step(count);
        Self { name, kind, held }
    }

    /// The source `name` of a join, `second` being the other name it has,
    /// and its event: none on the side that an outer join has none for.
    pub fn source(name: Arc<str>, second: Option<Arc<str>>, event: Option<SharedEvent>) -> Self {
        let kind = Kind::Source(second);
        let held = event.into_iter().collect();
        Self { name, kind, held }
    }

    /// The step took `event`, after those it has. `whole`: all its events
    /// are read, and held; otherwise the first and the last.
    pub fn take(&mut self, event: SharedEvent, whole: bool) {
        if let Kind::Step(count) = &mut self.kind {
            *count += 1;
        }
        match &mut self.held[..] {
            [_, last] if !whole => *last = event,
            _ => self.held.push(event),
        }
    }

    /// The last event the step took is `event`: one of those it counts, or
    /// one it took past them, as a closure does past the events it lists.
    pub fn ends_at(&mut self, event: &SharedEvent) {
        if self.last().is_some_and(|last| Arc::ptr_eq(last, event)) {
            return;
        }
        // The last of those it counts stays where the list is whole.
        if self.all().is_none() {
            self.held.pop();
        }
        self.held.push(Arc::clone(event));
    }

    /// The step's name, or the source's.
    pub const fn name(&self) -> &Arc<str> {
        &self.name
    }

    /// The other name of a source, which its fields are read by too.
    pub const fn second(&self) -> Option<&Arc<str>> {
        match &self.kind {
            Kind::Source(second) => second.as_ref(),
            Kind::Step(_) => None,
        }
    }

    /// How many events a step took: of a closure, how many it lists. A source
    /// of a join has no such number: its name stands for its event, and no
    /// function reads it.
    pub const fn count(&self) -> Option<usize> {
        match self.kind {
            Kind::Step(count) => Some(count),
            Kind::Source(_) => None,
        }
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
    /// tells). Then the last, for a closure that took more than it counts.
    pub fn held(&self) -> &[SharedEvent] {
        &self.held
    }

    /// All the events a step counts, `None` when it holds the first and the
    /// last alone.
    pub fn all(&self) -> Option<&[SharedEvent]> {
        self.held.get(..self.count()?)
    }

    /// The bytes it takes beside its name and its events, which it shares.
    pub fn size(&self) -> usize {
        let list = if self.held.spilled() {
            self.held.capacity()
        } else {
            0
        };
        size_of::<Self>() + list * size_of::<SharedEvent>()
    }

    fn is_named(&self, name: &str) -> bool {
        *self.name == *name || self.second().is_some_and(|second| **second == *name)
    }
}

/// Its names, and how many events it has.
impl fmt::Debug for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(second) = self.second() {
            write!(f, " or {second}")?;
        }
        write!(f, ": {}", self.count().unwrap_or(self.held.len()))
    }
}

impl Event {
    /// The steps of the match this event is, in the pattern's order, or its
    /// sources, one without an event among them. None on any other event.
    #[doc(hidden)]
    pub fn parts(&self) -> &[Part] {
        self.parts.as_deref().map_or(&[], |made| &made.parts)
    }

    /// The step, or the source, that `name` names in the match this event
    /// is; else in the match that a source gave it, the first source that
    /// has one: a join takes the matches of a join below it, or of a
    /// sequence, with their names.
    #[doc(hidden)]
    pub fn part(&self, name: &str) -> Option<&Part> {
        let own = self.own_part(name);
        own.or_else(|| self.of_the_sources().find_map(|event| event.part(name)))
    }

    /// The step that `name` names, and how many events it took, where
    /// [`Self::part`] looks. A source of that name is no step: it is passed
    /// over.
    #[doc(hidden)]
    pub fn step(&self, name: &str) -> Option<(&Part, usize)> {
        let own = self.own_part(name);
        let step = own.and_then(|part| Some((part, part.count()?)));
        step.or_else(|| self.of_the_sources().find_map(|event| event.step(name)))
    }

    /// The step, or the source, that `name` names in this very match.
    #[inline]
    fn own_part(&self, name: &str) -> Option<&Part> {
        self.parts().iter().find(|part| part.is_named(name))
    }

    /// The events of the sources of the join whose match this event is, in
    /// the join's order.
    fn of_the_sources(&self) -> impl Iterator<Item = &SharedEvent> {
        let sources = self.parts().iter().filter(|part| part.count().is_none());
        sources.filter_map(Part::last)
    }

    /// The match whose steps, or sources, are `parts`.
    #[doc(hidden)]
    pub fn made_of(mut self, parts: Vec<Part>) -> Self {
        self.parts = (!parts.is_empty()).then(|| Arc::new(Made { parts, held: None }));
        self
    }

    /// The match, which pays `held` as long as it is there.
    #[doc(hidden)]
    pub fn paying(mut self, held: Held) -> Self {
        let made = self.parts.get_or_insert_default();
        if let Some(made) = Arc::get_mut(made) {
            made.held = Some(held);
        }
        self
    }

    /// What the match pays, when it does.
    #[doc(hidden)]
    pub fn held(&self) -> Option<&Held> {
        self.parts.as_ref()?.held.as_ref()
    }

    /// A copy, which pays nothing by itself: a clone of a match that pays
    /// holds what it pays too.
    #[doc(hidden)]
    pub fn copy(&self) -> Self {
        let copy = self.clone();
        match self.held() {
            Some(_) => copy.made_of(self.parts().to_vec()),
            None => copy,
        }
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
    /// - of a source of a join, what its event answers; without an event, the
    ///   source has its key, `null`, which is a field of the match, and
    ///   nothing else;
    /// - of a step or a source of the matches that a join takes, what the
    ///   first of its sources that gives it a value does, as a bare field is
    ///   that of the first source that carries it;
    /// - else the field `name.member`;
    /// - else, on an event of the type `name`, what the event answers for
    ///   `member`;
    /// - else the entry `member` of the map in the field `name`.
    ///
    /// A step whose last event has no such field has no value, whatever other
    /// field looks like it, and so has a source.
    #[doc(hidden)]
    pub fn member(&self, name: &str, member: &str) -> Option<Cow<'_, Value>> {
        self.member_by::<false>(name, member)
    }

    /// [`member`](Self::member), where `ITS` says that `name` is the event's own
    /// whatever its type: that of a stream which gives it as it came.
    #[doc(hidden)]
    #[inline]
    pub fn member_by<const ITS: bool>(&self, name: &str, member: &str) -> Option<Cow<'_, Value>> {
        let value = self.member_of_a_part(name, member);
        if value.is_some() || self.part(name).is_some() {
            return value;
        }
        if let Some(value) = self.field_of(name, member) {
            return Some(value);
        }
        if ITS || *name == *self.event_type {
            if let Some(value) = self.read(member) {
                return Some(value);
            }
        }
        match self.get(name)? {
            Value::Map(entries) => entries.get(member).map(Cow::Borrowed),
            _ => None,
        }
    }

    /// The event that `name` alone is, read on this one, where it is no field
    /// of it: the last that the step of that name took, the one of that source
    /// of the join, or this one, by its type. None where the step or the
    /// source has no event, and for a name of nothing here.
    ///
    /// The program is written so at its load ([`crate::validate`]): which
    /// names are fields is said there, once.
    #[doc(hidden)]
    pub fn named(&self, name: &str) -> Option<&Self> {
        if let Some(part) = self.part(name) {
            return part.last().map(|event| &**event);
        }
        (name.is_empty() || *name == *self.event_type).then_some(self)
    }

    /// What the step or the source `name` of this match gives for `member`, or
    /// what the first of its sources does, in whose match a step or a source
    /// has the name.
    fn member_of_a_part(&self, name: &str, member: &str) -> Option<Cow<'_, Value>> {
        let Some(part) = self.own_part(name) else {
            let mut matches = self.of_the_sources();
            return matches.find_map(|event| event.member_of_a_part(name, member));
        };
        match (&part.kind, part.last()) {
            (Kind::Step(count), _) if member == "LEN" => {
                Some(Cow::Owned(Value::Int(*count as i64)))
            }
            (_, Some(event)) => event.read(member),
            (Kind::Step(_), None) => None,
            (Kind::Source(_), None) => self.field_of(name, member),
        }
    }

    /// What the names `a`, `b`, `c` of `a.b.c` read of the event, one inside
    /// the other as an expression reads them: one alone as
    /// [`read`](Self::read) does, the first two as [`member`](Self::member)
    /// does, and each after them in the map read so far.
    #[doc(hidden)]
    pub fn path<'n>(&self, mut names: impl Iterator<Item = &'n str>) -> Option<Cow<'_, Value>> {
        let first = names.next()?;
        let Some(member) = names.next() else {
            return self.read(first);
        };
        inside(self.member(first, member)?, names)
    }

    /// What `names` read in the event `of.name`: its field first, and each after
    /// it in the map read so far.
    #[doc(hidden)]
    pub fn path_in<'n>(
        &self,
        [of, name]: [&str; 2],
        mut names: impl Iterator<Item = &'n str>,
    ) -> Option<Cow<'_, Value>> {
        let event = self.named(of)?.named(name)?;
        inside(event.read(names.next()?)?, names)
    }

    /// The field `name.member`.
    #[inline]
    fn field_of(&self, name: &str, member: &str) -> Option<Cow<'_, Value>> {
        self.get(&[name, ".", member].concat()).map(Cow::Borrowed)
    }
}

/// What `names` read in `value`, each in the map that those before it read.
fn inside<'e, 'n>(
    value: Cow<'e, Value>,
    mut names: impl Iterator<Item = &'n str>,
) -> Option<Cow<'e, Value>> {
    names.try_fold(value, |value, name| match value {
        Cow::Borrowed(Value::Map(entries)) => entries.get(name).map(Cow::Borrowed),
        _ => None,
    })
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
        let mut part = Part::step(name.into());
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
                assert_eq!(part.count(), Some(taken.len()));
                assert!(part.first().map(Arc::as_ptr) == taken.first().map(Arc::as_ptr));
                assert!(part.last().map(Arc::as_ptr) == taken.last().map(Arc::as_ptr));
            }
            assert_eq!(whole.all().map(<[_]>::len), Some(taken.len()));
            assert_eq!(ends.all().is_some(), taken.len() < 3);
        }
    }

    /// A closure ends at the last event it took, past those it lists too: its
    /// count and its list are those it lists.
    #[test]
    fn a_step_ends_at_an_event_it_does_not_count() {
        let events: Vec<SharedEvent> = (0..6).map(|n| event("B", n, n)).collect();
        let end = &events[5];
        for listed in 1..=4 {
            for whole in [false, true] {
                let mut part = step("b", &events[..listed], whole);
                // The last of those it counts is its last already.
                part.ends_at(&events[listed - 1]);
                assert_eq!(
                    part.held().len(),
                    if whole { listed } else { listed.min(2) }
                );
                let list = part.all().map(<[_]>::len);
                part.ends_at(end);
                assert_eq!(part.count(), Some(listed));
                assert!(Arc::ptr_eq(part.first().unwrap(), &events[0]));
                assert!(Arc::ptr_eq(part.last().unwrap(), end));
                assert_eq!(part.all().map(<[_]>::len), list, "{listed} {whole}");
                assert_eq!(list, (whole || listed < 3).then_some(listed));
                let restored = Part::restored("b".into(), listed, part.held().into());
                assert_eq!(restored.all().map(<[_]>::len), list);
            }
        }
    }

    /// A step that has the name decides; the type of the event does not.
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
            ("M", "w", Some(Value::Int(6))),
            ("M", "x", None),
            ("M", "timestamp", Some(Value::Int(9_000))),
            ("v", "v", None),
            ("x", "v", None),
        ] {
            assert_eq!(read(name, member), value, "{name}.{member}");
        }
    }

    /// A source of a join is its event, by either name: `LEN` is a field of
    /// it like another. One without an event has the key that the match says
    /// it has.
    #[test]
    fn a_source_of_a_join_is_its_event() {
        let order = Event::new_at("O", DateTime::from_timestamp_millis(5).unwrap())
            .with_field("LEN", 40i64);
        let matched = Event::new("Paid")
            .with_field("Order.v", 1i64)
            .with_field("Payments.k", Value::Null)
            .with_field("Payment.k", Value::Null)
            .with_field("Payment", 7i64)
            .made_of(vec![
                Part::source("Order".into(), None, Some(Arc::new(order))),
                Part::source("Payments".into(), Some("Payment".into()), None),
            ]);
        for (name, member, value) in [
            ("Order", "LEN", Some(Value::Int(40))),
            ("Order", "timestamp", Some(Value::Int(5))),
            ("Order", "event_type", Some(Value::str("O"))),
            // The event has none, and it alone is read.
            ("Order", "v", None),
            ("Payments", "k", Some(Value::Null)),
            ("Payment", "k", Some(Value::Null)),
            ("Payment", "LEN", None),
            ("Payment", "timestamp", None),
        ] {
            let read = matched.member(name, member).map(Cow::into_owned);
            assert_eq!(read, value, "{name}.{member}");
        }
        for part in matched.parts() {
            assert!(part.count().is_none() && part.all().is_none());
        }
        let shown = format!("{:?}", matched.parts());
        assert_eq!(shown, "[Order: 1, Payments or Payment: 0]");
    }

    /// The match that a source gives a join is read by its own names, after
    /// those of the join: the first source that gives the name a value, a
    /// source without an event passed over. The match that a step took has its
    /// names to itself.
    #[test]
    fn the_match_of_a_source_is_read_by_its_own_names() {
        let given = |name: &str, event| Part::source(name.into(), None, Some(event));
        let at = |ty: &str, ms: i64| given(ty, event(ty, ms, ms));
        let matched = |name: &str, parts| Arc::new(Event::new(name).made_of(parts));

        let without_b = Part::source("B".into(), None, None);
        let paid = Event::new("Paid").with_field("B.k", Value::Null);
        let paid = paid.made_of(vec![at("A", 1), without_b]);
        let inner = matched("Inner", vec![given("Paid", Arc::new(paid))]);
        let taken = matched("M", vec![at("D", 5)]);
        let steps = [event("C", 3, 3), event("C", 4, 4)];
        let second_a = Event::clone(&event("A", 2, 2)).with_field("w", 7i64);
        let raised = matched(
            "Raised",
            vec![
                given("A", Arc::new(second_a)),
                step("c", &steps, false),
                step("m", &[taken], false),
                step("B", &[event("B", 8, 8)], false),
            ],
        );
        let matched = Event::new("J").with_field("B.k", 9i64).made_of(vec![
            given("Inner", inner),
            given("Raised", raised),
            at("E", 6),
        ]);
        for (name, member, value) in [
            ("A", "v", Some(Value::Int(1))),
            ("A", "timestamp", Some(Value::Int(1))),
            ("A", "w", Some(Value::Int(7))),
            ("A", "x", None),
            ("B", "k", Some(Value::Null)),
            ("B", "v", Some(Value::Int(8))),
            ("B", "timestamp", Some(Value::Int(8))),
            ("B", "LEN", Some(Value::Int(1))),
            ("c", "v", Some(Value::Int(4))),
            ("c", "LEN", Some(Value::Int(2))),
            ("D", "v", None),
            ("E", "v", Some(Value::Int(6))),
        ] {
            let read = matched.member(name, member).map(Cow::into_owned);
            assert_eq!(read, value, "{name}.{member}");
        }
        // `A` and `B` are sources before the step `B`, and `Raised` none.
        let count = |name: &str| matched.step(name).map(|(_, count)| count);
        assert_eq!(
            ["B", "c", "A", "Raised", "D"].map(count),
            [Some(1), Some(2), None, None, None]
        );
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

    /// What a match pays comes back once, as its last holder lets go of it, and
    /// not when it is kept. A copy pays nothing and holds nothing of it.
    #[test]
    fn what_a_match_pays_comes_back_with_its_last_holder() {
        thread_local! {
            static BACK: std::cell::RefCell<Vec<(u64, u64)>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        let back = || BACK.with_borrow_mut(std::mem::take);
        let give_back = |of, bytes| BACK.with_borrow_mut(|back| back.push((of, bytes)));
        let paid = |bytes| {
            let parts = vec![step("a", &[event("A", 1, 7)], false)];
            Event::new("M")
                .made_of(parts)
                .paying(Held::new(bytes, 3, give_back))
        };
        let matched = Arc::new(paid(40));
        let (other, copy) = (Arc::clone(&matched), matched.copy());
        assert!(copy.held().is_none());
        assert_eq!(copy.member("a", "v").as_deref(), Some(&Value::Int(7)));
        let held = matched.held().unwrap();
        assert!(!held.is_whole());
        held.make_whole(2);
        assert!(held.is_whole());
        assert_eq!(held.bytes(), 42);
        drop(matched);
        assert_eq!(back(), []);
        drop(other);
        assert_eq!(back(), [(3, 42)]);
        let mut sent = paid(50);
        sent.held().unwrap().keep();
        sent.drop_parts();
        drop((sent, copy));
        assert_eq!(back(), []);
        // One without a name for any of its steps pays too.
        drop(Event::new("M").paying(Held::new(60, 4, give_back)));
        assert_eq!(back(), [(4, 60)]);
    }
}
