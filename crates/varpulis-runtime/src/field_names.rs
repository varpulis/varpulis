//! The names a match or a joined result gives to the fields of its events.

use std::sync::{Arc, Mutex, PoisonError};

use rustc_hash::FxHashMap;
use varpulis_core::value::joined;
use varpulis_core::Event;

/// The most bytes of names that a [`Prefix`] or a [`StepNames`] keeps for the
/// results of the events to come. The names come from the events.
const KEPT: usize = 64 << 10;

/// The bytes of a name: its text, and the counts of what shares it.
const fn size(text: usize) -> usize {
    2 * size_of::<usize>() + text
}

/// What a joined result puts before the name of a field of one of its events,
/// `Order.`, and the names that gave last. The events of a stream mostly have
/// the same fields at the same places: a result shares the names of the one
/// before it.
#[derive(Debug)]
pub(crate) struct Prefix {
    text: String,
    /// Behind a lock for the engine to be `Sync`: nothing waits for it.
    given: Mutex<Given>,
}

/// The names a [`Prefix`] gave.
#[derive(Debug, Default)]
struct Given {
    /// By place, the last field there and its name in the result.
    names: Vec<Option<(Arc<str>, Arc<str>)>>,
    /// The bytes of these names in the result, [`KEPT`] at most.
    bytes: usize,
}

impl Given {
    /// For an event of `fields` fields: no more names than it has.
    fn for_an_event(&mut self, fields: usize) {
        let past = self.names.drain(fields.min(self.names.len())..);
        for (_, name) in past.flatten() {
            self.bytes -= size(name.len());
        }
    }

    /// The name, after `prefix`, of the `field` at this place: that of the last
    /// one there, when it has this name.
    #[inline]
    fn name(&mut self, prefix: &str, at: usize, field: &Arc<str>) -> Arc<str> {
        match self.names.get(at) {
            Some(Some((of, name))) if of == field => Arc::clone(name),
            _ => self.make(prefix, at, field),
        }
    }

    /// The same, where another name is at this place. The results share it from
    /// here when there is room for it.
    fn make(&mut self, prefix: &str, at: usize, field: &Arc<str>) -> Arc<str> {
        let name = joined(&[prefix, field]);
        if self.names.len() <= at {
            self.names.resize_with(at + 1, || None);
        }
        let place = &mut self.names[at];
        if let Some((_, name)) = place.take() {
            self.bytes -= size(name.len());
        }
        let bytes = self.bytes + size(name.len());
        if bytes <= KEPT {
            self.bytes = bytes;
            *place = Some((Arc::clone(field), Arc::clone(&name)));
        }
        name
    }
}

impl Prefix {
    pub(crate) fn new(text: String) -> Self {
        Self {
            text,
            given: Mutex::default(),
        }
    }

    /// The name in the result of a field `name`.
    pub(crate) fn name(&self, name: &str) -> Arc<str> {
        joined(&[&self.text, name])
    }

    /// The names in the result of the fields of `event`: that of the one at
    /// this place, which has this name.
    pub(crate) fn names(&self, event: &Event) -> impl FnMut(usize, &Arc<str>) -> Arc<str> + '_ {
        let mut given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        given.for_an_event(event.data.len());
        move |at, field| given.name(&self.text, at, field)
    }
}

/// The names that the matches of a pattern give to the fields of the last event
/// of one of its steps, `a_x` for `x`.
///
/// An input event makes each of them once, however many of its matches have it,
/// and pays for it first, for good: so what they take is bounded, whatever
/// holds them. The events of a step mostly have the same fields at the same
/// places: a match has there the names of the one before it. The first of an
/// input event finds those of an older one, and pays for them all the same: what
/// an input event pays follows nothing older, and a restore, which brings no
/// name back, changes none of it.
#[derive(Debug)]
pub(crate) struct StepNames {
    /// What comes before the name of the field, `a_`.
    prefix: String,
    /// By place, the last field there and its name in a match.
    places: Vec<Name>,
    /// The names that the input event paid for, by field, from where a match
    /// had another field at a place than the one before it. Until then each is
    /// at its place.
    by_field: Option<FxHashMap<Arc<str>, Arc<str>>>,
    /// The number of the input event whose matches come
    /// ([`crate::engine::budget::number`]).
    input: u64,
    /// Whether the match that comes is its first.
    first: bool,
    /// The bytes of the names it paid for.
    paid: usize,
}

#[derive(Debug)]
struct Name {
    field: Arc<str>,
    in_match: Arc<str>,
    /// The last input event that paid for it.
    paid_by: u64,
}

impl StepNames {
    /// For the step named `alias`.
    pub(crate) fn new(alias: &str) -> Self {
        Self::after(format!("{alias}_"))
    }

    const fn after(prefix: String) -> Self {
        Self {
            prefix,
            places: Vec::new(),
            by_field: None,
            input: 0,
            first: true,
            paid: 0,
        }
    }

    /// The names of the fields of `event`, the last event of the step in a
    /// match that `input` completes, each asked for by its place, one after
    /// the other from the first. `pay` takes what the input event pays for a name
    /// of so many bytes: `None` when it cannot, and there is no name.
    pub(crate) fn of<'a>(
        &'a mut self,
        event: &Event,
        input: u64,
        pay: impl Fn(usize) -> bool + 'a,
    ) -> impl FnMut(usize, &Arc<str>) -> Option<Arc<str>> + 'a {
        self.first = self.input != input;
        if self.first {
            self.input = input;
            self.paid = 0;
            self.by_field = None;
            self.places.truncate(event.data.len());
        }
        move |at, field| self.name(at, field, &pay)
    }

    #[inline]
    fn name(
        &mut self,
        at: usize,
        field: &Arc<str>,
        pay: &impl Fn(usize) -> bool,
    ) -> Option<Arc<str>> {
        let Some(name) = self.places.get_mut(at).filter(|name| name.field == *field) else {
            return self.find(at, field, pay);
        };
        if name.paid_by != self.input {
            if !self.first {
                return self.find(at, field, pay);
            }
            let text = name.in_match.len();
            if !pay(text) {
                return None;
            }
            self.paid += size(text);
            name.paid_by = self.input;
        }
        Some(Arc::clone(&name.in_match))
    }

    /// The same, where this place has no name for `field` that the input event
    /// paid for: the one that it paid for at another, or a new one.
    fn find(
        &mut self,
        at: usize,
        field: &Arc<str>,
        pay: &impl Fn(usize) -> bool,
    ) -> Option<Arc<str>> {
        let known = if self.first {
            None
        } else {
            self.paid_for(field)
        };
        let in_match = match known {
            Some(name) => name,
            None => {
                let text = self.prefix.len() + field.len();
                if !pay(text) {
                    return None;
                }
                self.paid += size(text);
                let name = joined(&[&self.prefix, field]);
                if let Some(names) = &mut self.by_field {
                    names.insert(Arc::clone(field), Arc::clone(&name));
                }
                name
            }
        };
        let name = Name {
            field: Arc::clone(field),
            in_match: Arc::clone(&in_match),
            paid_by: self.input,
        };
        match self.places.get_mut(at) {
            Some(place) => *place = name,
            None => self.places.push(name),
        }
        Some(in_match)
    }

    /// The name of `field`, if the input event paid for it.
    fn paid_for(&mut self, field: &Arc<str>) -> Option<Arc<str>> {
        let names = self.by_field.get_or_insert_with(|| {
            let paid = self.places.iter().filter(|name| name.paid_by == self.input);
            paid.map(|name| (Arc::clone(&name.field), Arc::clone(&name.in_match)))
                .collect()
        });
        names.get(field).cloned()
    }

    /// The matches of one event offered to the pattern are over. Past [`KEPT`]
    /// bytes, their names are forgotten: another event that the same input
    /// event brings pays for its own.
    pub(crate) fn keep_few(&mut self) {
        if self.paid > KEPT {
            *self = Self::after(std::mem::take(&mut self.prefix));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn event_of(fields: impl Iterator<Item = String>) -> Event {
        fields.fold(Event::new("A"), |event, field| event.with_field(field, 1))
    }

    fn of(fields: &[&str]) -> Event {
        event_of(fields.iter().map(|field| (*field).to_string()))
    }

    /// An event of `n` fields, whose names have `of` bytes.
    fn long(n: usize, of: usize) -> Event {
        event_of((0..n).map(|i| format!("{i:0>of$}")))
    }

    fn texts(names: &[Arc<str>]) -> Vec<&str> {
        names.iter().map(|name| &**name).collect()
    }

    /// Whether `names` are those of the fields of `event` after `a_`.
    fn are_of(names: &[Arc<str>], event: &Event) -> bool {
        let of_fields = event.data.keys().map(|field| format!("a_{field}"));
        texts(names) == of_fields.collect::<Vec<_>>()
    }

    /// The names in a joined result of the fields of `event`.
    fn joined_names(prefix: &Prefix, event: &Event) -> Vec<Arc<str>> {
        let mut name = prefix.names(event);
        let fields = event.data.keys().enumerate();
        fields.map(|(at, field)| name(at, field)).collect()
    }

    /// The names in a match of `input` of the fields of `event`, up to the
    /// first it cannot pay for with `left` bytes of text, and what it pays.
    fn match_names(
        names: &mut StepNames,
        input: u64,
        event: &Event,
        left: usize,
    ) -> (Vec<Arc<str>>, usize) {
        let paid = Cell::new(0);
        let pay = |text| {
            let after = paid.get() + text;
            let pays = after <= left;
            paid.set(if pays { after } else { paid.get() });
            pays
        };
        let mut name = names.of(event, input, pay);
        let fields = event.data.keys().enumerate();
        let given = fields.map_while(|(at, field)| name(at, field)).collect();
        drop(name);
        (given, paid.get())
    }

    /// A result has the names of its own events, whatever the events before
    /// it had, and shares those it has in common with the one before it.
    #[test]
    fn a_joined_result_shares_the_names_of_the_one_before_it() {
        let prefix = Prefix::new("a_".to_string());
        let names = |fields: &[&str]| joined_names(&prefix, &of(fields));
        let first = names(&["x", "y", "z"]);
        assert_eq!(texts(&first), ["a_x", "a_y", "a_z"]);
        let again = names(&["x", "y", "z"]);
        assert!(first.iter().zip(&again).all(|(a, b)| Arc::ptr_eq(a, b)));
        let other = names(&["x", "z", "y", "w"]);
        assert_eq!(texts(&other), ["a_x", "a_z", "a_y", "a_w"]);
        assert!(Arc::ptr_eq(&first[0], &other[0]));
        assert_eq!(texts(&names(&["w"])), ["a_w"]);
        assert!(names(&[]).is_empty());
        assert_eq!(texts(&names(&["w", "x"])), ["a_w", "a_x"]);
    }

    /// However many fields the events have, and however long their names are:
    /// the names that stay between two results take 64 KiB at most.
    #[test]
    fn the_names_kept_between_results_are_bounded() {
        let sizes = [(1000, 40), (1000, 128), (900, 128), (10, 9000), (3, 128)];
        let prefix = Prefix::new("a_".to_string());
        let mut names = StepNames::new("a");
        for (input, (n, of)) in (1..).zip(sizes) {
            let event = long(n, of);
            assert!(are_of(&joined_names(&prefix, &event), &event));
            assert!(are_of(&joined_names(&prefix, &event), &event));
            let given = prefix.given.lock().unwrap();
            let kept = given.names.iter().flatten();
            let kept: usize = kept.map(|(_, name)| size(name.len())).sum();
            assert_eq!(kept, given.bytes);
            assert!(kept <= KEPT, "{n} fields of {of}: {kept}");

            // A match of the same input event finds them all, and one of the
            // next event that it brings, those that stay.
            let all = n * (of + 2);
            let (first, paid) = match_names(&mut names, input, &event, usize::MAX);
            assert!(are_of(&first, &event) && paid == all);
            assert_eq!(match_names(&mut names, input, &event, usize::MAX).1, 0);
            names.keep_few();
            let kept = names.places.iter();
            let kept: usize = kept.map(|name| size(name.in_match.len())).sum();
            assert!(kept <= KEPT, "{n} fields of {of}: {kept}");
            let paid = match_names(&mut names, input, &event, usize::MAX).1;
            assert_eq!(paid, if kept == 0 { all } else { 0 });
            assert_eq!(kept == 0, all + 16 * n > KEPT, "{n} fields of {of}");
        }
    }

    /// The matches of an input event have each name once, wherever its field
    /// is in their events, and the first to have it pays for it.
    #[test]
    fn an_input_event_makes_each_name_once() {
        let mut names = StepNames::new("a");
        let events = [
            of(&["x", "y", "z"]),
            of(&["x", "y", "z"]),
            of(&["y", "x"]),
            of(&["z", "w", "y", "x", "v"]),
            of(&["w"]),
            of(&["x", "y", "z"]),
        ];
        let mut made: FxHashMap<String, Arc<str>> = FxHashMap::default();
        for (event, wanted) in events.iter().zip([9, 0, 0, 6, 0, 0]) {
            let (given, paid) = match_names(&mut names, 1, event, usize::MAX);
            assert!(are_of(&given, event));
            assert_eq!(paid, wanted, "{event:?}");
            for name in given {
                let first = made.entry(name.to_string()).or_insert(Arc::clone(&name));
                assert!(Arc::ptr_eq(first, &name), "{name}");
            }
        }
        // Another input event finds those of the last match, and pays for them.
        let (given, paid) = match_names(&mut names, 2, &events[0], usize::MAX);
        assert!(given.iter().all(|name| Arc::ptr_eq(&made[&**name], name)));
        assert_eq!(paid, 9);
    }

    /// What an input event pays for the names of its matches is the same after
    /// any others as after none, which is what a restore leaves.
    #[test]
    fn what_an_input_event_pays_for_its_names_follows_nothing_older() {
        let inputs = [
            vec![of(&["x", "y"]), of(&["x", "z"]), of(&["x"])],
            vec![long(10, 9000), long(1000, 60), long(3, 9)],
            vec![long(1000, 60), long(10, 9000)],
            vec![of(&[]), of(&["y", "x"]), of(&["x", "y"])],
            vec![long(2, 40_000), long(2, 40_000), of(&["x", "y"])],
        ];
        let paid = |names: &mut StepNames, number: u64, input: &[Event]| -> Vec<usize> {
            let pays = |event| {
                let (given, paid) = match_names(names, number, event, usize::MAX);
                assert!(are_of(&given, event));
                paid
            };
            input.iter().map(pays).collect()
        };
        let mut old = StepNames::new("a");
        let all = inputs.iter().chain(inputs.iter().rev());
        for (number, input) in (1..).zip(all) {
            let new = &mut StepNames::new("a");
            assert_eq!(paid(&mut old, number, input), paid(new, number, input));
            old.keep_few();
        }
    }

    /// A name that the input event cannot pay for is not made. Those before it
    /// are, and the matches after have them.
    #[test]
    fn a_name_past_what_is_left_is_not_made() {
        for older in [false, true] {
            let mut names = StepNames::new("a");
            let event = of(&["x", "y", "z"]);
            if older {
                assert_eq!(match_names(&mut names, 1, &event, 9).1, 9);
            }
            for (left, wanted, pays) in [(7, 2, 6), (2, 2, 0), (3, 3, 3), (0, 3, 0)] {
                let (given, paid) = match_names(&mut names, 2, &event, left);
                assert_eq!((given.len(), paid), (wanted, pays), "{left}, {older}");
            }
        }
    }
}
