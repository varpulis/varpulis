//! The names a match or a joined result gives to the fields of its events.

use std::sync::{Arc, Mutex, PoisonError};

use varpulis_core::value::joined;
use varpulis_core::Event;

/// The most bytes of names that a [`Prefix`] keeps for results to share. The
/// names come from the events: past them, a result has its own.
const KEPT: usize = 64 << 10;

/// What a result puts before the name of a field of one of its events, `a_`
/// or `Order.`, and the names that gave last. The events of a stream mostly
/// have the same fields at the same places: a result shares the names of the
/// one before it.
#[derive(Debug)]
pub(crate) struct Prefix {
    text: String,
    /// Behind a lock for the engine to be `Sync`: nothing waits for it.
    given: Mutex<Given>,
}

/// The names a [`Prefix`] gave.
///
/// What a result counts for its names depends on the results that the same
/// input event gave before it, and on nothing older: a restore, which brings no
/// name back, changes none of it.
#[derive(Debug, Default)]
struct Given {
    /// By place, the last field there and its name in a result.
    names: Vec<Option<Name>>,
    /// The number, here, of the input event whose results have the names.
    input: u64,
    /// The bytes of the names that those results share, [`KEPT`] at most.
    shared: usize,
    /// The bytes of the names that a result has and those before it had not,
    /// since [`Prefix::take_made`].
    made: usize,
}

#[derive(Debug)]
struct Name {
    field: Arc<str>,
    in_result: Arc<str>,
    /// The [`Given::input`] of the last result that has it.
    input: u64,
}

/// The bytes of a name: its text, and the counts of what shares it.
fn size(name: &str) -> usize {
    2 * size_of::<usize>() + name.len()
}

impl Given {
    /// For an event of `fields` fields: no more names than it has.
    fn for_an_event(&mut self, fields: usize) {
        let past = self.names.drain(fields.min(self.names.len())..);
        for name in past.flatten().filter(|name| name.input == self.input) {
            self.shared -= size(&name.in_result);
        }
    }

    /// The name, after `prefix`, of the `field` at this place: that of the last
    /// one there, when it has this name.
    #[inline]
    fn name(&mut self, prefix: &str, at: usize, field: &Arc<str>) -> Arc<str> {
        if let Some(Some(name)) = self.names.get_mut(at) {
            if name.field == *field {
                if name.input == self.input {
                    return Arc::clone(&name.in_result);
                }
                // The first of the results of the input event to have it.
                let size = size(&name.in_result);
                if self.shared + size <= KEPT {
                    name.input = self.input;
                    self.shared += size;
                    self.made += size;
                    return Arc::clone(&name.in_result);
                }
            }
        }
        self.make(prefix, at, field)
    }

    /// The same, where another name is at this place, or where there is no room
    /// for this one among those that the results of the input event share. They
    /// share it from here when there is.
    fn make(&mut self, prefix: &str, at: usize, field: &Arc<str>) -> Arc<str> {
        let in_result = joined(&[prefix, field]);
        self.made += size(&in_result);
        if self.names.len() <= at {
            self.names.resize_with(at + 1, || None);
        }
        let place = &mut self.names[at];
        if let Some(name) = place.take().filter(|name| name.input == self.input) {
            self.shared -= size(&name.in_result);
        }
        let shared = self.shared + size(&in_result);
        if shared <= KEPT {
            self.shared = shared;
            *place = Some(Name {
                field: Arc::clone(field),
                in_result: Arc::clone(&in_result),
                input: self.input,
            });
        }
        in_result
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

    /// [`Self::names`], for who has the prefix alone.
    pub(crate) fn names_mut(
        &mut self,
        event: &Event,
    ) -> impl FnMut(usize, &Arc<str>) -> Arc<str> + '_ {
        let given = self.given.get_mut();
        let given = given.unwrap_or_else(PoisonError::into_inner);
        given.for_an_event(event.data.len());
        |at, field| given.name(&self.text, at, field)
    }

    /// The results from here are those of another input event, or none before
    /// paid for its names: the first to have a name counts it among those it
    /// makes.
    pub(crate) fn next_input(&mut self) {
        let given = self.given.get_mut();
        let given = given.unwrap_or_else(PoisonError::into_inner);
        given.input += 1;
        given.shared = 0;
    }

    /// The bytes of the names that no result of the same input event had
    /// before, since the last call.
    pub(crate) fn take_made(&mut self) -> usize {
        let given = self.given.get_mut();
        std::mem::take(&mut given.unwrap_or_else(PoisonError::into_inner).made)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A result has the names of its own events, whatever the events before
    /// it had, and shares those it has in common with the one before it.
    #[test]
    fn a_result_shares_the_names_of_the_one_before_it() {
        fn texts(names: &[Arc<str>]) -> Vec<&str> {
            names.iter().map(|name| &**name).collect()
        }
        let mut prefix = Prefix::new("a_".to_string());
        let names = |prefix: &mut Prefix, fields: &[&str]| {
            let event = event_of(fields.iter().map(|field| (*field).to_string()));
            let names = names_of(prefix, &event);
            (names, prefix.take_made())
        };
        let (first, made) = names(&mut prefix, &["x", "y", "z"]);
        assert_eq!(texts(&first), ["a_x", "a_y", "a_z"]);
        assert_eq!(made, 3 * size("a_x"));
        let (again, made) = names(&mut prefix, &["x", "y", "z"]);
        assert!(first.iter().zip(&again).all(|(a, b)| Arc::ptr_eq(a, b)));
        assert_eq!(made, 0);
        let (other, made) = names(&mut prefix, &["x", "z", "y", "w"]);
        assert_eq!(texts(&other), ["a_x", "a_z", "a_y", "a_w"]);
        assert!(Arc::ptr_eq(&first[0], &other[0]));
        assert_eq!(made, 3 * size("a_x"));
        // The results of another input event share them too, and the first of
        // them counts them.
        prefix.next_input();
        for of_it in [4, 0] {
            let (next, made) = names(&mut prefix, &["x", "z", "y", "w"]);
            assert!(other.iter().zip(&next).all(|(a, b)| Arc::ptr_eq(a, b)));
            assert_eq!(made, of_it * size("a_x"));
        }
        assert_eq!(texts(&names(&mut prefix, &["w"]).0), ["a_w"]);
        assert!(names(&mut prefix, &[]).0.is_empty());
        assert_eq!(texts(&names(&mut prefix, &["w", "x"]).0), ["a_w", "a_x"]);
    }

    fn event_of(fields: impl Iterator<Item = String>) -> Event {
        fields.fold(Event::new("A"), |event, field| event.with_field(field, 1))
    }

    /// An event of `n` fields, whose names have `of` bytes.
    fn long(n: usize, of: usize) -> Event {
        event_of((0..n).map(|i| format!("{i:0>of$}")))
    }

    /// The names of the fields of `event`, the same to who has the prefix alone
    /// and to who shares it.
    fn names_of(prefix: &mut Prefix, event: &Event) -> Vec<Arc<str>> {
        let fields = || event.data.keys().enumerate();
        let mut name = prefix.names_mut(event);
        let names: Vec<_> = fields().map(|(at, field)| name(at, field)).collect();
        drop(name);
        let made = prefix.take_made();
        let mut name = prefix.names(event);
        assert!(fields().all(|(at, field)| name(at, field) == names[at]));
        drop(name);
        prefix.given.get_mut().unwrap().made = made;
        names
    }

    /// The names kept take 64 KiB at most, however many fields an event has and
    /// however long their names are. A result has those past them to itself.
    #[test]
    fn the_names_kept_for_results_are_bounded() {
        let mut prefix = Prefix::new("a_".to_string());
        for (n, of) in [
            (1000, 40),
            (1000, 128),
            (900, 128),
            (10, 9000),
            (3, 128),
            (0, 1),
        ] {
            let event = long(n, of);
            let all = n * (size("a_") + of);
            names_of(&mut prefix, &event);
            prefix.take_made();
            let again = names_of(&mut prefix, &event);
            let mut names = again.iter().zip(event.data.keys());
            assert!(names.all(|(name, field)| name.strip_prefix("a_") == Some(&**field)));
            let made = prefix.take_made();
            let given = prefix.given.get_mut().unwrap();
            let kept = given.names.iter().flatten();
            let kept: usize = kept.map(|name| size(&name.in_result)).sum();
            assert_eq!(kept, given.shared);
            assert!(kept <= KEPT, "{n} fields of {of}: {kept}");
            // Those that are kept are made once.
            assert_eq!(made, all - kept, "{n} fields of {of}");
            assert_eq!(made == 0, all <= KEPT, "{n} fields of {of}");
        }
    }

    /// What the results of an input event count for their names is the same
    /// after any others as after none, which is what a restore leaves.
    #[test]
    fn what_a_result_counts_for_its_names_does_not_follow_older_ones() {
        let of_one = |fields: &[&str]| event_of(fields.iter().map(|f| (*f).to_string()));
        let inputs = [
            vec![of_one(&["x", "y"]), of_one(&["x", "z"]), of_one(&["x"])],
            vec![long(10, 9000), long(1000, 60), long(3, 9)],
            vec![long(1000, 60), long(10, 9000)],
            vec![of_one(&[]), of_one(&["y", "x"]), of_one(&["x", "y"])],
            vec![long(2, 40_000), long(2, 40_000), of_one(&["x", "y"])],
        ];
        let counted = |prefix: &mut Prefix, input: &[Event]| -> Vec<usize> {
            prefix.next_input();
            let count = |event| {
                names_of(prefix, event);
                prefix.take_made()
            };
            input.iter().map(count).collect()
        };
        let mut old = Prefix::new("a_".to_string());
        for input in inputs.iter().chain(inputs.iter().rev()) {
            let new = &mut Prefix::new("a_".to_string());
            assert_eq!(counted(&mut old, input), counted(new, input));
        }
    }
}
