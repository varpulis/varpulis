//! The names a match or a joined result gives to the fields of its events.

use std::sync::{Arc, Mutex, PoisonError};

use varpulis_core::value::joined;
use varpulis_core::Event;

/// What a result puts before the name of a field of one of its events, `a_`
/// or `Order.`, and the names that gave last. The events of a stream mostly
/// have the same fields at the same places: a result shares the names of the
/// one before it.
#[derive(Debug)]
pub(crate) struct Prefix {
    text: String,
    /// The name of each field of the last event, and that name in the result.
    /// Behind a lock for the engine to be `Sync`: nothing waits for it.
    given: Mutex<Vec<(Arc<str>, Arc<str>)>>,
}

impl Prefix {
    pub(crate) const fn new(text: String) -> Self {
        Self {
            text,
            given: Mutex::new(Vec::new()),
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
        given.truncate(event.data.len());
        move |at, field| {
            if let Some((_, name)) = given.get(at).filter(|(of, _)| of == field) {
                return Arc::clone(name);
            }
            let name = self.name(field);
            let pair = (Arc::clone(field), Arc::clone(&name));
            match given.get_mut(at) {
                Some(place) => *place = pair,
                None => given.push(pair),
            }
            name
        }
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
        let prefix = Prefix::new("a_".to_string());
        let names = |fields: &[&str]| -> Vec<Arc<str>> {
            let mut event = Event::new("A");
            for field in fields {
                event = event.with_field(*field, 1);
            }
            let mut name = prefix.names(&event);
            let fields = event.data.keys().enumerate();
            fields.map(|(at, field)| name(at, field)).collect()
        };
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
}
