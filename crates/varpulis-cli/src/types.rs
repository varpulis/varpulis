//! The types a program reads and no event had: what `simulate` and `run` say
//! at their end.

use std::cmp::Reverse;
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::sync::Arc;

use rustc_hash::FxHashMap;
use varpulis_engine::Program;

/// The names a list of the sentence gives.
const NAMED: usize = 5;
/// The most types that the program does not read which are counted, and the
/// bytes that each is known by, the first of a longer name: an input can write
/// a type of its own in each event, and `run` goes on for as long as its input
/// does.
const UNREAD_MAX: usize = 1_000;
const NAME_MAX: usize = 200;

/// How many events of each type came.
#[derive(Default)]
pub struct Came {
    events: FxHashMap<Arc<str>, u64>,
    /// The types counted that the program does not read.
    unread: usize,
    /// Whether one was not counted, past the most.
    more: bool,
}

impl Came {
    /// Count an event of the type `event_type`.
    pub fn count(&mut self, program: &Program, event_type: &Arc<str>) {
        if let Some(n) = self.events.get_mut(event_type) {
            *n += 1;
            return;
        }
        let mut name = event_type.clone();
        if !program.reads_type(event_type) {
            if name.len() > NAME_MAX {
                let first = &name[..name.floor_char_boundary(NAME_MAX)];
                name = format!("{first}…").into();
            }
            if !self.events.contains_key(&name) {
                if self.unread == UNREAD_MAX {
                    self.more = true;
                    return;
                }
                self.unread += 1;
            }
        }
        *self.events.entry(name).or_default() += 1;
    }

    /// Say on stderr which of the types the program reads had no event, if
    /// one had none. `input` is what the events were read from.
    pub fn say(&self, program: &Program, input: &str) {
        let read = program.event_types();
        if let Some(sentence) = self.sentence(read, |ty| program.reads_type(ty), input) {
            // Whether anybody reads stderr changes nothing of the run.
            let _ = writeln!(io::stderr(), "{sentence}");
        }
    }

    fn sentence(
        &self,
        read: &[String],
        reads: impl Fn(&str) -> bool,
        input: &str,
    ) -> Option<String> {
        let none: Vec<String> = (read.iter())
            .filter(|ty| !self.events.contains_key(ty.as_str()))
            .map(|ty| shown(ty))
            .collect();
        if none.is_empty() {
            return None;
        }
        let mut sentence = format!(
            "event types without an event: {} (the program reads {})",
            list(&none, false),
            read.len()
        );
        let mut unread: Vec<(&str, u64)> = (self.events.iter())
            .filter(|(ty, _)| !reads(ty))
            .map(|(ty, n)| (&**ty, *n))
            .collect();
        unread.sort_unstable_by_key(|&(ty, n)| (Reverse(n), ty));
        if !unread.is_empty() {
            let unread: Vec<String> = (unread.iter())
                .map(|(ty, n)| format!("{} ({n})", shown(ty)))
                .collect();
            let unread = list(&unread, self.more);
            // Writing into a `String` does not fail.
            let _ = write!(sentence, ". In the {input} and not read: {unread}");
        }
        Some(sentence)
    }
}

/// A type's name on the line: what an input writes stays on it. A quote and a
/// backslash read as they are written.
fn shown(name: &str) -> String {
    if name.is_empty() {
        return "\"\"".into();
    }
    let mut shown = String::with_capacity(name.len());
    for part in name.split_inclusive(['"', '\'', '\\']) {
        let text = part.trim_end_matches(['"', '\'', '\\']);
        shown.extend(text.escape_debug());
        shown.push_str(&part[text.len()..]);
    }
    shown
}

/// The first [`NAMED`] of `names`, and how many others there are: at least
/// that many when `more` were not counted.
fn list(names: &[String], more: bool) -> String {
    let first = names[..names.len().min(NAMED)].join(", ");
    let others = names.len().saturating_sub(NAMED);
    match (others, more) {
        (0, false) => first,
        (0, true) => format!("{first} and others"),
        (n, true) => format!("{first} and more than {n} others"),
        (1, false) => format!("{first} and 1 other"),
        (n, false) => format!("{first} and {n} others"),
    }
}
