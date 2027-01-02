//! Patterns over events that go by their names, `A1 B1 B2`, and the matches as the names of
//! their events, `a1b1`.
//!
//! Each case runs with the index of the open runs always on, never on and in its default,
//! partitioned by a field and not: the matches are the same, in the same order.

use std::sync::Arc;

use chrono::DateTime;
use varpulis_core::{Event, Value};
use varpulis_sase::{
    CompareOp, MatchResult, PatternBuilder as P, Predicate, SaseEngine, SasePattern,
};

/// The events of `text`, a second apart from 1 s on: `B2:3@5` is of type `B` and called
/// `b2`, has 3 as its `k` (0 where none is written) and is stamped at 5 s.
pub fn events(text: &str) -> Vec<Event> {
    let one = |(at, word): (usize, &str)| {
        let (word, at) = match word.split_once('@') {
            Some((word, at)) => (word, at.parse().expect("a second")),
            None => (word, at as i64 + 1),
        };
        let (name, k) = word.split_once(':').unwrap_or((word, "0"));
        let time = DateTime::from_timestamp(at, 0).expect("a time");
        Event::new(&name[..1])
            .with_timestamp(time)
            .with_field("name", Value::str(name.to_lowercase()))
            .with_field("k", Value::Int(k.parse().expect("a number")))
            .with_field("p", Value::Int(0))
    };
    text.split_whitespace().enumerate().map(one).collect()
}

/// The step that takes events of type `ty`, under the alias `ty` in lower case.
pub fn on(ty: &str) -> SasePattern {
    P::event_as(ty, &ty.to_lowercase())
}

/// [`on`], for those whose `k` is that of `alias`.
pub fn of(ty: &str, alias: &str) -> SasePattern {
    compared(ty, &ty.to_lowercase(), CompareOp::Eq, alias)
}

/// The step `ty as own`, whose `k` compares by `op` with that of `alias`.
pub fn compared(ty: &str, own: &str, op: CompareOp, alias: &str) -> SasePattern {
    SasePattern::Event {
        event_type: ty.into(),
        predicate: Some(Predicate::CompareRef {
            field: "k".into(),
            op,
            ref_alias: alias.into(),
            ref_field: "k".into(),
        }),
        alias: Some(own.into()),
    }
}

pub fn name(event: &Event) -> &str {
    event.get("name").and_then(Value::as_str).unwrap_or("?")
}

/// A match as the names of the events that its aliases read, in the aliases' order.
pub fn shown(found: &MatchResult) -> String {
    let mut read: Vec<_> = found.captured.iter().collect();
    read.sort_by_key(|(alias, _)| *alias);
    read.iter().map(|(_, event)| name(event)).collect()
}

/// What `engine` gives for each event of `text` that completes something: `c1: a1b1c1 a1b2c1`.
pub fn given(engine: &mut SaseEngine, text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for event in events(text) {
        let found = engine.process_shared(Arc::new(event.clone()));
        if !found.is_empty() {
            let found: Vec<String> = found.iter().map(shown).collect();
            lines.push(format!("{}: {}", name(&event), found.join(" ")));
        }
    }
    lines
}

/// Whether an engine has its index always or never, else its default, and its key.
pub type Kind = (Option<bool>, Option<&'static str>);

/// The engines that a pattern runs on: its index always on, never on, in its default, each
/// without a key and with one that all events share.
pub const KINDS: [Kind; 6] = [
    (Some(true), None),
    (Some(true), Some("p")),
    (Some(false), None),
    (Some(false), Some("p")),
    (None, None),
    (None, Some("p")),
];

/// The engine of one of [`KINDS`] for `pattern`.
pub fn engine(pattern: &SasePattern, (index, key): Kind) -> SaseEngine {
    let mut engine = SaseEngine::new(pattern.clone()).with_event_time();
    if let Some(index) = index {
        engine = engine.with_predicate_index(index);
    }
    if let Some(key) = key {
        engine = engine.with_partition_by(key.to_string());
    }
    engine
}

/// `pattern` on each of [`KINDS`].
pub fn engines(pattern: &SasePattern) -> Vec<(String, SaseEngine)> {
    let named = |kind: Kind| {
        (
            format!("index {:?}, by {:?}", kind.0, kind.1),
            engine(pattern, kind),
        )
    };
    KINDS.into_iter().map(named).collect()
}

/// `pattern`, set up by `set`, gives `expected` for `text` on each of [`engines`].
pub fn check(
    pattern: SasePattern,
    set: impl Fn(SaseEngine) -> SaseEngine,
    text: &str,
    expected: &[&str],
) {
    for (which, engine) in engines(&pattern) {
        let mut engine = set(engine);
        assert_eq!(
            given(&mut engine, text),
            expected,
            "{which}\n{pattern:?}\n{text}"
        );
    }
}

pub fn gives(steps: Vec<SasePattern>, text: &str, expected: &[&str]) {
    check(P::seq(steps), |engine| engine, text, expected);
}
