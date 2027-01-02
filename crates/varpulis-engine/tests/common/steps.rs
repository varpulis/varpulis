//! What the tests of a word before a step feed, `A1 B2 C3`, and what they read of the results.

use varpulis_engine::{Emit, LossCounters, Program};
use varpulis_runtime::StreamingEventReader;

/// The types that the events of [`lines`] have.
pub const TYPES: &str = "event A:\n    x: int\n    k: str\n\nevent B:\n    x: int\n    k: str\n\n\
                     event C:\n    x: int\n    k: str\n\nevent D:\n    x: int\n    k: str\n\n";

/// The events that `text` names, a second apart from 1 s on, as the lines of an event file:
/// `B2` is of type `B` and has 2 in `x`, `B2v` has `v` in `k` (`u` where none is written),
/// and `B2@4` is stamped 4 s, wherever it stands.
pub fn lines(text: &str) -> String {
    let line = |(at, word): (usize, &str)| {
        let own = (at + 1).to_string();
        let (word, secs) = word.split_once('@').unwrap_or((word, &own));
        let digits = word[1..].trim_end_matches(|c: char| c.is_ascii_lowercase());
        let (ty, k) = (&word[..1], &word[1 + digits.len()..]);
        let k = if k.is_empty() { "u" } else { k };
        format!("@{secs}s {ty} {{ x: {digits}, k: \"{k}\" }}\n")
    };
    text.split_whitespace().enumerate().map(line).collect()
}

/// Each result as the values of its fields, by the fields' names, and its second.
pub fn shown(emits: &[Emit]) -> Vec<String> {
    let line = |emit: &Emit| {
        let json = emit.to_json();
        let fields = json.as_object().unwrap().iter();
        let fields = fields.filter(|(name, value)| {
            !matches!(name.as_str(), "event_type" | "timestamp") && !value.is_null()
        });
        let fields: Vec<String> = fields.map(|(name, v)| format!("{name}{v} ")).collect();
        format!("{}@{}", fields.concat(), emit.event.timestamp.timestamp())
    };
    emits.iter().map(line).collect()
}

/// What `stream`, after the types, gives for the events of `text`, then at the end of the
/// input: one event at a time, restarted from its snapshot after each, and in batches. It
/// loses nothing.
pub fn given(stream: &str, text: &str) -> Vec<String> {
    let vpl = format!("{TYPES}{stream}");
    let compile = || Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let input: Vec<_> = StreamingEventReader::new(lines(text).as_bytes())
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{e}\n{text}"));
    let (mut program, mut restarted) = (compile(), compile());
    let mut given = Vec::new();
    for event in &input {
        let results = shown(&program.feed(event.clone()).unwrap());
        let snapshot = restarted.snapshot().unwrap();
        restarted = compile();
        restarted.restore(&snapshot).unwrap();
        let after_a_restore = shown(&restarted.feed(event.clone()).unwrap());
        assert_eq!(after_a_restore, results, "restarted, at {event:?}\n{vpl}");
        given.extend(results);
    }
    let last = shown(&program.end_of_input().unwrap());
    let after_a_restore = shown(&restarted.end_of_input().unwrap());
    assert_eq!(after_a_restore, last, "restarted, at the end\n{vpl}");
    given.extend(last);
    for size in [2, 3, input.len()] {
        let mut batches = compile();
        let mut out = Vec::new();
        for batch in input.chunks(size) {
            out.extend(shown(&batches.feed_batch(batch.to_vec()).unwrap()));
        }
        out.extend(shown(&batches.end_of_input().unwrap()));
        assert_eq!(out, given, "{size} events at a time\n{vpl}");
        assert_eq!(batches.losses(), LossCounters::default(), "{vpl}");
    }
    assert_eq!(program.losses(), LossCounters::default(), "{vpl}");
    given
}
