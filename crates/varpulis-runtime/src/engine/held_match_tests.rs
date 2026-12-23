//! What a match takes of the bytes of its input event (ADR-009): as many as a
//! copy of the event it becomes. Where the input event has one byte fewer
//! left, the match is not given, takes nothing, and counts in `calls_cut`.

use super::budget::{begin_input, input_bytes};
use super::{evaluator, Engine, EvalBudget};
use crate::event::Event;
use crate::event_file::EventFileParser;

/// Programs whose stream `S` gives one match, and their events. The last one
/// completes it.
const MATCHES: &[(&str, &str)] = &[
    (
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        "@1s A { x: 1 }\n@2s B { x: 2.5, y: true }",
    ),
    // A string, a list and a map, one in the other, and an empty text.
    (
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        r#"{"event_type": "A", "timestamp": 1000, "s": "abc", "xs": [1, "two", [3, {"k": "v"}]], "none": null}
           {"event_type": "B", "timestamp": 2000, "m": {"k": "a", "n": {"s": "bcd", "xs": []}}, "s": ""}"#,
    ),
    // The time and the type of an event are read in the place of a field of
    // that name, and of an event that has none.
    (
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        "@1s A { timestamp: \"a text that no field of the match holds\", x: 1 }\n\
         @2s B { event_type: \"other\", x: 2 }",
    ),
    // No usable time: no `b_timestamp`, no duration, and a mark.
    (
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        r#"{"event_type": "A", "timestamp": 1000, "x": 1}
           {"event_type": "B", "@timestamp": "noon", "x": 2}"#,
    ),
    // Two events at one time: no rate. A step without a name gives no field.
    (
        "stream S = A\n    -> B as b\n    .within(1h)",
        "@1s A { x: 1 }\n@1s B { x: 2 }",
    ),
    // Under a key.
    (
        "stream S = A as a\n    -> B as b\n    .partition_by(user)\n    .within(1h)",
        "@1s A { user: \"ada\", x: 1 }\n@2s B { user: \"ada\", x: 2 }",
    ),
    // A step that takes several events, all of them read: the fields are
    // those of its last one.
    (
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n    \
         .longest()\n    .where(b[1].n == 2)",
        "@1s A { x: 1 }\n@2s B { n: 1, s: \"one\" }\n@3s B { n: 2, t: \"three\" }\n@4s C { x: 2 }",
    ),
    // What time completes: an absence.
    (
        "pattern Alone = A as a -> NOT B within 10s\n\nstream S = Alone",
        "@1s A { s: \"abc\", x: 1 }\n@30s B { x: 1 }",
    ),
    // The match of a match.
    (
        "stream P = A as a\n    -> B as b\n    .within(1h)\n\n\
         stream S = P as p\n    -> C as c\n    .within(1h)",
        "@1s A { s: \"abc\" }\n@2s B { s: \"defg\" }\n@3s C { x: 1 }",
    ),
    // Joins: under the names of the sources, and bare from the first.
    (
        "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        "@1s A { k: \"ada\", x: 1 }\n@2s B { k: \"ada\", x: 2.5, s: \"abc\" }",
    ),
    (
        "stream S = left_join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        "@1s A { k: \"ada\", x: 1, s: \"abc\" }",
    ),
    // A source by its second name too, and one without a usable time.
    (
        "stream Big = A\n    .where(x > 0)\n\n\
         stream S = join(Big, B)\n    .on(A.k == B.k)\n    .window(1m)",
        r#"{"event_type": "A", "timestamp": 1000, "k": 7, "x": 1, "xs": [1, 2]}
           {"event_type": "B", "@timestamp": "noon", "k": 7, "timestamp": "never"}"#,
    ),
];

/// What the stream `S` of `vpl` gives for `events`, the last of which has
/// `bytes` bytes to spend, and how many matches were cut.
fn given(vpl: &str, events: &str, bytes: u64) -> (Vec<Event>, u64) {
    let vpl = format!("connector Out = console()\n\n{vpl}\n    .to(Out)\n");
    let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let mut engine = Engine::new_sync();
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let events = EventFileParser::parse(events).unwrap();
    let mut events: Vec<Event> = events.into_iter().map(|timed| timed.event).collect();
    let last = events.pop().unwrap();
    let before = engine.process_batch_sync_collect(events).unwrap();
    assert!(before.is_empty(), "{vpl}\n{before:?}");
    engine.set_event_budget(EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), bytes));
    let given = engine.process_batch_sync_collect(vec![last]).unwrap();
    (given, engine.loss_counters().calls_cut)
}

/// The bytes a copy of `event` takes of its input event's.
fn bytes_of_a_copy(event: &Event) -> u64 {
    let budget = EvalBudget::EVENT_DEFAULT;
    let _input = begin_input(Some(budget));
    assert!(evaluator::hold_copy(event));
    budget.bytes() - input_bytes()
}

#[test]
fn a_match_takes_the_bytes_of_a_copy_of_the_event_it_becomes() {
    let mut wrong = String::new();
    for (vpl, events) in MATCHES {
        let (matches, cut) = given(vpl, events, EvalBudget::EVENT_DEFAULT.bytes());
        let ([matched], 0) = (&matches[..], cut) else {
            wrong.push_str(&format!("{vpl}\n{cut} cut, {matches:?}\n\n"));
            continue;
        };
        let bytes = bytes_of_a_copy(matched);
        let (whole, with_all) = given(vpl, events, bytes);
        let (none, with_one_fewer) = given(vpl, events, bytes - 1);
        let same = matches!(&whole[..], [again] if again.data == matched.data);
        if !same || with_all != 0 || !none.is_empty() || with_one_fewer != 1 {
            wrong.push_str(&format!(
                "{vpl}\n{bytes} bytes for {:?}:\n{with_all} cut, {whole:?}\none fewer: \
                 {with_one_fewer} cut, {none:?}\n\n",
                matched.data
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
}
