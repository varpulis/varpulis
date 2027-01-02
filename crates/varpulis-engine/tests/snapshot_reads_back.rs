//! A restore reads back what the snapshot holds: each float, values nested
//! as deep as the engine holds them, the order of an event's fields and of
//! a match's aliases. A document, a value or a partition key nested deeper
//! is refused with an error, and the program is left as it was. The depth
//! tests run on a thread with a 2 MiB stack.
//!
//! The tests run in a build that writes JSON and in one that writes
//! MessagePack (`--features varpulis-runtime/binary-codec`). A test that
//! reads the snapshot's text reads its JSON: in the second build, the
//! snapshot read and written again as JSON ([`json_of`]).
//!
//! The snapshot in `fixtures/snapshot_with_float_nested_key.json` was
//! written by `Program::snapshot` at e5e06031, from [`READINGS`] after the
//! first three events of [`readings`], in a build of `varpulis-engine`
//! alone.

use std::sync::Arc;

use chrono::{TimeDelta, TimeZone, Utc};
use varpulis_engine::{Event, Program, Value};
use varpulis_runtime::codec::{self, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;

/// The program the fixture was written from.
const READINGS: &str = "
event Reading:
    site: str
    zone: [int]
    value: float
    detail: {str: [float]}
    seq: int

stream Last3 = Reading
    .partition_by(zone)
    .window(3)
    .aggregate(n: count(), total: sum(value))
    .emit(n: n, total: total)

pattern Rise =
    Reading as a
    -> Reading where value > a.value as b
    within 1h
    partition by site

stream Rises = Rise
    .emit(site: a.site, from: a.value, to: b.value, seq: b.seq)
";

/// A float whose shortest text, `0.013000000000000001`, reads back bit for
/// bit through a correctly rounded parse.
const SHORT_OF: f64 = 0.013000000000000001;

fn reading(second: u32, site: &str, zone: &[i64], value: f64, seq: i64) -> Event {
    let detail = Value::map(
        [
            (
                Arc::<str>::from("limits"),
                Value::array(vec![Value::Float(0.5), Value::Float(1.25)]),
            ),
            (
                Arc::<str>::from("steps"),
                Value::array(vec![Value::Float(value), Value::Float(0.2)]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    Event::new_at(
        "Reading",
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("site", site)
    .with_field(
        "zone",
        Value::array(zone.iter().map(|z| Value::Int(*z)).collect()),
    )
    .with_field("value", value)
    .with_field("detail", detail)
    .with_field("seq", seq)
}

/// The fixture was taken after the first three.
fn readings() -> Vec<Event> {
    vec![
        reading(1, "north", &[1, 2], SHORT_OF, 1),
        reading(2, "south", &[3], 2.5, 2),
        reading(3, "north", &[1, 2], 0.01, 3),
        reading(4, "north", &[1, 2], 0.02, 4),
        reading(5, "south", &[3], 3.5, 5),
        reading(6, "south", &[3], 1.5, 6),
        reading(7, "north", &[1, 2], 0.5, 7),
    ]
}

fn compile(source: &str) -> Program {
    Program::compile(source).unwrap_or_else(|e| panic!("{e}"))
}

/// What a program gives for each event, and then at the end of input: each
/// emit as its stream and its payload.
type Outputs = Vec<Vec<(String, String)>>;

/// What each event gives: its emits, each as its stream and its payload.
fn outputs(program: &mut Program, events: &[Event]) -> Outputs {
    let mut lists: Outputs = events
        .iter()
        .map(|event| {
            program
                .feed(event.clone())
                .unwrap()
                .iter()
                .map(|emit| {
                    (
                        emit.stream.clone(),
                        String::from_utf8(emit.to_payload()).unwrap(),
                    )
                })
                .collect()
        })
        .collect();
    lists.push(
        program
            .end_of_input()
            .unwrap()
            .iter()
            .map(|emit| {
                (
                    emit.stream.clone(),
                    String::from_utf8(emit.to_payload()).unwrap(),
                )
            })
            .collect(),
    );
    lists
}

/// What the events after the first `cut` give, to the program that never
/// stopped, and to one restored from a snapshot taken after them; and the
/// snapshot.
fn across_a_snapshot(source: &str, events: &[Event], cut: usize) -> (Outputs, Outputs, Vec<u8>) {
    let mut never_stopped = compile(source);
    let mut stopped = compile(source);
    for event in &events[..cut] {
        never_stopped.feed(event.clone()).unwrap();
        stopped.feed(event.clone()).unwrap();
    }
    let snapshot = stopped.snapshot().unwrap();
    let mut restored = compile(source);
    restored.restore(&snapshot).unwrap();
    let expected = outputs(&mut never_stopped, &events[cut..]);
    let got = outputs(&mut restored, &events[cut..]);
    (expected, got, snapshot)
}

/// Runs `f` on a thread with a 2 MiB stack.
fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

/// The most objects and arrays a JSON document opens one inside another.
fn json_depth(document: &[u8]) -> usize {
    let (mut open, mut most) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for &byte in document {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                open += 1;
                most = most.max(open);
            }
            b'}' | b']' => open = open.saturating_sub(1),
            _ => {}
        }
    }
    most
}

/// The snapshot's JSON: the snapshot itself in a build that writes JSON,
/// and in one that writes MessagePack, the checkpoint it holds written as
/// JSON.
fn json_of(snapshot: &[u8]) -> String {
    let json = if CheckpointFormat::active() == CheckpointFormat::Json {
        snapshot.to_vec()
    } else {
        let checkpoint: EngineCheckpoint = codec::deserialize(snapshot).unwrap();
        codec::serialize(&checkpoint, CheckpointFormat::Json).unwrap()
    };
    String::from_utf8(json).unwrap()
}

fn nested_list(levels: usize) -> Value {
    (0..levels).fold(Value::Int(7), |inner, _| Value::array(vec![inner]))
}

fn nested_map(levels: usize) -> Value {
    (0..levels).fold(Value::Int(7), |inner, _| {
        Value::map(std::iter::once((Arc::<str>::from("k"), inner)).collect())
    })
}

#[test]
fn a_snapshot_written_at_the_base_resumes_as_the_run_that_never_stopped() {
    let fixture = include_bytes!("fixtures/snapshot_with_float_nested_key.json");
    let events = readings();

    let mut never_stopped = compile(READINGS);
    for event in &events[..3] {
        never_stopped.feed(event.clone()).unwrap();
    }
    let mut restored = compile(READINGS);
    restored.restore(fixture).unwrap();

    // The run opened by the first reading holds its float bit for bit.
    let rises = restored.feed(events[3].clone()).unwrap();
    assert!(
        rises.iter().any(|emit| emit.stream == "Rises"
            && matches!(emit.event.get("from"), Some(Value::Float(f)) if f.to_bits() == SHORT_OF.to_bits())),
        "{rises:?}"
    );

    let mut restored = compile(READINGS);
    restored.restore(fixture).unwrap();
    assert_eq!(
        outputs(&mut restored, &events[3..]),
        outputs(&mut never_stopped, &events[3..])
    );
}

/// NaN, inf and -inf in a window, under its aggregates, and in an open
/// run: the snapshot holds them, a restore reads them back, and the
/// program gives what the program that never stopped gives.
#[test]
fn a_float_that_is_not_finite_comes_back_and_gives_the_same_results() {
    const SOURCE: &str = "
event M:
    k: str
    v: float
    seq: int

stream W = M
    .window(4)
    .aggregate(n: count(), top: max(v), low: min(v), total: sum(v), mean: avg(v))
    .emit(n: n, top: top, low: low, total: total, mean: mean)

pattern Up =
    M as a
    -> M where seq > a.seq as b
    within 1h

stream Ups = Up
    .emit(from: a.v, to: b.v)
";
    let m = |second: u32, v: f64, seq: i64| {
        Event::new_at(
            "M",
            Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
        )
        .with_field("k", "x")
        .with_field("v", v)
        .with_field("seq", seq)
    };
    let events = [
        m(1, f64::NAN, 1),
        m(2, f64::INFINITY, 2),
        m(3, f64::NEG_INFINITY, 3),
        m(4, 2.5, 4),
        m(5, f64::NAN, 5),
        m(6, 1.0, 6),
    ];
    let mut written = String::new();
    for cut in 1..events.len() {
        let (expected, got, snapshot) = across_a_snapshot(SOURCE, &events, cut);
        assert_eq!(got, expected, "cut after {cut}");
        written.push_str(&json_of(&snapshot));
    }
    for float in [
        r#"{"Float":"NaN"}"#,
        r#"{"Float":"inf"}"#,
        r#"{"Float":"-inf"}"#,
    ] {
        assert!(written.contains(float), "{float} in {written}");
    }
}

#[test]
fn values_nested_as_deep_as_values_go_come_back_from_a_window() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str
    seq: int

stream W = D
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";
        let d = |second: u32, deep: Value, seq: i64| {
            Event::new_at(
                "D",
                Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
            )
            .with_field("k", "x")
            .with_field("deep", deep)
            .with_field("seq", seq)
        };
        let events = [
            d(1, nested_list(64), 1),
            d(2, nested_map(64), 2),
            d(3, nested_list(1), 3),
            d(4, nested_map(64), 4),
        ];
        for cut in 1..events.len() {
            let (expected, got, snapshot) = across_a_snapshot(SOURCE, &events, cut);
            assert_eq!(got, expected, "cut after {cut}");
            // Restored, the program writes the same snapshot again.
            let mut restored = compile(SOURCE);
            restored.restore(&snapshot).unwrap();
            let again = restored.snapshot().unwrap();
            assert!(
                again == snapshot,
                "cut after {cut}: {} against {}",
                String::from_utf8_lossy(&again),
                String::from_utf8_lossy(&snapshot)
            );
        }
    });
}

/// The deepest document a snapshot makes: a value of 64 maps in an event,
/// here one of the match that opened a partitioned run, 197 levels of JSON
/// wherever the event is held. It comes back, and the run goes on.
#[test]
fn the_deepest_snapshot_comes_back() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str
    seq: int

pattern Twice =
    D as a
    -> D where seq > a.seq as b
    within 1h
    partition by k

stream Pairs = Twice

pattern Again =
    Pairs as one
    -> Pairs where b_seq > one.b_seq as two
    within 1h
    partition by k

stream Threes = Again
    .emit(k: k, first: one.a_seq, last: two.b_seq)
";
        let d = |second: u32, seq: i64| {
            Event::new_at(
                "D",
                Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
            )
            .with_field("k", "x")
            .with_field("deep", nested_map(64))
            .with_field("seq", seq)
        };
        let events = [d(1, 1), d(2, 2), d(3, 3)];
        let (expected, got, snapshot) = across_a_snapshot(SOURCE, &events, 2);
        assert_eq!(expected.iter().map(Vec::len).sum::<usize>(), 1);
        assert_eq!(got, expected);
        assert_eq!(json_depth(json_of(&snapshot).as_bytes()), 197);
    });
}

/// A value nested one level past the deepest a value goes is refused on
/// writing, with an error that names the depth: a snapshot holds only what
/// a restore reads back.
#[test]
fn a_value_nested_past_the_deepest_a_value_goes_is_refused_on_writing() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str

stream W = D
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";
        for deep in [nested_list(65), nested_map(65)] {
            let mut program = compile(SOURCE);
            program
                .feed(
                    Event::new_at("D", Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, 1).unwrap())
                        .with_field("k", "x")
                        .with_field("deep", deep),
                )
                .unwrap();
            let err = program.snapshot().unwrap_err();
            assert_eq!(
                err.to_string(),
                "snapshot: Serialization error: a list or a map nested deeper than 64 levels"
            );
        }
    });
}

/// The JSON of a snapshot whose variable `x` holds `levels` lists one
/// inside another.
fn document_with_variable(levels: usize) -> String {
    let mut value = String::new();
    for _ in 0..levels {
        value.push_str(r#"{"Array":["#);
    }
    value.push_str(r#"{"Int":1}"#);
    for _ in 0..levels {
        value.push_str("]}");
    }
    format!(
        r#"{{"version":2,"window_states":{{}},"sase_states":{{}},"join_states":{{}},"variables":{{"x":{value}}},"events_processed":0,"output_events_emitted":0}}"#
    )
}

/// The JSON of a snapshot of a partitioned count window holding one
/// partition, empty, filed under a key of `levels` lists one inside
/// another.
fn document_with_partition(levels: usize) -> String {
    let mut text = String::from("\\u0001v");
    for _ in 0..levels {
        text.push_str("a1:");
    }
    text.push_str("i7;");
    format!(
        r#"{{"version":2,"window_states":{{"W":{{"events":[],"window_start_ms":null,"last_emit_ms":null,"partitions":{{"{text}":{{"events":[],"window_start_ms":null}}}}}}}},"sase_states":{{}},"join_states":{{}},"variables":{{}},"events_processed":0,"output_events_emitted":0}}"#
    )
}

const WINDOW: &str = "
event D:
    k: str
    seq: int

stream W = D
    .window(2)
    .aggregate(n: count(), last: max(seq))
    .emit(n: n, last: last)
";

const PARTITIONED: &str = "
event D:
    k: str
    seq: int

stream W = D
    .partition_by(k)
    .window(2)
    .aggregate(n: count(), last: max(seq))
    .emit(n: n, last: last)
";

fn d(second: u32, seq: i64) -> Event {
    Event::new_at(
        "D",
        Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
    )
    .with_field("k", "x")
    .with_field("seq", seq)
}

/// A refused restore leaves the program as it was: it goes on as a
/// program that was never given the snapshot.
fn left_as_it_was(source: &str, program: &mut Program) {
    let events = [d(1, 1), d(2, 2), d(3, 3)];
    assert_eq!(
        outputs(program, &events),
        outputs(&mut compile(source), &events)
    );
}

#[test]
fn a_json_snapshot_nested_ten_thousand_levels_deep_is_refused() {
    on_small_stack(|| {
        let document = document_with_variable(5_000);
        let mut program = compile(WINDOW);
        program.feed(d(0, 0)).unwrap();
        let mut fresh = compile(WINDOW);
        fresh.feed(d(0, 0)).unwrap();
        let err = program.restore(document.as_bytes()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "snapshot: Serialization error: a document nested deeper than 203 levels"
        );
        let events = [d(1, 1), d(2, 2), d(3, 3)];
        assert_eq!(outputs(&mut program, &events), outputs(&mut fresh, &events));
    });
}

#[test]
fn a_value_nested_past_the_deepest_a_value_goes_is_refused_on_reading() {
    on_small_stack(|| {
        let mut program = compile(WINDOW);
        program
            .restore(document_with_variable(64).as_bytes())
            .unwrap();
        let mut program = compile(WINDOW);
        let err = program
            .restore(document_with_variable(65).as_bytes())
            .unwrap_err();
        assert!(
            err.to_string().starts_with(
                "snapshot: Serialization error: a list or a map nested deeper than 64 levels"
            ),
            "{err}"
        );
        left_as_it_was(WINDOW, &mut program);
    });
}

#[test]
fn a_partition_key_nested_past_the_deepest_a_value_goes_is_refused() {
    on_small_stack(|| {
        let mut program = compile(PARTITIONED);
        program
            .restore(document_with_partition(64).as_bytes())
            .unwrap();
        let mut program = compile(PARTITIONED);
        let err = program
            .restore(document_with_partition(65).as_bytes())
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "snapshot: Serialization error: a partition key nested deeper than 64 levels"
        );
        left_as_it_was(PARTITIONED, &mut program);
    });
}

/// An event's fields come out of a restored program in the order the
/// program that never stopped gives them: the snapshot writes them, and
/// reads them back, in order. A stream with a `.to()` and no `.emit()`
/// passes on, under its name, the events a window held with their fields as
/// they are, and each match with the fields of the events its run holds.
#[test]
fn an_events_fields_keep_their_order_through_a_snapshot() {
    const SOURCE: &str = "
connector Out = console()

event M:
    zone: str
    alpha: int
    mid: int
    seq: int

stream Held = M
    .window(3)
    .to(Out)

pattern Three =
    M as first
    -> M where seq > first.seq as second
    -> M where seq > second.seq as third
    within 1h

stream Matches = Three
    .to(Out)
";
    let m = |second: u32, seq: i64| {
        Event::new_at(
            "M",
            Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, second).unwrap(),
        )
        .with_field("zone", "z9")
        .with_field("seq", seq)
        .with_field("mid", 5)
        .with_field("alpha", 1)
        .with_field("omega", 26)
        .with_field("beta", 2)
    };
    let events = [m(1, 1), m(2, 2), m(3, 3), m(4, 4), m(5, 5), m(6, 6)];
    for cut in 1..events.len() {
        let (expected, got, snapshot) = across_a_snapshot(SOURCE, &events, cut);
        // The window's events go on as `Held`, and the matches as
        // `Matches`, as they would if a stream read them.
        for kind in ["Held", "Matches"] {
            assert!(
                expected.iter().flatten().any(|(name, _)| name == kind),
                "cut after {cut}: no {kind} in {expected:?}"
            );
        }
        assert_eq!(got, expected, "cut after {cut}");
        // Each event the snapshot holds lists its fields in its order.
        let text = json_of(&snapshot);
        let held: Vec<&str> = text.split(r#""fields":{"#).skip(1).collect();
        assert!(!held.is_empty(), "cut after {cut}: {text}");
        for fields in held {
            let after_seq = fields
                .strip_prefix(r#""zone":{"String":"z9"},"seq":{"Int":"#)
                .map(|rest| rest.trim_start_matches(|c: char| c.is_ascii_digit()));
            assert!(
                after_seq.is_some_and(|rest| rest.starts_with(
                    r#"},"mid":{"Int":5},"alpha":{"Int":1},"omega":{"Int":26},"beta":{"Int":2}}"#
                )),
                "cut after {cut}: {fields}"
            );
        }
    }
}

/// What a program over matches gives across a snapshot taken after each of
/// `events`: the restored program gives what the program that never
/// stopped gives, and something is given after some cut.
fn matches_come_back(source: &str, events: &[Event]) {
    let mut given = 0;
    for cut in 1..events.len() {
        let (expected, got, _) = across_a_snapshot(source, events, cut);
        assert_eq!(got, expected, "cut after {cut}");
        given += expected.iter().map(Vec::len).sum::<usize>();
    }
    assert!(given > 0, "nothing given after any cut");
}

/// A trend that waits for its first point keeps its base once an event that
/// the absence before it forbids has come. The run says so in a field that
/// comes after one that has no value.
#[test]
fn a_trend_whose_base_an_absence_holds_comes_back() {
    const SOURCE: &str = "
pattern Rise =
    A as a
    -> NOT X
    -> B as b
    -> all C.increasing(v) as c
    within 1h

stream Rises = Rise
    .each()
    .emit(base: b.v, v: c.v)
";
    let events: Vec<Event> = [("A", 0), ("B", 10), ("X", 0), ("B", 5), ("C", 7), ("C", 12)]
        .into_iter()
        .zip(0..)
        .map(|((of, v), second)| {
            let at = Utc.with_ymd_and_hms(2026, 12, 31, 7, 0, second).unwrap();
            Event::new_at(of, at).with_field("v", v)
        })
        .collect();
    let given = outputs(&mut compile(SOURCE), &events);
    assert_eq!(
        given.concat().len(),
        1,
        "the rise from the first B: {given:?}"
    );
    matches_come_back(SOURCE, &events);
}

/// A closure goes on while the `and` after it only holds events. The run says, past a field
/// that has nothing to say, how many it had taken as each of these was read: of two at one
/// time, the one read first came first, and past its list the closure still has its last.
#[test]
fn what_a_closure_had_taken_as_an_event_waited_comes_back() {
    const SOURCE: &str = "
pattern P =
    A as a
    -> all B as b
    -> (E as c and D where v == c.v as d)
    within 1h

stream S = P
    .longest()
    .emit(n: count(b), last: b.seq, d: d.seq, more: _kleene_truncated ?? 0)
";
    let at = |minute: u32| Utc.with_ymd_and_hms(2026, 12, 31, 7, minute, 0).unwrap();
    let event = |of: &str, minute: u32, seq: i64, v: i64| {
        let event = Event::new_at(of, at(minute));
        event.with_field("seq", seq).with_field("v", v)
    };
    let one_time = [
        event("A", 1, 1, 0),
        event("B", 2, 2, 0),
        event("D", 2, 3, 7),
        event("B", 2, 4, 0),
        event("E", 3, 5, 7),
    ];
    let mut past_the_list = vec![event("A", 1, 1, 0)];
    past_the_list.extend((2..24).map(|seq| event("B", 2, seq, 0)));
    past_the_list.extend([event("D", 2, 24, 7), event("B", 2, 25, 0)]);
    past_the_list.push(event("E", 3, 26, 7));
    for (events, expected) in [
        (&one_time[..], [1, 2, 3, 0]),
        (&past_the_list, [20, 23, 24, 2]),
    ] {
        let given = outputs(&mut compile(SOURCE), events).concat();
        assert_eq!(given.len(), 1, "{given:?}");
        let given: serde_json::Value = serde_json::from_str(&given[0].1).unwrap();
        let given = ["n", "last", "d", "more"].map(|field| given[field].as_i64().unwrap());
        assert_eq!(given, expected);
        matches_come_back(SOURCE, events);
    }
}

/// An event read late waits in the `and` too, and the closure had taken less by its time than as
/// those that waited before it were read: it had all its events as the first was, or not. One
/// of them without a usable time came after the late one, as it was read.
#[test]
fn what_a_closure_had_taken_by_the_time_of_an_event_read_late_comes_back() {
    const SOURCE: &str = "
pattern P =
    A as a
    -> all B as b
    -> (E as c and D where v == c.v as d)
    within 1h

stream S = P
    .longest()
    .emit(n: count(b), last: b.seq, d: d.seq)
";
    let event = |of: &str, minute: u32, seq: i64, v: i64| {
        let at = Utc.with_ymd_and_hms(2026, 12, 31, 7, minute, 0).unwrap();
        let event = Event::new_at(of, at);
        event.with_field("seq", seq).with_field("v", v)
    };
    let b = |minute: u32| event("B", minute, i64::from(minute), 0);
    for (last, timed, more) in [
        (5, true, true),
        (5, true, false),
        (5, false, true),
        (5, false, false),
        (28, true, true),
        (28, true, false),
    ] {
        let mut events = vec![event("A", 1, 1, 0)];
        events.extend((2..last).map(b));
        events.push(if timed {
            b(last)
        } else {
            b(last).with_field("@time_unreadable", true)
        });
        events.push(event("D", last, 101, 8));
        // Right after the third from the last that the closure took.
        events.push(event("D", last - 2, 102, 7));
        if more {
            events.push(b(last + 1));
        }
        events.push(event("E", last + 2, 103, 7));
        let given = outputs(&mut compile(SOURCE), &events).concat();
        assert_eq!(given.len(), 1, "{last} {timed} {more}: {given:?}");
        let given: serde_json::Value = serde_json::from_str(&given[0].1).unwrap();
        assert_eq!(given["d"], 102);
        // Past its list of twenty the closure knows its last event alone.
        if last < 20 {
            assert_eq!((&given["n"], &given["last"]), (&2.into(), &3.into()));
        }
        matches_come_back(SOURCE, &events);
    }
}

/// The second login comes past the hour of the first, which waits on for a
/// reading: none has been read. The one read next is stamped past that hour and
/// ends it. So the reading that comes after, stamped inside the hour, finds no
/// login, in the program put back from a snapshot in between too.
#[test]
fn a_run_that_is_over_does_not_come_back() {
    const SOURCE: &str = "
pattern Rise =
    Login as l
    -> all Reading.increasing(v) as r
    -> NOT Logout
    within 1h

stream Rises = Rise
    .emit(login: l.v, v: r.v)
";
    let events: Vec<Event> = [
        ("Login", 0, 1),
        ("Login", 90, 2),
        ("Reading", 95, 3),
        ("Reading", 30, 5),
        ("Logout", 200, 0),
    ]
    .into_iter()
    .map(|(of, minute, v)| {
        let start = Utc.with_ymd_and_hms(2026, 12, 31, 7, 0, 0).unwrap();
        Event::new_at(of, start + TimeDelta::minutes(minute)).with_field("v", v)
    })
    .collect();
    let given = outputs(&mut compile(SOURCE), &events);
    assert_eq!(given.concat().len(), 1, "the second login's: {given:?}");
    matches_come_back(SOURCE, &events);
}

/// The second login of a user comes past the hour of the first, which is of its
/// group no more and waits on for a reading: none has been read. The one read next,
/// of another user, is stamped past that hour, and ends it. So the reading of the
/// first user that comes after, stamped inside the hour, finds no login: in the
/// program put back from a snapshot in between too, though nothing the pattern
/// reads has said that the hour was over when it was taken.
#[test]
fn a_run_set_aside_from_its_group_comes_back_aside() {
    let by_key = "within 1h partition by user";
    let by_group = "within 1h";
    for (of_the_user, ends) in [("", by_key), (" and user == l.user", by_group)] {
        let source = format!(
            "
pattern Rise =
    Login as l
    -> all Reading where v > r.v{of_the_user} as r
    -> NOT Logout
    {ends}

stream Rises = Rise
    .emit(login: l.v, v: r.v)
"
        );
        let events: Vec<Event> = [
            ("Login", 0, "one", 1),
            ("Login", 90, "one", 2),
            ("Login", 91, "two", 3),
            ("Reading", 95, "two", 4),
            ("Reading", 30, "one", 5),
            ("Logout", 200, "one", 0),
            ("Logout", 201, "two", 0),
        ]
        .into_iter()
        .map(|(of, minute, user, v)| {
            let start = Utc.with_ymd_and_hms(2026, 12, 31, 7, 0, 0).unwrap();
            let event = Event::new_at(of, start + TimeDelta::minutes(minute));
            event.with_field("user", user).with_field("v", v)
        })
        .collect();
        let given = outputs(&mut compile(&source), &events);
        assert_eq!(given.concat().len(), 1, "the other user's: {given:?}");
        matches_come_back(&source, &events);
    }
}

/// A run of an `and` that is over is written as long as the pattern keeps it: what is
/// held for an absence at the time of an event of its `and` stands beside that one.
#[test]
fn a_run_of_an_and_that_is_over_is_written_with_what_stands_beside_it() {
    const SOURCE: &str = "
pattern Taken =
    (Logon as l and Virus as v) -> Upload as u -> NOT Ack
    within 10m

stream Out = Taken
    .emit(logon: l.v, virus: v.v, upload: u.v)
";
    let events: Vec<Event> = [
        ("Logon", 5, 1),
        ("Ack", 5, 2),
        ("Logon", 17, 3),
        ("Virus", 17, 4),
        ("Ack", 20, 5),
        ("Upload", 21, 6),
        ("Ack", 40, 7),
    ]
    .into_iter()
    .map(|(of, minute, v)| {
        let start = Utc.with_ymd_and_hms(2026, 12, 31, 7, 0, 0).unwrap();
        Event::new_at(of, start + TimeDelta::minutes(minute)).with_field("v", v)
    })
    .collect();
    let given = outputs(&mut compile(SOURCE), &events);
    assert_eq!(given.concat().len(), 1, "the second logon's: {given:?}");
    matches_come_back(SOURCE, &events);
}

/// A pattern's matches of events that hold a value 64 levels deep, passed
/// on whole to a window, which reads the value of an event they took: the
/// snapshot is written, and the program comes back from it.
#[test]
fn matches_of_events_64_levels_deep_come_back_from_a_window() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str
    seq: int

pattern Twice =
    D as a
    -> D where seq > a.seq as b
    within 1h

stream W = Twice
    .window(3)
    .aggregate(n: count(), deep: last(first(b).deep))
    .emit(n: n, deep: deep)
";
        let events: Vec<Event> = (1..=6)
            .map(|i| d(i, i64::from(i)).with_field("deep", nested_list(64)))
            .collect();
        matches_come_back(SOURCE, &events);
    });
}

/// The same, with the value 64 levels deep built by the program: `nest(63)`
/// is 63 lists around an empty one.
#[test]
fn matches_of_a_value_the_program_built_come_back_from_a_window() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str
    seq: int

fn nest(n: int) -> any:
    var x = []
    for i in 0..n:
        x := [x]
    return x

stream E = D
    .emit(k: k, seq: seq, deep: nest(63))

pattern Twice =
    E as a
    -> E where seq > a.seq as b
    within 1h

stream W = Twice
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";
        let events: Vec<Event> = (1..=6).map(|i| d(i, i64::from(i))).collect();
        matches_come_back(SOURCE, &events);
    });
}

/// Patterns over the matches of patterns over a value the program built 64
/// levels deep: each match holds the matches it took, whose events nest the
/// document no deeper however long the chain is.
#[test]
fn a_chain_of_patterns_over_a_value_the_program_built_comes_back() {
    on_small_stack(|| {
        const SOURCE: &str = "
event D:
    k: str
    seq: int

fn nest(n: int) -> any:
    var x = []
    for i in 0..n:
        x := [x]
    return x

stream E = D
    .emit(k: k, seq: seq, deep: nest(63))

pattern Twice =
    E as a
    -> E where seq > a.seq as b
    within 1h

stream M1 = Twice

pattern Again =
    M1 as x
    -> M1 as y
    within 1h

stream M2 = Again

pattern Third =
    M2 as p
    -> M2 as q
    within 1h

stream W = Third
    .window(3)
    .aggregate(n: count())
    .emit(n: n)
";
        let events: Vec<Event> = (1..=6).map(|i| d(i, i64::from(i))).collect();
        matches_come_back(SOURCE, &events);
    });
}

/// A checkpoint made in memory, with no bytes between
/// `Engine::create_checkpoint` and `Engine::restore_checkpoint`, of an
/// engine holding a variable a host set 100 levels deep. The restore
/// refuses it with the error writing it gives, before it changes anything:
/// the variable, the count of events and the window are those of an engine
/// that was never given it.
#[test]
fn an_in_memory_checkpoint_holding_a_value_past_64_levels_is_refused() {
    on_small_stack(|| {
        let program = varpulis_parser::parse(
            "var x = 1\n\nevent D:\n    k: str\n\nstream W = D\n    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        )
        .unwrap();
        let mut engine = varpulis_runtime::Engine::new_sync();
        engine.load(&program).unwrap();
        engine.process_batch_sync_collect(vec![d(1, 1)]).unwrap();
        engine.set_variable("x", nested_list(100)).unwrap();
        let checkpoint = engine.create_checkpoint();
        let written = codec::serialize(&checkpoint, CheckpointFormat::active()).unwrap_err();

        let mut restored = varpulis_runtime::Engine::new_sync();
        restored.load(&program).unwrap();
        let refused = restored.restore_checkpoint(&checkpoint).unwrap_err();
        assert_eq!(refused.to_string(), written.to_string());
        assert_eq!(
            refused.to_string(),
            "Serialization error: a list or a map nested deeper than 64 levels"
        );
        assert_eq!(restored.get_variable("x"), Some(&Value::Int(1)));
        assert_eq!(restored.metrics().events_processed, 0);
        // The window holds no event: the first fills half of it.
        let first = restored.process_batch_sync_collect(vec![d(2, 2)]).unwrap();
        assert!(first.is_empty(), "{first:?}");
        let second = restored.process_batch_sync_collect(vec![d(3, 3)]).unwrap();
        assert_eq!(second.len(), 1, "{second:?}");
        assert_eq!(second[0].get("n"), Some(&Value::Int(2)));
    });
}
