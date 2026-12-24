//! A time window restored from a snapshot goes on as the window that never
//! stopped: it takes and refuses the same events, gives the same results in
//! the same order, and counts the same. Each case holds a time inside one
//! millisecond of a window's edge, which a snapshot keeps to the
//! nanosecond.

use serde_json::{from_slice, Value as Json};
use varpulis_engine::{CompileOptions, Program};

const TUMBLING: &str = "event T:\n    k: int\n\n\
    stream W = T\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n";

const SLIDING: &str = "event T:\n    k: int\n\n\
    stream W = T\n    .window(1s, sliding: 500ms)\n    .aggregate(n: count())\n    .emit(n: n)\n";

const SESSION: &str = "event T:\n    k: int\n\n\
    stream W = T\n    .window(session: 1s)\n    .aggregate(n: count())\n    .emit(n: n)\n";

const PARTITIONED: &str = "event T:\n    k: int\n\n\
    stream W = T\n    .partition_by(k)\n    .window(1s)\n    .aggregate(n: count())\n    \
    .emit(k: k, n: n)\n";

const PARTITIONED_SLIDING: &str = "event T:\n    k: int\n\n\
    stream W = T\n    .partition_by(k)\n    .window(1s, sliding: 500ms)\n    \
    .aggregate(n: count())\n    .emit(k: k, n: n)\n";

/// What one event, or the end of the input, gives: the results, then the
/// events counted late.
type Gives = (Vec<String>, u64);

fn compile(src: &str) -> Program {
    Program::compile_with(src, &CompileOptions::new()).unwrap_or_else(|e| panic!("{e}"))
}

fn results(emits: &[varpulis_engine::Emit]) -> Vec<String> {
    emits
        .iter()
        .map(|e| {
            let json = e.to_json();
            match json.get("k") {
                Some(k) => format!("k={k} n={}", json["n"]),
                None => format!("n={}", json["n"]),
            }
        })
        .collect()
}

/// An event `T` of key `k` at `09:00:<at>`.
fn feed(p: &mut Program, k: i64, at: &str) -> Gives {
    let before = p.losses().late_events;
    let json = format!(r#"{{"k": {k}, "timestamp": "2026-12-01T09:00:{at}Z"}}"#);
    let emits = p.feed_json("T", json.as_bytes()).unwrap();
    (results(&emits), p.losses().late_events - before)
}

fn end(p: &mut Program) -> Gives {
    let before = p.losses().late_events;
    let emits = p.end_of_input().unwrap();
    (results(&emits), p.losses().late_events - before)
}

/// `events` into a program that never stops, and into one restored from
/// its snapshot after the first `cut`: what each gives for each later
/// event, then at the end of the input.
fn both(src: &str, events: &[(i64, &str)], cut: usize) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = compile(src);
    for &(k, at) in &events[..cut] {
        feed(&mut never, k, at);
    }
    let mut back = compile(src);
    back.restore(&never.snapshot().unwrap()).unwrap();
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for &(k, at) in &events[cut..] {
        a.push(feed(&mut never, k, at));
        b.push(feed(&mut back, k, at));
    }
    a.push(end(&mut never));
    b.push(end(&mut back));
    (a, b)
}

fn gives(results: &[&str], late: u64) -> Gives {
    (results.iter().map(|r| (*r).to_string()).collect(), late)
}

/// The window [0.0007 s, 1.0007 s) has given its result: an event at
/// 1.0005 s is too late, before and after a restore.
#[test]
fn a_restored_tumbling_window_refuses_what_it_refused_before() {
    let events = [
        (1, "00.000700"),
        (2, "01.500000"),
        (3, "01.000500"),
        (4, "03.000000"),
    ];
    let (never, back) = both(TUMBLING, &events, 2);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The window's clock is at 2.0007 s: an event at 1.0004 s would open a
/// window that ended at 2.0004 s, which the clock has passed.
#[test]
fn a_restored_tumbling_window_keeps_its_clock() {
    let events = [
        (1, "00.000000"),
        (2, "02.000700"),
        (3, "01.000400"),
        (4, "05.000000"),
    ];
    let (never, back) = both(TUMBLING, &events, 2);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The first window is [0.0007 s, 1.0007 s), the next [0.5007 s,
/// 1.5007 s): an event at 1.5003 s does not close it.
#[test]
fn a_restored_sliding_window_starts_its_next_window_where_it_would_have() {
    let events = [
        (1, "00.000700"),
        (2, "00.600000"),
        (3, "01.200000"),
        (4, "01.500300"),
        (5, "03.000000"),
    ];
    let (never, back) = both(SLIDING, &events, 3);
    assert_eq!(
        never,
        [gives(&[], 0), gives(&["n=3", "n=2"], 0), gives(&["n=1"], 0),]
    );
    assert_eq!(back, never);
}

/// The first window, [0.0007 s, 1.0007 s), has given its result: an event
/// at 1.0004 s is too late.
#[test]
fn a_restored_sliding_window_refuses_what_it_refused_before() {
    let events = [
        (1, "00.000700"),
        (2, "00.600000"),
        (3, "01.200000"),
        (4, "01.000400"),
        (5, "03.000000"),
    ];
    let (never, back) = both(SLIDING, &events, 3);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=2", "n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The window's clock is at 2.0007 s: an event at 1.0004 s would open a
/// series whose first window ended at 2.0004 s, which the clock has passed.
#[test]
fn a_restored_sliding_window_keeps_its_clock() {
    let events = [
        (1, "00.000000"),
        (2, "02.000700"),
        (3, "01.000400"),
        (4, "05.000000"),
    ];
    let (never, back) = both(SLIDING, &events, 2);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The session of the event at 0.0007 s has closed, its gap ending at
/// 1.0007 s: an event at 1.0004 s is too late.
#[test]
fn a_restored_session_refuses_what_it_refused_before() {
    let events = [
        (1, "00.000700"),
        (2, "01.500000"),
        (3, "01.000400"),
        (4, "05.000000"),
    ];
    let (never, back) = both(SESSION, &events, 2);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The clock is at 2.0007 s: an event at 1.0006 s, which joins no session,
/// would open one whose gap ended at 2.0006 s.
#[test]
fn a_restored_session_keeps_its_clock() {
    let events = [
        (1, "00.000000"),
        (2, "02.000700"),
        (3, "01.000600"),
        (4, "05.000000"),
    ];
    let (never, back) = both(SESSION, &events, 2);
    assert_eq!(
        never,
        [gives(&[], 1), gives(&["n=1"], 0), gives(&["n=1"], 0)]
    );
    assert_eq!(back, never);
}

/// The partitions' clock is at 1.5007 s: a new key at 0.5004 s, whose
/// window would end at 1.5004 s, is too late. Key 1's window [0.0007 s,
/// 1.0007 s) has given its result: key 1 at 1.0005 s is too late too.
#[test]
fn restored_partitions_refuse_what_they_refused_before() {
    let events = [
        (1, "00.000700"),
        (2, "00.000900"),
        (1, "01.500700"),
        (3, "00.500400"),
        (1, "01.000500"),
        (2, "03.000000"),
    ];
    let (never, back) = both(PARTITIONED, &events, 3);
    assert_eq!(
        never,
        [
            gives(&[], 1),
            gives(&[], 1),
            gives(&["k=1 n=1"], 0),
            gives(&["k=2 n=1"], 0),
        ]
    );
    assert_eq!(back, never);
}

/// Key 2's next window ends at 1.5003 s and key 1's at 1.5007 s: one event
/// closes both, key 2's first.
#[test]
fn restored_partitions_close_their_windows_in_the_same_order() {
    let events = [
        (2, "00.000300"),
        (1, "00.000700"),
        (1, "00.600000"),
        (2, "00.610000"),
        (1, "01.200000"),
        (2, "01.210000"),
        (3, "01.600000"),
        (3, "04.000000"),
    ];
    let (never, back) = both(PARTITIONED_SLIDING, &events, 6);
    assert_eq!(never[0], gives(&["k=2 n=2", "k=1 n=2"], 0));
    assert_eq!(back, never);
}

/// windows-aggregations.md, "Partitioned Windows": "A count window holds a key
/// while it holds an event of it". So does a program restored from a snapshot
/// that holds a key without one.
#[test]
fn a_count_window_holds_the_keys_of_the_events_it_holds() {
    let src = "stream W = T\n    .partition_by(k)\n    .window(2)\n    \
               .aggregate(n: count())\n    .emit(k: k, n: n)\n";
    let taken = |p: &mut Program| -> Json { from_slice(&p.snapshot().unwrap()).unwrap() };
    let keys = |snapshot: &Json| -> Vec<String> {
        let windows = snapshot["window_states"]["W"]["partitions"].as_object();
        let mut keys: Vec<String> = windows.unwrap().keys().cloned().collect();
        keys.sort();
        // The text of a key that is no string starts with a mark.
        let texts = keys.iter().map(|key| key[1..].to_string());
        texts.collect()
    };
    let mut p = compile(src);
    let events: [(i64, &[&str], &[&str]); 5] = [
        (1, &[], &["n1"]),
        (2, &[], &["n1", "n2"]),
        (1, &["k=1 n=2"], &["n2"]),
        (1, &[], &["n1", "n2"]),
        (2, &["k=2 n=2"], &["n1"]),
    ];
    for (k, given, held) in events {
        assert_eq!(feed(&mut p, k, "00"), gives(given, 0));
        assert_eq!(keys(&taken(&mut p)), held);
    }

    let mut emptied = taken(&mut p);
    let windows = &mut emptied["window_states"]["W"]["partitions"];
    windows["\u{1}n1"]["events"] = Json::Array(Vec::new());
    // Without an event, it is of version 2.
    emptied["events"] = Json::Array(Vec::new());
    emptied["version"] = 2.into();
    let mut back = compile(src);
    back.restore(emptied.to_string().as_bytes()).unwrap();
    assert!(keys(&taken(&mut back)).is_empty());
}
