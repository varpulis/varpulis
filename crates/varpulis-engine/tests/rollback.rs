//! A program restored from its own snapshot after it went on past it, a
//! rollback, goes on as the program that never stopped: the restore gives
//! what a restore into a program just compiled gives, whatever the program
//! did since the snapshot. A snapshot the restore refuses leaves the
//! program as it was.

use varpulis_engine::{CompileOptions, EvalBudget, Program};
use varpulis_runtime::codec::deserialize;
use varpulis_runtime::persistence::EngineCheckpoint;

const TUMBLING: &str = "event T:\n    k: int\n    v: int\n\n\
    stream W = T\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n";

const PARTITIONED: &str = "event T:\n    k: int\n    v: int\n\n\
    stream W = T\n    .partition_by(k)\n    .window(1s)\n    .aggregate(n: count())\n    \
    .emit(k: k, n: n)\n";

const PARTITIONED_COUNT: &str = "event T:\n    k: int\n    v: int\n\n\
    stream W = T\n    .partition_by(k)\n    .window(2)\n    .aggregate(n: count(), s: sum(v))\n    \
    .emit(k: k, n: n, s: s)\n";

const SESSION: &str = "event T:\n    k: int\n    v: int\n\n\
    stream W = T\n    .partition_by(k)\n    .window(session: 400ms)\n    \
    .aggregate(n: count(), s: sum(v))\n    .emit(k: k, n: n, s: s)\n";

/// A sequence partitioned by `k`, each run open 1 s.
const SEQUENCE: &str = "event T:\n    k: int\n    v: int\n\n\
    event U:\n    k: int\n    v: int\n\n\
    pattern TU = T as t -> U as u within 1s partition by k\n\n\
    stream M = TU\n    .emit(k: t.k, t: t.v, u: u.v)\n";

/// A run of key `k` that no `U` of the same key follows within 1 s.
const ABSENCE: &str = "event T:\n    k: int\n    v: int\n\n\
    event U:\n    k: int\n    v: int\n\n\
    pattern NoU = T as t\n    -> NOT U where k == t.k\n    within 1s\n    partition by k\n\n\
    stream Missing = NoU\n    .emit(k: t.k, v: t.v)\n";

/// An event: its type, `k`, `v`, and its time as `<seconds>.<fraction>`
/// after 09:00.
type Ev = (&'static str, i64, i64, &'static str);

/// What one event, or the end of the input, gives: each result, then what
/// it added to each count of what was lost.
type Gives = (Vec<String>, Vec<(&'static str, u64)>);

fn compile(src: &str, budget: EvalBudget) -> Program {
    let mut p =
        Program::compile_with(src, &CompileOptions::new()).unwrap_or_else(|e| panic!("{e}"));
    p.set_event_budget(budget);
    p
}

fn delta(p: &Program, before: &[(&'static str, u64)]) -> Vec<(&'static str, u64)> {
    p.losses()
        .iter()
        .zip(before)
        .map(|((n, a), (_, b))| (n, a - b))
        .collect()
}

fn feed(p: &mut Program, &(ty, k, v, at): &Ev) -> Gives {
    let before: Vec<_> = p.losses().iter().collect();
    let json = format!(r#"{{"k": {k}, "v": {v}, "timestamp": "2026-12-01T09:00:{at}Z"}}"#);
    let emits = p.feed_json(ty, json.as_bytes()).unwrap();
    (
        emits.iter().map(|e| e.to_json().to_string()).collect(),
        delta(p, &before),
    )
}

fn end(p: &mut Program) -> Gives {
    let before: Vec<_> = p.losses().iter().collect();
    let emits = p.end_of_input().unwrap();
    (
        emits.iter().map(|e| e.to_json().to_string()).collect(),
        delta(p, &before),
    )
}

/// `events` into a program that never stops, and into one that took the
/// first `cut`, was snapshotted there, went on `ahead` more, and was
/// restored from that snapshot: what each gives for each event from `cut`
/// on, then at the end of the input.
fn rolled_back(
    src: &str,
    events: &[Ev],
    cut: usize,
    ahead: usize,
    budget: EvalBudget,
) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = compile(src, budget);
    let mut back = compile(src, budget);
    for e in &events[..cut] {
        feed(&mut never, e);
        feed(&mut back, e);
    }
    let snapshot = back.snapshot().unwrap();
    for e in &events[cut..(cut + ahead).min(events.len())] {
        feed(&mut back, e);
    }
    back.restore(&snapshot).unwrap();
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for e in &events[cut..] {
        a.push(feed(&mut never, e));
        b.push(feed(&mut back, e));
    }
    a.push(end(&mut never));
    b.push(end(&mut back));
    (a, b)
}

fn results(gives: &[Gives]) -> Vec<String> {
    gives.iter().flat_map(|g| g.0.iter().cloned()).collect()
}

/// The program went on to 5.1 s before it was rolled back to 0.5 s: the
/// window [0 s, 1 s) closes at 5 s again, not at 0.9 s.
#[test]
fn a_program_rolled_back_goes_on_as_the_one_that_never_stopped() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.500000"),
        // the snapshot
        ("T", 3, 3, "00.900000"),
        ("T", 4, 4, "05.000000"),
        ("T", 5, 5, "05.100000"),
    ];
    let (never, back) = rolled_back(TUMBLING, &events, 2, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(results(&never).len(), 2);
    assert_eq!(back, never);
}

/// Rolled back from 5.1 s to 0.5 s, the program takes 1.5 s and 3 s again,
/// as the one that never stopped: neither is late.
#[test]
fn a_program_rolled_back_takes_again_what_it_took_after_the_snapshot() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.500000"),
        // the snapshot
        ("T", 3, 3, "01.500000"),
        ("T", 4, 4, "03.000000"),
        ("T", 5, 5, "05.100000"),
    ];
    let (never, back) = rolled_back(TUMBLING, &events, 2, 3, EvalBudget::EVENT_DEFAULT);
    let late: u64 = never
        .iter()
        .flat_map(|g| &g.1)
        .filter(|(n, _)| *n == "late_events")
        .map(|(_, c)| c)
        .sum();
    assert_eq!((results(&never).len(), late), (4, 0));
    assert_eq!(back, never);
}

/// Each key's window closes where it would have.
#[test]
fn rolled_back_partitions_go_on_as_those_that_never_stopped() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.200000"),
        ("T", 1, 3, "00.400000"),
        // the snapshot
        ("T", 2, 4, "00.900000"),
        ("T", 1, 5, "03.000000"),
        ("T", 2, 6, "03.100000"),
    ];
    let (never, back) = rolled_back(PARTITIONED, &events, 3, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(back, never);
}

/// A count window's partitions opened after the snapshot are not kept:
/// key 3 counts its events from the snapshot's, none.
#[test]
fn a_rolled_back_count_window_keeps_none_of_the_partitions_opened_since() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.100000"),
        // the snapshot
        ("T", 3, 3, "00.200000"),
        ("T", 1, 4, "00.300000"),
        ("T", 3, 5, "00.400000"),
        ("T", 2, 6, "00.500000"),
    ];
    let (never, back) = rolled_back(PARTITIONED_COUNT, &events, 2, 1, EvalBudget::EVENT_DEFAULT);
    assert_eq!(results(&never).len(), 3);
    assert_eq!(back, never);
}

/// Sessions close on the clock of the snapshot.
#[test]
fn rolled_back_sessions_go_on_as_those_that_never_stopped() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 1, 2, "00.300000"),
        // the snapshot
        ("T", 1, 3, "00.600000"),
        ("T", 2, 4, "02.000000"),
        ("T", 1, 5, "02.100000"),
    ];
    let (never, back) = rolled_back(SESSION, &events, 2, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(back, never);
}

/// The run of key 1 opened at 0 s is still open at 0.5 s, when the
/// program that went on to 3.5 s is rolled back to it: `U` at 0.8 s ends
/// it again.
#[test]
fn a_rolled_back_sequence_goes_on_as_the_one_that_never_stopped() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.500000"),
        // the snapshot
        ("U", 1, 3, "00.800000"),
        ("T", 3, 4, "03.000000"),
        ("U", 3, 5, "03.500000"),
    ];
    let (never, back) = rolled_back(SEQUENCE, &events, 2, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(results(&never).len(), 2);
    assert_eq!(back, never);
}

/// The program went on to 3.5 s before it was rolled back to 0.5 s: key
/// 2's absence completes again once the clocks of both types pass 1.5 s,
/// at 3.5 s, and `U` at 0.8 s still cancels key 1's.
#[test]
fn a_rolled_back_absence_completes_where_it_would_have() {
    let events = [
        ("T", 1, 1, "00.000000"),
        ("T", 2, 2, "00.500000"),
        // the snapshot
        ("U", 1, 3, "00.800000"),
        ("T", 3, 4, "03.000000"),
        ("U", 3, 5, "03.500000"),
    ];
    let (never, back) = rolled_back(ABSENCE, &events, 2, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(never[2].0.len(), 1, "key 2 at 3.5 s: {never:?}");
    assert_eq!(results(&never).len(), 1);
    assert_eq!(back, never);
}

/// Made-up events: times out of order, some within a millisecond of a
/// window's edge, two types, four keys.
fn made_up(n: usize) -> Vec<Ev> {
    const TIMES: [&str; 12] = [
        "00.000000",
        "00.999999",
        "01.000001",
        "00.400000",
        "01.700000",
        "02.000000",
        "01.999999",
        "03.300000",
        "02.900000",
        "04.000001",
        "05.600000",
        "04.100000",
    ];
    (0..n)
        .map(|i| {
            let ty = if i % 3 == 2 { "U" } else { "T" };
            (ty, (i % 4) as i64, i as i64, TIMES[i % TIMES.len()])
        })
        .collect()
}

/// Every cut, two lengths ahead, two budgets, each kind of state.
#[test]
fn a_rollback_at_every_cut_goes_on_as_the_program_that_never_stopped() {
    let events = made_up(24);
    for src in [
        TUMBLING,
        PARTITIONED,
        PARTITIONED_COUNT,
        SESSION,
        SEQUENCE,
        ABSENCE,
    ] {
        for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
            for ahead in [1, 7] {
                for cut in 1..events.len() {
                    let (never, back) = rolled_back(src, &events, cut, ahead, budget);
                    assert_eq!(back, never, "cut {cut}, {ahead} ahead, {budget:?}:\n{src}");
                }
            }
        }
    }
}

/// A window over a window's results, by itself, per key, and over
/// sessions: what the window above gives carries its window's last instant.
const NESTED: [&str; 3] = [
    "event T:\n    k: int\n    v: int\n\n\
     stream W1 = T\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
     stream W2 = W1\n    .window(2s)\n    .aggregate(m: count(), s: sum(n))\n    .emit(m: m, s: s)\n",
    "event T:\n    k: int\n    v: int\n\n\
     stream W1 = T\n    .partition_by(k)\n    .window(1s)\n    .aggregate(n: count())\n    \
     .emit(k: k, n: n)\n\n\
     stream W2 = W1\n    .window(2s)\n    .aggregate(m: count(), s: sum(n))\n    .emit(m: m, s: s)\n",
    "event T:\n    k: int\n    v: int\n\n\
     stream W1 = T\n    .partition_by(k)\n    .window(session: 400ms)\n    \
     .aggregate(n: count())\n    .emit(k: k, n: n)\n\n\
     stream W2 = W1\n    .window(1s)\n    .aggregate(m: count(), s: sum(n))\n    .emit(m: m, s: s)\n",
];

/// Nested windows: a snapshot at every cut, restored into a program just
/// compiled and into the program rolled back to it, 1 or 7 events after,
/// under two budgets, goes on as the program that never stopped, the time
/// each result carries included.
#[test]
fn nested_windows_restored_at_every_cut_go_on_as_the_program_that_never_stopped() {
    let events = made_up(24);
    for src in NESTED {
        for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
            for cut in 1..events.len() {
                let mut never = compile(src, budget);
                for e in &events[..cut] {
                    feed(&mut never, e);
                }
                let mut fresh = compile(src, budget);
                fresh.restore(&never.snapshot().unwrap()).unwrap();
                for e in &events[cut..] {
                    assert_eq!(
                        feed(&mut fresh, e),
                        feed(&mut never, e),
                        "cut {cut}:\n{src}"
                    );
                }
                assert_eq!(end(&mut fresh), end(&mut never), "cut {cut}:\n{src}");
                for ahead in [1, 7] {
                    let (never, back) = rolled_back(src, &events, cut, ahead, budget);
                    assert_eq!(back, never, "cut {cut}, {ahead} ahead, {budget:?}:\n{src}");
                }
            }
        }
    }
}

/// A snapshot of a restored program, taken after it went on, resumes as
/// the first did.
#[test]
fn a_snapshot_of_a_restored_program_resumes_as_the_program_that_never_stopped() {
    let events = made_up(24);
    for src in [TUMBLING, PARTITIONED, SEQUENCE, ABSENCE] {
        for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
            for cut in 1..events.len() - 1 {
                let mut never = compile(src, budget);
                for e in &events[..cut] {
                    feed(&mut never, e);
                }
                let mut mid = compile(src, budget);
                mid.restore(&never.snapshot().unwrap()).unwrap();
                let e = &events[cut];
                assert_eq!(feed(&mut mid, e), feed(&mut never, e));
                let mut back = compile(src, budget);
                back.restore(&mid.snapshot().unwrap()).unwrap();
                for e in &events[cut + 1..] {
                    assert_eq!(feed(&mut back, e), feed(&mut never, e), "cut {cut}");
                }
                assert_eq!(end(&mut back), end(&mut never), "cut {cut}");
            }
        }
    }
}

/// A snapshot whose value nests past 64 levels is refused, and the program
/// goes on as if it had not been handed one.
#[test]
fn a_refused_snapshot_leaves_the_program_as_it_was() {
    let events = made_up(24);
    for src in [TUMBLING, PARTITIONED_COUNT, SEQUENCE] {
        let budget = EvalBudget::EVENT_DEFAULT;
        let mut never = compile(src, budget);
        let mut handed = compile(src, budget);
        for e in &events[..10] {
            feed(&mut never, e);
            feed(&mut handed, e);
        }
        // Read with the codec that wrote it, written again as JSON, which
        // every codec reads.
        let checkpoint: EngineCheckpoint = deserialize(&handed.snapshot().unwrap()).unwrap();
        let mut snapshot = serde_json::to_value(&checkpoint).unwrap();
        let mut deep = serde_json::json!({"Int": 0});
        for _ in 0..70 {
            deep = serde_json::json!({ "Array": [deep] });
        }
        snapshot["variables"]["too_deep"] = deep;
        let refused = serde_json::to_vec(&snapshot).unwrap();
        // Ahead of the snapshot, then handed it.
        for e in &events[10..14] {
            assert_eq!(feed(&mut handed, e), feed(&mut never, e));
        }
        assert!(handed.restore(&refused).is_err());
        for e in &events[14..] {
            assert_eq!(feed(&mut handed, e), feed(&mut never, e));
        }
        assert_eq!(end(&mut handed), end(&mut never));
        assert_eq!(handed.losses(), never.losses());
    }
}
