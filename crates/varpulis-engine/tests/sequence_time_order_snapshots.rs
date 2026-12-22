//! H45 across a snapshot: a run restored from a snapshot hides, takes,
//! counts and cancels as the run that never stopped.
//!
//! The random sweeps run a tenth of their inputs by default, and the sweep
//! over twelve patterns is ignored: it compiles a program per cut, and takes
//! about 45 s in a debug build even so. All of them, in full:
//!
//! ```text
//! VARPULIS_FULL_SWEEPS=1 cargo test --release -p varpulis-engine \
//!     --test sequence_time_order_snapshots -- --include-ignored
//! ```

use varpulis_engine::{CompileOptions, Program, TimerClock};
use varpulis_runtime::codec;
use varpulis_runtime::persistence::EngineCheckpoint;

const SHIPPED: &str =
    "event Order:\n    id: str\nevent Shipment:\n    id: str\n    carrier: str\n\n\
    pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1h\n\n\
    stream Out = Shipped\n    .emit(order: o.id, carrier: s.carrier)\n";

fn detect(src: &str) -> Program {
    Program::compile_with(src, &CompileOptions::new().timer_clock(TimerClock::Host)).unwrap()
}

fn ship(p: &mut Program, id: &str, ts: &str) -> Vec<String> {
    let json = format!(r#"{{"id": "{id}", "carrier": "rail", "@timestamp": "{ts}"}}"#);
    p.feed_json("Shipment", json.as_bytes())
        .unwrap()
        .iter()
        .map(|e| {
            format!(
                "{}:{}",
                e.stream,
                e.to_json()["order"].as_str().unwrap_or("?")
            )
        })
        .collect()
}

/// A snapshot `Program::snapshot` wrote at 9f11a927, before runs kept
/// their times, from [`SHIPPED`] after two orders, o1@09:00:00 and
/// o2@09:00:01, both waiting for their shipment. Restored, the runs take
/// their times from the events they hold.
#[test]
fn a_snapshot_written_before_runs_kept_their_times_hides_and_takes() {
    let old = include_bytes!("fixtures/snapshot_before_run_times.json");
    assert!(
        !old.windows(15).any(|w| w == b"latest_event_ns"),
        "the fixture is the older format"
    );
    let mut p = detect(SHIPPED);
    p.restore(old).unwrap();
    // Before its order: hidden, counted.
    assert!(ship(&mut p, "o1", "2026-09-23T08:59:59Z").is_empty());
    assert_eq!(p.losses().sequence_steps_out_of_order, 1);
    // o2's order is at 09:00:01: a shipment half a second before is hidden.
    assert!(ship(&mut p, "o2", "2026-09-23T09:00:00.500Z").is_empty());
    assert_eq!(p.losses().sequence_steps_out_of_order, 2);
    // At the same time as its order: taken.
    assert_eq!(ship(&mut p, "o1", "2026-09-23T09:00:00Z"), ["Out:o1"]);
    assert_eq!(ship(&mut p, "o2", "2026-09-23T09:10:00Z"), ["Out:o2"]);
    // A snapshot of the restored program carries the times.
    let mut p2 = detect(SHIPPED);
    p2.restore(old).unwrap();
    let snap = p2.snapshot().unwrap();
    // Read with the codec that wrote it: JSON, or MessagePack with
    // `--features varpulis-runtime/binary-codec`.
    let checkpoint: EngineCheckpoint = codec::deserialize(&snap).unwrap();
    let text = serde_json::to_string(&checkpoint).unwrap();
    assert!(text.contains("latest_event_ns"), "{text}");
    let mut p3 = detect(SHIPPED);
    p3.restore(&snap).unwrap();
    assert!(ship(&mut p3, "o1", "2026-09-23T08:59:59Z").is_empty());
    assert_eq!(p3.losses().sequence_steps_out_of_order, 1);
    assert_eq!(ship(&mut p3, "o1", "2026-09-23T09:00:00Z"), ["Out:o1"]);
}

// ---------------------------------------------------------------------------
// Whole run vs. snapshot at every cut, on random out-of-order inputs
// ---------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

type Ev = (&'static str, String);

fn gen(rng: &mut Rng, kinds: &[&'static str], len: usize) -> Vec<Ev> {
    (0..len)
        .map(|i| {
            let kind = kinds[rng.below(kinds.len() as u64) as usize];
            let s = rng.below(30);
            let ms = rng.below(3) * 250; // sub-second stamps
            let key = if rng.below(2) == 0 { "x" } else { "y" };
            (
                kind,
                format!(
                    r#"{{"@timestamp": "2026-11-29T10:00:{s:02}.{ms:03}Z", "id": {i}, "n": {s}, "k": "{key}"}}"#
                ),
            )
        })
        .collect()
}

fn feed(p: &mut Program, events: &[Ev]) -> Vec<Vec<String>> {
    events
        .iter()
        .map(|(kind, json)| {
            p.feed_json(kind, json.as_bytes())
                .unwrap()
                .iter()
                .map(|e| format!("{} {}", e.stream, e.to_json()))
                .collect()
        })
        .collect()
}

/// How many of a sweep's `all` inputs to run: a tenth, unless
/// `VARPULIS_FULL_SWEEPS` is set.
fn inputs(all: usize) -> usize {
    if std::env::var_os("VARPULIS_FULL_SWEEPS").is_some() {
        all
    } else {
        all / 10
    }
}

/// Feed random inputs to `src` whole, and again with a snapshot and a
/// restore after each event: what the restored program emits after the
/// cut, and how many steps it counts out of order, is what the whole run
/// did. The inputs that differ, at most two.
fn differential(name: &str, src: &str, kinds: &[&'static str], iters: usize) -> Vec<String> {
    let mut rng = Rng(0xD1B5_4A32_D192_ED03 ^ ((name.len() as u64) << 7));
    let mut differ = Vec::new();
    let mut outputs = 0;
    for _ in 0..inputs(iters) {
        let len = 6 + rng.below(6) as usize;
        let events = gen(&mut rng, kinds, len);
        let mut whole = Program::compile(src).unwrap();
        let mut counts = Vec::new();
        let mut all = Vec::new();
        for e in &events {
            all.extend(feed(&mut whole, std::slice::from_ref(e)));
            counts.push(whole.losses().sequence_steps_out_of_order);
        }
        outputs += all.iter().flatten().count();
        for cut in 1..len {
            let mut first = Program::compile(src).unwrap();
            feed(&mut first, &events[..cut]);
            let snap = first.snapshot().unwrap();
            let mut second = Program::compile(src).unwrap();
            second.restore(&snap).unwrap();
            let resumed = feed(&mut second, &events[cut..]);
            let counted = second.losses().sequence_steps_out_of_order;
            let expected_count = counts[len - 1] - counts[cut - 1];
            if resumed != all[cut..] || counted != expected_count {
                differ.push(format!(
                    "{name}: cut {cut}\n  events {:?}\n  whole   {:?} (counted {expected_count})\n  resumed {:?} (counted {counted})",
                    events.iter().map(|(k, j)| format!("{k} {j}")).collect::<Vec<_>>(),
                    &all[cut..],
                    resumed
                ));
                break;
            }
        }
        if differ.len() >= 2 {
            break;
        }
    }
    eprintln!("{name}: {outputs} outputs in whole runs");
    differ
}

#[test]
#[ignore = "slow in a debug build: see the module's doc"]
fn a_snapshot_at_every_cut_resumes_as_the_run_that_never_stopped() {
    let cases: &[(&str, &str, &[&'static str])] = &[
        (
            "plain",
            "stream S = A as a -> B as b -> C as c .within(20s) .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C"],
        ),
        (
            "plain-part",
            "stream S = A as a -> B as b -> C as c .within(20s) .partition_by(k) .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C"],
        ),
        (
            "not",
            "stream S = A as a -> B as b -> C as c .within(20s) .not(X) .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C", "X"],
        ),
        (
            "not-part",
            "stream S = A as a -> B as b -> C as c .within(20s) .partition_by(k) .not(X) .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C", "X"],
        ),
        (
            "closure-longest",
            "stream S = A as a -> all B as b -> C as c .within(20s) .longest() .emit(a: a.id, bs: collect(b.id), c: c.id)",
            &["A", "B", "B", "C"],
        ),
        (
            "closure-each-part",
            "stream S = A as a -> all B as b -> C as c .within(20s) .partition_by(k) .each() .emit(a: a.id, bs: collect(b.id), c: c.id)",
            &["A", "B", "B", "C"],
        ),
        (
            "closure-subsets",
            "stream S = A as a -> all B as b -> C as c .within(20s) .subsets() .emit(a: a.id, bs: collect(b.id), c: c.id)",
            &["A", "B", "B", "C"],
        ),
        (
            "and-mid",
            "pattern P = A as a -> (B as b and C as c) within 20s\n\nstream S = P\n    .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C"],
        ),
        (
            "and-lead-not",
            "pattern P = (A as a and B as b) -> C as c within 20s\n\nstream S = P\n    .not(X)\n    .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C", "X"],
        ),
        (
            "absence-mid",
            "pattern P = A as a -> NOT X -> B as b within 20s\n\nstream S = P\n    .emit(a: a.id, b: b.id)",
            &["A", "B", "X"],
        ),
        (
            "strict",
            "stream S = A as a -> B as b -> C as c .within(20s) .strict() .emit(a: a.id, b: b.id, c: c.id)",
            &["A", "B", "C"],
        ),
        (
            "or",
            "pattern P = A as a -> (B as b or C as c) -> D as d within 20s\n\nstream S = P\n    .emit(a: a.id, b: b.id, c: c.id, d: d.id)",
            &["A", "B", "C", "D"],
        ),
    ];
    let mut all = Vec::new();
    for (name, src, kinds) in cases {
        all.extend(differential(name, src, kinds, 400));
    }
    assert!(all.is_empty(), "{}", all.join("\n"));
}

/// An absence after a closure is watched from the closure's first event,
/// which the snapshot keeps.
#[test]
fn a_snapshot_keeps_where_an_absence_after_a_closure_is_watched_from() {
    let differ = differential(
        "closure-absence",
        "pattern P = A as a -> all Y as y -> NOT X -> C as c within 20s\n\nstream S = P\n    .longest()\n    .emit(a: a.id, ys: collect(y.id), c: c.id)",
        &["A", "Y", "Y", "X", "C"],
        400,
    );
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// A deadline inside a millisecond: o1 at 09:00:00.0005 waits until
/// 10:00:00.0005, and a shipment at 10:00:00.0003 takes it, in the program
/// restored from a snapshot as in the one that never stopped.
#[test]
fn a_deadline_inside_a_millisecond_holds_after_a_restore() {
    let mut program = detect(SHIPPED);
    program
        .feed_json(
            "Order",
            br#"{"id": "o1", "@timestamp": "2026-12-01T09:00:00.0005Z"}"#,
        )
        .unwrap();
    let snapshot = program.snapshot().unwrap();
    let mut restored = detect(SHIPPED);
    restored.restore(&snapshot).unwrap();
    for p in [&mut program, &mut restored] {
        assert_eq!(ship(p, "o1", "2026-12-01T10:00:00.0003Z"), ["Out:o1"]);
    }
}

/// Feed one event of `kind` and give what it emits, as `stream:field` for
/// each field `fields` names.
fn feed_one(p: &mut Program, kind: &str, json: &str, fields: &[&str]) -> Vec<String> {
    p.feed_json(kind, json.as_bytes())
        .unwrap()
        .iter()
        .map(|e| {
            let out = e.to_json();
            let values: Vec<String> = fields.iter().map(|f| out[*f].to_string()).collect();
            format!("{}:{}", e.stream, values.join(","))
        })
        .collect()
}

/// `program` after a snapshot and a restore.
fn restored(src: &str, program: &Program) -> Program {
    let snapshot = program.snapshot().unwrap();
    let mut restored = detect(src);
    restored.restore(&snapshot).unwrap();
    restored
}

const TIMED: &str = "event Order:\n    id: str\nevent Shipment:\n    id: str\n\n\
    pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1h\n\n\
    stream Out = Shipped\n    .emit(order: o.id, d: match_duration_ms, r: match_rate)\n";

/// The events a run holds keep their time to the nanosecond: o1 at
/// 09:00:00.0007 and its shipment at 09:00:01.0002 are 999 ms apart, in
/// the program restored from a snapshot as in the one that never stopped.
#[test]
fn a_match_keeps_its_duration_after_a_restore() {
    let mut program = detect(TIMED);
    let order = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:00.0007Z"}"#;
    assert!(feed_one(&mut program, "Order", order, &[]).is_empty());
    let mut restored = restored(TIMED, &program);
    let shipment = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:01.0002Z"}"#;
    for p in [&mut program, &mut restored] {
        assert_eq!(
            feed_one(p, "Shipment", shipment, &["order", "d", "r"]),
            [r#"Out:"o1",999,2.002002002002002"#]
        );
    }
}

/// A `.where()` on `match_duration_ms` lets the same matches through after
/// a restore: o2 waited 1 s, o1 half a millisecond less.
#[test]
fn a_where_on_the_duration_lets_the_same_matches_through_after_a_restore() {
    let src = "event Order:\n    id: str\nevent Shipment:\n    id: str\n\n\
        pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1h\n\n\
        stream Out = Shipped\n    .where(match_duration_ms >= 1000)\n    .emit(order: o.id)\n";
    let mut program = detect(src);
    for (id, at) in [("o1", "09:00:00.0007"), ("o2", "09:00:00.0002")] {
        let order = format!(r#"{{"id": "{id}", "@timestamp": "2026-12-01T{at}Z"}}"#);
        assert!(feed_one(&mut program, "Order", &order, &[]).is_empty());
    }
    let mut restored = restored(src, &program);
    for p in [&mut program, &mut restored] {
        let mut through = Vec::new();
        for id in ["o1", "o2"] {
            let shipment =
                format!(r#"{{"id": "{id}", "@timestamp": "2026-12-01T09:00:01.0002Z"}}"#);
            through.extend(feed_one(p, "Shipment", &shipment, &["order"]));
        }
        assert_eq!(through, [r#"Out:"o2""#]);
    }
}

const LONE: &str = "event Order:\n    id: str\nevent Ack:\n    id: str\n\
    event Cancel:\n    id: str\n\n\
    pattern Lone =\n    Order as o\n    -> NOT Ack where id == o.id\n    within 1s\n\n\
    stream Out = Lone\n    .not(Cancel where id == o.id)\n    .emit(order: o.id)\n";

/// The order o1 waits until 09:00:05.0003 on the clocks of the acks and of
/// the cancels. An ack takes the first past it, inside its millisecond, to
/// 09:00:05.0007; no cancel has been read.
fn past_the_acks() -> Program {
    let mut program = detect(LONE);
    let order = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:04.0003Z"}"#;
    assert!(feed_one(&mut program, "Order", order, &["order"]).is_empty());
    let ack = r#"{"id": "x", "@timestamp": "2026-12-01T09:00:05.0007Z"}"#;
    assert!(feed_one(&mut program, "Ack", ack, &["order"]).is_empty());
    program
}

/// A later cancel, of another order.
const CANCEL: &str = r#"{"id": "x", "@timestamp": "2026-12-01T09:00:06Z"}"#;

/// The clock of a type keeps its nanoseconds: the cancel that takes the
/// other clock past the deadline brings the alert, after a restore as
/// without one.
#[test]
fn a_restored_clock_completes_an_absence_at_the_same_event() {
    let mut program = past_the_acks();
    let mut restored = restored(LONE, &program);
    for p in [&mut program, &mut restored] {
        assert_eq!(feed_one(p, "Cancel", CANCEL, &["order"]), [r#"Out:"o1""#]);
    }
}

/// An ack before the deadline leaves the clock of the acks past it, after a
/// restore as without one.
#[test]
fn an_older_ack_leaves_a_restored_clock_where_it_is() {
    let mut program = past_the_acks();
    let mut restored = restored(LONE, &program);
    let ack = r#"{"id": "y", "@timestamp": "2026-12-01T09:00:05.0001Z"}"#;
    for p in [&mut program, &mut restored] {
        assert!(feed_one(p, "Ack", ack, &["order"]).is_empty());
        assert_eq!(feed_one(p, "Cancel", CANCEL, &["order"]), [r#"Out:"o1""#]);
    }
}

/// The latest time keeps its nanoseconds: a shipment at 09:00:05.0007
/// takes the watermark there, and o1, late at 09:00:04.0003, has expired
/// for a shipment at 09:00:05.0001, after a restore as without one.
#[test]
fn a_restored_latest_time_expires_a_run_at_the_same_event() {
    let src = "event Order:\n    id: str\nevent Shipment:\n    id: str\n\n\
        pattern Shipped =\n    Order as o\n    -> Shipment where id == o.id as s\n    within 1s\n\n\
        stream Out = Shipped\n    .emit(order: o.id)\n";
    let mut program = detect(src);
    let shipment = r#"{"id": "x", "@timestamp": "2026-12-01T09:00:05.0007Z"}"#;
    assert!(feed_one(&mut program, "Shipment", shipment, &[]).is_empty());
    let order = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:04.0003Z"}"#;
    assert!(feed_one(&mut program, "Order", order, &[]).is_empty());
    let mut restored = restored(src, &program);
    let shipment = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:05.0001Z"}"#;
    for p in [&mut program, &mut restored] {
        assert_eq!(feed_one(p, "Shipment", shipment, &["order"]), [""; 0]);
    }
}

/// A run's start keeps its nanoseconds: o1 at 09:00:00.0007 opens the
/// `and`, a payment at 09:00:00.0003 moves its window half a millisecond
/// earlier, and a shipment at 09:00:01.0005 comes after its end, after a
/// restore as without one.
#[test]
fn a_restored_start_moves_the_window_at_the_same_event() {
    let src =
        "event Order:\n    id: str\nevent Payment:\n    id: str\nevent Shipment:\n    id: str\n\n\
        pattern Paid =\n    (Order as o and Payment as p)\n    -> Shipment as s\n    within 1s\n\n\
        stream Out = Paid\n    .emit(order: o.id)\n";
    let mut program = detect(src);
    let order = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:00.0007Z"}"#;
    assert!(feed_one(&mut program, "Order", order, &[]).is_empty());
    let mut restored = restored(src, &program);
    let payment = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:00.0003Z"}"#;
    let shipment = r#"{"id": "o1", "@timestamp": "2026-12-01T09:00:01.0005Z"}"#;
    for p in [&mut program, &mut restored] {
        assert!(feed_one(p, "Payment", payment, &[]).is_empty());
        assert_eq!(feed_one(p, "Shipment", shipment, &["order"]), [""; 0]);
    }
}
