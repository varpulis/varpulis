//! A join restored from a snapshot, into an engine just loaded or into the
//! engine itself after it went on past the snapshot, goes on as the join
//! that never stopped: the same results, in the same order, and the same
//! counts, events out of order included. A join holds, per source and key, the events not older
//! than the latest time it has taken less its window, and an event joins
//! only those.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, EvalBudget, Event, LossCounters};

const JOIN: &str = "
event A:
    k: int
    v: int

event B:
    k: int
    w: int

stream SA = A
stream SB = B

stream J = join(SA, SB)
    .on(SA.k == SB.k)
    .window(1m)
    .emit(k: SA.k, v: SA.v, w: SB.w)
";

const LEFT_JOIN: &str = "
event A:
    k: int
    v: int

event B:
    k: int
    w: int

stream SA = A
stream SB = B

stream J = left_join(SA, SB)
    .on(SA.k == SB.k)
    .window(1m)
    .emit(k: SA.k, v: SA.v, w: SB.w)
";

const S: i64 = 1_000_000_000;

fn at_ns(ns: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(1_775_990_400_000_000_000 + ns)
}

fn a(ns: i64, k: i64, v: i64) -> Event {
    Event::new("A")
        .with_timestamp(at_ns(ns))
        .with_field("k", k)
        .with_field("v", v)
}

fn b(ns: i64, k: i64, w: i64) -> Event {
    Event::new("B")
        .with_timestamp(at_ns(ns))
        .with_field("k", k)
        .with_field("w", w)
}

fn counts(l: &LossCounters) -> [u64; 11] {
    [
        l.runs_dropped,
        l.runs_evicted,
        l.filters_without_value,
        l.timer_periods_skipped,
        l.calls_cut,
        l.values_left_out,
        l.times_unreadable,
        l.times_unreadable_replaced,
        l.late_events,
        l.streams_reset,
        l.sequence_steps_out_of_order,
    ]
}

/// What one event gives: the results, then what it added to each count.
type Gives = (Vec<String>, [u64; 11]);

struct Running {
    engine: Engine,
    rx: mpsc::Receiver<Event>,
}

fn engine(src: &str, budget: EvalBudget) -> Running {
    let (tx, rx) = mpsc::channel(1 << 12);
    let mut engine = Engine::new(tx);
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    engine.set_event_budget(budget);
    Running { engine, rx }
}

impl Running {
    async fn feed(&mut self, event: Event) -> Gives {
        let before = counts(&self.engine.loss_counters());
        self.engine.process(event).await.unwrap();
        let mut out = Vec::new();
        while let Ok(e) = self.rx.try_recv() {
            let field = |name: &str| e.get(name).map_or("-".to_string(), |v| v.to_string());
            out.push(format!(
                "k={} v={} w={}",
                field("k"),
                field("v"),
                field("w")
            ));
        }
        let after = counts(&self.engine.loss_counters());
        (out, std::array::from_fn(|i| after[i] - before[i]))
    }

    /// [`Self::feed`], each result shown whole: its type, its time and
    /// every field.
    async fn feed_whole(&mut self, event: Event) -> Gives {
        let before = counts(&self.engine.loss_counters());
        self.engine.process(event).await.unwrap();
        let mut out = Vec::new();
        while let Ok(e) = self.rx.try_recv() {
            let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
            fields.sort();
            out.push(format!(
                "{}@{:?} {}",
                e.event_type,
                e.timestamp.timestamp_nanos_opt(),
                fields.join(" ")
            ));
        }
        let after = counts(&self.engine.loss_counters());
        (out, std::array::from_fn(|i| after[i] - before[i]))
    }
}

/// The events before `cut` into two engines; the second goes on `ahead`
/// more, then is restored from its own snapshot at the cut; then the rest
/// into both: what each gives for each event.
async fn rolled_back(
    src: &str,
    events: &[Event],
    cut: usize,
    ahead: usize,
    budget: EvalBudget,
) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = engine(src, budget);
    let mut back = engine(src, budget);
    for e in &events[..cut] {
        never.feed_whole(e.clone()).await;
        back.feed_whole(e.clone()).await;
    }
    let bytes = serialize(&back.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    for e in &events[cut..(cut + ahead).min(events.len())] {
        back.feed_whole(e.clone()).await;
    }
    let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
    back.engine.restore_checkpoint(&cp).unwrap();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for e in &events[cut..] {
        x.push(never.feed_whole(e.clone()).await);
        y.push(back.feed_whole(e.clone()).await);
    }
    (x, y)
}

/// The events before `cut` into an engine, a snapshot of it through the
/// JSON codec into a second, then the rest into both: what each gives for
/// each event.
async fn both(
    src: &str,
    events: &[Event],
    cut: usize,
    budget: EvalBudget,
) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = engine(src, budget);
    for e in &events[..cut] {
        never.feed(e.clone()).await;
    }
    let bytes = serialize(&never.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
    let mut back = engine(src, budget);
    back.engine.restore_checkpoint(&cp).unwrap();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for e in &events[cut..] {
        x.push(never.feed(e.clone()).await);
        y.push(back.feed(e.clone()).await);
    }
    (x, y)
}

fn joined(results: &[&str]) -> Vec<String> {
    results.iter().map(|r| (*r).to_string()).collect()
}

const LATE: usize = 8;

/// A count of late events, as a [`Gives`] holds it.
fn late(n: u64) -> [u64; 11] {
    let mut c = [0; 11];
    c[LATE] = n;
    c
}

/// The A of key 1 at 0 s is older than the latest time, 60.2 s or 61.5 s,
/// less the window: the B of key 1 at 30 s, out of order, does not join
/// it, whenever the join last let go of its old events.
#[tokio::test]
async fn an_event_out_of_order_joins_after_a_restore_as_without_one() {
    let events = [
        a(0, 1, 10),
        a(59_500_000_000, 2, 20),
        a(60_200_000_000, 3, 30),
        b(30 * S, 1, 7),
    ];
    let (never, back) = both(JOIN, &events, 2, EvalBudget::EVENT_DEFAULT).await;
    assert_eq!(never, [(joined(&[]), late(0)), (joined(&[]), late(0))]);
    assert_eq!(back, never);

    let events = [
        a(0, 1, 10),
        a(60 * S, 2, 20),
        a(61_500_000_000, 3, 30),
        b(30 * S, 1, 7),
    ];
    let (never, back) = both(JOIN, &events, 2, EvalBudget::EVENT_DEFAULT).await;
    assert_eq!(never, [(joined(&[]), late(0)), (joined(&[]), late(0))]);
    assert_eq!(back, never);
}

/// Key 1's events in the order they came, 10 s then 5 s: the B joins the
/// A that came last.
#[tokio::test]
async fn a_restored_join_keeps_each_keys_events_in_the_order_they_came() {
    let events = [
        a(10 * S, 1, 1),
        a(5 * S, 2, 3),
        a(5 * S, 1, 2),
        b(10 * S, 2, 4),
        b(11 * S, 1, 7),
    ];
    let (never, back) = both(JOIN, &events, 3, EvalBudget::EVENT_DEFAULT).await;
    assert_eq!(
        never,
        [
            (joined(&["k=2 v=3 w=4"]), late(0)),
            (joined(&["k=1 v=2 w=7"]), late(0)),
        ]
    );
    assert_eq!(back, never);
}

/// The A at 900 ns is inside the window of the B at 60 s and 500 ns.
#[tokio::test]
async fn a_restored_join_reads_its_events_times_to_the_nanosecond() {
    let events = [a(900, 1, 1), b(60 * S + 500, 1, 7)];
    let (never, back) = both(JOIN, &events, 1, EvalBudget::EVENT_DEFAULT).await;
    assert_eq!(never, [(joined(&["k=1 v=1 w=7"]), late(0))]);
    assert_eq!(back, never);
}

/// The latest time is 61 s: the B at 0.5 s is older than the window behind
/// it. It joins nothing, is not held, and counts as late.
#[tokio::test]
async fn an_event_older_than_the_window_behind_the_latest_is_late() {
    let events = [
        a(61 * S, 1, 1),
        b(500_000_000, 1, 7),
        a(30 * S, 1, 2),
        b(40 * S, 1, 8),
    ];
    let (never, back) = both(JOIN, &events, 2, EvalBudget::EVENT_DEFAULT).await;
    assert_eq!(
        never,
        [(joined(&[]), late(0)), (joined(&["k=1 v=2 w=8"]), late(0)),]
    );
    assert_eq!(back, never);

    let mut join = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    assert_eq!(join.feed(a(61 * S, 1, 1)).await, (joined(&[]), late(0)));
    assert_eq!(
        join.feed(b(500_000_000, 1, 7)).await,
        (joined(&[]), late(1))
    );
    assert_eq!(join.engine.loss_counters().late_events, 1);
}

/// In a left join, a late A older than the window behind the latest gives
/// nothing either, not even a result without its B.
#[tokio::test]
async fn a_late_event_gives_nothing_in_an_outer_join() {
    let mut join = engine(LEFT_JOIN, EvalBudget::EVENT_DEFAULT);
    let mut gives = Vec::new();
    for e in [a(61 * S, 1, 1), a(500_000_000, 2, 2), a(30 * S, 3, 3)] {
        let (results, counts) = join.feed(e).await;
        gives.push((results, counts[LATE]));
    }
    assert_eq!(
        gives,
        [
            (joined(&["k=1 v=1 w=-"]), 0),
            (joined(&[]), 1),
            (joined(&["k=3 v=3 w=-"]), 0),
        ]
    );
}

/// Made-up events of three keys, stamped inside a millisecond of each
/// other and of the window's edge, some late: a snapshot at every cut
/// resumes as the join that never stopped, under the default budget and a
/// small one.
#[tokio::test]
async fn a_snapshot_at_every_cut_resumes_as_the_join_that_never_stopped() {
    let events = made_up(40);
    for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
        for cut in 1..events.len() {
            let (never, back) = both(WINDOW, &events, cut, budget).await;
            assert_eq!(back, never, "cut {cut}, {budget:?}");
        }
    }
}

/// A join of a second.
const WINDOW: &str = "
event A:
    k: int
    v: int

event B:
    k: int
    w: int

stream SA = A
stream SB = B

stream J = join(SA, SB)
    .on(SA.k == SB.k)
    .window(1s)
    .emit(k: SA.k, v: SA.v, w: SB.w, s: SA.v + SB.w)
";

/// `n` made-up events of three keys, stamped inside a millisecond of each
/// other and of a second's edge, some back by up to a second and a half.
fn made_up(n: i64) -> Vec<Event> {
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    let mut t: i64 = 0;
    let mut events = Vec::new();
    for i in 0..n {
        t = match next(10) {
            // Back, by up to a window and a half.
            0 | 1 => t - (next(1_500_000) as i64) * 1_000,
            // To a window past an earlier event, within a millisecond.
            2 | 3 => t + S - 500_000 + next(1_000_000) as i64,
            // Forward, within a millisecond.
            _ => t + next(1_000_000) as i64,
        };
        let k = 1 + next(3) as i64;
        events.push(if next(2) == 0 { a(t, k, i) } else { b(t, k, i) });
    }
    events
}

/// Made-up events: an engine rolled back to its snapshot at each cut, 3
/// or 20 events after it, goes on as the join that never stopped, under
/// the default budget and a small one.
#[tokio::test]
async fn a_rollback_at_every_cut_goes_on_as_the_join_that_never_stopped() {
    let events = made_up(40);
    for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
        for ahead in [3, 20] {
            for cut in 1..events.len() {
                let (never, back) = rolled_back(WINDOW, &events, cut, ahead, budget).await;
                assert_eq!(back, never, "cut {cut}, {ahead} ahead, {budget:?}");
            }
        }
    }
}

/// Two windows partitioned by zone, joined.
const ZONES: &str = "
event T:
    zone: str
    v: float

event H:
    zone: str
    v: float

stream ZT = T
    .partition_by(zone)
    .window(5s)
    .aggregate(zone: last(zone), a: avg(v), c: count())

stream ZH = H
    .partition_by(zone)
    .window(5s)
    .aggregate(zone: last(zone), a: avg(v), c: count())

stream J = join(ZT, ZH)
    .on(ZT.zone == ZH.zone)
    .window(1s)
    .emit(zone: ZT.zone, t: ZT.a, h: ZH.a, tc: ZT.c, hc: ZH.c)
";

/// A join of two windows' results, rolled back at each cut, goes on as the
/// one that never stopped: the windows' clocks and the join's are the
/// snapshot's.
#[tokio::test]
async fn a_rolled_back_join_of_windows_goes_on_as_the_one_that_never_stopped() {
    let mut seed = 0x5151_2626_3737_4848_u64;
    let mut next = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut t: i64 = 10 * S;
    let mut events = Vec::new();
    for i in 0..60 {
        t += next(900_000_000) as i64 - 150_000_000;
        let zone = ["z1", "z2", "z3"][next(3) as usize];
        let ty = if next(2) == 0 { "T" } else { "H" };
        events.push(
            Event::new(ty)
                .with_timestamp(at_ns(t))
                .with_field("zone", zone)
                .with_field("v", i as f64),
        );
    }
    for ahead in [3, 20] {
        for cut in 1..events.len() {
            let (never, back) =
                rolled_back(ZONES, &events, cut, ahead, EvalBudget::EVENT_DEFAULT).await;
            assert_eq!(back, never, "cut {cut}, {ahead} ahead");
        }
    }
}
