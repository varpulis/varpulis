//! A join's clocks, and its snapshots.
//!
//! Each source of a join has a clock, the latest time of an event the join
//! has taken from it. An event older than its source's clock less the
//! window, or than the newest clock less the lag and the window, is late.
//! The lag is one window, or what `.window()` sets with `lag:`, zero or
//! more. Any other event joins, from each other source,
//! the event of its key that source took last among those it holds and
//! that are at most a window from it. A source holds its events not older
//! than its bound: the lowest clock among the other sources, never below
//! the newest less the lag, less the window.
//!
//! A join restored from a snapshot, into an engine just loaded or into the
//! engine itself after it went on past the snapshot, goes on as the join
//! that never stopped: the same results, in the same order, and the same
//! counts, events out of order included.

mod common;

use std::sync::mpsc;

use chrono::{DateTime, Utc};
use common::Engine;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{EvalBudget, Event, LossCounters};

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
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    engine.set_event_budget(budget);
    Running { engine, rx }
}

impl Running {
    fn feed(&mut self, event: Event) -> Gives {
        let before = counts(&self.engine.loss_counters());
        self.engine.process(event).unwrap();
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
    fn feed_whole(&mut self, event: Event) -> Gives {
        let before = counts(&self.engine.loss_counters());
        self.engine.process(event).unwrap();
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
fn rolled_back(
    src: &str,
    events: &[Event],
    cut: usize,
    ahead: usize,
    budget: EvalBudget,
) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = engine(src, budget);
    let mut back = engine(src, budget);
    for e in &events[..cut] {
        never.feed_whole(e.clone());
        back.feed_whole(e.clone());
    }
    let bytes = serialize(&back.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    for e in &events[cut..(cut + ahead).min(events.len())] {
        back.feed_whole(e.clone());
    }
    let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
    back.engine.restore_checkpoint(&cp).unwrap();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for e in &events[cut..] {
        x.push(never.feed_whole(e.clone()));
        y.push(back.feed_whole(e.clone()));
    }
    (x, y)
}

/// The events before `cut` into an engine, a snapshot of it through the
/// JSON codec into a second, then the rest into both: what each gives for
/// each event.
fn both(src: &str, events: &[Event], cut: usize, budget: EvalBudget) -> (Vec<Gives>, Vec<Gives>) {
    let mut never = engine(src, budget);
    for e in &events[..cut] {
        never.feed(e.clone());
    }
    let bytes = serialize(&never.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
    let mut back = engine(src, budget);
    back.engine.restore_checkpoint(&cp).unwrap();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for e in &events[cut..] {
        x.push(never.feed(e.clone()));
        y.push(back.feed(e.clone()));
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

/// The B of key 1 at 30 s is behind the A at 60.2 s or 61.5 s by less
/// than the lag: it joins the A of key 1 at 0 s, within its window,
/// whenever the join last let go of its old events. Past 120 s, the A at
/// 0 s is below A's bound, 1 s, and a B at 59 s does not join it, though
/// within its window.
#[test]
fn an_event_out_of_order_joins_after_a_restore_as_without_one() {
    for last in [60_200_000_000, 61_500_000_000] {
        let events = [
            a(0, 1, 10),
            a(59_500_000_000, 2, 20),
            a(last, 3, 30),
            b(30 * S, 1, 7),
        ];
        let (never, back) = both(JOIN, &events, 2, EvalBudget::EVENT_DEFAULT);
        assert_eq!(
            never,
            [(joined(&[]), late(0)), (joined(&["k=1 v=10 w=7"]), late(0))]
        );
        assert_eq!(back, never);
    }

    let events = [a(0, 1, 10), a(121 * S, 2, 20), b(59 * S, 1, 7)];
    let (never, back) = both(JOIN, &events, 1, EvalBudget::EVENT_DEFAULT);
    assert_eq!(never, [(joined(&[]), late(0)), (joined(&[]), late(0))]);
    assert_eq!(back, never);
}

/// Key 1's events in the order they came, 10 s then 5 s: the B joins the
/// A that came last.
#[test]
fn a_restored_join_keeps_each_keys_events_in_the_order_they_came() {
    let events = [
        a(10 * S, 1, 1),
        a(5 * S, 2, 3),
        a(5 * S, 1, 2),
        b(10 * S, 2, 4),
        b(11 * S, 1, 7),
    ];
    let (never, back) = both(JOIN, &events, 3, EvalBudget::EVENT_DEFAULT);
    assert_eq!(
        never,
        [
            (joined(&["k=2 v=3 w=4"]), late(0)),
            (joined(&["k=1 v=2 w=7"]), late(0)),
        ]
    );
    assert_eq!(back, never);
}

/// The A at 900 ns is inside the window of the B at 60 s and 500 ns, the
/// A at 400 ns, taken later, is 100 ns past it: the B joins the first.
#[test]
fn a_restored_join_reads_its_events_times_to_the_nanosecond() {
    let events = [a(900, 1, 1), a(400, 1, 0), b(60 * S + 500, 1, 7)];
    for cut in 1..3 {
        let (never, back) = both(JOIN, &events, cut, EvalBudget::EVENT_DEFAULT);
        assert_eq!(never.last(), Some(&(joined(&["k=1 v=1 w=7"]), late(0))));
        assert_eq!(back, never, "cut {cut}");
    }
}

/// A's clock is at 121 s: the B at 0.5 s is older than it less the lag and
/// the window, 1 s, and the A at 60 s older than it less the window. Each
/// joins nothing, is not held, and counts as late. The A at 61 s is not
/// late: a B at 62 s joins it.
#[test]
fn an_event_too_far_behind_a_clock_is_late() {
    let events = [
        a(121 * S, 1, 1),
        b(500_000_000, 1, 7),
        a(60 * S, 1, 3),
        a(61 * S, 1, 2),
        b(62 * S, 1, 8),
    ];
    let (never, back) = both(JOIN, &events, 2, EvalBudget::EVENT_DEFAULT);
    assert_eq!(
        never,
        [
            (joined(&[]), late(1)),
            (joined(&[]), late(0)),
            (joined(&["k=1 v=2 w=8"]), late(0)),
        ]
    );
    assert_eq!(back, never);

    let mut join = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    assert_eq!(join.feed(a(121 * S, 1, 1)), (joined(&[]), late(0)));
    assert_eq!(join.feed(b(500_000_000, 1, 7)), (joined(&[]), late(1)));
    assert_eq!(join.engine.loss_counters().late_events, 1);
}

/// Two sources in time order, B 30 s behind A: each B joins the A of its
/// key taken last, 2 s after it, and nothing is late.
#[test]
fn two_sources_in_time_order_join_and_none_is_late() {
    let mut join = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    for i in 0..200 {
        let (_, counts) = join.feed(a(i * S, i % 4, i));
        assert_eq!(counts, late(0), "A {i}");
        if i >= 30 {
            let k = (i - 30) % 4;
            let gives = join.feed(b((i - 30) * S, k, i));
            let result = format!("k={k} v={} w={i}", i - 2);
            assert_eq!(gives, (joined(&[&result]), late(0)), "B {i}");
        }
    }
}

/// B falls behind A. 65 s behind, a B joins the A of its key at 100 s,
/// within its window, and not the A at 115 s, past it. 125 s behind A's
/// clock, more than the lag and the window, a B is late. 110 s behind, it
/// is not, and joins the A at 100 s; the A at 10 s is below A's bound.
#[test]
fn a_source_behind_by_less_than_the_lag_and_the_window_joins() {
    let mut join = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    join.feed(a(10 * S, 1, 1));
    join.feed(a(100 * S, 1, 2));
    join.feed(a(115 * S, 1, 4));
    assert_eq!(
        join.feed(b(50 * S, 1, 7)),
        (joined(&["k=1 v=2 w=7"]), late(0))
    );
    join.feed(a(160 * S, 2, 3));
    assert_eq!(join.feed(b(35 * S, 1, 8)), (joined(&[]), late(1)));
    assert_eq!(
        join.feed(b(50 * S, 1, 9)),
        (joined(&["k=1 v=2 w=9"]), late(0))
    );
}

/// The events of each source a snapshot of the join holds.
fn held(join: &Running) -> [usize; 2] {
    let cp = join.engine.create_checkpoint();
    let side = |source: &str| {
        cp.join_states["J"].buffers[source]
            .values()
            .map(Vec::len)
            .sum::<usize>()
    };
    [side("SA"), side("SB")]
}

/// B goes quiet after 9 s while A runs on for ten minutes: the join holds
/// A's events not older than A's clock less the lag and the window, and
/// none of B's once A is past the window behind them.
#[test]
fn a_quiet_source_lets_the_join_hold_no_more_than_the_lag_and_the_window() {
    let mut join = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    for i in 0..10 {
        join.feed(b(i * S, i % 3, i));
    }
    let mut most = 0;
    for i in 0..600 {
        join.feed(a(i * S, i % 3, i));
        let [sa, sb] = held(&join);
        most = most.max(sa + sb);
    }
    assert_eq!(held(&join), [121, 0], "A from 479 s to 599 s");
    assert!(most <= 131, "{most}");
}

/// In a left join, an A older than A's clock less the window is late and
/// gives nothing either: it does not come out alone, as those that came in
/// time do once A's clock less the lag is a window past them.
#[test]
fn a_late_event_gives_nothing_in_an_outer_join() {
    let mut join = engine(LEFT_JOIN, EvalBudget::EVENT_DEFAULT);
    let mut gives = Vec::new();
    for e in [
        a(61 * S, 1, 1),
        a(500_000_000, 2, 2),
        a(30 * S, 3, 3),
        a(182 * S, 4, 4),
    ] {
        let (results, counts) = join.feed(e);
        gives.push((results, counts[LATE]));
    }
    assert_eq!(
        gives,
        [
            (joined(&[]), 0),
            (joined(&[]), 1),
            (joined(&[]), 0),
            (joined(&["k=3 v=3 w=-", "k=1 v=1 w=-"]), 0),
        ]
    );
}

/// [`LEFT_JOIN`] with three events that wait to come out alone.
fn with_three_left() -> Running {
    let mut join = engine(LEFT_JOIN, EvalBudget::EVENT_DEFAULT);
    for event in [a(0, 1, 1), a(S, 2, 2), a(2 * S, 3, 3)] {
        assert_eq!(join.feed(event).0, joined(&[]));
    }
    join
}

/// A snapshot of v0.11.0 names no event that waits to come out alone: after a
/// restore from it, those it holds are matched as any other and do not come out
/// alone. Those that come after the restore do.
#[test]
fn a_snapshot_that_names_no_event_left_gives_none_of_them_alone() {
    let mut join = with_three_left();
    let mut cp = join.engine.create_checkpoint();
    let state = cp.join_states.get_mut("J").unwrap();
    assert_eq!((cp.version, state.unmatched.len()), (3, 3));
    state.unmatched.clear();
    let mut restored = engine(LEFT_JOIN, EvalBudget::EVENT_DEFAULT);
    restored.engine.restore_checkpoint(&cp).unwrap();

    let gives = |join: &mut Running| {
        [b(3 * S, 1, 7), a(4 * S, 4, 4), b(200 * S, 9, 9)].map(|event| join.feed(event).0)
    };
    assert_eq!(
        gives(&mut restored),
        [
            joined(&["k=1 v=1 w=7"]),
            joined(&[]),
            joined(&["k=4 v=4 w=-"]),
        ]
    );
    assert_eq!(
        gives(&mut join),
        [
            joined(&["k=1 v=1 w=7"]),
            joined(&[]),
            joined(&["k=2 v=2 w=-", "k=3 v=3 w=-", "k=4 v=4 w=-"]),
        ]
    );
}

/// A snapshot whose join is to give alone an event that it does not hold, one
/// of another source, or one twice, is refused, and the engine stays as it was.
#[test]
fn a_snapshot_whose_event_left_is_not_held_is_refused() {
    let whole = with_three_left().engine.create_checkpoint();
    let mut join = with_three_left();
    for (source, at, says) in [
        (
            "SA",
            3,
            "stream 'J' holds an event that the checkpoint does not have",
        ),
        (
            "SC",
            1,
            "an event of `SC` waits in it to come out of the join `J` alone",
        ),
        ("SA", 0, "what `J` had to join is not as it was written"),
    ] {
        let mut cp = whole.clone();
        let left = &mut cp.join_states.get_mut("J").unwrap().unmatched[1];
        assert_eq!(left.event, 1);
        left.source = source.to_string();
        left.event = at;
        let refused = join.engine.restore_checkpoint(&cp).unwrap_err().to_string();
        assert!(refused.contains(says), "{refused}");
    }
    let left = joined(&["k=1 v=1 w=-", "k=2 v=2 w=-", "k=3 v=3 w=-"]);
    assert_eq!(join.feed(b(200 * S, 9, 9)).0, left);
}

/// Made-up events of three keys, stamped inside a millisecond of each
/// other and of the window's edge, some late by their source's clock, some
/// by the newest: a snapshot at every cut resumes as the join that never
/// stopped, under the default budget and a small one.
#[test]
fn a_snapshot_at_every_cut_resumes_as_the_join_that_never_stopped() {
    let events = made_up(40);
    for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
        for cut in 1..events.len() {
            let (never, back) = both(WINDOW, &events, cut, budget);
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
/// other and of a second's edge. Each source runs behind by up to two
/// windows and a half, which changes now and then, and now and then an
/// event comes out of order by up to a window and a half: some are late by
/// their source's clock, some by the newest, some by both.
fn made_up(n: i64) -> Vec<Event> {
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    let mut now: i64 = 0;
    let mut behind = [0_i64; 2];
    let mut events = Vec::new();
    for i in 0..n {
        now += match next(10) {
            // To a window past an earlier event, within a millisecond.
            0 | 1 => S - 500_000 + next(1_000_000) as i64,
            // Forward, within a millisecond.
            _ => next(1_000_000) as i64,
        };
        let side = next(2) as usize;
        if next(6) == 0 {
            behind[side] = (next(2_500_000) as i64) * 1_000;
        }
        let back = if next(6) == 0 {
            (next(1_500_000) as i64) * 1_000
        } else {
            0
        };
        let t = now - behind[side] - back;
        let k = 1 + next(3) as i64;
        events.push(if side == 0 { a(t, k, i) } else { b(t, k, i) });
    }
    events
}

/// Made-up events: an engine rolled back to its snapshot at each cut, 3
/// or 20 events after it, goes on as the join that never stopped, under
/// the default budget and a small one.
#[test]
fn a_rollback_at_every_cut_goes_on_as_the_join_that_never_stopped() {
    let events = made_up(40);
    for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
        for ahead in [3, 20] {
            for cut in 1..events.len() {
                let (never, back) = rolled_back(WINDOW, &events, cut, ahead, budget);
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
#[test]
fn a_rolled_back_join_of_windows_goes_on_as_the_one_that_never_stopped() {
    let events = zone_readings();
    for ahead in [3, 20] {
        for cut in 1..events.len() {
            let (never, back) = rolled_back(ZONES, &events, cut, ahead, EvalBudget::EVENT_DEFAULT);
            assert_eq!(back, never, "cut {cut}, {ahead} ahead");
        }
    }
}

/// 60 made-up readings for [`ZONES`], of three zones, each up to 750 ms
/// after the one before or 150 ms before it.
fn zone_readings() -> Vec<Event> {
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
    events
}

/// [`ZONES`]: a snapshot at every cut, restored into an engine just loaded
/// and into the engine rolled back to it, 3 or 20 events after, under the
/// default budget and a small one, goes on as the join that never stopped,
/// the time each result carries included.
#[test]
fn a_join_of_windows_restored_at_every_cut_goes_on_as_the_one_that_never_stopped() {
    let events = zone_readings();
    for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
        for cut in 1..events.len() {
            let mut never = engine(ZONES, budget);
            for e in &events[..cut] {
                never.feed_whole(e.clone());
            }
            let bytes =
                serialize(&never.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
            let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
            let mut fresh = engine(ZONES, budget);
            fresh.engine.restore_checkpoint(&cp).unwrap();
            for e in &events[cut..] {
                let gives = never.feed_whole(e.clone());
                assert_eq!(fresh.feed_whole(e.clone()), gives, "cut {cut}, {budget:?}");
            }
            for ahead in [3, 20] {
                let (never, back) = rolled_back(ZONES, &events, cut, ahead, budget);
                assert_eq!(back, never, "cut {cut}, {ahead} ahead, {budget:?}");
            }
        }
    }
}

/// [`JOIN`] with `window` as the arguments of its `.window()`.
fn join_of(window: &str) -> String {
    JOIN.replace(".window(1m)", &format!(".window({window})"))
}

/// B runs 150 s behind A, more than a window and less than the lag and the
/// window. With `lag: 5m`, none is late and each B joins the A of its key
/// taken last within a window of it, 56 s after it. With the lag of one
/// window, each B is late.
#[test]
fn a_lag_lets_a_source_run_behind_by_more_than_a_window() {
    for (window, with_lag) in [("1m, lag: 5m", true), ("1m", false)] {
        let mut join = engine(&join_of(window), EvalBudget::EVENT_DEFAULT);
        for i in 0..600 {
            let (_, counts) = join.feed(a(i * S, i % 7, i));
            assert_eq!(counts, late(0), "{window}: A {i}");
            if i >= 150 {
                let t = i - 150;
                let gives = join.feed(b(t * S, t % 7, i));
                let want = if with_lag {
                    let result = format!("k={} v={} w={i}", t % 7, t + 56);
                    (joined(&[&result]), late(0))
                } else {
                    (joined(&[]), late(1))
                };
                assert_eq!(gives, want, "{window}: B {i}");
            }
        }
    }
}

/// With `lag: 5m`, B runs the lag and the window, 360 s, behind A: a B
/// stamped then is not late and joins the A of its key 56 s after it, and a
/// B stamped a nanosecond earlier is late.
#[test]
fn a_source_behind_by_more_than_the_lag_and_the_window_is_late() {
    let mut join = engine(&join_of("1m, lag: 5m"), EvalBudget::EVENT_DEFAULT);
    for i in 0..600 {
        join.feed(a(i * S, i % 7, i));
        if i >= 360 {
            let t = i - 360;
            assert_eq!(
                join.feed(b(t * S - 1, t % 7, -i)),
                (joined(&[]), late(1)),
                "B {i}, a nanosecond more behind"
            );
            let result = format!("k={} v={} w={i}", t % 7, t + 56);
            assert_eq!(
                join.feed(b(t * S, t % 7, i)),
                (joined(&[&result]), late(0)),
                "B {i}"
            );
        }
    }
}

/// A full join of two sources.
const FULL: &str = "
event A:
    k: int
    v: int

event B:
    k: int
    w: int

stream SA = A
stream SB = B

stream J = full_join(SA, SB)
    .on(SA.k == SB.k)
    .window(1s, lag: 0s)
    .emit(v: SA.v, w: SB.w)
";

/// With `lag: 0s` a join has one clock, the latest time it has taken: an
/// event older than it less the window is late, and any other is matched with
/// the event of its key that the other source took last among those not older
/// than that bound. In a full join, one that is in no match comes out alone
/// when the clock is past its time and the window, before the event that moves
/// the clock is matched. Checked against that rule over made-up events of two
/// sources, forward by up to 0.3 s, now and then back by up to 1.5 s.
#[test]
fn with_lag_0s_the_join_has_one_clock() {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    let mut join = engine(FULL, EvalBudget::EVENT_DEFAULT);
    let mut t: i64 = 10 * S;
    let mut latest: Option<i64> = None;
    let mut taken: std::collections::HashMap<(usize, i64), Vec<(i64, i64)>> =
        std::collections::HashMap::new();
    // The events in no match yet: the time of each, its number and its source.
    let mut alone: Vec<(i64, i64, usize)> = Vec::new();
    let shown = |side: usize, x: i64, other: &str| match side {
        0 => format!("k=- v={x} w={other}"),
        _ => format!("k=- v={other} w={x}"),
    };
    let (mut lates, mut lone) = (0, 0);
    for x in 0..600 {
        t = match next(10) {
            0 => t - next(1_500_000_000) as i64,
            _ => t + next(300_000_000) as i64,
        };
        let side = next(2) as usize;
        let k = next(3) as i64;
        let event = if side == 0 { a(t, k, x) } else { b(t, k, x) };
        let (results, counts) = join.feed(event);
        let gives = (results, counts[LATE]);
        let newest = latest.map_or(t, |l| l.max(t));
        let bound = newest - S;
        if t < bound {
            lates += 1;
            assert_eq!(gives, (joined(&[]), 1), "{x}: late");
            continue;
        }
        latest = Some(newest);
        taken.entry((side, k)).or_default().push((t, x));
        alone.sort_unstable();
        let past = alone.partition_point(|(ts, ..)| *ts < bound);
        lone += past;
        let past = alone.drain(..past);
        let mut results: Vec<String> = past.map(|(_, x, side)| shown(side, x, "-")).collect();
        let other = taken
            .get(&(1 - side, k))
            .and_then(|events| events.iter().rev().find(|(ts, _)| *ts >= bound));
        match other {
            Some((_, other)) => {
                alone.retain(|(_, x, _)| x != other);
                results.push(shown(side, x, &other.to_string()));
            }
            None => alone.push((t, x, side)),
        }
        assert_eq!(gives, (results, 0), "{x}");
    }
    assert!(lates > 20 && lone > 20, "{lates} late, {lone} alone");
}

/// [`WINDOW`] with `lag: 0s`, and with `lag: 2s`, over made-up events: a
/// snapshot at every cut resumes as the join that never stopped, and so does
/// an engine rolled back to it 3 or 20 events after it, under the default
/// budget and a small one. Each lag counts a number of late events of its
/// own.
#[test]
fn with_a_lag_a_snapshot_at_every_cut_goes_on_as_the_join_that_never_stopped() {
    let events = made_up(40);
    let mut lates = Vec::new();
    for lag in ["0s", "2s"] {
        let src = WINDOW.replace(".window(1s)", &format!(".window(1s, lag: {lag})"));
        let mut join = engine(&src, EvalBudget::EVENT_DEFAULT);
        for e in &events {
            join.feed(e.clone());
        }
        lates.push(join.engine.loss_counters().late_events);
        for budget in [EvalBudget::EVENT_DEFAULT, EvalBudget::new(9, 1 << 20)] {
            for cut in 1..events.len() {
                let (never, back) = both(&src, &events, cut, budget);
                assert_eq!(back, never, "lag {lag}, cut {cut}, {budget:?}");
                for ahead in [3, 20] {
                    let (never, back) = rolled_back(&src, &events, cut, ahead, budget);
                    assert_eq!(
                        back, never,
                        "lag {lag}, cut {cut}, {ahead} ahead, {budget:?}"
                    );
                }
            }
        }
    }
    let mut join = engine(WINDOW, EvalBudget::EVENT_DEFAULT);
    for e in &events {
        join.feed(e.clone());
    }
    lates.push(join.engine.loss_counters().late_events);
    assert!(
        lates[0] > lates[2] && lates[2] > lates[1],
        "late with 0s, 2s, 1s: {lates:?}"
    );
}

/// A snapshot of an earlier version does not say the lag: a restore takes the
/// program's. A join with `lag: 5m`, A at 399 s and B 150 s behind: restored
/// into the same program, the next B joins; restored into the join with the
/// lag of one window, it is late. One that says the lag is refused there.
#[test]
fn a_restore_takes_the_lag_of_the_program_it_restores() {
    let lagged = join_of("1m, lag: 5m");
    let mut join = engine(&lagged, EvalBudget::EVENT_DEFAULT);
    for i in 0..400 {
        join.feed(a(i * S, i % 7, i));
        if i >= 150 {
            join.feed(b((i - 150) * S, (i - 150) % 7, i));
        }
    }
    let mut older = join.engine.create_checkpoint();
    let mut other = engine(JOIN, EvalBudget::EVENT_DEFAULT);
    let refused = other.engine.restore_checkpoint(&older).unwrap_err();
    assert!(refused.to_string().contains("lag: 5m"), "{refused}");
    older.join_states.get_mut("J").unwrap().shape = None;
    let bytes = serialize(&older, CheckpointFormat::Json).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("lag"));
    for (src, gives) in [
        (lagged, (joined(&["k=5 v=306 w=400"]), late(0))),
        (JOIN.to_string(), (joined(&[]), late(1))),
    ] {
        let cp: EngineCheckpoint = deserialize(&bytes).unwrap();
        let mut back = engine(&src, EvalBudget::EVENT_DEFAULT);
        back.engine.restore_checkpoint(&cp).unwrap();
        back.feed(a(400 * S, 400 % 7, 400));
        assert_eq!(back.feed(b(250 * S, 250 % 7, 400)), gives, "{src}");
    }
}

/// The longest lag the parser reads, `9223372036854775807ns` (a nanosecond
/// more does not parse), with events at the first and the last instant the
/// clocks hold. Near the first, the newest clock less the lag is before it,
/// and each bound is held to it: a B at the first instant joins the A 30 s
/// after it. Once B is at the last instant, the newest clock less the lag
/// and the window is a minute before 1970: an A 61 s before 1970 is late,
/// one 59 s before is not, and an A 30 s before the last instant joins the
/// B there. A snapshot at every cut resumes as the join that never stopped.
#[test]
fn the_longest_lag_the_parser_reads_holds_each_bound_to_the_clocks_range() {
    use varpulis_core::time_range::{FIRST, LAST};
    assert!(varpulis_parser::parse(&join_of("1m, lag: 9223372036854775808ns")).is_err());
    let src = join_of("1m, lag: 9223372036854775807ns");
    let at = |ty: &str, t: DateTime<Utc>, k: i64, x: i64| {
        Event::new(ty)
            .with_timestamp(t)
            .with_field("k", k)
            .with_field(if ty == "A" { "v" } else { "w" }, x)
    };
    let epoch = DateTime::from_timestamp_nanos(0);
    let s = chrono::Duration::seconds;
    let events = [
        at("A", FIRST + s(30), 1, 1),
        at("B", FIRST, 1, 2),
        at("B", LAST, 2, 3),
        at("A", epoch - s(61), 3, 4),
        at("A", epoch - s(59), 2, 5),
        at("A", LAST - s(30), 2, 6),
    ];
    let mut join = engine(&src, EvalBudget::EVENT_DEFAULT);
    let mut gives = Vec::new();
    for e in &events {
        gives.push(join.feed(e.clone()));
    }
    assert_eq!(
        gives,
        [
            (joined(&[]), late(0)),
            (joined(&["k=1 v=1 w=2"]), late(0)),
            (joined(&[]), late(0)),
            (joined(&[]), late(1)),
            (joined(&[]), late(0)),
            (joined(&["k=2 v=6 w=3"]), late(0)),
        ]
    );
    for cut in 1..events.len() {
        let (never, back) = both(&src, &events, cut, EvalBudget::EVENT_DEFAULT);
        assert_eq!(back, never, "cut {cut}");
    }
}
