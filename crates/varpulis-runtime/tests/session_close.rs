//! How a session window's sessions close. A sweep of the wall clock
//! (`Engine::flush_expired_sessions` on the asynchronous engine, which a
//! context runs for its session windows) runs each session it finds
//! expired below its window as the clock runs one it closes: the streams
//! that read the stream get its result, in the same order, under the same
//! rules and the same budget, counted in the same counters, after a
//! restore too. And many sessions closed at once each give their result at
//! their time.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, EvalBudget, Event, LossCounters};

/// A session window of a minute, and below it a window, a join and a
/// pattern.
const BELOW: &str = "
event A:
    u: str
    v: int

event X:
    u: str
    w: int

stream S = A
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    .emit(u: u, n: n, v: v)

stream SX = X

stream W = S
    .window(5m)
    .aggregate(m: count(), n: sum(n))
    .emit(m: m, n: n)

stream J = join(S, SX)
    .on(S.u == SX.u)
    .window(10m)
    .emit(u: S.u, n: S.n, w: SX.w)

stream P = S as a -> S as b
    .within(1h)
    .emit(a: a.u, b: b.u)
";

/// [`BELOW`] with its session window held 10 minutes for events out of
/// order: no session closes on the clock while [`input`] runs.
fn unkeyed() -> String {
    BELOW.replace(
        "    .window(session: 1m)",
        "    .watermark(out_of_order: 10m)\n    .window(session: 1m)",
    )
}

/// [`BELOW`] with a session window per user.
fn keyed() -> String {
    BELOW.replace(
        "    .window(session: 1m)",
        "    .partition_by(u)\n    .window(session: 1m)",
    )
}

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_600_000_000 + secs, 0).unwrap()
}

fn a(u: &str, secs: i64, v: i64) -> Event {
    Event::new("A")
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("v", v)
}

fn x(u: &str, secs: i64, w: i64) -> Event {
    Event::new("X")
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("w", w)
}

/// Sessions of three users, each near an `X` of its user. Per user, the
/// clock closes the first sessions as the input runs, and the last ones,
/// `b`'s and `c`'s ending at one instant, are open at its end.
fn input() -> Vec<Event> {
    vec![
        a("a", 0, 1),
        a("a", 20, 2),
        x("a", 30, 10),
        a("b", 40, 3),
        a("a", 200, 4),
        x("b", 210, 11),
        a("b", 230, 5),
        a("c", 240, 6),
        x("c", 250, 12),
        a("a", 400, 7),
        a("b", 410, 8),
        a("c", 410, 9),
        x("a", 415, 13),
    ]
}

/// What an engine gives: its results, each whole (its type, its time and
/// every field), what it added to each count of losses, and the results it
/// counts as emitted.
type Gives = (Vec<String>, LossCounters, u64);

struct Running {
    engine: Engine,
    rx: mpsc::Receiver<Event>,
    losses: LossCounters,
    emitted: u64,
}

fn engine(src: &str) -> Running {
    let (tx, rx) = mpsc::channel(1 << 12);
    let mut engine = Engine::new(tx);
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    Running {
        engine,
        rx,
        losses: LossCounters::default(),
        emitted: 0,
    }
}

impl Running {
    /// What the engine gave since the last call.
    fn gives(&mut self) -> Gives {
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
        let losses = self.engine.loss_counters();
        let emitted = self.engine.metrics().output_events_emitted;
        let gives = (
            out,
            losses.zip_with(self.losses, u64::saturating_sub),
            emitted.saturating_sub(self.emitted),
        );
        (self.losses, self.emitted) = (losses, emitted);
        gives
    }

    async fn feed(&mut self, event: Event) -> Gives {
        self.engine.process(event).await.unwrap();
        self.gives()
    }

    async fn sweep(&mut self) -> Gives {
        self.engine.flush_expired_sessions().await.unwrap();
        self.gives()
    }

    async fn end(&mut self) -> Gives {
        self.engine.flush_end_of_input().await.unwrap();
        self.gives()
    }

    fn snapshot(&self) -> EngineCheckpoint {
        let bytes = serialize(&self.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
        deserialize(&bytes).unwrap()
    }
}

/// The input into two engines: the first ends it, so the clock closes the
/// sessions still open; the second sweeps them, then ends it. Each closes
/// the same sessions, and gives the same: the results of each stream, the
/// window, the join and the pattern below, their times and their order,
/// and the counts. The end of the input closes the window below in the
/// same pass as the sessions, in time order among their results; the sweep
/// closes the sessions alone, and the window below at the end.
async fn swept_as_the_clock_closes(src: &str) {
    let mut clock = engine(src);
    let mut swept = engine(src);
    for event in input() {
        assert_eq!(swept.feed(event.clone()).await, clock.feed(event).await);
    }
    let (mut out, mut losses, mut emitted) = swept.sweep().await;
    assert!(!out.iter().any(|r| r.starts_with("W@")), "{out:#?}");
    let (rest, more_losses, more_emitted) = swept.end().await;
    assert!(rest.iter().any(|r| r.starts_with("W@")), "{rest:#?}");
    out.extend(rest);
    losses = losses.zip_with(more_losses, u64::saturating_add);
    emitted += more_emitted;
    let (closed, clock_losses, clock_emitted) = clock.end().await;
    assert_eq!(by_stream(&out), by_stream(&closed), "{out:#?}\n{closed:#?}");
    assert_eq!((losses, emitted), (clock_losses, clock_emitted));
    for below in ["W@", "J@", "P@"] {
        assert!(out.iter().any(|r| r.starts_with(below)), "{below} {out:#?}");
    }
    let times = times_of(&closed, &["S", "W"]);
    assert!(closed.iter().any(|r| r.starts_with("W@")), "{closed:#?}");
    assert!(times.windows(2).all(|w| w[0] <= w[1]), "{closed:#?}");
}

/// The times of the results of `streams` in `out`, in their order.
fn times_of(out: &[String], streams: &[&str]) -> Vec<i64> {
    out.iter()
        .filter_map(|result| {
            let (stream, rest) = result.split_once("@Some(")?;
            let time = rest.split(')').next()?.parse().ok()?;
            streams.contains(&stream).then_some(time)
        })
        .collect()
}

/// The results of each stream, in their order.
fn by_stream(out: &[String]) -> std::collections::BTreeMap<&str, Vec<&String>> {
    let mut streams: std::collections::BTreeMap<&str, Vec<&String>> = Default::default();
    for result in out {
        let stream = result.split('@').next().unwrap_or_default();
        streams.entry(stream).or_default().push(result);
    }
    streams
}

/// The streams below a session window take what a sweep closes as they
/// take what the clock closes: a window, a join and a pattern.
#[tokio::test]
async fn the_streams_below_a_swept_session_window_take_what_the_clock_gives() {
    swept_as_the_clock_closes(&unkeyed()).await;
}

/// The same below a session window per user: the sweep closes each user's
/// last session, the earliest first, and by user at one instant.
#[tokio::test]
async fn the_streams_below_a_swept_keyed_session_window_take_what_the_clock_gives() {
    swept_as_the_clock_closes(&keyed()).await;
}

/// Session windows in chains, each with its `.aggregate()`, the second
/// reading the first by its name: one sweep closes the sessions of the
/// first window of each chain, and the session of the second that their
/// results open, as the end of the input closes both in one pass. The
/// sweep takes the streams in the order the clock closes their windows,
/// whatever their names.
#[tokio::test]
async fn one_sweep_closes_a_session_window_and_the_one_below_it() {
    let mut src = String::from("event A:\n    u: str\n    v: int\n\n");
    let chains = [("A1", "B1"), ("B2", "A2"), ("Z3", "C3"), ("C4", "Z4")];
    for (up, down) in chains {
        src += &format!(
            "stream {up} = A\n    .where(u == \"{up}\")\n    .window(session: 1m)\n    \
             .aggregate(n: count())\n    .emit(n: n)\n\n\
             stream {down} = {up}\n    .window(session: 5m)\n    \
             .aggregate(m: count(), n: sum(n))\n    .emit(m: m, n: n)\n\n"
        );
    }
    let input: Vec<Event> = chains
        .iter()
        .enumerate()
        .flat_map(|(i, (up, _))| [a(up, 10 * i as i64, 1), a(up, 10 * i as i64 + 5, 2)])
        .collect();
    let mut clock = engine(&src);
    let mut swept = engine(&src);
    for event in input {
        assert_eq!(swept.feed(event.clone()).await, clock.feed(event).await);
    }
    let gives = swept.sweep().await;
    assert_eq!(gives, clock.end().await);
    for (_, down) in chains {
        let below = format!("{down}@");
        assert!(
            gives.0.iter().any(|r| r.starts_with(&below)),
            "{down} {gives:#?}"
        );
    }
    assert_eq!(swept.end().await.0, Vec::<String>::new());
}

/// Each session a sweep closes is an input event of its own, with its
/// whole budget, the streams below included, as each session the clock
/// closes is. Under budgets too small for a result below, and under
/// budgets that hold one session's results below and not fifty sessions',
/// the sweep gives what the clock gives, stream by stream, the results it
/// cuts included: the end of the input gives the results of one instant
/// upstream first, and a sweep each session's through the streams below
/// before the next.
#[tokio::test]
async fn each_session_a_sweep_closes_has_its_whole_budget_below_its_window() {
    let src = "
event A:
    u: str
    v: int

stream S = A
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

stream B = S
    .emit(u: u, big: \"0123456789012345678901234567890123456789012345678901234567890123456789\" + u)
";
    let input: Vec<Event> = (0..50).map(|i| a(&format!("k{i}"), i % 5, 1)).collect();
    let (mut below_somewhere, mut cut_somewhere) = (false, false);
    for bytes in [600, 1_000, 2_000, 4_000, 8_000] {
        let budget = EvalBudget::new(1_000_000, bytes);
        let mut clock = engine(src);
        let mut swept = engine(src);
        clock.engine.set_event_budget(budget);
        swept.engine.set_event_budget(budget);
        for event in &input {
            assert_eq!(
                swept.feed(event.clone()).await,
                clock.feed(event.clone()).await
            );
        }
        let (mut out, mut losses, mut emitted) = swept.sweep().await;
        let (rest, more_losses, more_emitted) = swept.end().await;
        out.extend(rest);
        losses = losses.zip_with(more_losses, u64::saturating_add);
        emitted += more_emitted;
        let clock = clock.end().await;
        let below = |out: &[String]| out.iter().filter(|r| r.starts_with("B@")).count();
        assert_eq!(
            (by_stream(&out), losses, emitted),
            (by_stream(&clock.0), clock.1, clock.2),
            "{bytes} bytes: the sweep gave {} below and cut {}, the clock {} and {}",
            below(&out),
            losses.calls_cut,
            below(&clock.0),
            clock.1.calls_cut
        );
        below_somewhere |= below(&out) > 0;
        cut_somewhere |= losses.calls_cut > 0;
    }
    assert!(below_somewhere && cut_somewhere);
}

/// A snapshot at every cut, restored into an engine just loaded and into
/// the engine rolled back to it, 3 or 20 events after: a sweep then gives
/// what it gives in the engine that never stopped, the results below the
/// session window included, and so does the rest of the input, then its
/// end.
#[tokio::test]
async fn a_sweep_after_a_restore_at_every_cut_gives_what_the_engine_that_never_stopped_gives() {
    let events = input();
    for src in [unkeyed(), keyed()] {
        let mut below = 0;
        for cut in 1..events.len() {
            for ahead in [0, 3, 20] {
                let mut never = engine(&src);
                let mut back = engine(&src);
                for e in &events[..cut] {
                    never.feed(e.clone()).await;
                    back.feed(e.clone()).await;
                }
                let cp = back.snapshot();
                // `ahead` 0: an engine just loaded.
                if ahead == 0 {
                    back = engine(&src);
                } else {
                    for e in &events[cut..(cut + ahead).min(events.len())] {
                        back.feed(e.clone()).await;
                    }
                }
                back.engine.restore_checkpoint(&cp).unwrap();
                never.gives();
                back.gives();
                let swept = never.sweep().await;
                assert_eq!(back.sweep().await, swept, "cut {cut}, {ahead} ahead");
                below += swept
                    .0
                    .iter()
                    .filter(|r| r.starts_with("J@") || r.starts_with("P@"))
                    .count();
                for e in &events[cut..] {
                    let gives = never.feed(e.clone()).await;
                    assert_eq!(
                        back.feed(e.clone()).await,
                        gives,
                        "cut {cut}, {ahead} ahead"
                    );
                }
                assert_eq!(
                    back.end().await,
                    never.end().await,
                    "cut {cut}, {ahead} ahead"
                );
            }
        }
        assert!(below > 0, "no sweep gave a result below the window");
    }
}

/// A session window that holds the place of a session it closed, rolled
/// back to a snapshot taken before that close: the rest of the input and
/// its end give what an engine just loaded and restored from the same
/// snapshot gives.
#[tokio::test]
async fn a_session_window_holding_a_closed_session_rolls_back_as_one_just_loaded() {
    let src = "
event A:
    u: str
    v: int

stream S = A
    .watermark(out_of_order: 4m)
    .window(session: 10s)
    .aggregate(n: count(), v: sum(v))
    .emit(n: n, v: v)
";
    let mut live = engine(src);
    live.feed(a("a", 0, 1)).await;
    live.feed(a("a", 100, 2)).await;
    let snapshot = live.snapshot();
    live.feed(a("a", 200, 3)).await;
    // The clock, 4 minutes behind 300 s, closes the session at 0 s; the
    // sessions at 100, 200 and 300 s stay open.
    let closed = live.feed(a("a", 300, 4)).await.0;
    assert_eq!(closed.len(), 1, "{closed:?}");
    live.engine.restore_checkpoint(&snapshot).unwrap();
    let mut fresh = engine(src);
    fresh.engine.restore_checkpoint(&snapshot).unwrap();
    live.gives();
    fresh.gives();
    let mut results = 0;
    for event in [a("a", 200, 30), a("a", 300, 40), a("a", 700, 50)] {
        let gives = fresh.feed(event.clone()).await;
        results += gives.0.len();
        assert_eq!(live.feed(event).await, gives);
    }
    let gives = fresh.end().await;
    results += gives.0.len();
    assert_eq!(live.end().await, gives);
    // The sessions at 0, 100, 200, 300 and 700 s.
    assert_eq!(results, 5);
}

/// 100,000 sessions of one event each, 3 seconds apart, held open by the
/// stream's `.watermark()`, then one event that moves the clock past them
/// all: one close gives every one of them, each its count at its event plus
/// the gap, in time order, and the end of the input the last session.
#[test]
fn a_hundred_thousand_sessions_closed_at_once_each_give_their_result_at_their_time() {
    const N: i64 = 100_000;
    // Four days hold the sessions of the 300,000 seconds the input spans.
    const HELD: i64 = 4 * 86_400;
    let program = varpulis_parser::parse(
        "event A:\n    u: str\n    v: int\n\n\
         stream S = A\n    .watermark(out_of_order: 4d)\n    .window(session: 1s)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
    )
    .unwrap();
    let mut engine = Engine::new_sync();
    engine.load(&program).unwrap();
    let events: Vec<Event> = (0..N).map(|i| a("a", 3 * i, i)).collect();
    assert!(engine
        .process_batch_sync_collect(events)
        .unwrap()
        .is_empty());
    let mut results = engine
        .process_batch_sync_collect(vec![a("a", 3 * N + HELD, N)])
        .unwrap();
    assert_eq!(results.len(), N as usize);
    engine.flush_end_of_input_sync().unwrap();
    results.extend(engine.take_collected_outputs());
    assert_eq!(results.len(), N as usize + 1);
    for (i, result) in (0..N).zip(&results) {
        assert_eq!(result.timestamp, at(3 * i + 1), "session {i}");
        assert_eq!(result.get_int("n"), Some(1), "session {i}");
    }
    assert_eq!(results[N as usize].timestamp, at(3 * N + HELD + 1));
    assert_eq!(engine.loss_counters().late_events, 0);
}
