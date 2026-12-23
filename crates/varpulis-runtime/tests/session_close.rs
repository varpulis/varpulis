//! A session window under a snapshot: restored at any point of its input,
//! into an engine just loaded or into one that went on, it closes the
//! sessions the engine that never stopped closes, and the streams that read
//! it give the same results in the same order, counted in the same counters.
//! Many sessions closed at once each give their result at their time. A
//! session of a key goes back over late events, and an input may follow the
//! end of another.

mod common;

use std::sync::mpsc;

use chrono::{DateTime, Utc};
use common::Engine;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Event, LossCounters};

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
    let (tx, rx) = mpsc::channel();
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

    fn feed(&mut self, event: Event) -> Gives {
        self.engine.process(event).unwrap();
        self.gives()
    }

    fn end(&mut self) -> Gives {
        self.engine.flush_end_of_input().unwrap();
        self.gives()
    }

    fn snapshot(&self) -> EngineCheckpoint {
        let bytes = serialize(&self.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
        deserialize(&bytes).unwrap()
    }
}

/// A session window of 2 seconds per user.
const SESSIONS: &str = "
stream S = A
    .partition_by(u)
    .window(session: 2s)
    .aggregate(n: count())
    .emit(u: u, n: n)
";

/// What `src` gives over each of `inputs`, its end included, and how many
/// events of them all came too late.
fn over(src: &str, inputs: &[&[Event]]) -> (Vec<Vec<String>>, u64) {
    let mut engine = engine(src);
    let mut given = Vec::new();
    for events in inputs {
        let mut results = Vec::new();
        for event in *events {
            results.extend(engine.feed(event.clone()).0);
        }
        results.extend(engine.end().0);
        given.push(results);
    }
    (given, engine.losses.late_events)
}

/// What [`Running::gives`] shows of a result of `fields` at `secs`.
fn result(stream: &str, secs: i64, fields: &str) -> String {
    format!("{stream}@{:?} {fields}", at(secs).timestamp_nanos_opt())
}

/// The clock of a session window per key moves once the event that moves it
/// is read: the session this event opens then takes late events, each no
/// more than a gap before the one above it.
#[test]
fn a_session_of_a_key_goes_back_a_gap_at_a_time() {
    let input = [0, 10, 8, 6, 4].map(|secs| a("a", secs, 1));
    let sessions = vec![
        result("S", 2, r#"n=1 u="a""#),
        result("S", 12, r#"n=4 u="a""#),
    ];
    assert_eq!(over(SESSIONS, &[&input]), (vec![sessions], 0));
}

/// An input that follows the end of another goes by the clocks as that one
/// left them: a session behind them is late, unless the absence it is of
/// starts behind them too, and holds them back for the window.
#[test]
fn a_session_window_reads_on_after_the_end_of_the_input() {
    let first = [a("a", 1, 1), a("b", 10, 1)];
    let late = a("c", 2, 1);
    let sessions = vec![
        vec![
            result("S", 3, r#"n=1 u="a""#),
            result("S", 12, r#"n=1 u="b""#),
        ],
        vec![result("S", 14, r#"n=1 u="d""#)],
    ];
    let second = [late.clone(), a("d", 12, 1)];
    assert_eq!(over(SESSIONS, &[&first, &second]), (sessions, 1));

    let silent = "
pattern Silent =
    A as a
    -> NOT X where u == a.u
    within 1s

stream P = Silent
    .emit(u: a.u)
";
    let below = [silent, &SESSIONS.replace("= A", "= P")].concat();
    let sessions = vec![
        vec![result("P", 2, r#"u="a""#), result("S", 4, r#"n=1 u="a""#)],
        vec![result("P", 3, r#"u="c""#), result("S", 5, r#"n=1 u="c""#)],
    ];
    assert_eq!(over(&below, &[&first, &[late]]), (sessions, 0));
}

/// A snapshot at every cut, restored into an engine just loaded and into
/// the engine rolled back to it, 3 or 20 events after: the rest of the input
/// and its end give what they give in the engine that never stopped, the
/// results below the session window included.
#[test]
fn a_restore_at_every_cut_gives_what_the_engine_that_never_stopped_gives() {
    let events = input();
    for src in [unkeyed(), keyed()] {
        let mut below = 0;
        for cut in 1..events.len() {
            for ahead in [0, 3, 20] {
                let mut never = engine(&src);
                let mut back = engine(&src);
                for e in &events[..cut] {
                    never.feed(e.clone());
                    back.feed(e.clone());
                }
                let cp = back.snapshot();
                // `ahead` 0: an engine just loaded.
                if ahead == 0 {
                    back = engine(&src);
                } else {
                    for e in &events[cut..(cut + ahead).min(events.len())] {
                        back.feed(e.clone());
                    }
                }
                back.engine.restore_checkpoint(&cp).unwrap();
                never.gives();
                back.gives();
                for e in &events[cut..] {
                    let gives = never.feed(e.clone());
                    assert_eq!(back.feed(e.clone()), gives, "cut {cut}, {ahead} ahead");
                }
                let ended = never.end();
                assert_eq!(back.end(), ended, "cut {cut}, {ahead} ahead");
                below += ended
                    .0
                    .iter()
                    .filter(|r| r.starts_with("J@") || r.starts_with("P@"))
                    .count();
            }
        }
        assert!(below > 0, "the end gave no result below the window");
    }
}

/// A session window that holds the place of a session it closed, rolled
/// back to a snapshot taken before that close: the rest of the input and
/// its end give what an engine just loaded and restored from the same
/// snapshot gives.
#[test]
fn a_session_window_holding_a_closed_session_rolls_back_as_one_just_loaded() {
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
    live.feed(a("a", 0, 1));
    live.feed(a("a", 100, 2));
    let snapshot = live.snapshot();
    live.feed(a("a", 200, 3));
    // The clock, 4 minutes behind 300 s, closes the session at 0 s; the
    // sessions at 100, 200 and 300 s stay open.
    let closed = live.feed(a("a", 300, 4)).0;
    assert_eq!(closed.len(), 1, "{closed:?}");
    live.engine.restore_checkpoint(&snapshot).unwrap();
    let mut fresh = engine(src);
    fresh.engine.restore_checkpoint(&snapshot).unwrap();
    live.gives();
    fresh.gives();
    let mut results = 0;
    for event in [a("a", 200, 30), a("a", 300, 40), a("a", 700, 50)] {
        let gives = fresh.feed(event.clone());
        results += gives.0.len();
        assert_eq!(live.feed(event), gives);
    }
    let gives = fresh.end();
    results += gives.0.len();
    assert_eq!(live.end(), gives);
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
    let mut engine = varpulis_runtime::Engine::new_sync();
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
