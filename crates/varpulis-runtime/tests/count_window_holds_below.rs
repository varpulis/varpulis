//! A count window whose events go on, with no `.aggregate()` after it,
//! gives each event it holds at its own time once it fills, however far the
//! clocks have gone by then. A stream below it that closes on the clock, a
//! session window or a time window, by key or not, waits for the earliest
//! event the window holds and may still give, as far behind it as the
//! streams in between hold it. So it takes those events in its windows as
//! it takes the same events fed from outside in time order: one event at a
//! time or in batches, on both engines, with an idle grace, through sweeps
//! of the wall clock, from a snapshot, after a rollback and across a reload.
//! Once the window gives them, the clocks below go on.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, Event, LossCounters};

const BASE_MS: i64 = 1_600_002_000_000;

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(BASE_MS + ms).unwrap()
}

/// An event of `ty` at `ms` milliseconds, with `n` and `tag`.
fn ev(ty: &str, ms: i64, n: i64, tag: i64) -> Event {
    Event::new(ty)
        .with_timestamp(at(ms))
        .with_field("n", n)
        .with_field("tag", tag)
}

/// A result: its type, its time in milliseconds and its fields, sorted.
fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e
        .data
        .iter()
        .filter(|(k, _)| !k.starts_with('_'))
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    fields.sort();
    let ms = (e.timestamp - at(0)).num_milliseconds();
    format!("{}@{ms} {}", e.event_type, fields.join(","))
}

fn load_async(src: &str) -> (Engine, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(1 << 14);
    let mut engine = Engine::new(tx);
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    (engine, rx)
}

fn load_sync(src: &str) -> Engine {
    let mut engine = Engine::new_sync();
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    engine
}

fn drain(rx: &mut mpsc::Receiver<Event>, out: &mut Vec<Event>) {
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
}

/// A way to feed the input and close the windows.
#[derive(Clone, Copy, Debug)]
enum Path {
    /// The asynchronous engine, one event at a time.
    Each,
    /// The asynchronous engine, in batches of this many.
    AsyncBatches(usize),
    /// The asynchronous engine, every event in one batch of shared events.
    SharedBatch,
    /// The synchronous engine, in batches of this many.
    Batches(usize),
    /// The synchronous engine with an idle grace of a second, one event at
    /// a time; then an hour of silence.
    Idle,
    /// The asynchronous engine, one event at a time, each followed by a
    /// sweep of the wall clock.
    Swept,
    /// The asynchronous engine, one event at a time, snapshotted after each
    /// and restored into an engine just loaded.
    Restored,
    /// The asynchronous engine, one event at a time, snapshotted after
    /// each; it goes on to the end of the input, and the snapshot is
    /// restored into it. What it gave and counted in between is set aside.
    RolledBack,
    /// The asynchronous engine, one event at a time, the program reloaded
    /// after each.
    Reloaded,
}

const PATHS: [Path; 12] = [
    Path::Each,
    Path::AsyncBatches(2),
    Path::AsyncBatches(usize::MAX),
    Path::SharedBatch,
    Path::Batches(1),
    Path::Batches(2),
    Path::Batches(usize::MAX),
    Path::Idle,
    Path::Swept,
    Path::Restored,
    Path::RolledBack,
    Path::Reloaded,
];

/// The snapshot of `engine`, through its bytes.
fn snapshot(engine: &Engine) -> EngineCheckpoint {
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    deserialize(&bytes).unwrap()
}

/// `src` over `input` by `path`, then the end of the input: what it gave
/// and what it lost.
async fn run(src: &str, input: &[Event], path: Path) -> (Vec<Event>, LossCounters) {
    let mut out: Vec<Event> = Vec::new();
    match path {
        Path::Batches(size) => {
            let mut engine = load_sync(src);
            for chunk in input.chunks(size.min(input.len()).max(1)) {
                out.extend(engine.process_batch_sync_collect(chunk.to_vec()).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            (out, engine.loss_counters())
        }
        Path::Idle => {
            let mut engine = load_sync(src);
            engine.set_idle_grace(Some(StdDuration::from_secs(1)));
            for event in input {
                out.extend(
                    engine
                        .process_batch_sync_collect(vec![event.clone()])
                        .unwrap(),
                );
            }
            engine
                .tick_sync_at(Instant::now() + StdDuration::from_hours(1))
                .unwrap();
            out.extend(engine.take_collected_outputs());
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            (out, engine.loss_counters())
        }
        Path::AsyncBatches(size) => {
            let (mut engine, mut rx) = load_async(src);
            for chunk in input.chunks(size.min(input.len()).max(1)) {
                engine.process_batch(chunk.to_vec()).await.unwrap();
                drain(&mut rx, &mut out);
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            (out, engine.loss_counters())
        }
        Path::SharedBatch => {
            let (mut engine, mut rx) = load_async(src);
            let shared = input.iter().cloned().map(Arc::new).collect();
            engine.process_batch_shared(shared).await.unwrap();
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            (out, engine.loss_counters())
        }
        Path::Each | Path::Swept | Path::Restored | Path::RolledBack | Path::Reloaded => {
            let (mut engine, mut rx) = load_async(src);
            let mut lost = LossCounters::default();
            let mut set_aside = LossCounters::default();
            for (i, event) in input.iter().enumerate() {
                engine.process(event.clone()).await.unwrap();
                drain(&mut rx, &mut out);
                if i + 1 == input.len() {
                    break;
                }
                match path {
                    Path::Swept => {
                        engine.flush_expired_sessions().await.unwrap();
                        drain(&mut rx, &mut out);
                    }
                    Path::Restored => {
                        let snapshot = snapshot(&engine);
                        lost = lost.zip_with(engine.loss_counters(), u64::saturating_add);
                        (engine, rx) = load_async(src);
                        engine.restore_checkpoint(&snapshot).unwrap();
                    }
                    Path::RolledBack => {
                        let snapshot = snapshot(&engine);
                        let at_snapshot = engine.loss_counters();
                        for later in &input[i + 1..] {
                            engine.process(later.clone()).await.unwrap();
                        }
                        engine.flush_end_of_input().await.unwrap();
                        drain(&mut rx, &mut Vec::new());
                        engine.restore_checkpoint(&snapshot).unwrap();
                        let since = engine
                            .loss_counters()
                            .zip_with(at_snapshot, u64::saturating_sub);
                        set_aside = set_aside.zip_with(since, u64::saturating_add);
                    }
                    Path::Reloaded => {
                        let report = engine
                            .reload(&varpulis_parser::parse(src).unwrap())
                            .unwrap();
                        assert!(report.state_reset.is_empty(), "{report:?}");
                    }
                    _ => {}
                }
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            let lost = lost
                .zip_with(engine.loss_counters(), u64::saturating_add)
                .zip_with(set_aside, u64::saturating_sub);
            (out, lost)
        }
    }
}

/// The results of each of `streams` that gave any, each sorted.
fn results(out: &[Event], streams: &[&str]) -> BTreeMap<String, Vec<String>> {
    let mut by: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for e in out {
        if streams.contains(&&*e.event_type) {
            by.entry(e.event_type.to_string())
                .or_default()
                .push(shown(e));
        }
    }
    for results in by.values_mut() {
        results.sort();
    }
    by
}

/// The events of `ty` among `out`, in time order.
fn given(out: &[Event], ty: &str) -> Vec<Event> {
    let mut given: Vec<Event> = out
        .iter()
        .filter(|e| &*e.event_type == ty)
        .cloned()
        .collect();
    given.sort_by_key(|e| e.timestamp);
    given
}

/// The declaration of each event type of `types`, with `n` and `tag`.
fn declared(types: &[&str]) -> String {
    types
        .iter()
        .map(|ty| ["event ", ty, ":\n    n: int\n    tag: int\n\n"].concat())
        .collect()
}

/// `above` over `input` on every path, read by `below`: the streams of
/// `streams` there give what they give fed from outside the events of
/// `ty` that `above` gave, in time order, and nothing is late. `types` are
/// the types the program declares, and `ty` is declared for the events
/// fed from outside.
///
/// A sweep of the wall clock closes every session it finds, the events
/// being stamped long before the wall clock, whatever the streams above
/// hold. Through sweeps, the streams below give what they give fed the
/// same events at the moments the program gives them, under the same
/// sweeps, held back by a watermark long enough that no clock judges any
/// of them ([`swept_alone`]).
async fn loses_nothing(
    case: &str,
    (types, above): (&[&str], &str),
    (ty, below, streams): (&str, &str, &[&str]),
    input: &[Event],
    failures: &mut Vec<String>,
) {
    let src = format!("{}{above}\n{below}", declared(types));
    let (out, _) = run(&src, input, Path::Each).await;
    let fed = given(&out, ty);
    let fed_src = format!("{}{below}", declared(&[ty]));
    let (fed_out, fed_lost) = run(&fed_src, &fed, Path::Each).await;
    let want = results(&fed_out, streams);
    assert_eq!(fed_lost.late_events, 0, "{case}: fed from outside");
    assert!(
        streams
            .iter()
            .all(|s| want.get(*s).is_some_and(|r| !r.is_empty())),
        "{case}: {want:?}"
    );
    let watermarked = fed_src.replace(
        &format!("= {ty}\n"),
        &format!("= {ty}\n    .watermark(out_of_order: 1h)\n"),
    );
    let swept = swept_alone(&src, &watermarked, ty, input, streams).await;
    for path in PATHS {
        let (out, lost) = run(&src, input, path).await;
        let got = (results(&out, streams), lost.late_events);
        let want = match path {
            Path::Swept => swept.clone(),
            _ => (want.clone(), 0),
        };
        if got != want {
            failures.push(format!("{case}, {path:?}: {got:?} against {want:?}"));
        }
    }
}

/// What the streams of `streams` in `fed_src` give fed from outside the
/// events of `ty` that `src` gives over `input` with a sweep after each
/// event but the last, as [`Path::Swept`] runs it: each at the moment the
/// program gives it, under the same sweeps, and what each sweep counts
/// late. `fed_src` holds its clocks back by a watermark, so that what the
/// sweeps close alone tells the two apart.
async fn swept_alone(
    src: &str,
    fed_src: &str,
    ty: &str,
    input: &[Event],
    streams: &[&str],
) -> (BTreeMap<String, Vec<String>>, u64) {
    let of_type = |out: Vec<Event>| -> Vec<Event> {
        out.into_iter().filter(|e| &*e.event_type == ty).collect()
    };
    let (mut engine, mut rx) = load_async(src);
    let mut steps = Vec::new();
    for (i, event) in input.iter().enumerate() {
        engine.process(event.clone()).await.unwrap();
        let mut out = Vec::new();
        drain(&mut rx, &mut out);
        let swept = i + 1 < input.len();
        if swept {
            engine.flush_expired_sessions().await.unwrap();
            drain(&mut rx, &mut out);
        }
        steps.push((of_type(out), swept));
    }
    engine.flush_end_of_input().await.unwrap();
    let mut out = Vec::new();
    drain(&mut rx, &mut out);
    steps.push((of_type(out), false));

    let (mut fed, mut rx) = load_async(fed_src);
    let mut out = Vec::new();
    for (events, swept) in steps {
        for event in events {
            fed.process(event).await.unwrap();
        }
        if swept {
            fed.flush_expired_sessions().await.unwrap();
        }
        drain(&mut rx, &mut out);
    }
    fed.flush_end_of_input().await.unwrap();
    drain(&mut rx, &mut out);
    (results(&out, streams), fed.loss_counters().late_events)
}

// ------------------------------------------------------ what was reported

/// `T` events, `S1` makes `V` of the multiples of 3, a count window of 2
/// holds `V@5277` while the clock of `T` moves on, and gives `X@5277` when
/// it fills, at `T@24501`; a session per `tag` reads `X`.
fn reported_program() -> String {
    format!(
        "{}stream S1 = T
    .where(n % 3 == 0)
    .emit as V(n: n, tag: tag)

stream S2 = V
    .window(2)
    .emit as X(n: n, tag: tag)

stream SS = X
    .partition_by(tag)
    .window(session: 4s)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
",
        declared(&["T", "V", "X"])
    )
}

/// The session below the count window takes `X@5277` in a session of its
/// own, as it takes the same `X` events fed from outside: on both engines,
/// one event at a time and in one batch.
#[tokio::test]
async fn a_count_window_that_holds_an_emit_as_event_loses_nothing_below() {
    let input = [
        ev("T", 5277, 6, 0),
        ev("T", 10000, 1, 1),
        ev("T", 17816, 1, 1),
        ev("T", 24501, 9, 2),
    ];
    let src = reported_program();
    for path in [
        Path::Batches(1),
        Path::Batches(4),
        Path::AsyncBatches(1),
        Path::AsyncBatches(4),
    ] {
        let (out, lost) = run(&src, &input, path).await;
        let mut got: Vec<String> = out
            .iter()
            .filter(|e| &*e.event_type == "SS")
            .map(shown)
            .collect();
        got.sort();
        assert_eq!(got, ["SS@28501 c=1,s=9", "SS@9277 c=1,s=6"], "{path:?}");
        assert_eq!(lost.late_events, 0, "{path:?}");
    }
}

// ------------------------------------------------- every count window

/// Each count window, `S2` reading `V` and giving `n` and `tag` through
/// `{EMIT}`: tumbling and sliding, by key or not.
const KINDS: [(&str, &str); 4] = [
    (
        "count",
        "stream S2 = V
    .where(n % 3 == 0)
    .window(2)
    {EMIT}(n: n, tag: tag)
",
    ),
    (
        "sliding count",
        "stream S2 = V
    .where(n % 3 == 0)
    .window(2, sliding: 1)
    {EMIT}(n: n, tag: tag)
",
    ),
    (
        "count per key",
        "stream S2 = V
    .partition_by(tag)
    .window(2)
    {EMIT}(n: n, tag: tag)
",
    ),
    (
        "sliding count per key",
        "stream S2 = V
    .partition_by(tag)
    .window(2, sliding: 1)
    {EMIT}(n: n, tag: tag)
",
    ),
];

const SESSION: &str = "stream SS = {T}
    .partition_by(tag)
    .window(session: 4s)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
";

const TIME_WINDOW: &str = "stream WW = {T}
    .window(15s)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
";

const TIME_WINDOW_PER_KEY: &str = "stream PW = {T}
    .partition_by(tag)
    .window(15s)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
";

/// The streams below that close on the clock, each reading `{T}`.
const BELOW: [(&[&str], &[&str]); 4] = [
    (&["SS"], &[SESSION]),
    (&["WW"], &[TIME_WINDOW]),
    (&["PW"], &[TIME_WINDOW_PER_KEY]),
    (&["SS", "WW"], &[SESSION, TIME_WINDOW]),
];

/// `V` in time order. Each count window holds an event while the clock of
/// `V` moves past the windows and the sessions it falls in below: `V@5277`
/// until `V@24501`, and by key, `V@10000` until `V@40000`.
fn input() -> Vec<Event> {
    [
        (5277, 6, 0),
        (10000, 1, 1),
        (17816, 1, 2),
        (24501, 9, 0),
        (40000, 1, 1),
        (60000, 3, 1),
        (61000, 3, 0),
    ]
    .into_iter()
    .map(|(ms, n, tag)| ev("V", ms, n, tag))
    .collect()
}

/// Each count window, read below by its name and by the type of its
/// `.emit as`, gives each stream below, on every path, what that stream
/// gives fed from outside the events the window gave, in time order:
/// each result whole, and nothing late.
#[tokio::test]
async fn every_count_window_loses_nothing_below_on_every_path() {
    let mut failures = Vec::new();
    for (kind, above) in KINDS {
        for (emit, ty) in [(".emit as X", "X"), (".emit", "S2")] {
            let above = above.replace("{EMIT}", emit);
            let types: &[&str] = if ty == "X" { &["V", "X"] } else { &["V"] };
            for (streams, readers) in BELOW {
                let below: String = readers
                    .iter()
                    .map(|r| r.replace("{T}", ty) + "\n")
                    .collect();
                loses_nothing(
                    &format!("{kind}, read as {ty}, {streams:?}"),
                    (types, &above),
                    (ty, &below, streams),
                    &input(),
                    &mut failures,
                )
                .await;
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A chain: its name, the streams above, and the input it is read over.
type Chain = (&'static str, &'static str, fn() -> Vec<Event>);

/// Two streams above, one at least with a count window, each giving `n`
/// and `tag` on, with the input each is read over: the stream in between
/// holds the clocks below back as far as its own span, and a count window
/// there holds them back too.
const CHAINS: [Chain; 3] = [
    (
        "count, then a time window",
        "stream S2 = V
    .where(n % 3 == 0)
    .window(2)
    .emit as X(n: n, tag: tag)

stream S3 = X
    .window(10s)
    .emit as W(n: n, tag: tag)
",
        held_twice,
    ),
    (
        "a time window, then count",
        "stream S1 = V
    .window(10s)
    .emit as X(n: n, tag: tag)

stream S3 = X
    .window(2)
    .emit as W(n: n, tag: tag)
",
        input,
    ),
    (
        "count, then sliding count per key",
        "stream S2 = V
    .window(2)
    .emit as X(n: n, tag: tag)

stream S3 = X
    .partition_by(tag)
    .window(2, sliding: 1)
    .emit as W(n: n, tag: tag)
",
        input,
    ),
];

/// `V` in time order, which the count window of 2 over the multiples of 3
/// takes in pairs, `V@40000` aside. While it holds `V@16000`, the clock of
/// `V` goes to 40 s and the time window of 10 s holds `X@11000` and
/// `X@12000`, which it gives once the count window gives `X@16000`. So a
/// stream below waits for 10 s before the event the count window holds:
/// the 15 s window that holds `W@11000` waits for them.
fn held_twice() -> Vec<Event> {
    [0, 1000, 11000, 12000, 16000, 40000, 45000]
        .into_iter()
        .map(|ms| ev("V", ms, if ms == 40000 { 1 } else { 3 }, 0))
        .collect()
}

/// A count window two streams above holds back the clocks below through
/// the stream in between, on every path, as far behind as that stream
/// gives what it holds; and so does one right above, below a time window
/// or another count window.
#[tokio::test]
async fn a_count_window_holds_the_clocks_back_through_the_streams_in_between() {
    let mut failures = Vec::new();
    let below = format!(
        "{}\n{}",
        SESSION.replace("{T}", "W"),
        TIME_WINDOW.replace("{T}", "W")
    );
    for (chain, above, input) in CHAINS {
        loses_nothing(
            chain,
            (&["V", "X", "W"], above),
            ("W", &below, &["SS", "WW"]),
            &input(),
            &mut failures,
        )
        .await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `V@1000`, `V@3000` and `V@5000` wait in the time window of 10 s until
/// `V@40000` comes in. Its pass closes that window, and in that step the
/// count window of 2 gives `W@1000` and `W@3000` and holds `X@5000`. A
/// stream below closes later in the same pass, on the clock that step
/// holds back, whether it closes alone at the end of the pass or in order
/// with another: the session of `W@1000` and `W@3000`, and the 15 s window
/// that holds them, wait for `W@5000`.
#[tokio::test]
async fn a_count_window_holds_the_clocks_back_from_the_step_that_gives_it_events() {
    let input: Vec<Event> = [(1000, 1), (3000, 2), (5000, 3), (40000, 4), (41000, 5)]
        .into_iter()
        .map(|(ms, n)| ev("V", ms, n, 0))
        .collect();
    let session = SESSION.replace("{T}", "W");
    let window = TIME_WINDOW.replace("{T}", "W");
    let mut failures = Vec::new();
    for (below, streams) in [
        (session.clone(), &["SS"][..]),
        (window.clone(), &["WW"][..]),
        (format!("{session}\n{window}"), &["SS", "WW"][..]),
    ] {
        loses_nothing(
            &format!("a time window, then count, in one pass, {streams:?}"),
            (&["V", "X", "W"], CHAINS[1].1),
            ("W", &below, streams),
            &input,
            &mut failures,
        )
        .await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ------------------------------------------------ the clocks go on

/// Once a count window gives what it held, the clocks below go on: right
/// after `V@20000`, which comes in after the window gave `X@0` and
/// `X@1000`, the session below that holds them closes, before the end of
/// the input. A sliding window holds back only the event its next result
/// gives again, the last one; its results give `X@1000` twice.
#[tokio::test]
async fn the_clocks_below_go_on_once_a_count_window_gives_what_it_held() {
    let input = [
        ev("V", 0, 1, 0),
        ev("V", 1000, 2, 0),
        ev("V", 20000, 3, 0),
        ev("V", 30000, 4, 0),
    ];
    let tumbling: [&[&str]; 5] = [
        &[],
        &[],
        &["SS@5000 c=2,s=3"],
        &["SS@24000 c=1,s=3"],
        &["SS@34000 c=1,s=4"],
    ];
    let sliding: [&[&str]; 5] = [
        &[],
        &[],
        &["SS@5000 c=3,s=5"],
        &["SS@24000 c=2,s=6"],
        &["SS@34000 c=1,s=4"],
    ];
    for (window, want) in [
        (".window(2)", tumbling),
        (".window(2, sliding: 1)", sliding),
        (".partition_by(tag)\n    .window(2)", tumbling),
        (".partition_by(tag)\n    .window(2, sliding: 1)", sliding),
    ] {
        let src = format!(
            "{}stream S2 = V\n    {window}\n    .emit as X(n: n, tag: tag)\n\n{}",
            declared(&["V", "X"]),
            SESSION.replace("{T}", "X")
        );
        let (mut engine, mut rx) = load_async(&src);
        let mut got = Vec::new();
        for event in &input {
            engine.process(event.clone()).await.unwrap();
            let mut out = Vec::new();
            drain(&mut rx, &mut out);
            got.push(results(&out, &["SS"]).remove("SS").unwrap_or_default());
        }
        engine.flush_end_of_input().await.unwrap();
        let mut out = Vec::new();
        drain(&mut rx, &mut out);
        got.push(results(&out, &["SS"]).remove("SS").unwrap_or_default());
        assert_eq!(got, want, "{window}");
    }
}

// ----------------------------------------------------------- lateness

/// `.allowed_lateness()` below a count window is measured from the clock
/// its windows close on, which the window holds back: while it holds
/// `V@5000`, `X@6000` from outside is not late for `R`, though the clocks
/// of `V` and `X` are at 50 and 58 s, and `R` gives what `R0` gives, with
/// no lateness. `X@1000`, more than 3 s before that clock, is late for
/// `R`: it gives the same without it, and counts it.
#[tokio::test]
async fn lateness_below_a_count_window_is_measured_from_the_clock_it_holds_back() {
    let below = "stream R{N} = X{LATE}
    .window(1m)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
";
    let src = format!(
        "{}stream S2 = V\n    .window(3)\n    .emit as X(n: n, tag: tag)\n\n{}\n{}",
        declared(&["V", "X"]),
        below
            .replace("{N}", "")
            .replace("{LATE}", "\n    .allowed_lateness(3s)"),
        below.replace("{N}", "0").replace("{LATE}", "")
    );
    let input = |late: bool| -> Vec<Event> {
        let mut input = vec![
            ev("V", 5000, 1, 0),
            ev("V", 50000, 2, 0),
            ev("X", 58000, 100, 1),
            ev("X", 6000, 1000, 0),
        ];
        if late {
            input.push(ev("X", 1000, 10000, 0));
        }
        input.push(ev("V", 70000, 3, 0));
        input
    };
    let of = |out: &[Event], stream: &str| -> Vec<String> {
        results(out, &[stream])
            .remove(stream)
            .unwrap_or_default()
            .iter()
            .map(|r| r.trim_start_matches(stream).to_string())
            .collect()
    };
    let mut failures = Vec::new();
    for path in PATHS {
        let (out, lost) = run(&src, &input(false), path).await;
        let (r, r0) = (of(&out, "R"), of(&out, "R0"));
        if r != r0 || r.is_empty() || lost.late_events != 0 {
            failures.push(format!(
                "{path:?}: R {r:?}, R0 {r0:?}, {} late",
                lost.late_events
            ));
            continue;
        }
        let (out, lost) = run(&src, &input(true), path).await;
        let with_late = of(&out, "R");
        if with_late != r || lost.late_events != 1 {
            failures.push(format!(
                "{path:?}, with a late event: R {with_late:?}, {} late",
                lost.late_events
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ------------------------------------------------- generated programs

/// A small generator of numbers, the same on every run for one seed.
struct Draw(u64);

impl Draw {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A stage that reads `from` and gives its events on as `T{i}`: a count, a
/// sliding count, a tumbling or a sliding time window, by key or not,
/// behind a filter or not.
fn stage(draw: &mut Draw, i: usize, from: &str) -> String {
    let filter = match draw.below(3) {
        0 => "    .where(n % 2 == 0)\n",
        1 => "    .where(n % 3 == 0)\n",
        _ => "",
    };
    let key = if draw.below(2) == 0 {
        "    .partition_by(tag)\n"
    } else {
        ""
    };
    let window = match draw.below(5) {
        0 => format!(".window({})", 1 + draw.below(3)),
        1 => {
            let size = 2 + draw.below(2);
            format!(".window({size}, sliding: {})", 1 + draw.below(size))
        }
        2 => ".window(5s)".to_string(),
        3 => ".window(10s)".to_string(),
        _ => ".window(10s, sliding: 5s)".to_string(),
    };
    format!(
        "stream S{i} = {from}\n{filter}{key}    {window}\n    .emit as T{i}(n: n, tag: tag)\n\n"
    )
}

/// A generated case: one to three stages over `V`, one to three of the
/// streams below that close on the clock reading the last, and `V` in time
/// order. The program, the streams below alone, the type they read, their
/// names and the input.
fn generated(seed: u64) -> (String, String, String, Vec<&'static str>, Vec<Event>) {
    let mut draw = Draw(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let stages = 1 + draw.below(3) as usize;
    let mut above = String::new();
    let mut types = vec!["V".to_string()];
    for i in 1..=stages {
        above += &stage(&mut draw, i, &types[i - 1]);
        types.push(format!("T{i}"));
    }
    let ty = types[stages].clone();
    let readers: [(&str, String); 3] = [
        (
            "SS",
            SESSION.replace("4s", &format!("{}s", 2 + draw.below(5))),
        ),
        ("WW", TIME_WINDOW.to_string()),
        ("PW", TIME_WINDOW_PER_KEY.to_string()),
    ];
    let mut names = Vec::new();
    let mut below = String::new();
    for (name, reader) in &readers {
        if names.is_empty() || draw.below(2) == 0 {
            names.push(*name);
            below += &(reader.replace("{T}", &ty) + "\n");
        }
    }
    let mut ms = 0;
    let input = (0..6 + draw.below(9))
        .map(|_| {
            ms += [0, 500, 1000, 3000, 7000, 12000][draw.below(6) as usize];
            ev("V", ms, 1 + draw.below(9) as i64, draw.below(3) as i64)
        })
        .collect();
    let refs: Vec<&str> = types.iter().map(String::as_str).collect();
    (
        format!("{}{above}{below}", declared(&refs)),
        format!("{}{below}", declared(&[&ty])),
        ty,
        names,
        input,
    )
}

/// Over generated programs and input in time order, every event the last
/// stage gives reaches each stream below as it does fed from outside in
/// time order, and none is late: on each path but the sweep, which closes
/// sessions by the wall clock. `VARPULIS_CASES` sets how many programs.
#[tokio::test]
async fn what_the_streams_above_give_reaches_the_streams_below() {
    let cases: u64 = std::env::var("VARPULIS_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(48);
    let paths = [
        Path::Each,
        Path::AsyncBatches(usize::MAX),
        Path::Batches(1),
        Path::Batches(2),
        Path::Idle,
        Path::Restored,
        Path::RolledBack,
        Path::Reloaded,
    ];
    let mut failures = Vec::new();
    let mut read = 0;
    for seed in 0..cases {
        let (src, fed_src, ty, names, input) = generated(seed);
        let (out, _) = run(&src, &input, Path::Each).await;
        let fed = given(&out, &ty);
        let (fed_out, fed_lost) = run(&fed_src, &fed, Path::Each).await;
        let want = (results(&fed_out, &names), fed_lost.late_events);
        if !want.0.is_empty() {
            read += 1;
        }
        for path in paths {
            let (out, lost) = run(&src, &input, path).await;
            let got = (results(&out, &names), lost.late_events);
            if got != (want.0.clone(), 0) {
                failures.push(format!(
                    "seed {seed}, {path:?}: {got:?} against {want:?}\n{src}{:?}",
                    input.iter().map(shown).collect::<Vec<_>>()
                ));
                break;
            }
        }
    }
    assert!(
        read * 2 > cases,
        "{read} of {cases} cases give the streams below something"
    );
    assert!(
        failures.is_empty(),
        "{} of {cases} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
