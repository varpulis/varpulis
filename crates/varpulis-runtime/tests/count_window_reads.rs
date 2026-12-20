//! A count window whose events go on, with no `.aggregate()` after it,
//! sliding or not, by key or not, passes each event it holds on at its own
//! time when it gives a result, which can be any distance behind the
//! clock. A stream that closes on the clock below it, through any chain of
//! streams, is refused when the program loads (E017). The streams that may
//! read it take its events in the order they arrive: a join, a sequence
//! that its events complete, a count window. Each of them gives what it
//! gives fed alone the same events in the order the program gives them,
//! and counts as many late (a join, what arrives behind its clock by more
//! than its `lag:`): one event at a time or in batches, on both engines,
//! with an idle grace, through sweeps of the wall clock, from a snapshot,
//! after a rollback and across a reload.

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

/// An event of `ty` with `n` at `ms` milliseconds, with `tag`.
fn ev(ty: &str, n: i64, ms: i64, tag: i64) -> Event {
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

/// The synchronous engine with `src` loaded, or `None` when `src` holds a
/// join, which runs on the asynchronous engine only.
fn load_sync(src: &str) -> Option<Engine> {
    if src.contains("join(") {
        return None;
    }
    let mut engine = Engine::new_sync();
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    Some(engine)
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
/// and what it lost, or `None` when `path` does not run `src`.
async fn run(src: &str, input: &[Event], path: Path) -> Option<(Vec<Event>, LossCounters)> {
    let mut out: Vec<Event> = Vec::new();
    match path {
        Path::Batches(size) => {
            let mut engine = load_sync(src)?;
            for chunk in input.chunks(size.min(input.len()).max(1)) {
                out.extend(engine.process_batch_sync_collect(chunk.to_vec()).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            Some((out, engine.loss_counters()))
        }
        Path::Idle => {
            let mut engine = load_sync(src)?;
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
            Some((out, engine.loss_counters()))
        }
        Path::AsyncBatches(size) => {
            let (mut engine, mut rx) = load_async(src);
            for chunk in input.chunks(size.min(input.len()).max(1)) {
                engine.process_batch(chunk.to_vec()).await.unwrap();
                drain(&mut rx, &mut out);
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            Some((out, engine.loss_counters()))
        }
        Path::SharedBatch => {
            let (mut engine, mut rx) = load_async(src);
            let shared = input.iter().cloned().map(Arc::new).collect();
            engine.process_batch_shared(shared).await.unwrap();
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            Some((out, engine.loss_counters()))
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
            Some((out, lost))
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

/// The declaration of each event type of `types`, with `n` and `tag`.
fn declared(types: &[&str]) -> String {
    types
        .iter()
        .map(|ty| ["event ", ty, ":\n    n: int\n    tag: int\n\n"].concat())
        .collect()
}

// ------------------------------------------------------------- the inputs

/// `V` out of time order, and `Y`s.
fn input_a() -> Vec<Event> {
    vec![
        ev("Y", 99, 4000, 0),
        ev("V", 6, 5277, 0),
        ev("Y", 100, 6000, 0),
        ev("V", 1, 10000, 1),
        ev("V", 1, 17816, 2),
        ev("Y", 101, 18000, 1),
        ev("V", 9, 24501, 0),
        ev("Y", 102, 25000, 0),
        ev("V", 1, 40000, 1),
        ev("V", 3, 60000, 1),
        ev("V", 3, 61000, 0),
        ev("Y", 103, 62000, 1),
    ]
}

/// Made for the patterns: two `V`s that fill a count window early, then a
/// `Y`, a `V` the window holds while `V`s it does not take move the clock
/// past the `Y`'s deadline, and more `Y`s.
fn input_b() -> Vec<Event> {
    vec![
        ev("V", 3, 1000, 0),
        ev("V", 3, 2000, 0),
        ev("Y", 99, 4000, 0),
        ev("V", 3, 5000, 0),
        ev("V", 1, 12000, 0),
        ev("Y", 100, 13000, 0),
        ev("V", 1, 14000, 0),
        ev("V", 6, 20000, 0),
        ev("Y", 101, 21000, 0),
        ev("V", 4, 30000, 0),
        ev("Y", 102, 40000, 0),
    ]
}

/// The window holds `V@5000` while `V`s it does not take move the clock
/// past a 15 s window and its 5 s watermark.
fn input_d() -> Vec<Event> {
    vec![
        ev("V", 3, 1000, 0),
        ev("V", 3, 2000, 0),
        ev("V", 3, 5000, 0),
        ev("V", 1, 12000, 0),
        ev("V", 1, 14000, 0),
        ev("V", 1, 21000, 0),
        ev("V", 6, 22000, 0),
        ev("Y", 101, 23000, 0),
        ev("V", 4, 30000, 0),
    ]
}

/// The window holds `V@5000`, `V`s it does not take move the clock past
/// its deadline of 5 s, and a `V@6000` out of order fills it; a `Y@8000`
/// out of order then falls within both deadlines.
fn input_e() -> Vec<Event> {
    vec![
        ev("V", 3, 1000, 0),
        ev("V", 3, 2000, 0),
        ev("V", 3, 5000, 0),
        ev("V", 1, 12000, 0),
        ev("Y", 100, 13000, 0),
        ev("V", 3, 6000, 0),
        ev("Y", 98, 8000, 0),
        ev("V", 1, 30000, 0),
        ev("Y", 102, 40000, 0),
    ]
}

/// `input_b` out of time order.
fn input_c() -> Vec<Event> {
    vec![
        ev("V", 3, 2000, 0),
        ev("V", 3, 1000, 0),
        ev("Y", 99, 4000, 0),
        ev("V", 1, 12000, 0),
        ev("V", 3, 5000, 0),
        ev("Y", 100, 13000, 0),
        ev("Y", 98, 9000, 0),
        ev("V", 6, 20000, 0),
        ev("V", 1, 14000, 0),
        ev("Y", 101, 21000, 0),
        ev("V", 4, 30000, 0),
        ev("Y", 102, 40000, 0),
    ]
}

/// Each input, by name, and whether it is in time order.
fn inputs() -> [(&'static str, Vec<Event>, bool); 5] {
    [
        ("A", input_a(), false),
        ("B", input_b(), true),
        ("C", input_c(), false),
        ("D", input_d(), true),
        ("E", input_e(), false),
    ]
}

// ------------------------------------------------------ the streams

/// The count windows whose events go on, each `stream S2` reading `V` and
/// giving its events on by `{EMIT}`, and the window, as the message names
/// it.
const HOLDERS: [(&str, &str); 5] = [
    (
        "stream S2 = V\n    .where(n % 3 == 0)\n    .window(2)\n    {EMIT}(n: n, tag: tag)\n",
        "count window",
    ),
    (
        "stream S2 = V\n    .window(3)\n    {EMIT}(n: n, tag: tag)\n",
        "count window",
    ),
    (
        "stream S2 = V\n    .where(n % 3 == 0)\n    .window(2, sliding: 1)\n    {EMIT}(n: n, tag: tag)\n",
        "sliding count window",
    ),
    (
        "stream S2 = V\n    .partition_by(tag)\n    .window(2)\n    {EMIT}(n: n, tag: tag)\n",
        "count window",
    ),
    (
        "stream S2 = V\n    .partition_by(tag)\n    .window(2, sliding: 1)\n    {EMIT}(n: n, tag: tag)\n",
        "sliding count window",
    ),
];

/// Count windows of one event, each `stream S2` reading `V` and giving its
/// events on by `{EMIT}`: each gives an event on only as it comes.
const OF_ONE: [&str; 4] = [
    "stream S2 = V\n    .window(1)\n    {EMIT}(n: n, tag: tag)\n",
    "stream S2 = V\n    .where(n % 3 == 0)\n    .window(1, sliding: 1)\n    {EMIT}(n: n, tag: tag)\n",
    "stream S2 = V\n    .window(1, sliding: 2)\n    {EMIT}(n: n, tag: tag)\n",
    "stream S2 = V\n    .partition_by(tag)\n    .window(1)\n    {EMIT}(n: n, tag: tag)\n",
];

/// The same count window with an `.aggregate()` after it.
const AGGREGATED: &str = "stream S2 = V\n    .partition_by(tag)\n    .window(2)\n    \
                          .aggregate(n: sum(n), tag: last(tag))\n    {EMIT}(n: n, tag: tag)\n";

/// The streams that take events in the order they arrive, each reading
/// `{T}` and some `Y`: the stream's name and its text.
const IN_ARRIVAL_ORDER: [(&str, &str); 6] = [
    (
        "JJ",
        "stream YR = Y\n\nstream JJ = join({T}, YR)\n    .on({T}.tag == YR.tag)\n    .window(5s)\n    \
         .emit(n: {T}.n, m: YR.n)\n",
    ),
    (
        "JL",
        "stream YL = Y\n\nstream JL = join({T}, YL)\n    .on({T}.tag == YL.tag)\n    \
         .window(5s, lag: 1h)\n    .emit(n: {T}.n, m: YL.n)\n",
    ),
    (
        "PP",
        "stream PP = {T} as a\n    -> {T} as b\n    .within(5s)\n    .emit(a: a.n, b: b.n)\n",
    ),
    (
        "PY",
        "stream PY = {T} as a\n    -> Y as b\n    .within(5s)\n    .emit(a: a.n, b: b.n)\n",
    ),
    (
        "YP",
        "stream YP = Y as a\n    -> {T} as b\n    .within(5s)\n    .emit(a: a.n, b: b.n)\n",
    ),
    (
        "CR",
        "stream CR = {T}\n    .window(2)\n    .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
];

/// The streams that close on the clock, each reading `{T}` and some `Y`.
const ON_THE_CLOCK: [(&str, &str); 9] = [
    (
        "SS",
        "stream SS = {T}\n    .partition_by(tag)\n    .window(session: 4s)\n    \
         .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
    (
        "WW",
        "stream WW = {T}\n    .window(15s)\n    .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
    (
        "PW",
        "stream PW = {T}\n    .partition_by(tag)\n    .window(15s)\n    \
         .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
    (
        "SW",
        "stream SW = {T}\n    .window(10s, sliding: 5s)\n    .aggregate(c: count(), s: sum(n))\n    \
         .emit(c: c, s: s)\n",
    ),
    (
        "WL",
        "stream WL = {T}\n    .window(15s)\n    .allowed_lateness(30s)\n    \
         .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
    (
        "WM",
        "stream WM = {T}\n    .watermark(out_of_order: 5s)\n    .window(15s)\n    \
         .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n",
    ),
    (
        "QQ",
        "pattern Gap =\n    {T} as a\n    -> NOT Y\n    within 5s\n\nstream QQ = Gap\n    \
         .emit(n: a.n, tag: a.tag)\n",
    ),
    (
        "QN",
        "pattern Gap2 =\n    Y as a\n    -> NOT {T}\n    within 5s\n\nstream QN = Gap2\n    \
         .emit(n: a.n, tag: a.tag)\n",
    ),
    (
        "TR",
        "stream TR = {T} as a\n    -> all {T} where n >= a.n as b\n    .within(5s)\n    .longest()\n    \
         .emit(a: a.n)\n",
    ),
];

/// `holder` read by `reader` by the name of its stream (`S2`) or by the
/// type of its `.emit as` (`X`): the program, the reader alone and the
/// name it reads.
fn program(holder: &str, reader: &str, emit_as: bool) -> (String, String, &'static str) {
    let (emit, t) = if emit_as {
        (".emit as X", "X")
    } else {
        (".emit", "S2")
    };
    let reader = reader.replace("{T}", t);
    (
        format!(
            "{}{}\n{reader}",
            declared(&["V", "Y", "X"]),
            holder.replace("{EMIT}", emit)
        ),
        format!("{}{reader}", declared(&["Y", t])),
        t,
    )
}

// ------------------------------------------------------ the oracle

/// What `src` gave of `ty` after each input event, one at a time on the
/// asynchronous engine, and at the end of the input.
async fn given_by_input(src: &str, ty: &str, input: &[Event]) -> (Vec<Vec<Event>>, Vec<Event>) {
    let of_type = |out: Vec<Event>| -> Vec<Event> {
        out.into_iter().filter(|e| &*e.event_type == ty).collect()
    };
    let (mut engine, mut rx) = load_async(src);
    let mut per = Vec::new();
    for event in input {
        engine.process(event.clone()).await.unwrap();
        let mut out = Vec::new();
        drain(&mut rx, &mut out);
        per.push(of_type(out));
    }
    engine.flush_end_of_input().await.unwrap();
    let mut out = Vec::new();
    drain(&mut rx, &mut out);
    (per, of_type(out))
}

/// The events the readers alone are fed: each `Y` of `input` at its place
/// and each event `src` gave of `ty` right after the input event that made
/// it, or in time order.
async fn fed(src: &str, ty: &str, input: &[Event], time_order: bool) -> Vec<Event> {
    let (per, at_end) = given_by_input(src, ty, input).await;
    let mut fed = Vec::new();
    for (event, given) in input.iter().zip(per) {
        if &*event.event_type == "Y" {
            fed.push(event.clone());
        }
        fed.extend(given);
    }
    fed.extend(at_end);
    if time_order {
        fed.sort_by_key(|e| e.timestamp);
    }
    fed
}

/// `src` over `input` on every path of `paths`: the streams of `names`
/// give what they give in `alone` fed the events of `ty` that `src` gives
/// and the `Y` of the input in the order the program gives them, with the
/// same idle grace on the path that has one, and as many events are late:
/// none when `none_late`.
#[allow(clippy::too_many_arguments)]
async fn as_fed_alone(
    case: &str,
    src: &str,
    alone: &str,
    ty: &str,
    names: &[&str],
    (input, none_late): (&[Event], bool),
    paths: &[Path],
    failures: &mut Vec<String>,
) {
    let fed = fed(src, ty, input, false).await;
    let mut want = BTreeMap::new();
    for path in [Path::Each, Path::Idle] {
        if let Some((out, lost)) = run(alone, &fed, path).await {
            want.insert(
                matches!(path, Path::Idle),
                (results(&out, names), lost.late_events),
            );
        }
    }
    for &path in paths {
        let Some((out, lost)) = run(src, input, path).await else {
            continue;
        };
        let got = (results(&out, names), lost.late_events);
        let want = &want[&matches!(path, Path::Idle)];
        if got != *want || (none_late && want.1 != 0) {
            failures.push(format!("{case}, {path:?}: {got:?} against {want:?}"));
        }
    }
}

// ------------------------------------------------------ the tests

/// Below the count window `HOLDERS[holder]`, read by the name of its
/// stream or by the type of its `.emit as`, a join, a join with a `lag:`,
/// a sequence of its events, a sequence from them to an outside event and
/// from one to them, and a count window, each give what they give fed
/// alone, and count as many late: on every path, over every input, in time
/// order or not.
async fn in_arrival_order_below(holder: usize) {
    let holder = HOLDERS[holder].0;
    let mut failures = Vec::new();
    let mut cases = 0;
    for emit_as in [false, true] {
        for (name, reader) in IN_ARRIVAL_ORDER {
            let (src, alone, ty) = program(holder, reader, emit_as);
            for (input_name, input, _) in inputs() {
                let case = format!("{name} below\n{holder} as {ty}, input {input_name}");
                as_fed_alone(
                    &case,
                    &src,
                    &alone,
                    ty,
                    &[name],
                    (&input, false),
                    &PATHS,
                    &mut failures,
                )
                .await;
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 2 * 6 * 5);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn the_streams_in_arrival_order_lose_nothing_below_a_count_window() {
    in_arrival_order_below(0).await;
}

#[tokio::test]
async fn the_streams_in_arrival_order_lose_nothing_below_a_count_window_of_every_event() {
    in_arrival_order_below(1).await;
}

#[tokio::test]
async fn the_streams_in_arrival_order_lose_nothing_below_a_sliding_count_window() {
    in_arrival_order_below(2).await;
}

#[tokio::test]
async fn the_streams_in_arrival_order_lose_nothing_below_a_count_window_by_key() {
    in_arrival_order_below(3).await;
}

#[tokio::test]
async fn the_streams_in_arrival_order_lose_nothing_below_a_sliding_count_window_by_key() {
    in_arrival_order_below(4).await;
}

/// Below the same count window with an `.aggregate()` after it, every
/// stream above gives what it gives fed alone, and nothing is late, over
/// the inputs in time order: each result is one event, at the time of the
/// event that filled the window.
#[tokio::test]
async fn every_stream_loses_nothing_below_a_count_window_with_an_aggregate() {
    let mut failures = Vec::new();
    for emit_as in [false, true] {
        for (name, reader) in IN_ARRIVAL_ORDER.into_iter().chain(ON_THE_CLOCK) {
            if name == "WL" && !emit_as {
                // `.allowed_lateness()` judges the events of a type only (E024).
                continue;
            }
            let (src, alone, ty) = program(AGGREGATED, reader, emit_as);
            for (input_name, input, in_order) in inputs() {
                if in_order {
                    let case = format!("{name} as {ty}, input {input_name}");
                    as_fed_alone(
                        &case,
                        &src,
                        &alone,
                        ty,
                        &[name],
                        (&input, in_order),
                        &PATHS,
                        &mut failures,
                    )
                    .await;
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Below a count window of one event, which gives each event on as it
/// comes and holds none, each stream that closes on the clock gives on
/// each path what it gives fed alone, by the same path, the events the
/// window gives and the `Y` of the input in the order the program gives
/// them, and counts as many late. Each of the four windows of one is read
/// by each of the nine streams, by name or by `.emit as` and over one of
/// the two inputs in time order, in turn.
#[tokio::test]
async fn every_stream_on_the_clock_loses_nothing_below_a_count_window_of_one_event() {
    let mut failures = Vec::new();
    let mut cases = 0;
    let inputs: Vec<_> = inputs()
        .into_iter()
        .filter(|(_, _, in_order)| *in_order)
        .collect();
    for (f, holder) in OF_ONE.into_iter().enumerate() {
        for (r, (name, reader)) in ON_THE_CLOCK.into_iter().enumerate() {
            // `.allowed_lateness()` judges the events of a type only (E024).
            let emit_as = name == "WL" || (f + r) % 2 == 0;
            let (src, alone, ty) = program(holder, reader, emit_as);
            let (input_name, input, _) = &inputs[(f + r / 2) % inputs.len()];
            let fed = fed(&src, ty, input, false).await;
            for path in PATHS {
                let Some((out, lost)) = run(&src, input, path).await else {
                    continue;
                };
                let Some((out_alone, lost_alone)) = run(&alone, &fed, path).await else {
                    continue;
                };
                let got = (results(&out, &[name]), lost.late_events);
                let want = (results(&out_alone, &[name]), lost_alone.late_events);
                if got != want {
                    failures.push(format!(
                        "{name} below\n{holder} as {ty}, input {input_name}, {path:?}: {got:?} \
                         against {want:?}"
                    ));
                }
            }
            cases += 1;
        }
    }
    assert_eq!(cases, 4 * 9);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Each stream that closes on the clock below a count window whose events
/// go on, read by the name of its stream or by the type of its `.emit as`,
/// is refused when the program loads (E017), the message naming the reader
/// and the window.
#[test]
fn every_stream_that_closes_on_the_clock_is_refused_below() {
    let mut refused = 0;
    for (holder, window) in HOLDERS {
        for emit_as in [false, true] {
            for (name, reader) in ON_THE_CLOCK {
                if name == "WL" && !emit_as {
                    continue;
                }
                let (src, ..) = program(holder, reader, emit_as);
                let program = varpulis_parser::parse(&src).unwrap();
                let err = Engine::new_sync().load(&program).unwrap_err().to_string();
                let named = format!(
                    "stream '{name}' closes on the clock and reads the {window} of stream 'S2'"
                );
                assert!(err.contains("E017") && err.contains(&named), "{src}\n{err}");
                refused += 1;
            }
        }
    }
    assert_eq!(refused, 5 * (2 * 9 - 1));
}

/// The programs of the review: `T` events, `S1` gives on the multiples of
/// 3 as `V`, by `.emit as` or by a function its `.process()` calls, a count
/// window of 2 holds them and gives them on as `X`, the same two ways, and
/// a session per `tag` reads `X`. Each is refused when it loads (E017),
/// and loads with an `.aggregate()` after the count window.
#[test]
fn the_programs_of_the_review_are_refused() {
    const SESSION: &str = "stream SS = X\n    .partition_by(tag)\n    .window(session: 4s)\n    \
                           .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n";
    let emit_as = format!(
        "{}stream S1 = T\n    .where(n % 3 == 0)\n    .emit as V(n: n, tag: tag)\n\n\
         stream S2 = V\n    .window(2)\n    .emit as X(n: n, tag: tag)\n\n{SESSION}",
        declared(&["T", "V", "X"])
    );
    let process = format!(
        "{}fn f(n: int, tag: int):\n    if n % 3 == 0:\n        emit V(n: n, tag: tag)\n\n\
         fn q(n: int, tag: int):\n    emit X(n: n, tag: tag)\n\n\
         stream S1 = T\n    .process(f(n, tag))\n\n\
         stream S2 = V\n    .window(2)\n    .process(q(n, tag))\n\n{SESSION}",
        declared(&["T", "V", "X"])
    );
    for src in [emit_as, process] {
        let program = varpulis_parser::parse(&src).unwrap();
        let err = Engine::new_sync().load(&program).unwrap_err().to_string();
        assert!(
            err.contains("E017")
                && err.contains(
                    "stream 'SS' closes on the clock and reads the count window of stream \
                     'S2', whose events go on: add an `.aggregate()` after that count window"
                ),
            "{src}\n{err}"
        );
        let program = varpulis_parser::parse(&src.replace(
            "    .window(2)\n",
            "    .window(2)\n    .aggregate(n: sum(n), tag: last(tag))\n",
        ))
        .unwrap();
        Engine::new_sync()
            .load(&program)
            .unwrap_or_else(|e| panic!("{src}\n{e}"));
    }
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

/// A stage that reads `from` and gives its events on as `T{i}`: a count,
/// a sliding count, a tumbling or a sliding time window, by key or not,
/// behind a filter or not, with an `.aggregate()` after it or not (a
/// sliding time window always); a count window with none when `goes_on`.
/// Whether it is a count window of more than one event whose events go on,
/// and whether it closes on the clock: a count window of one event gives an
/// event on only as it comes, and holds none.
fn stage(draw: &mut Draw, i: usize, from: &str, goes_on: bool) -> (String, bool, bool) {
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
    let (window, count, holds) = match draw.below(if goes_on { 2 } else { 5 }) {
        0 => {
            let size = 1 + draw.below(3);
            (format!(".window({size})"), true, size > 1)
        }
        1 => {
            let size = 2 + draw.below(2);
            (
                format!(".window({size}, sliding: {})", 1 + draw.below(size)),
                true,
                true,
            )
        }
        2 => (".window(5s)".to_string(), false, false),
        3 => (".window(10s)".to_string(), false, false),
        _ => (".window(10s, sliding: 5s)".to_string(), false, false),
    };
    let aggregate = !goes_on && (window.contains("sliding: 5s") || draw.below(2) == 0);
    let aggregated = if aggregate {
        "    .aggregate(n: sum(n), tag: last(tag))\n"
    } else {
        ""
    };
    (
        format!(
            "stream S{i} = {from}\n{filter}{key}    {window}\n{aggregated}    \
             .emit as T{i}(n: n, tag: tag)\n\n"
        ),
        holds && !aggregate,
        !count,
    )
}

/// A generated case: one or two stages over `V`, one to three readers of
/// the last, each a join, a sequence, a count window, a session, a time
/// window, an absence or a trend, and `V` and `Y` events, out of time
/// order or not. The program, the streams below that take events in arrival
/// order alone and those that close on the clock alone, the type they read, the
/// names of those that take events in arrival order and of those that
/// close on the clock, whether the load refuses it, whether a count window
/// whose events go on is above them, and the input with whether it is in
/// time order.
struct Case {
    src: String,
    alone: [String; 2],
    ty: String,
    in_arrival_order: Vec<&'static str>,
    on_the_clock: Vec<&'static str>,
    refused: bool,
    goes_on: bool,
    input: Vec<Event>,
    in_order: bool,
}

fn generated(seed: u64) -> Case {
    let mut draw = Draw(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut above = String::new();
    let mut types = vec!["V".to_string()];
    // Whether a count window whose events go on is above, and whether a
    // stream that closes on the clock reads one.
    let (mut goes_on, mut refused) = (false, false);
    for i in 1..=1 + draw.below(2) as usize {
        // Half the cases start with a count window with no `.aggregate()`
        // after it, whose events go on unless it counts one event.
        let lead = i == 1 && draw.below(2) == 0;
        let (text, count, clock) = stage(&mut draw, i, &types[i - 1], lead);
        refused |= clock && goes_on;
        goes_on |= count;
        above += &text;
        types.push(format!("T{i}"));
    }
    let ty = types.last().unwrap().clone();
    let (mut in_arrival_order, mut on_the_clock, mut below) =
        (Vec::new(), Vec::new(), String::new());
    let mut yr = false;
    let mut alone = [String::new(), String::new()];
    // Half the cases draw only streams that take events in arrival order.
    let kinds = if draw.below(2) == 0 {
        IN_ARRIVAL_ORDER.len()
    } else {
        IN_ARRIVAL_ORDER.len() + ON_THE_CLOCK.len()
    };
    for _ in 0..=draw.below(3) {
        let pick = draw.below(kinds as u64) as usize;
        let (name, reader, clock) = match IN_ARRIVAL_ORDER.get(pick) {
            Some(&(name, reader)) => (name, reader, false),
            None => {
                let (name, reader) = ON_THE_CLOCK[pick - IN_ARRIVAL_ORDER.len()];
                (name, reader, true)
            }
        };
        if in_arrival_order.contains(&name) || on_the_clock.contains(&name) || (name == "JL" && yr)
        {
            continue;
        }
        yr |= name == "JJ" || name == "JL";
        refused |= clock && goes_on;
        if clock {
            on_the_clock.push(name);
        } else {
            in_arrival_order.push(name);
        }
        below += &(reader.replace("{T}", &ty) + "\n");
        alone[usize::from(clock)] += &(reader.replace("{T}", &ty) + "\n");
    }
    let in_order = draw.below(2) == 0;
    let mut ms = 0;
    let input = (0..6 + draw.below(9))
        .map(|_| {
            ms += [0, 500, 1000, 3000, 7000, 12000][draw.below(6) as usize] as i64;
            let at = if !in_order && draw.below(4) == 0 {
                (ms - 1000 * (1 + draw.below(8)) as i64).max(0)
            } else {
                ms
            };
            let ty = if draw.below(4) == 0 { "Y" } else { "V" };
            ev(ty, 1 + draw.below(9) as i64, at, draw.below(3) as i64)
        })
        .collect::<Vec<_>>();
    let in_order = input.windows(2).all(|w| w[0].timestamp <= w[1].timestamp);
    let mut decl: Vec<&str> = types.iter().map(String::as_str).collect();
    decl.push("Y");
    Case {
        src: format!("{}{above}{below}", declared(&decl)),
        alone: alone.map(|below| format!("{}{below}", declared(&["Y", &ty]))),
        ty,
        in_arrival_order,
        on_the_clock,
        refused,
        goes_on,
        input,
        in_order,
    }
}

/// Over generated programs, each is refused when it loads (E017) exactly
/// when a stream that closes on the clock reads a count window whose
/// events go on. Each program that loads gives, on each path, the path
/// with an idle grace against the streams fed alone with one: from each
/// stream that takes events in arrival order, what it gives fed alone the
/// events the last stage gives and the `Y` of the input, in the order the
/// program gives them; over input in time order, from each window that
/// closes on the clock, what it gives fed alone the same in time order, and
/// from a pattern that time completes what one event at a time gives;
/// and as many events late as fed so, none at a stream that closes on the
/// clock. Over input out of time order, an event is as late at a stream
/// that closes on the clock as the input made it, and each path gives what
/// one event at a time gives. `VARPULIS_CASES` sets how many programs, and
/// `VARPULIS_SEED` the seed of the first.
#[tokio::test]
async fn every_program_is_refused_or_loses_nothing() {
    let cases: u64 = std::env::var("VARPULIS_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(64);
    let first: u64 = std::env::var("VARPULIS_SEED")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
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
    let (mut refused, mut read, mut below) = (0, 0, 0);
    for seed in first..first + cases {
        let case = generated(seed);
        let shown_input: Vec<String> = case.input.iter().map(shown).collect();
        let program = varpulis_parser::parse(&case.src).unwrap();
        let loaded = Engine::new_sync().load(&program);
        match (&loaded, case.refused) {
            (Err(err), true) if err.to_string().contains("E017") => {
                refused += 1;
                continue;
            }
            (Ok(()), false) => below += u64::from(case.goes_on),
            _ => {
                failures.push(format!("seed {seed}: {loaded:?}\n{}", case.src));
                continue;
            }
        }
        let names: Vec<&str> = case
            .in_arrival_order
            .iter()
            .chain(&case.on_the_clock)
            .copied()
            .collect();
        // What each stream gives fed alone, one event at a time with no idle
        // grace and with one, and as many events are late; and what the
        // program gives on those paths.
        let mut want = BTreeMap::new();
        let mut late = BTreeMap::new();
        let mut mine = BTreeMap::new();
        for idle in [false, true] {
            let path = if idle { Path::Idle } else { Path::Each };
            for (time_order, streams) in
                [(false, &case.in_arrival_order), (true, &case.on_the_clock)]
            {
                let alone = &case.alone[usize::from(time_order)];
                if streams.is_empty() {
                    continue;
                }
                let fed = fed(&case.src, &case.ty, &case.input, time_order).await;
                let Some((out, lost)) = run(alone, &fed, path).await else {
                    continue;
                };
                let by = results(&out, &names);
                for name in streams {
                    want.insert((idle, *name), by.get(*name).cloned());
                }
                *late.entry(idle).or_insert(0) += lost.late_events;
            }
            if let Some((out, lost)) = run(&case.src, &case.input, path).await {
                mine.insert(idle, (results(&out, &names), lost.late_events));
            }
        }
        if want.values().any(Option::is_some) {
            read += 1;
        }
        for path in paths {
            let Some((out, lost)) = run(&case.src, &case.input, path).await else {
                continue;
            };
            let idle = matches!(path, Path::Idle);
            let by = results(&out, &names);
            let wrong: Vec<&&str> = names
                .iter()
                .filter(|name| {
                    // A pattern that time completes takes the results of a
                    // time window in the order they arrive, which is not
                    // time order, and the clock of the whole program
                    // completes what the clock of its input alone leaves
                    // open: it is held to what one event at a time gives.
                    let on_time = matches!(**name, "QQ" | "QN" | "TR");
                    let compared =
                        (case.in_order && !on_time) || case.in_arrival_order.contains(*name);
                    compared && by.get(**name) != want[&(idle, **name)].as_ref()
                })
                .collect();
            let late = if case.in_order {
                late.get(&idle).copied().unwrap_or(0)
            } else {
                mine[&idle].1
            };
            if !wrong.is_empty()
                || lost.late_events != late
                || (by.clone(), lost.late_events) != mine[&idle]
            {
                failures.push(format!(
                    "seed {seed}, {path:?}: {wrong:?} {by:?}, {} late, against {want:?}\n{}{shown_input:?}",
                    lost.late_events, case.src
                ));
                break;
            }
        }
    }
    assert!(
        refused * 8 > cases && read * 4 > cases && below * 8 > cases,
        "{refused} of {cases} cases refused, {read} read, {below} loaded below a count \
         window whose events go on"
    );
    assert!(
        failures.is_empty(),
        "{} of {cases} cases:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
