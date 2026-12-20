//! A stream that reads the type a stream gives with `.emit as T(...)` is
//! below that stream, as a stream that reads it by its name is: the clock
//! and the end of the input close the stream above first, the clock of the
//! stream below follows the clocks above, held back as they hold it, and a
//! sweep takes them in that order. Written either way, a program gives the
//! same results, at the same times, in the same order, with the same
//! counts, on every path that closes windows.
//!
//! A type that a stream makes and that also comes from outside holds its
//! readers back by its own clock too, whether they read it as the type of
//! an `.emit as` or by the name of the stream.
//!
//! `.allowed_lateness()` judges an event on the clock the stream's windows
//! close on, and an event it drops moves the clock of its type as one that
//! is read does. `Engine::topology()` draws a reader of an `.emit as` type
//! as a reader by name. A named pattern whose step reads by its name a
//! stream that emits `as` another type is refused (E043).
//!
//! The events a function's `emit` makes in a stream's `.process()` keep
//! the type the `emit` names: a stream that reads that type is below the
//! stream as a reader of an `.emit as` type is, and gives the same.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, Event, LossCounters};

/// How the streams below read the results of `S` and of `M`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    /// By the stream's name: `stream W = S`.
    ByName,
    /// The stream ends in `.emit as Alert(...)` (`Alert2` for `M`), and the
    /// streams below read that type.
    EmitAs,
    /// The stream ends in `.process(alert(...))`, whose function emits
    /// `Alert` (`alert2` and `Alert2` for `M`), and the streams below read
    /// that type.
    Process,
}

const FORMS: [Form; 3] = [Form::ByName, Form::EmitAs, Form::Process];

/// The functions of [`Form::Process`].
const FUNCTIONS: &str = "fn alert(u: str, n: int, v: int):
    emit Alert(u: u, n: n, v: v)

fn alert2(c: int, n: int):
    emit Alert2(c: c, n: n)

";

/// `src` with each `{EMIT}(...)` and `{EMIT2}(...)` written as `form`:
/// `.emit(...)`, `.emit as Alert(...)` (`Alert2`), or a `.process()` that
/// calls `alert` (`alert2`) with the values of the fields, in order. The
/// functions come first.
fn written(src: &str, form: Form) -> String {
    let (emit, emit2) = match form {
        Form::ByName => (".emit", ".emit"),
        Form::EmitAs | Form::Process => (".emit as Alert", ".emit as Alert2"),
    };
    if form != Form::Process {
        return src.replace("{EMIT2}", emit2).replace("{EMIT}", emit);
    }
    let called = |line: &str, mark: &str, function: &str| -> Option<String> {
        let (indent, rest) = line.split_once(mark)?;
        let fields = rest.strip_prefix('(')?.strip_suffix(')')?;
        let values: Vec<&str> = fields
            .split(", ")
            .map(|f| f.split_once(": ").map_or(f, |(_, value)| value))
            .collect();
        Some(format!(
            "{indent}.process({function}({}))",
            values.join(", ")
        ))
    };
    let mut out = String::from(FUNCTIONS);
    for line in src.lines() {
        let line = called(line, "{EMIT2}", "alert2")
            .or_else(|| called(line, "{EMIT}", "alert"))
            .unwrap_or_else(|| line.to_string());
        out.push_str(&line);
        out.push('\n');
    }
    out
}

const EVENTS: &str = "event A:
    u: str
    v: int

event B:
    u: str
    w: int

event Alert:
    u: str
    n: int
    v: int

event Alert2:
    c: int
    n: int

";

/// The stream above, `S`, in seven shapes, each giving `u`, `n` and `v`:
/// a tumbling and a sliding window, a session window per user, a session
/// window held back two minutes, a window whose events go on, a filter, and
/// an absence.
const ABOVE: [(&str, &str); 7] = [
    (
        "tumbling",
        "stream S = A
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
    ),
    (
        "sliding",
        "stream S = A
    .window(2m, sliding: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
    ),
    (
        "session per user",
        "stream S = A
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
    ),
    (
        "held session",
        "stream S = A
    .watermark(out_of_order: 2m)
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
    ),
    (
        "events go on",
        "stream S = A
    .window(1m)
    {EMIT}(u: u, n: 1, v: v)
",
    ),
    (
        "filter",
        "stream S = A
    .where(v > 0)
    {EMIT}(u: u, n: v, v: v)
",
    ),
    (
        "absence",
        "pattern Lone =
    A as a
    -> NOT B
    within 1m

stream S = Lone
    {EMIT}(u: a.u, n: 1, v: a.v)
",
    ),
];

/// The streams below `S`, each reading what `S` gives (`{T}`): a window, a
/// session window, a pattern, an absence, and a window per user whose
/// results, `M`'s, a session window reads (`{T2}`).
const BELOW: &str = "stream W = {T}
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)

stream Z = {T}
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)

stream P = {T} as a
    -> {T} as b
    .within(1h)
    .emit(a: a.u, b: b.u)

pattern Gap =
    {T} as a
    -> NOT B
    within 5m

stream Q = Gap
    .emit(u: a.u, n: a.n)

stream M = {T}
    .partition_by(u)
    .window(10m)
    .aggregate(c: count(), n: sum(n))
    {EMIT2}(c: c, n: n)

stream Z2 = {T2}
    .window(session: 10m)
    .aggregate(k: count(), n: sum(n))
    .emit(k: k, n: n)
";

/// A join of what `S` gives with `B`, below `S` too. The synchronous path
/// does not run joins: the programs it runs leave it out.
const JOIN: &str = "
stream BX = B

stream J = join({T}, BX)
    .on({T}.u == BX.u)
    .window(10m)
    .emit(u: {T}.u, n: {T}.n, w: BX.w)
";

/// The streams below [`ABOVE`]'s that read nothing but what `S` gives,
/// and `Z2`, below `M`. `Q` and the join read `B` too.
const READ_S_ALONE: [&str; 5] = ["W", "Z", "P", "M", "Z2"];

/// The shape `above` and [`BELOW`], written as `form`, with [`JOIN`] when
/// `join`.
fn program(above: &str, form: Form, join: bool) -> String {
    let (t, t2) = match form {
        Form::ByName => ("S", "M"),
        Form::EmitAs | Form::Process => ("Alert", "Alert2"),
    };
    let join = if join { JOIN } else { "" };
    let src = format!("{EVENTS}{above}\n{BELOW}{join}")
        .replace("{T2}", t2)
        .replace("{T}", t);
    written(&src, form)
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

fn b(u: &str, secs: i64, w: i64) -> Event {
    Event::new("B")
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("w", w)
}

/// Three users' events in time order: a few minutes of them, then events
/// minutes to an hour apart, so that the clock closes windows as the input
/// runs. The wall clock is years past them, so a sweep finds every session
/// expired.
fn in_order() -> Vec<Event> {
    vec![
        a("a", 0, 1),
        a("a", 20, 2),
        b("a", 30, 10),
        a("b", 40, 3),
        a("a", 200, 4),
        b("b", 210, 11),
        a("b", 230, 5),
        a("c", 240, 6),
        b("c", 250, 12),
        a("a", 400, 7),
        a("b", 410, 8),
        a("c", 410, 9),
        b("a", 415, 13),
        a("b", 900, 1),
        a("a", 1500, 2),
        b("c", 1600, 14),
        a("c", 3000, 3),
        a("a", 3700, 4),
        b("b", 4000, 15),
    ]
}

/// [`in_order`] with events out of order: some within the two minutes of
/// the held session window, some later than any window can take.
fn out_of_order() -> Vec<Event> {
    let mut input = in_order();
    input.insert(10, a("b", 130, 2));
    input.insert(15, b("a", 395, 16));
    input.insert(17, a("c", 1450, 3));
    input.insert(19, a("b", 1000, 6));
    input.push(a("a", 3650, 5));
    input
}

/// What a run gives: each result whole, its type (`S`'s and `M`'s results
/// under the stream's name), its time and every field, in the order given;
/// what it counted as lost; the results it counted as emitted.
type Gives = (Vec<String>, LossCounters, u64);

fn shown(e: &Event) -> String {
    let event_type = match &*e.event_type {
        "Alert" => "S",
        "Alert2" => "M",
        other => other,
    };
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let nanos = (e.timestamp - at(0)).num_nanoseconds().unwrap_or(i64::MAX);
    format!("{event_type}@{nanos} {}", fields.join(" "))
}

/// The results of each stream, in the order given.
fn by_stream(results: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for r in results {
        let stream = r.split('@').next().unwrap_or_default();
        out.entry(stream.to_string()).or_default().push(r.clone());
    }
    out
}

/// A path that closes windows.
#[derive(Clone, Copy, Debug)]
enum Path {
    /// The asynchronous engine, one event at a time, then the end.
    Each,
    /// The asynchronous engine, every event in one batch, then the end.
    OneBatch,
    /// The asynchronous engine, every event in one batch of shared events,
    /// then the end.
    SharedBatch,
    /// The synchronous engine, in batches of this many, then the end.
    Batches(usize),
    /// The synchronous engine with an idle grace of a second, one event at
    /// a time; then an hour of silence; then the end.
    Idle,
    /// The asynchronous engine, one event at a time; a sweep of the wall
    /// clock; then the end.
    Swept,
    /// The asynchronous engine, one event at a time, snapshotted after each
    /// and restored into an engine just loaded; then the end.
    Restored,
    /// The asynchronous engine, one event at a time, snapshotted after
    /// each; it goes on to the end of the input, and the snapshot is
    /// restored into it; then the end. What it gave and counted between the
    /// snapshot and the restore is set aside.
    RolledBack,
}

impl Path {
    /// Whether the path runs the synchronous engine, which runs no join.
    fn is_sync(self) -> bool {
        matches!(self, Path::Batches(_) | Path::Idle)
    }
}

const PATHS: [Path; 10] = [
    Path::Each,
    Path::OneBatch,
    Path::SharedBatch,
    Path::Batches(1),
    Path::Batches(2),
    Path::Batches(usize::MAX),
    Path::Idle,
    Path::Swept,
    Path::Restored,
    Path::RolledBack,
];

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

/// The shape `above` written as `form`, with the join when `join`, over
/// `input`, by `path`. A snapshot holds the emitted count, not the losses:
/// those of each engine restored from one add up.
async fn run(above: &str, form: Form, join: bool, input: &[Event], path: Path) -> Gives {
    run_src(&program(above, form, join), input, path).await
}

/// `src` over `input`, by `path`.
async fn run_src(src: &str, input: &[Event], path: Path) -> Gives {
    let mut out: Vec<Event> = Vec::new();
    let mut losses = LossCounters::default();
    let emitted;
    match path {
        Path::Each
        | Path::OneBatch
        | Path::SharedBatch
        | Path::Swept
        | Path::Restored
        | Path::RolledBack => {
            let (mut engine, mut rx) = load_async(src);
            // What the engine counted between a snapshot and its restore.
            let mut set_aside = LossCounters::default();
            if matches!(path, Path::OneBatch) {
                engine.process_batch(input.to_vec()).await.unwrap();
                drain(&mut rx, &mut out);
            }
            if matches!(path, Path::SharedBatch) {
                let shared = input.iter().cloned().map(Arc::new).collect();
                engine.process_batch_shared(shared).await.unwrap();
                drain(&mut rx, &mut out);
            }
            for (i, event) in input.iter().enumerate() {
                if matches!(path, Path::OneBatch | Path::SharedBatch) {
                    break;
                }
                engine.process(event.clone()).await.unwrap();
                drain(&mut rx, &mut out);
                if matches!(path, Path::Restored) && i + 1 < input.len() {
                    let bytes =
                        serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
                    let snapshot: EngineCheckpoint = deserialize(&bytes).unwrap();
                    losses = losses.zip_with(engine.loss_counters(), u64::saturating_add);
                    (engine, rx) = load_async(src);
                    engine.restore_checkpoint(&snapshot).unwrap();
                }
                if matches!(path, Path::RolledBack) && i + 1 < input.len() {
                    let bytes =
                        serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
                    let snapshot: EngineCheckpoint = deserialize(&bytes).unwrap();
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
            }
            if matches!(path, Path::Swept) {
                engine.flush_expired_sessions().await.unwrap();
                drain(&mut rx, &mut out);
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            losses = losses
                .zip_with(engine.loss_counters(), u64::saturating_add)
                .zip_with(set_aside, u64::saturating_sub);
            emitted = engine.metrics().output_events_emitted;
        }
        Path::Batches(size) => {
            let mut engine = load_sync(src);
            for chunk in input.chunks(size.min(input.len())) {
                out.extend(engine.process_batch_sync_collect(chunk.to_vec()).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            losses = engine.loss_counters();
            emitted = engine.metrics().output_events_emitted;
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
            losses = engine.loss_counters();
            emitted = engine.metrics().output_events_emitted;
        }
    }
    (out.iter().map(shown).collect(), losses, emitted)
}

/// The streams whose results differ between two runs, and the late counts.
fn differences(got: &Gives, expected: &Gives) -> String {
    let (got_streams, expected_streams) = (by_stream(&got.0), by_stream(&expected.0));
    let mut streams: Vec<&String> = got_streams
        .keys()
        .chain(expected_streams.keys())
        .filter(|s| got_streams.get(*s) != expected_streams.get(*s))
        .collect();
    streams.sort();
    streams.dedup();
    format!(
        "streams {streams:?}, late {} against {}, emitted {} against {}",
        got.1.late_events, expected.1.late_events, got.2, expected.2
    )
}

/// On an input in time order, every path of each form gives, for each
/// stream below that reads nothing but what `S` gives, what the program
/// written by name gives one event at a time, then the end of the input:
/// each result whole, at its time, and nothing late. Each such stream
/// gives results.
#[tokio::test]
async fn every_path_of_each_form_gives_what_one_event_at_a_time_gives() {
    let input = in_order();
    let alone = |gives: &Gives| {
        let mut streams = by_stream(&gives.0);
        streams.retain(|stream, _| READ_S_ALONE.contains(&stream.as_str()));
        streams
    };
    let mut failures = Vec::new();
    for (shape, above) in ABOVE {
        let reference = run(above, Form::ByName, false, &input, Path::Each).await;
        let expected = alone(&reference);
        assert_eq!(expected.len(), READ_S_ALONE.len(), "{shape}: {reference:?}");
        for form in FORMS {
            for path in PATHS {
                let got = run(above, form, false, &input, path).await;
                if alone(&got) != expected || got.1 != LossCounters::default() {
                    failures.push(format!(
                        "{shape}, {form:?}, {path:?}: {}",
                        differences(&got, &reference)
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// On an input in time order and on one with events out of order, some
/// late, each path gives the same written any way, the join on every path
/// of the asynchronous engine: each result whole, at its time and in its
/// place among all results, the same losses and the same emitted count.
#[tokio::test]
async fn every_form_gives_the_same_on_every_path() {
    let mut failures = Vec::new();
    let mut late = 0;
    for (order, input) in [("in order", in_order()), ("out of order", out_of_order())] {
        for (shape, above) in ABOVE {
            for path in PATHS {
                let join = !path.is_sync();
                let by_name = run(above, Form::ByName, join, &input, path).await;
                late += by_name.1.late_events;
                for form in [Form::EmitAs, Form::Process] {
                    let got = run(above, form, join, &input, path).await;
                    if got != by_name {
                        failures.push(format!(
                            "{order}, {shape}, {form:?}, {path:?}: {}",
                            differences(&got, &by_name)
                        ));
                    }
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(late > 0, "no event was late");
}

/// The type the streams below read `S`'s results by, written as `form`.
const fn read_as(form: Form) -> &'static str {
    match form {
        Form::ByName => "S",
        Form::EmitAs | Form::Process => "Alert",
    }
}

/// A session window `S`, its results read below as `T` (its name, or
/// `Alert` after `.emit as` or a `.process()`) by a session window `Z`,
/// declared after it.
fn sessions(form: Form) -> String {
    let read = read_as(form);
    written(
        &format!(
            "{EVENTS}stream S = A
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {{EMIT}}(u: u, n: n, v: v)

stream Z = {read}
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
        ),
        form,
    )
}

/// What an asynchronous engine gives, as [`shown`], and its late count.
async fn async_run(src: &str, input: &[Event], sweep: bool, end: bool) -> (Vec<String>, u64) {
    let (mut engine, mut rx) = load_async(src);
    let mut out = Vec::new();
    for event in input {
        engine.process(event.clone()).await.unwrap();
    }
    if sweep {
        engine.flush_expired_sessions().await.unwrap();
    }
    if end {
        engine.flush_end_of_input().await.unwrap();
    }
    drain(&mut rx, &mut out);
    (
        out.iter().map(shown).collect(),
        engine.loss_counters().late_events,
    )
}

/// One sweep closes `S`'s session and the session of `Z` that its result
/// opens, which the wall clock has expired too: `Z` comes after `S` in the
/// sweep, as in the clock's close.
#[tokio::test]
async fn one_sweep_closes_the_session_below_that_a_swept_result_opens() {
    for form in FORMS {
        let (out, _) =
            async_run(&sessions(form), &[a("a", 0, 1), a("a", 20, 1)], true, false).await;
        assert!(
            out.iter().any(|r| r.starts_with("Z@380000000000 ")),
            "{form:?}: {out:?}"
        );
    }
}

/// The clock closes `Z`'s sessions once it has passed them: `S`'s sessions
/// end at 80 and 3,060 s, and `Z`'s first, opened at 80 s, at 380 s.
#[tokio::test]
async fn the_clock_closes_the_session_window_below() {
    for form in FORMS {
        let input = [
            a("a", 0, 1),
            a("a", 20, 1),
            a("b", 3000, 1),
            a("c", 6000, 1),
        ];
        let (out, _) = async_run(&sessions(form), &input, false, false).await;
        assert!(
            out.iter().any(|r| r.starts_with("Z@380000000000 ")),
            "{form:?}: {out:?}"
        );
    }
}

/// The end of the input closes `S` before `Z`, so `S`'s last result
/// reaches `Z` before `Z` closes: `Z`'s one session holds `S`'s sessions
/// ending at 80 and 260 s, and nothing is late.
#[tokio::test]
async fn the_end_of_the_input_gives_the_session_below_every_result_above() {
    for form in FORMS {
        let input = [a("a", 0, 1), a("a", 20, 1), a("a", 200, 1)];
        let (out, late) = async_run(&sessions(form), &input, false, true).await;
        assert!(
            out.iter().any(|r| r.starts_with("Z@560000000000 c=2 ")) && late == 0,
            "{form:?}: {out:?}, {late} late"
        );
    }
}

/// `S`'s minutes, read below as `T` by `W`, five minutes at a time. In the
/// `.emit as` and `.process()` forms, by `L` too, which allows a minute of
/// lateness: it drops input events that come late, which `Alert` events
/// from outside are, and a stream that reads `S` by its name refuses it
/// (E024).
fn made_and_fed(form: Form) -> String {
    let read = read_as(form);
    let lateness = match form {
        Form::ByName => "",
        Form::EmitAs | Form::Process => {
            "
stream L = Alert
    .allowed_lateness(1m)
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
        }
    };
    written(
        &format!(
            "{EVENTS}stream S = A
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {{EMIT}}(u: u, n: n, v: v)

stream W = {read}
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
{lateness}"
        ),
        form,
    )
}

/// The windows of [`made_and_fed`] written as `form`.
const fn windows(form: Form) -> usize {
    match form {
        Form::ByName => 1,
        Form::EmitAs | Form::Process => 2,
    }
}

/// An event of `S`'s results' type that comes from outside: `Alert`, or
/// `S` itself, with `n` of 100.
fn outside(form: Form, secs: i64) -> Event {
    let event_type = read_as(form);
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("u", "x")
        .with_field("n", 100)
        .with_field("v", 0)
}

/// A window that reads a type `S` makes, and that also comes from outside,
/// closes once both have passed it: the clock of the type, and `A`'s,
/// through `S`. Here `A` is behind: the type's event at 400 s closes
/// nothing, and `S`'s minutes up to 190 s still reach `W`'s first window,
/// from 20 to 320 s.
/// Read as the type of an `.emit as` or by the name of the stream. In the
/// `.emit as` form, the window that allows lateness judges an event on the
/// same clocks: the type's event at 200 s, behind its own clock, is not
/// late while `A`'s clock is behind it.
#[tokio::test]
async fn a_window_over_a_type_made_and_fed_from_outside_waits_for_both_clocks() {
    for form in FORMS {
        let input = [
            a("a", 10, 1),
            outside(form, 20),
            a("a", 70, 1),
            outside(form, 400),
            outside(form, 200),
            a("a", 130, 1),
            a("a", 700, 1),
        ];
        let (out, late) = async_run(&made_and_fed(form), &input, false, true).await;
        let firsts: Vec<&String> = out
            .iter()
            .filter(|r| r.starts_with("W@319999999999 ") || r.starts_with("L@319999999999 "))
            .collect();
        assert_eq!(
            (firsts.len(), late),
            (windows(form), 0),
            "{form:?}: {out:?}, {late} late"
        );
        for first in firsts {
            assert!(first.ends_with("c=5 n=203"), "{form:?}: {out:?}");
        }
    }
}

/// A reader by name waits for the clock of events typed with the stream's
/// name that come from outside, as for any type a stream makes: with
/// `A`'s clock far ahead, the outside events still reach its first window,
/// from 20 to 320 s, until their own clock passes it. Written with
/// `.emit as`, the same, and the window that allows lateness drops none of
/// them.
#[tokio::test]
async fn a_reader_by_name_waits_for_its_type_from_outside() {
    for form in FORMS {
        let input = [
            outside(form, 20),
            a("a", 10, 1),
            a("a", 70, 1),
            a("a", 700, 1),
            outside(form, 50),
            outside(form, 200),
            outside(form, 400),
        ];
        let (out, late) = async_run(&made_and_fed(form), &input, false, true).await;
        let firsts: Vec<&String> = out
            .iter()
            .filter(|r| r.starts_with("W@319999999999 ") || r.starts_with("L@319999999999 "))
            .collect();
        assert_eq!(
            (firsts.len(), late),
            (windows(form), 0),
            "{form:?}: {out:?}, {late} late"
        );
        for first in firsts {
            assert!(first.ends_with("c=5 n=302"), "{form:?}: {out:?}");
        }
    }
}

/// A type `S` makes and that comes from outside after the clocks were
/// worked out, at the event of `A` before it, holds its readers back from
/// then on: with `A`'s clock far ahead, the outside events still reach
/// `W`'s first window, from 20 to 320 s, until their own clock passes it.
#[tokio::test]
async fn a_type_first_read_after_the_clocks_were_worked_out_holds_its_readers_back() {
    for form in FORMS {
        let input = [
            a("a", 10, 1),
            outside(form, 20),
            a("a", 70, 1),
            a("a", 700, 1),
            outside(form, 50),
            outside(form, 200),
            outside(form, 400),
        ];
        let (out, late) = async_run(&made_and_fed(form), &input, false, true).await;
        let firsts: Vec<&String> = out
            .iter()
            .filter(|r| r.starts_with("W@319999999999 ") || r.starts_with("L@319999999999 "))
            .collect();
        assert_eq!(
            (firsts.len(), late),
            (windows(form), 0),
            "{form:?}: {out:?}, {late} late"
        );
        for first in firsts {
            assert!(first.ends_with("c=5 n=302"), "{form:?}: {out:?}");
        }
    }
}

/// A snapshot that holds the clock of a type `S` makes, restored into an
/// engine that has read `A` alone, holds the readers of that type back by
/// that clock: the engine goes on as the engine the snapshot was taken
/// from, and `W`'s first window takes the outside events at 50 and 200 s.
#[tokio::test]
async fn a_restore_brings_back_the_clock_of_a_type_made_and_fed_from_outside() {
    for form in FORMS {
        let src = made_and_fed(form);
        let before = [a("a", 10, 1), outside(form, 20), a("a", 70, 1)];
        let after = [
            a("a", 700, 1),
            outside(form, 50),
            outside(form, 200),
            outside(form, 400),
        ];
        let (mut kept, mut kept_rx) = load_async(&src);
        for event in &before {
            kept.process(event.clone()).await.unwrap();
        }
        drain(&mut kept_rx, &mut Vec::new());
        let bytes = serialize(&kept.create_checkpoint(), CheckpointFormat::Json).unwrap();
        let snapshot: EngineCheckpoint = deserialize(&bytes).unwrap();
        let (mut restored, mut restored_rx) = load_async(&src);
        restored.process(a("a", 5, 1)).await.unwrap();
        restored.restore_checkpoint(&snapshot).unwrap();
        drain(&mut restored_rx, &mut Vec::new());
        let mut gives = Vec::new();
        for (engine, rx) in [(&mut kept, &mut kept_rx), (&mut restored, &mut restored_rx)] {
            for event in &after {
                engine.process(event.clone()).await.unwrap();
            }
            engine.flush_end_of_input().await.unwrap();
            let mut out = Vec::new();
            drain(rx, &mut out);
            gives.push(out.iter().map(shown).collect::<Vec<_>>());
        }
        assert_eq!(gives[1], gives[0], "{form:?}");
        assert!(
            gives[0]
                .iter()
                .any(|r| r.starts_with("W@319999999999 ") && r.ends_with("c=5 n=302")),
            "{form:?}: {:?}",
            gives[0]
        );
    }
}

/// A watermark from outside that starts the clock of a type `S` makes
/// holds the readers of that type back as an event of it would, whether
/// it comes before the clocks are worked out or after: the outside events
/// at 50 and 200 s reach `W`'s windows, none late. The clock of `A`,
/// through `S`, holds them back too: the outside events at 1000 and
/// 1400 s come while `S`'s minute from 700 s is open, and `S`'s result for
/// that minute, given once `A` is at 1500 s, shares a window of `W` with
/// the one at 1000 s.
#[tokio::test]
async fn an_outside_watermark_of_a_made_type_holds_its_readers_back() {
    for form in FORMS {
        let src = made_and_fed(form);
        let made = read_as(form);
        let watermark = at(20).timestamp_millis();
        let rest = [
            a("a", 70, 1),
            a("a", 700, 1),
            outside(form, 50),
            outside(form, 200),
            outside(form, 400),
            outside(form, 1000),
            outside(form, 1400),
            a("a", 1500, 1),
        ];
        let mut gives = Vec::new();
        for watermark_first in [true, false] {
            let (mut engine, mut rx) = load_async(&src);
            if watermark_first {
                engine
                    .advance_external_watermark(made, watermark)
                    .await
                    .unwrap();
            }
            engine.process(a("a", 10, 1)).await.unwrap();
            if !watermark_first {
                engine
                    .advance_external_watermark(made, watermark)
                    .await
                    .unwrap();
            }
            for event in &rest {
                engine.process(event.clone()).await.unwrap();
            }
            engine.flush_end_of_input().await.unwrap();
            let mut out = Vec::new();
            drain(&mut rx, &mut out);
            let shown: Vec<String> = out.iter().map(shown).collect();
            gives.push((shown, engine.loss_counters().late_events));
        }
        assert_eq!(gives[1], gives[0], "{form:?}");
        assert_eq!(gives[0].1, 0, "{form:?}: {:?}", gives[0].0);
        let windows: Vec<&String> = gives[0].0.iter().filter(|r| r.starts_with("W@")).collect();
        assert_eq!(
            windows,
            [
                "W@349999999999 c=4 n=202",
                "W@699999999999 c=1 n=100",
                "W@1059999999998 c=2 n=101",
                "W@1699999999999 c=2 n=101",
            ],
            "{form:?}"
        );
    }
}

/// `S` holds its results two minutes back (`.watermark()`), and gives
/// them as `X`, which also comes from outside. `R` and `R0` read `X` with
/// the same window; `R` allows 30 s of lateness. When the outside event
/// at 500 s arrives, `R`'s clock is at 480 s (`A`'s at 600 s, held back
/// two minutes by `S`), so its window from 360 to 660 s is open and takes
/// that event, as `R0`'s does.
#[tokio::test(flavor = "current_thread")]
async fn lateness_below_a_held_stream_keeps_what_the_open_window_takes() {
    let src = "event A:
    u: str
    v: int

event X:
    u: str
    n: int

stream S = A
    .watermark(out_of_order: 2m)
    .window(1m)
    .aggregate(n: count())
    .emit as X(u: \"s\", n: n)

stream R = X
    .allowed_lateness(30s)
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)

stream R0 = X
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
";
    let mut input: Vec<Event> = (0..=10).map(|i| a("a", i * 60, 1)).collect();
    for (secs, n) in [(590, 100), (500, 1000)] {
        input.push(
            Event::new("X")
                .with_timestamp(at(secs))
                .with_field("u", "o")
                .with_field("n", n),
        );
    }
    let (mut engine, mut rx) = load_async(src);
    let mut out = Vec::new();
    for event in input {
        engine.process(event).await.unwrap();
        drain(&mut rx, &mut out);
    }
    engine.flush_end_of_input().await.unwrap();
    drain(&mut rx, &mut out);
    let streams = by_stream(&out.iter().map(shown).collect::<Vec<_>>());
    let of = |stream: &str| -> Vec<String> {
        streams[stream]
            .iter()
            .map(|r| r.trim_start_matches(stream).to_string())
            .collect()
    };
    assert_eq!(
        (of("R"), engine.loss_counters().late_events),
        (of("R0"), 0),
        "{streams:?}"
    );
}

/// The stream above, `S`, giving `Alert`: held two minutes back by its
/// `.watermark()`, or by the deadline of its oldest run, at 60 s, an
/// absence that no `B` ends (`B` is never read). Each with the time of the
/// clock that the streams below close on once `A`'s clock is at 600 s.
const HELD_ABOVE: [(&str, &str, i64); 2] = [
    (
        "held",
        "stream S = A
    .watermark(out_of_order: 2m)
    .window(1m)
    .aggregate(n: count())
    .emit as Alert(u: \"s\", n: n, v: 0)
",
        480,
    ),
    (
        "absence",
        "pattern Lone =
    A as a
    -> NOT B
    within 1m

stream S = Lone
    .emit as Alert(u: \"s\", n: 1, v: 0)
",
        60,
    ),
];

/// A stream below `S` that reads `Alert`, written `R` with 30 s of
/// lateness (`{LATE}`) and `R0` with none: a window, a stream with no
/// window, and a join with `B`, which reads `B` as input events too.
const LATE_BELOW: [(&str, &str); 3] = [
    (
        "window",
        "stream R{N} = Alert{LATE}
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ),
    (
        "no window",
        "stream R{N} = Alert{LATE}
    .emit(u: u, n: n)
",
    ),
    (
        "join",
        "stream R{N} = join(Alert, B){LATE}
    .on(Alert.u == B.u)
    .window(10m)
    .emit(u: Alert.u, n: Alert.n, w: B.w)
",
    ),
];

/// `R` and `R0` below `above`, as `below`.
fn late_program(above: &str, below: &str) -> String {
    let late = below
        .replace("{N}", "")
        .replace("{LATE}", "\n    .allowed_lateness(30s)");
    let not_late = below.replace("{N}", "0").replace("{LATE}", "");
    format!("{EVENTS}{above}\n{late}\n{not_late}")
}

/// An input event that `R` judges, of the type the shape `below` reads as
/// input: `Alert`, or `B` for the join, with `n` or `w` of `n`.
fn judged(below: &str, secs: i64, n: i64) -> Event {
    if below == "join" {
        b("o", secs, n)
    } else {
        Event::new("Alert")
            .with_timestamp(at(secs))
            .with_field("u", "o")
            .with_field("n", n)
            .with_field("v", 0)
    }
}

/// `.allowed_lateness()` judges an input event on the clock the stream's
/// windows close on, with or without a window, a join included: the
/// slowest clock of the types feeding it, each held back by what the
/// streams in between may still give, and by the patterns above it that
/// time completes. With `A`'s clock at 600 s, `R`'s clock is the one of
/// [`HELD_ABOVE`]: the events at 500 and 455 s (at 50 s and more for the
/// absence) are not late, and `R` gives what `R0` gives, nothing late. An
/// event stamped more than 30 s before that clock is late: `R` gives the
/// same without it, and counts it.
#[tokio::test]
async fn lateness_is_measured_from_the_clock_the_windows_close_on() {
    let mut failures = Vec::new();
    for (shape, above, clock) in HELD_ABOVE {
        for (name, below) in LATE_BELOW {
            if shape == "absence" && name == "join" {
                // The join reads `B`, which would end the absences.
                continue;
            }
            let src = late_program(above, below);
            let mut input: Vec<Event> = (0..=10).map(|i| a("a", i * 60, 1)).collect();
            if name == "join" {
                input.push(
                    Event::new("Alert")
                        .with_timestamp(at(590))
                        .with_field("u", "o")
                        .with_field("n", 100)
                        .with_field("v", 0),
                );
            }
            let kept = if shape == "absence" {
                [590, 500, 50]
            } else {
                [590, 500, 455]
            };
            for (k, secs) in kept.into_iter().enumerate() {
                input.push(judged(name, secs, 10i64.pow(k as u32 + 1)));
            }
            let (out, late) = async_run(&src, &input, false, true).await;
            let streams = by_stream(&out);
            let of = |stream: &str| -> Vec<String> {
                streams
                    .get(stream)
                    .into_iter()
                    .flatten()
                    .map(|r| r.trim_start_matches(stream).to_string())
                    .collect()
            };
            let (r, r0) = (of("R"), of("R0"));
            if r != r0 || late != 0 || r.is_empty() {
                failures.push(format!("{shape}, {name}: R {r:?}, R0 {r0:?}, {late} late"));
                continue;
            }
            input.push(judged(name, clock - 35, 100_000));
            let (out, late) = async_run(&src, &input, false, true).await;
            let streams = by_stream(&out);
            let with_late = streams.get("R").cloned().unwrap_or_default();
            let without: Vec<String> = r.iter().map(|x| format!("R{x}")).collect();
            if with_late != without || late != 1 {
                failures.push(format!(
                    "{shape}, {name}, with a late event: R {with_late:?}, {late} late"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The results of `stream` in a run, without its name.
fn results_of(gives: &Gives, stream: &str) -> Vec<String> {
    by_stream(&gives.0)
        .remove(stream)
        .unwrap_or_default()
        .into_iter()
        .map(|r| r.trim_start_matches(stream).to_string())
        .collect()
}

/// An `Alert` event from outside, with `n` and `v` of `v`.
fn alert(secs: i64, v: i64) -> Event {
    Event::new("Alert")
        .with_timestamp(at(secs))
        .with_field("u", "x")
        .with_field("n", v)
        .with_field("v", v)
}

/// `S1` makes `Alert` events of `A`'s events above 2, and `W` reads them a
/// minute at a time: with a minute of lateness when `late`, and with `W0`
/// beside it, which reads `Alert` with no lateness, when `beside`.
fn made_behind(late: bool, beside: bool) -> String {
    let lateness = if late {
        "\n    .allowed_lateness(1m)"
    } else {
        ""
    };
    let beside = if beside {
        "
stream W0 = Alert
    .window(1m)
    .aggregate(c: count(), s: sum(v))
    .emit(c: c, s: s)
"
    } else {
        ""
    };
    format!(
        "{EVENTS}stream S1 = A
    .where(v > 2)
    .emit as Alert(u: u, n: v, v: v)

stream W = Alert{lateness}
    .window(1m)
    .aggregate(c: count(), s: sum(v))
    .emit(c: c, s: s)
{beside}"
    )
}

/// `A`'s events, and `Alert` events from outside, behind `A` from the
/// first: at 100 s while `A`'s clock is at 400 s, and at 1,400 s while it
/// is at 3,000 s.
fn made_behind_input() -> Vec<Event> {
    vec![
        a("a", 0, 1),
        a("a", 45, 3),
        a("a", 130, 5),
        a("a", 400, 7),
        alert(100, 100),
        a("b", 1000, 10),
        a("b", 3000, 12),
        alert(1400, 102),
        a("a", 6000, 13),
    ]
}

/// `W` reads `Alert`, which `S1` makes and which also comes from outside,
/// behind `A` from its first event. Its lateness judges the first, at
/// 100 s, on `A`'s clock, the only one, and drops it. The event starts
/// `Alert`'s clock all the same, as it does when read, so `W` then waits
/// for that clock: the event at 1,400 s, while `A`'s clock is at 3,000 s,
/// is not late, and `W` takes it in its open window. `W` gives what it
/// gives written without the lateness, and counts as many late events, on
/// every path.
#[tokio::test]
async fn lateness_keeps_what_the_open_window_takes_below_a_made_type() {
    let input = made_behind_input();
    let mut failures = Vec::new();
    for path in PATHS {
        let twin = run_src(&made_behind(false, false), &input, path).await;
        let late = run_src(&made_behind(true, false), &input, path).await;
        let (w, w_twin) = (results_of(&late, "W"), results_of(&twin, "W"));
        assert!(
            w_twin.iter().any(|r| r.ends_with("c=1 s=102")),
            "{path:?}: {w_twin:?}"
        );
        if w != w_twin || late.1.late_events != twin.1.late_events {
            failures.push(format!(
                "{path:?}: W {w:?} against {w_twin:?}, late {} against {}",
                late.1.late_events, twin.1.late_events
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// What `W`'s lateness drops does not hang on what other streams read: with
/// `W0` beside it, which reads `Alert` with no lateness, `W` gives what it
/// gives alone, on every path.
#[tokio::test]
async fn lateness_drops_the_same_whether_another_stream_reads_the_type_or_not() {
    let input = made_behind_input();
    let mut failures = Vec::new();
    for path in PATHS {
        let alone = results_of(&run_src(&made_behind(true, false), &input, path).await, "W");
        let beside = results_of(&run_src(&made_behind(true, true), &input, path).await, "W");
        if alone != beside {
            failures.push(format!("{path:?}: W {alone:?} alone, {beside:?} beside W0"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The same for an input type: `M` reads `A` and `B` with a minute of
/// lateness, and `B` comes behind `A` from its first event, at 100 s while
/// `A`'s clock is at 400 s. The lateness drops that event, and it starts
/// `B`'s clock: `M` then waits for `B`, and takes the event at 1,400 s, while
/// `A`'s clock is at 3,000 s, in its open window. `M` gives what it gives
/// written without the lateness, and counts as many late events, on every
/// path.
#[tokio::test]
async fn lateness_on_a_merge_keeps_what_the_open_window_takes_of_a_type_behind() {
    let program = |lateness: &str| {
        format!(
            "{EVENTS}stream M = merge(A, B){lateness}
    .window(1m)
    .aggregate(c: count(), u: last(u))
    .emit(c: c, u: u)
"
        )
    };
    let input = [
        a("a", 0, 1),
        a("a", 45, 3),
        a("a", 130, 5),
        a("a", 400, 7),
        b("z", 100, 1),
        a("b", 1000, 10),
        a("b", 3000, 12),
        b("z", 1400, 2),
        a("a", 6000, 13),
    ];
    let mut failures = Vec::new();
    for path in PATHS {
        let twin = run_src(&program(""), &input, path).await;
        let late = run_src(&program("\n    .allowed_lateness(1m)"), &input, path).await;
        let (m, m_twin) = (results_of(&late, "M"), results_of(&twin, "M"));
        assert!(
            m_twin.iter().any(|r| r.ends_with("c=1 u=\"z\"")),
            "{path:?}: {m_twin:?}"
        );
        if m != m_twin || late.1.late_events != twin.1.late_events {
            failures.push(format!(
                "{path:?}: M {m:?} against {m_twin:?}, late {} against {}",
                late.1.late_events, twin.1.late_events
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// With an idle grace, a clock that an event the lateness drops started
/// moves on once its type goes quiet, as one that a read event started.
/// The first `Alert` from outside, at 100 s, starts `Alert`'s clock and
/// holds `W`'s windows from 360 s on; an hour of silence moves both clocks
/// past them, and `W` gives them at the tick, as `W` written without the
/// lateness does.
#[test]
fn the_idle_grace_moves_a_clock_that_a_dropped_event_started() {
    let input = &made_behind_input()[..6];
    // What `W` gives before the silence, at the tick, and at the end.
    let run = |src: &str| -> [Vec<String>; 3] {
        let mut engine = load_sync(src);
        engine.set_idle_grace(Some(StdDuration::from_mins(1)));
        let mut before = Vec::new();
        for event in input {
            before.extend(
                engine
                    .process_batch_sync_collect(vec![event.clone()])
                    .unwrap(),
            );
        }
        engine
            .tick_sync_at(Instant::now() + StdDuration::from_hours(1))
            .unwrap();
        let at_tick = engine.take_collected_outputs();
        engine.flush_end_of_input_sync().unwrap();
        let at_end = engine.take_collected_outputs();
        [before, at_tick, at_end].map(|out| {
            let results: Vec<String> = out.iter().map(shown).collect();
            results_of(&(results, LossCounters::default(), 0), "W")
        })
    };
    let twin = run(&made_behind(false, false));
    assert_eq!(twin[1].len(), 2, "{twin:?}");
    assert_eq!(run(&made_behind(true, false)), twin);
}

/// E043 refuses a stream that reads by its name a stream that emits `as`
/// another type, which would get nothing: in its source, a merge, a join,
/// a sequence, a `.not()`, and a step of the named pattern it reads. The
/// same pattern reading the type matches.
#[test]
fn a_named_pattern_that_reads_by_name_a_stream_that_emits_as_is_refused() {
    let by_name = format!(
        "{EVENTS}stream S1 = A
    .window(1m)
    .aggregate(n: count(), u: last(u), v: sum(v))
    .emit as Alert(u: u, n: n, v: v)

pattern P = S1 as s -> B where u == s.u within 3m

stream W = P
    .emit(u: s.u, n: s.n)
"
    );
    let by_type = by_name.replace("pattern P = S1 as s", "pattern P = Alert as s");
    let mut engine = load_sync(&by_type);
    let mut out = Vec::new();
    for event in [
        a("a", 0, 1),
        a("a", 30, 2),
        a("a", 70, 3),
        b("a", 80, 4),
        a("a", 200, 5),
    ] {
        out.extend(engine.process_batch_sync_collect(vec![event]).unwrap());
    }
    engine.flush_end_of_input_sync().unwrap();
    out.extend(engine.take_collected_outputs());
    assert!(out.iter().any(|e| &*e.event_type == "W"), "{out:?}");
    let refused = Engine::new_sync()
        .load(&varpulis_parser::parse(&by_name).unwrap())
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("pattern 'P', which stream 'W' reads, has a step that reads 'S1'"),
        "{refused}"
    );
}

/// The nodes of a topology, by name, and its edges, from a name to a name,
/// with their kind, in order.
fn drawn(topology: &varpulis_runtime::engine::topology::Topology) -> (Vec<String>, Vec<String>) {
    let name = |id: u32| {
        topology
            .nodes
            .iter()
            .find(|n| n.id == id)
            .map_or(String::new(), |n| n.name.clone())
    };
    let mut nodes: Vec<String> = topology
        .nodes
        .iter()
        .map(|n| format!("{} {:?}", n.name, n.node_type))
        .collect();
    nodes.sort();
    let mut edges: Vec<String> = topology
        .edges
        .iter()
        .map(|e| format!("{} -> {} {:?}", name(e.from), name(e.to), e.edge_type))
        .collect();
    edges.sort();
    (nodes, edges)
}

/// `Engine::topology()` draws the edge from a stream to the stream that
/// reads it by name; read through the type of its `.emit as`, the same.
#[test]
fn topology_draws_the_edge_through_emit_as() {
    let src = "event A:\n    u: str\n\nevent X:\n    n: int\n\nstream S = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit as X(n: n)\n\nstream W = X\n    .window(5m)\n    .aggregate(c: count())\n    .emit(c: c)\n";
    let mut engine = Engine::new_sync();
    engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
    let t = engine.topology();
    let id = |name: &str| t.nodes.iter().find(|n| n.name == name).map(|n| n.id);
    let (s, w) = (id("S").unwrap(), id("W").unwrap());
    assert!(
        t.edges.iter().any(|e| e.from == s && e.to == w),
        "{}",
        serde_json::to_string(&t).unwrap()
    );
}

/// `Engine::topology()` draws the streams below `S` and `M` the same,
/// whether they read them by their names, as the types of their `.emit
/// as`, or as the types their `.process()` makes: windows, a sequence over
/// that type, a pattern that reads it in its first step, and a join. Each
/// edge comes from the stream, and the type has no node of its own.
#[test]
fn topology_draws_a_reader_of_an_emit_as_type_as_a_reader_by_name() {
    let topology = |form: Form| {
        let (engine, _rx) = load_async(&program(ABOVE[0].1, form, true));
        drawn(&engine.topology())
    };
    let by_name = topology(Form::ByName);
    assert_eq!(topology(Form::EmitAs), by_name);
    assert_eq!(topology(Form::Process), by_name);
    assert!(
        by_name.1.iter().any(|e| e.starts_with("S -> J ")),
        "{by_name:?}"
    );
}

/// `src` over `input`, on every path: what each gives, each stream's
/// results in their order, the same as one event at a time gives.
async fn the_same_on_every_path(src: &str, input: &[Event]) -> BTreeMap<String, Vec<String>> {
    let each = by_stream(&run_src(src, input, Path::Each).await.0);
    for path in PATHS {
        let got = by_stream(&run_src(src, input, path).await.0);
        assert_eq!(got, each, "{path:?}\n{src}");
    }
    each
}

/// The fields of each result, without its type and time.
fn fields_of(results: Option<&Vec<String>>) -> Vec<String> {
    results
        .into_iter()
        .flatten()
        .map(|r| {
            r.split_once(' ')
                .map_or(String::new(), |(_, f)| f.to_string())
        })
        .collect()
}

/// A function that emits `Even` or `Odd`: `S` gives both, each under its
/// type and none under its name, and the stream that reads each type takes
/// exactly the events of that type, a window over `Odd` included, on every
/// path.
#[tokio::test]
async fn a_function_sorts_its_events_to_the_readers_of_each_type_on_every_path() {
    let src = "event A:\n    u: str\n    v: int\n\nfn sort_out(u: str, v: int):\n    if v % 2 == 0:\n        emit Even(u: u, v: v)\n    else:\n        emit Odd(u: u, v: v)\n\nstream S = A\n    .process(sort_out(u, v))\n\nstream E = Even\n    .emit(u: u, v: v)\n\nstream O = Odd\n    .window(1m)\n    .aggregate(n: count(), v: sum(v))\n    .emit(n: n, v: v)\n";
    let input = [
        a("a", 0, 1),
        a("a", 10, 2),
        a("a", 20, 3),
        a("a", 70, 4),
        a("a", 80, 5),
    ];
    let given = the_same_on_every_path(src, &input).await;
    let streams: Vec<&String> = given.keys().collect();
    assert_eq!(streams, ["E", "Even", "O", "Odd"], "{given:?}");
    assert_eq!(
        fields_of(given.get("Even")),
        [r#"u="a" v=2"#, r#"u="a" v=4"#]
    );
    assert_eq!(
        fields_of(given.get("Odd")),
        [r#"u="a" v=1"#, r#"u="a" v=3"#, r#"u="a" v=5"#]
    );
    // `E` takes each `Even` event, at its time.
    let times = |stream: &str| -> Vec<String> {
        given[stream]
            .iter()
            .map(|r| r.split(' ').next().unwrap_or_default().replace(stream, ""))
            .collect()
    };
    assert_eq!(times("E"), times("Even"));
    assert_eq!(fields_of(given.get("E")), fields_of(given.get("Even")));
    assert_eq!(fields_of(given.get("O")), ["n=2 v=4", "n=1 v=5"]);
}

/// An operator after the `.process()` that builds events gives them its
/// own type: `.emit()` and `.aggregate()` the stream's name, `.emit as Z()`
/// the type `Z`. `.where()` and `.select()` pass on the type the function
/// emits. The stream that reads that type takes each result, on every path.
#[tokio::test]
async fn an_operator_after_the_process_gives_the_type_it_builds_on_every_path() {
    for (tail, ty, results) in [
        ("    .where(n > 1)\n", "X", ["n=2", "n=3"]),
        ("    .select(n: n * 10)\n", "X", ["n=10", "n=20"]),
        ("    .emit(n: n)\n", "S", ["n=1", "n=2"]),
        ("    .emit as Z(n: n)\n", "Z", ["n=1", "n=2"]),
        (
            "    .window(1m)\n    .aggregate(n: count())\n",
            "S",
            ["n=2", "n=1"],
        ),
    ] {
        let src = format!(
            "event A:\n    u: str\n    v: int\n\nevent Z:\n    n: int\n\nfn f(v: int):\n    emit X(n: v)\n\nstream S = A\n    .process(f(v))\n{tail}\nstream R = {ty}\n    .emit(n: n)\n"
        );
        let input = [a("a", 0, 1), a("a", 10, 2), a("a", 70, 3)];
        let given = the_same_on_every_path(&src, &input).await;
        let streams: Vec<&String> = given.keys().collect();
        assert_eq!(streams, ["R", ty], "{src}\n{given:?}");
        let mut of_s = fields_of(given.get(ty));
        of_s.truncate(2);
        assert_eq!(of_s, results, "{src}");
        assert_eq!(fields_of(given.get("R")), fields_of(given.get(ty)), "{src}");
    }
}

/// A stream kept across a reload gives the types its function emits in
/// the new program, to the stream that reads them there, on both engines.
#[tokio::test]
async fn a_kept_stream_gives_the_types_its_reloaded_function_emits() {
    let source = |ty: &str| {
        format!(
            "event A:\n    u: str\n    v: int\n\nfn f(v: int):\n    emit {ty}(n: v)\n\nstream S = A\n    .process(f(v))\n\nstream R = {ty}\n    .emit(n: n)\n"
        )
    };
    let program = |ty: &str| varpulis_parser::parse(&source(ty)).unwrap();
    let want = [
        "R@0 n=1",
        "R@10000000000 n=2",
        "X@0 n=1",
        "Y@10000000000 n=2",
    ];
    let (mut engine, mut rx) = load_async(&source("X"));
    engine.process(a("a", 0, 1)).await.unwrap();
    let report = engine.reload(&program("Y")).unwrap();
    assert!(
        report.state_preserved.contains(&"S".to_string()),
        "{report:?}"
    );
    engine.process(a("a", 10, 2)).await.unwrap();
    let mut out = Vec::new();
    drain(&mut rx, &mut out);
    let mut shown_async: Vec<String> = out.iter().map(shown).collect();
    shown_async.sort();
    assert_eq!(shown_async, want);

    let mut engine = Engine::new_sync();
    engine.load(&program("X")).unwrap();
    let mut out = engine
        .process_batch_sync_collect(vec![a("a", 0, 1)])
        .unwrap();
    let report = engine.reload(&program("Y")).unwrap();
    assert!(
        report.state_preserved.contains(&"S".to_string()),
        "{report:?}"
    );
    out.extend(
        engine
            .process_batch_sync_collect(vec![a("a", 10, 2)])
            .unwrap(),
    );
    let mut shown_sync: Vec<String> = out.iter().map(shown).collect();
    shown_sync.sort();
    assert_eq!(shown_sync, want);
}
