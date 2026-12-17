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

use std::collections::BTreeMap;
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
}

const FORMS: [Form; 2] = [Form::ByName, Form::EmitAs];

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
    let (t, t2, emit, emit2) = match form {
        Form::ByName => ("S", "M", ".emit", ".emit"),
        Form::EmitAs => ("Alert", "Alert2", ".emit as Alert", ".emit as Alert2"),
    };
    let join = if join { JOIN } else { "" };
    format!("{EVENTS}{above}\n{BELOW}{join}")
        .replace("{T2}", t2)
        .replace("{T}", t)
        .replace("{EMIT2}", emit2)
        .replace("{EMIT}", emit)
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
}

impl Path {
    /// Whether the path runs the synchronous engine, which runs no join.
    fn is_sync(self) -> bool {
        matches!(self, Path::Batches(_) | Path::Idle)
    }
}

const PATHS: [Path; 8] = [
    Path::Each,
    Path::OneBatch,
    Path::Batches(1),
    Path::Batches(2),
    Path::Batches(usize::MAX),
    Path::Idle,
    Path::Swept,
    Path::Restored,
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
    let src = program(above, form, join);
    let src = src.as_str();
    let mut out: Vec<Event> = Vec::new();
    let mut losses = LossCounters::default();
    let emitted;
    match path {
        Path::Each | Path::OneBatch | Path::Swept | Path::Restored => {
            let (mut engine, mut rx) = load_async(src);
            if matches!(path, Path::OneBatch) {
                engine.process_batch(input.to_vec()).await.unwrap();
                drain(&mut rx, &mut out);
            }
            for (i, event) in input.iter().enumerate() {
                if matches!(path, Path::OneBatch) {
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
            }
            if matches!(path, Path::Swept) {
                engine.flush_expired_sessions().await.unwrap();
                drain(&mut rx, &mut out);
            }
            engine.flush_end_of_input().await.unwrap();
            drain(&mut rx, &mut out);
            losses = losses.zip_with(engine.loss_counters(), u64::saturating_add);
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
async fn every_path_of_both_forms_gives_what_one_event_at_a_time_gives() {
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
/// late, each path gives the same written either way, the join on every
/// path of the asynchronous engine: each result whole, at its time and in
/// its place among all results, the same losses and the same emitted
/// count.
#[tokio::test]
async fn both_forms_give_the_same_on_every_path() {
    let mut failures = Vec::new();
    let mut late = 0;
    for (order, input) in [("in order", in_order()), ("out of order", out_of_order())] {
        for (shape, above) in ABOVE {
            for path in PATHS {
                let join = !path.is_sync();
                let by_name = run(above, Form::ByName, join, &input, path).await;
                let emit_as = run(above, Form::EmitAs, join, &input, path).await;
                late += by_name.1.late_events;
                if emit_as != by_name {
                    failures.push(format!(
                        "{order}, {shape}, {path:?}: {}",
                        differences(&emit_as, &by_name)
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(late > 0, "no event was late");
}

/// A session window `S`, its results read below as `T` (its name, or
/// `Alert` after `.emit as`) by a session window `Z`, declared after it.
fn sessions(form: Form) -> String {
    let (emit, read) = match form {
        Form::ByName => (".emit", "S"),
        Form::EmitAs => (".emit as Alert", "Alert"),
    };
    format!(
        "{EVENTS}stream S = A
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {emit}(u: u, n: n, v: v)

stream Z = {read}
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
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
/// `.emit as` form, by `L` too, which allows a minute of lateness: it drops
/// input events that come late, which `Alert` events from outside are,
/// and a stream that reads `S` by its name refuses it (E024).
fn made_and_fed(form: Form) -> String {
    let (emit, read, lateness) = match form {
        Form::ByName => (".emit", "S", ""),
        Form::EmitAs => (
            ".emit as Alert",
            "Alert",
            "
stream L = Alert
    .allowed_lateness(1m)
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
        ),
    };
    format!(
        "{EVENTS}stream S = A
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {emit}(u: u, n: n, v: v)

stream W = {read}
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
{lateness}"
    )
}

/// The windows of [`made_and_fed`] written as `form`.
fn windows(form: Form) -> usize {
    match form {
        Form::ByName => 1,
        Form::EmitAs => 2,
    }
}

/// An event of `S`'s results' type that comes from outside: `Alert`, or
/// `S` itself, with `n` of 100.
fn outside(form: Form, secs: i64) -> Event {
    let event_type = match form {
        Form::ByName => "S",
        Form::EmitAs => "Alert",
    };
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
