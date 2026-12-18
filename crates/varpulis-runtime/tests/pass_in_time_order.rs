//! One pass takes its closes in time order.
//!
//! A pass closes what the clocks have passed in every stream that holds a
//! time window or an absence: after an event, at a watermark a host gives,
//! at an idle tick, at the end of the input; the sweep closes the sessions
//! the wall clock has expired. When one pass closes the windows of several
//! streams, it takes their closes in time order, and what each gives
//! reaches the streams below, and the output, in that order. An absence
//! takes its place at its deadline, or, when a later result makes it due,
//! right after that result. So it gives the results of `.aggregate()`s
//! and the matches of absences in time order, but for two things that
//! come after their time: an absence that a later result makes due comes
//! right after that result, before the windows that wait for it, and a
//! window whose events go on gives them at their own times when it closes,
//! with what they start or feed. A join, a sequence or an absence below
//! two windowed streams takes their results as it takes the same results
//! fed in time order, but for those two things.

use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Duration, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_002_000;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(BASE + secs, 0).unwrap()
}

/// An event of `event_type` from user `u` in group `g`, `secs` after the
/// start.
fn ev(event_type: &str, u: &str, g: &str, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("g", g)
}

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let nanos = (e.timestamp - at(0)).num_nanoseconds().unwrap_or(i64::MAX);
    format!("{}@{nanos} {}", e.event_type, fields.join(" "))
}

fn load(engine: &mut Engine, src: &str) {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{src}"));
}

fn drain(rx: &mut mpsc::Receiver<Event>, out: &mut Vec<Event>) {
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
}

/// What a run gave: its results in order, what it dropped as late, and
/// where the results stood after each call, the end of the input last.
struct Run {
    out: Vec<Event>,
    late: u64,
    marks: Vec<usize>,
}

impl Run {
    /// The results of `types`, shown, in the order given.
    fn of(&self, types: &[&str]) -> Vec<String> {
        of(&self.out, types)
    }

    /// The results of the call before the end of the input: the pass of
    /// the last event, or the whole batch.
    fn last_call(&self) -> &[Event] {
        let n = self.marks.len();
        let from = if n >= 3 { self.marks[n - 3] } else { 0 };
        &self.out[from..self.marks[n - 2]]
    }

    /// The results of the end of the input.
    fn end(&self) -> &[Event] {
        let n = self.marks.len();
        &self.out[self.marks[n - 2]..]
    }
}

fn of(out: &[Event], types: &[&str]) -> Vec<String> {
    out.iter()
        .filter(|e| types.contains(&e.event_type.as_ref()))
        .map(shown)
        .collect()
}

/// Whether `events` come in time order.
fn in_order(events: &[Event]) -> bool {
    events.windows(2).all(|w| w[0].timestamp <= w[1].timestamp)
}

/// How a run feeds its input.
#[derive(Clone, Copy, Debug)]
enum Feed {
    /// One event at a time.
    Each,
    /// One batch.
    Batch,
}

const FEEDS: [Feed; 2] = [Feed::Each, Feed::Batch];

/// `src` over `input` on the asynchronous engine, then the end of the input.
async fn run_async(src: &str, input: &[Event], feed: Feed) -> Run {
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, src);
    let mut out = Vec::new();
    let mut marks = Vec::new();
    match feed {
        Feed::Each => {
            for e in input {
                engine.process(e.clone()).await.unwrap();
                drain(&mut rx, &mut out);
                marks.push(out.len());
            }
        }
        Feed::Batch => {
            engine.process_batch(input.to_vec()).await.unwrap();
            drain(&mut rx, &mut out);
            marks.push(out.len());
        }
    }
    engine.flush_end_of_input().await.unwrap();
    drain(&mut rx, &mut out);
    marks.push(out.len());
    Run {
        out,
        late: engine.loss_counters().late_events,
        marks,
    }
}

/// [`run_async`] on the synchronous engine.
fn run_sync(src: &str, input: &[Event], feed: Feed) -> Run {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    let mut out = Vec::new();
    let mut marks = Vec::new();
    match feed {
        Feed::Each => {
            for e in input {
                out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
                marks.push(out.len());
            }
        }
        Feed::Batch => {
            out.extend(engine.process_batch_sync_collect(input.to_vec()).unwrap());
            marks.push(out.len());
        }
    }
    engine.flush_end_of_input_sync().unwrap();
    out.extend(engine.take_collected_outputs());
    marks.push(out.len());
    Run {
        out,
        late: engine.loss_counters().late_events,
        marks,
    }
}

/// The results of `types` among `out` in time order, those at one time in
/// the order given: what a stream below takes, fed in time order.
fn in_time_order(out: &[Event], types: &[&str]) -> Vec<Event> {
    let mut picked: Vec<Event> = out
        .iter()
        .filter(|e| types.contains(&e.event_type.as_ref()))
        .cloned()
        .collect();
    picked.sort_by_key(|e| e.timestamp);
    picked
}

const AB: &str = "event A:
    u: str
    g: str

event B:
    u: str
    g: str

";

/// Two streams of windows held back ten minutes, one per user, which one
/// event far on closes together.
const TWO_HELD: &str = "stream WA = A
    .watermark(out_of_order: 10m)
    .where(u == \"a\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream WB = A
    .watermark(out_of_order: 10m)
    .where(u == \"b\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
";

const JOIN: &str = "
stream J = join(WA, WB)
    .on(WA.g == WB.g)
    .window(1m)
    .emit(g: WA.g, n: WA.n, m: WB.n)
";

/// [`JOIN`] over `WA` and `WB` as input events: the join fed their
/// results.
const JOIN_FED: &str = "event WA:
    g: str
    n: int

event WB:
    g: str
    n: int

stream J = join(WA, WB)
    .on(WA.g == WB.g)
    .window(1m)
    .emit(g: WA.g, n: WA.n, m: WB.n)
";

const PATTERNS: &str = "
stream P = WA as x
    -> WB as y
    .within(1m)
    .emit(x: x.n, y: y.n)

pattern Gap =
    WA as x
    -> NOT WB where g == x.g
    within 40s

stream Q = Gap
    .emit(n: x.n)
";

/// The two users in turn every five seconds for nine minutes, in two
/// groups, one user quiet in some minutes; then one event of neither user
/// half an hour on, which closes the windows of both at once.
fn held_input() -> Vec<Event> {
    let mut input = Vec::new();
    for i in 0..108 {
        let (u, quiet) = if i % 2 == 0 { ("a", 0) } else { ("b", 3) };
        // Each user leaves out a minute in four, the two in turn.
        if (i / 12) % 4 == quiet {
            continue;
        }
        let g = if (i / 24) % 2 == 0 { "k" } else { "l" };
        input.push(ev("A", u, g, i * 5));
    }
    input.push(ev("A", "c", "k", 1800));
    input
}

/// [`held_input`] with the clock moved on every five seconds from the end
/// of its events to its last one, by events of neither user: each pass
/// closes what one instant has due, the windows one by one.
fn stepped(input: &[Event]) -> Vec<Event> {
    let (last, events) = input.split_last().unwrap();
    let mut stepped = events.to_vec();
    let from = (events.last().unwrap().timestamp - at(0)).num_seconds() + 5;
    let to = (last.timestamp - at(0)).num_seconds();
    stepped.extend((from..to).step_by(5).map(|secs| ev("A", "c", "k", secs)));
    stepped.push(last.clone());
    stepped
}

/// The same results fed one at a time, in time order, to `src`, which
/// reads them as input events; then the end of the input.
async fn fed_in_time_order(src: &str, results: &[Event]) -> Run {
    run_async(src, results, Feed::Each).await
}

/// One event closes many windows of two streams in one pass: the join below
/// both takes their results in time order, as it takes them fed in time
/// order, and drops none as late; and as the same windows closed one by
/// one give it. The pass gives them, and what the join makes of them, in
/// time order.
#[tokio::test]
async fn one_event_that_closes_many_windows_of_two_streams_gives_the_join_below_them_in_time_order()
{
    let src = format!("{AB}{TWO_HELD}{JOIN}");
    let input = held_input();
    let one_by_one = run_async(&src, &stepped(&input), Feed::Each).await;
    for feed in FEEDS {
        let run = run_async(&src, &input, feed).await;
        let fed = in_time_order(&run.out, &["WA", "WB"]);
        let reference = fed_in_time_order(JOIN_FED, &fed).await;
        let joined = run.of(&["J"]);
        assert!(joined.len() >= 6, "{feed:?}: {joined:?}");
        assert_eq!(joined, reference.of(&["J"]), "{feed:?}");
        assert_eq!((run.late, reference.late), (0, 0), "{feed:?}");
        assert_eq!(
            run.of(&["WA", "WB", "J"]),
            one_by_one.of(&["WA", "WB", "J"]),
            "{feed:?}"
        );
        let pass = run.last_call();
        assert!(
            pass.len() > 20 && in_order(pass),
            "{feed:?}: {:?}",
            of(pass, &["WA", "WB", "J"])
        );
    }
}

/// Windows over `A` and `B` per user: once `B` goes quiet, they wait on its
/// clock, and the end of the input closes the rest of both at once.
const TWO_MERGED: &str = "stream WA = merge(A, B)
    .where(u == \"a\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream WB = merge(A, B)
    .where(u == \"b\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
";

/// `A` and `B` for a minute, then `B` quiet and `A` on for nine more.
fn quiet_input() -> Vec<Event> {
    let mut input = Vec::new();
    for i in 0..=12 {
        let u = if i % 2 == 0 { "a" } else { "b" };
        input.push(ev("A", u, "k", i * 5));
        input.push(ev("B", u, "k", i * 5 + 2));
    }
    for i in 13..=120 {
        let u = if i % 2 == 0 { "a" } else { "b" };
        input.push(ev("A", u, "k", i * 5));
    }
    input
}

/// The end of the input, one type quiet, closes many windows of two
/// streams: the join below both takes their results as it takes them fed
/// in time order, and drops none as late.
#[tokio::test]
async fn the_end_of_the_input_gives_the_join_below_two_windowed_streams_in_time_order() {
    let src = format!("{AB}{TWO_MERGED}{JOIN}");
    let input = quiet_input();
    for feed in FEEDS {
        let run = run_async(&src, &input, feed).await;
        let fed = in_time_order(&run.out, &["WA", "WB"]);
        let reference = fed_in_time_order(JOIN_FED, &fed).await;
        let joined = run.of(&["J"]);
        assert!(joined.len() >= 15, "{feed:?}: {joined:?}");
        assert_eq!(joined, reference.of(&["J"]), "{feed:?}");
        assert_eq!((run.late, reference.late), (0, 0), "{feed:?}");
        let end = run.end();
        assert!(
            of(end, &["WA", "WB"]).len() >= 15 && in_order(end),
            "{feed:?}: {:?}",
            of(end, &["WA", "WB", "J"])
        );
    }
}

/// A sequence and an absence below two windowed streams, on both engines:
/// one event that closes many windows of both gives what the same windows
/// closed one by one give, every result in the same place, and the pass
/// gives them in time order.
#[tokio::test]
async fn a_sequence_and_an_absence_below_two_windowed_streams_take_one_pass_in_time_order() {
    let src = format!("{AB}{TWO_HELD}{PATTERNS}");
    let input = held_input();
    let stepped = stepped(&input);
    let types = ["WA", "WB", "P", "Q"];
    let one_by_one = run_sync(&src, &stepped, Feed::Each);
    let (matched, absent) = (one_by_one.of(&["P"]), one_by_one.of(&["Q"]));
    assert!(
        matched.len() >= 4 && absent.len() >= 2,
        "{matched:?} {absent:?}"
    );
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        assert_eq!(run.of(&types), one_by_one.of(&types), "sync {feed:?}");
        assert!(in_order(run.last_call()), "sync {feed:?}");
        let run = run_async(&src, &input, feed).await;
        assert_eq!(run.of(&types), one_by_one.of(&types), "async {feed:?}");
        assert!(in_order(run.last_call()), "async {feed:?}");
    }
}

/// Two windowed streams over two types, both quiet: the idle clock moves
/// both clocks past the grace, and its pass gives what it closes in time
/// order.
#[test]
fn the_idle_clock_closes_several_streams_in_time_order() {
    let src = format!(
        "{AB}stream WA = A
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream WB = B
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
"
    );
    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    engine.set_idle_grace(Some(StdDuration::from_secs(10)));
    let mut out = Vec::new();
    for i in 0..10 {
        out.extend(
            engine
                .process_batch_sync_collect(vec![ev("A", "a", "k", i * 30 + 1)])
                .unwrap(),
        );
        out.extend(
            engine
                .process_batch_sync_collect(vec![ev("B", "b", "k", i * 30 + 2)])
                .unwrap(),
        );
    }
    let before = out.len();
    engine
        .tick_sync_at(Instant::now() + StdDuration::from_hours(1))
        .unwrap();
    out.extend(engine.take_collected_outputs());
    let tick = &out[before..];
    assert_eq!(of(tick, &["WA"]).len(), 1, "{:?}", of(tick, &["WA", "WB"]));
    assert_eq!(of(tick, &["WB"]).len(), 1, "{:?}", of(tick, &["WA", "WB"]));
    assert!(in_order(tick), "{:?}", of(tick, &["WA", "WB"]));
}

/// Two sliding windows over one type: a watermark a host gives closes
/// windows of both in one pass, in time order.
#[tokio::test]
async fn a_watermark_a_host_gives_closes_several_streams_in_time_order() {
    let src = format!(
        "{AB}stream WA = A
    .where(u == \"a\")
    .window(5m, sliding: 30s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream WB = A
    .where(u == \"b\")
    .window(5m, sliding: 30s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)
"
    );
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, &src);
    let mut out = Vec::new();
    for i in 0..=12 {
        let u = if i % 2 == 0 { "a" } else { "b" };
        engine.process(ev("A", u, "k", i * 5)).await.unwrap();
    }
    drain(&mut rx, &mut out);
    let before = out.len();
    engine
        .advance_external_watermark("A", (BASE + 1800) * 1000)
        .await
        .unwrap();
    drain(&mut rx, &mut out);
    let pass = &out[before..];
    assert!(
        of(pass, &["WA"]).len() >= 2 && of(pass, &["WB"]).len() >= 2,
        "{:?}",
        of(pass, &["WA", "WB"])
    );
    assert!(in_order(pass), "{:?}", of(pass, &["WA", "WB"]));
}

/// Sessions per user in two streams, which end a few seconds apart in
/// turn: the sweep takes those the wall clock has expired, of both, in time
/// order, and a sequence below both takes them so.
#[tokio::test]
async fn the_sweep_takes_the_sessions_of_several_streams_in_time_order() {
    let src = format!(
        "{AB}stream ZA = A
    .where(g == \"x\")
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

stream ZB = A
    .where(g == \"y\")
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

stream P = ZA as x
    -> ZB as y
    .within(4s)
    .emit(x: x.u, y: y.u)
"
    );
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, &src);
    let mut out = Vec::new();
    for i in 0..8 {
        let g = if i % 2 == 0 { "x" } else { "y" };
        engine
            .process(ev("A", &format!("k{i}"), g, i * 3))
            .await
            .unwrap();
    }
    drain(&mut rx, &mut out);
    assert!(out.is_empty(), "{:?}", of(&out, &["ZA", "ZB", "P"]));
    engine.flush_expired_sessions().await.unwrap();
    drain(&mut rx, &mut out);
    let sessions = of(&out, &["ZA", "ZB"]);
    assert_eq!(sessions.len(), 8, "{sessions:?}");
    assert!(in_order(&out), "{:?}", of(&out, &["ZA", "ZB", "P"]));
    // Each session of ZB ends three seconds after one of ZA.
    assert_eq!(
        of(&out, &["P"]).len(),
        4,
        "{:?}",
        of(&out, &["ZA", "ZB", "P"])
    );
}

/// A window whose events go on without an `.aggregate()` gives each at its
/// own time, up to its size before the instant that closes it: a window
/// below waits for them, and drops none as late, however many windows of
/// both one event closes.
#[tokio::test]
async fn a_window_below_one_whose_events_go_on_waits_for_them() {
    let src = format!(
        "{AB}stream U = A
    .window(1m)

stream V = U
    .window(30s)
    .aggregate(c: count())
    .emit(c: c)
"
    );
    let mut input: Vec<Event> = (0..30).map(|i| ev("A", "a", "k", i * 10)).collect();
    input.push(ev("A", "a", "k", 1000));
    for feed in FEEDS {
        let run = run_async(&src, &input, feed).await;
        assert_eq!(run.late, 0, "{feed:?}: {:?}", run.of(&["V"]));
        let windows = run.of(&["V"]);
        assert_eq!(windows.len(), 11, "{feed:?}: {windows:?}");
        assert!(
            windows[..10].iter().all(|w| w.ends_with("c=3")),
            "{feed:?}: {windows:?}"
        );
        let run = run_sync(&src, &input, feed);
        assert_eq!(run.late, 0, "sync {feed:?}: {:?}", run.of(&["V"]));
        assert_eq!(run.of(&["V"]), windows, "sync {feed:?}");
    }
}

/// An absence, and a window below it, which its earliest deadline holds
/// back.
const GAP_BELOW: &str = "pattern Gap =
    A as x
    -> NOT B where u == x.u
    within 10m

stream G = Gap
    .emit(u: x.u)

stream W = G
    .window(30s)
    .aggregate(c: count())
    .emit(c: c)
";

/// `a` every twenty seconds for two minutes, then `z` twenty minutes on;
/// `B` at the start, when `with_b`. The pattern's own clock waits for
/// `B`'s: its events complete no absence, and the absences wait for a pass.
fn gap_input(with_b: bool) -> Vec<Event> {
    let mut input: Vec<Event> = (0..7).map(|i| ev("A", "a", "k", i * 20)).collect();
    if with_b {
        input.insert(1, ev("B", "q", "k", 1));
    }
    input.push(ev("A", "z", "k", 1200));
    input
}

/// The matches of `G` and the results of `W` that `pass` gives: seven
/// matches and four windows at least, in time order.
fn interleaved(pass: &[Event], what: &str) {
    let shown = of(pass, &["G", "W"]);
    assert!(of(pass, &["G"]).len() >= 7, "{what}: {shown:?}");
    assert!(of(pass, &["W"]).len() >= 4, "{what}: {shown:?}");
    assert!(in_order(pass), "{what}: {shown:?}");
}

/// The end of the input completes many absences in one pass, and the
/// window below them closes between them, in time order.
#[tokio::test]
async fn the_end_of_the_input_closes_a_window_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let input = gap_input(false);
    for feed in FEEDS {
        interleaved(
            run_sync(&src, &input, feed).end(),
            &format!("sync {feed:?}"),
        );
        interleaved(
            run_async(&src, &input, feed).await.end(),
            &format!("async {feed:?}"),
        );
    }
}

/// A clock a host gives completes many absences in one pass, and the window
/// below them, whose clock their earliest deadline holds back, closes
/// between them as that deadline moves on, in time order.
#[tokio::test]
async fn a_clock_a_host_gives_closes_a_window_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, &src);
    let mut out = Vec::new();
    for e in gap_input(true) {
        engine.process(e).await.unwrap();
    }
    drain(&mut rx, &mut out);
    assert!(
        of(&out, &["G", "W"]).is_empty(),
        "{:?}",
        of(&out, &["G", "W"])
    );
    engine
        .advance_external_watermark("B", (BASE + 1200) * 1000)
        .await
        .unwrap();
    drain(&mut rx, &mut out);
    interleaved(&out, "a host's clock");
}

/// The idle clock completes many absences in one pass, and the window below
/// them closes between them, in time order.
#[test]
fn the_idle_clock_closes_a_window_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    engine.set_idle_grace(Some(StdDuration::from_secs(10)));
    let mut out = Vec::new();
    for e in gap_input(true) {
        out.extend(engine.process_batch_sync_collect(vec![e]).unwrap());
    }
    assert!(
        of(&out, &["G", "W"]).is_empty(),
        "{:?}",
        of(&out, &["G", "W"])
    );
    engine
        .tick_sync_at(Instant::now() + StdDuration::from_hours(1))
        .unwrap();
    out.extend(engine.take_collected_outputs());
    interleaved(&out, "the idle clock");
}

/// A window below the absences, which an earlier pass opened and whose
/// clock their earliest deadline holds back: a clock a host gives
/// completes many absences in one pass, and the window closes between
/// them once that deadline moves past its end, in time order.
#[tokio::test]
async fn a_window_an_earlier_pass_opened_closes_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, &src);
    let mut out = Vec::new();
    for e in gap_input(true) {
        engine.process(e).await.unwrap();
    }
    engine
        .advance_external_watermark("B", (BASE + 605) * 1000)
        .await
        .unwrap();
    drain(&mut rx, &mut out);
    let shown = of(&out, &["G", "W"]);
    assert_eq!(of(&out, &["G"]).len(), 1, "{shown:?}");
    assert!(of(&out, &["W"]).is_empty(), "{shown:?}");
    out.clear();
    engine
        .advance_external_watermark("B", (BASE + 1200) * 1000)
        .await
        .unwrap();
    drain(&mut rx, &mut out);
    let shown = of(&out, &["G", "W"]);
    assert_eq!(of(&out, &["G"]).len(), 6, "{shown:?}");
    assert!(of(&out, &["W"]).len() >= 4, "{shown:?}");
    assert!(in_order(&out), "{shown:?}");
}

/// A window below a window, the one above held back ten minutes: the end
/// of the input closes the windows of both, and the window below takes
/// each result above before it closes past it, in time order.
#[tokio::test]
async fn the_end_of_the_input_closes_a_window_below_a_window_in_time_order() {
    let src = format!(
        "{AB}stream W1 = A
    .watermark(out_of_order: 10m)
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

stream W2 = W1
    .window(3m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
    );
    let input: Vec<Event> = (0..30).map(|i| ev("A", "a", "k", i * 20)).collect();
    for feed in FEEDS {
        for run in [
            run_sync(&src, &input, feed),
            run_async(&src, &input, feed).await,
        ] {
            let end = run.end();
            assert_eq!(
                of(end, &["W1"]).len(),
                10,
                "{feed:?}: {:?}",
                of(end, &["W1", "W2"])
            );
            assert_eq!(
                of(end, &["W2"]).len(),
                4,
                "{feed:?}: {:?}",
                of(end, &["W1", "W2"])
            );
            assert!(in_order(end), "{feed:?}: {:?}", of(end, &["W1", "W2"]));
            assert_eq!(run.late, 0, "{feed:?}");
        }
    }
}

/// The results of one pass keep the times each carries: the pass that
/// closes many windows of two streams dates each at its window's last
/// instant, as the same windows closed one by one date them.
#[tokio::test]
async fn one_pass_dates_each_result_at_its_last_instant() {
    let src = format!("{AB}{TWO_HELD}");
    let input = held_input();
    let one_by_one = run_sync(&src, &stepped(&input), Feed::Each);
    let run = run_sync(&src, &input, Feed::Each);
    let times = |run: &Run| -> Vec<i64> {
        let mut times: Vec<i64> = run
            .out
            .iter()
            .map(|e| (e.timestamp - at(0)).num_nanoseconds().unwrap())
            .collect();
        times.sort_unstable();
        times
    };
    assert_eq!(times(&run), times(&one_by_one));
    assert!(times(&run)
        .iter()
        .all(|t| (t + 1) % Duration::seconds(5).num_nanoseconds().unwrap() == 0));
}

/// An absence of the results of a window per user after each event of
/// `A`, which those results hold back, and a window below it.
const BEHIND_ITS_CLOCK: &str = "stream S = A
    .select(u: u, g: g)
    .emit(u: u, g: g)

stream X = A
    .partition_by(u)
    .window(4m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

pattern Gap =
    S as s
    -> NOT X where u == s.u
    within 5m

stream Q = Gap
    .emit(u: s.u)

stream W = Q
    .window(30s)
    .aggregate(c: count())
    .emit(c: c)
";

/// An event behind the pattern's own clock, which the results of `X` have
/// taken past 900 s, starts a wait that ends at 600 s: the pass after it
/// completes the wait at its end, its match dated at 600 s. The window
/// below, whose clock an earlier pass took past 600 s, takes the match as
/// late, as `X` takes the event that started it, on every path.
#[tokio::test]
async fn a_wait_an_event_behind_the_patterns_clock_starts_completes_in_the_pass_after_it() {
    let src = format!("{AB}{BEHIND_ITS_CLOCK}");
    let input = vec![
        ev("A", "a", "k", 0),
        ev("A", "b", "k", 250),
        ev("A", "c", "k", 700),
        ev("A", "d", "k", 1000),
        ev("A", "e", "k", 300),
        ev("A", "f", "k", 1300),
    ];
    let types = ["Q", "W", "X"];
    let one_by_one = run_sync(&src, &input, Feed::Each);
    // The pass after the event at 300 s.
    let pass = &one_by_one.out[one_by_one.marks[3]..one_by_one.marks[4]];
    assert_eq!(
        of(pass, &types),
        ["Q@600000000000 u=\"e\""],
        "{:?}",
        one_by_one.of(&types)
    );
    // `X` takes the event at 300 s as late, and `W` the match.
    assert_eq!(one_by_one.late, 2, "{:?}", one_by_one.of(&types));
    assert!(one_by_one.of(&["W"]).is_empty());
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        assert_eq!(run.of(&types), one_by_one.of(&types), "sync {feed:?}");
        assert_eq!(run.late, 2, "sync {feed:?}");
        let run = run_async(&src, &input, feed).await;
        assert_eq!(run.of(&types), one_by_one.of(&types), "async {feed:?}");
        assert_eq!(run.late, 2, "async {feed:?}");
    }
}

/// A window over `A` for user `b`, held back ten minutes, whose results
/// start a wait for a session of user `c` in the same group; a window over
/// the matches, and a join below both windows.
const HELD_BY_AN_ABSENCE: &str = "event T1:
    g: str
    n: int

stream U1 = A
    .watermark(out_of_order: 10m)
    .where(u == \"b\")
    .window(2m)
    .aggregate(g: last(g), n: count())
    .emit as T1(g: g, n: n)

stream U2 = A
    .where(u == \"c\")
    .window(session: 30s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G0 =
    T1 as x
    -> NOT U2 where g == x.g
    within 40s

stream Q0 = G0
    .emit(g: x.g, n: x.n)

stream QW = Q0
    .window(2m)
    .aggregate(g: last(g), c: count())
    .emit(g: g, c: c)

stream J = join(T1, QW)
    .on(T1.g == QW.g)
    .window(5s)
    .emit(g: T1.g, n: T1.n, c: QW.c)
";

/// The sessions of `U2` take the pattern's own clock to 630 s; then one
/// event half an hour on closes both windows of `U1`. Each result starts a
/// wait behind that clock, which ends 40 s on: the pass completes it there,
/// and the window below takes its match and closes before the next window
/// of `U1`. The join below both windows takes their results in time order
/// and drops none as late, one event at a time and in one batch.
#[tokio::test]
async fn a_join_below_a_window_that_an_absence_holds_back_takes_the_pass_in_time_order() {
    let src = format!("{AB}{HELD_BY_AN_ABSENCE}");
    let input = vec![
        ev("A", "c", "k", 0),
        ev("A", "b", "k", 10),
        ev("A", "c", "k", 100),
        ev("A", "b", "k", 200),
        ev("A", "c", "k", 600),
        // No stream reads these: the first closes the last session of
        // `U2`, the second moves the clock of `A` half an hour on.
        ev("A", "z", "k", 700),
        ev("A", "z", "k", 1800),
    ];
    let types = ["T1", "Q0", "QW", "J"];
    for feed in FEEDS {
        let run = run_async(&src, &input, feed).await;
        let pass: Vec<Event> = in_time_order(run.last_call(), &types);
        let shown = of(run.last_call(), &types);
        assert_eq!(of(&pass, &["T1"]).len(), 2, "{feed:?}: {shown:?}");
        assert_eq!(of(&pass, &["QW"]).len(), 2, "{feed:?}: {shown:?}");
        assert_eq!(of(&pass, &types), shown, "{feed:?}");
        assert_eq!(run.late, 0, "{feed:?}: {shown:?}");
    }
}

/// A window over `B` held back ten minutes, whose results start a wait for
/// `Y`, over `A`, in the same group, and a window over the matches.
const WAITS_BELOW_B: &str = "event XE:
    g: str
    n: int

stream X = B
    .watermark(out_of_order: 10m)
    .where(u == \"a\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit as XE(g: g, n: n)

stream Y = A
    .where(u == \"c\")
    .emit(g: g)

pattern G =
    XE as x
    -> NOT Y where g == x.g
    within 40s

stream Q = G
    .emit(g: x.g, n: x.n)

stream QW = Q
    .window(2m)
    .aggregate(c: count(), s: sum(n))
    .emit(c: c, s: s)
";

/// What the window below the waits counts: the matches it took.
fn counted(run: &Run) -> i64 {
    run.out
        .iter()
        .filter(|e| e.event_type.as_ref() == "QW")
        .filter_map(|e| e.data.get("c").and_then(|c| c.as_int()))
        .sum()
}

/// The events of `Y` take the pattern's own clock to 500 s while `B` goes
/// quiet; then the end of the input, or an event of `B` half an hour on,
/// closes both windows of `X`. Their results start waits behind the
/// pattern's clock, which end at 100 s and 170 s: the pass completes each
/// at its end, and the window below takes both matches before it closes
/// the window they fall in, on both engines, one event at a time and in
/// one batch.
#[tokio::test]
async fn the_waits_a_pass_starts_behind_the_patterns_clock_reach_the_window_below_in_time() {
    let src = format!("{AB}{WAITS_BELOW_B}");
    let mut input = vec![ev("B", "a", "k", 0), ev("B", "a", "k", 70)];
    input.extend((2..=5).map(|i| ev("A", "c", "m", i * 100)));
    // No stream reads it: the clock of `A` goes half an hour on.
    input.push(ev("A", "z", "k", 1800));
    let mut on_an_event = input.clone();
    on_an_event.push(ev("B", "z", "k", 1800));
    on_an_event.push(ev("A", "z", "k", 1801));
    let types = ["XE", "Q", "QW"];
    for (closed_by, input) in [("the end", input), ("an event", on_an_event)] {
        for feed in FEEDS {
            for (engine, run) in [
                ("sync", run_sync(&src, &input, feed)),
                ("async", run_async(&src, &input, feed).await),
            ] {
                let shown = run.of(&types);
                let what = format!("{closed_by}, {engine} {feed:?}: {shown:?}");
                assert_eq!(of(&run.out, &["Q"]).len(), 2, "{what}");
                assert_eq!((counted(&run), run.late), (2, 0), "{what}");
                assert_eq!(
                    of(&in_time_order(&run.out, &types), &types),
                    shown,
                    "{what}"
                );
            }
        }
    }
}

/// [`WAITS_BELOW_B`] over `A` alone.
fn waits_below_a() -> String {
    format!("{AB}{WAITS_BELOW_B}").replace("stream X = B", "stream X = A")
}

/// The end of the input completes every wait whose end the clocks have
/// passed: the clock of `A`, and the pattern's own, are at 500 s, and the
/// results of `X` that the end closes start waits behind them, which end
/// at 100 s and 170 s. The window below takes both matches, on both
/// engines, one event at a time and in one batch.
#[tokio::test]
async fn the_end_of_the_input_completes_the_waits_it_starts_behind_the_patterns_clock() {
    let src = waits_below_a();
    let mut input = vec![ev("A", "a", "k", 0), ev("A", "a", "k", 70)];
    input.extend((2..=5).map(|i| ev("A", "c", "m", i * 100)));
    for feed in FEEDS {
        for (engine, run) in [
            ("sync", run_sync(&src, &input, feed)),
            ("async", run_async(&src, &input, feed).await),
        ] {
            let shown = run.of(&["XE", "Q", "QW"]);
            let what = format!("{engine} {feed:?}: {shown:?}");
            assert_eq!(of(run.end(), &["Q"]).len(), 2, "{what}");
            assert_eq!((counted(&run), run.late), (2, 0), "{what}");
            assert!(in_order(run.end()), "{what}");
        }
    }
}

/// The events of `Y` take the pattern's own clock to 1,000 s, and the clock
/// of `B` moves on by events of no user: at 670 s it closes the first
/// window of `X`, whose result starts a wait behind the pattern's clock,
/// ending at 100 s; at 720 s the clocks pass that end, and the pass
/// completes the wait. A snapshot restored after any event gives what the
/// engine gives without one: the match in the same call, the rest the same.
#[test]
fn a_wait_behind_the_patterns_clock_completes_after_a_restore_as_without_one() {
    let src = format!("{AB}{WAITS_BELOW_B}");
    let mut input = vec![ev("B", "a", "k", 0), ev("B", "a", "k", 70)];
    input.extend((2..=10).map(|i| ev("A", "c", "m", i * 100)));
    input.extend([670, 720, 800, 900].map(|secs| ev("B", "z", "k", secs)));
    let whole = run_sync(&src, &input, Feed::Each);
    let calls = |run: &Run| -> Vec<Vec<String>> {
        let mut from = 0;
        run.marks
            .iter()
            .map(|&to| {
                let call = of(&run.out[from..to], &["XE", "Q", "QW"]);
                from = to;
                call
            })
            .collect()
    };
    let wanted = calls(&whole);
    let ends = wanted.len() - 1;
    assert_eq!(
        wanted[ends - 3],
        ["Q@99999999999 g=\"k\" n=1"],
        "{wanted:?}"
    );
    for cut in 1..input.len() {
        let mut engine = Engine::new_sync();
        load(&mut engine, &src);
        for e in &input[..cut] {
            engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
        }
        let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
        let mut engine = Engine::new_sync();
        load(&mut engine, &src);
        engine
            .restore_checkpoint(&deserialize(&bytes).unwrap())
            .unwrap();
        let mut got = Vec::new();
        for e in &input[cut..] {
            let out = engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
            got.push(of(&out, &["XE", "Q", "QW"]));
        }
        engine.flush_end_of_input_sync().unwrap();
        got.push(of(&engine.take_collected_outputs(), &["XE", "Q", "QW"]));
        assert_eq!(got, wanted[cut..], "restored after event {cut}");
    }
}

/// An absence after each event of `A`, which `B`, quiet, holds back.
const HELD_BY_B: &str = "pattern Held =
    A as a
    -> NOT B where u == a.u
    within 1m

stream Q = Held
    .emit(u: a.u)
";

/// Events of `A` out of order start waits that `B`, quiet after its first
/// event, holds back; the end of the input completes the five at once, and
/// gives their matches in time order, the order of their ends, whether a
/// window below takes them or not. The window counts all five, none late,
/// on both engines, one event at a time and in one batch.
#[tokio::test]
async fn the_waits_events_out_of_order_start_complete_in_time_order() {
    let alone = format!("{AB}{HELD_BY_B}");
    let below = format!(
        "{alone}\nstream QW = Q\n    .window(5m)\n    .aggregate(c: count())\n    .emit(c: c)\n"
    );
    let mut input = vec![ev("B", "z", "k", 0)];
    input.extend(
        [("a", 100), ("b", 130), ("c", 110), ("d", 160), ("e", 140)]
            .map(|(u, secs)| ev("A", u, "k", secs)),
    );
    input.push(ev("A", "z", "k", 1000));
    for (program, src) in [("alone", &alone), ("below", &below)] {
        for feed in FEEDS {
            for (engine, run) in [
                ("sync", run_sync(src, &input, feed)),
                ("async", run_async(src, &input, feed).await),
            ] {
                let matches = of(run.end(), &["Q"]);
                let what = format!("{program}, {engine} {feed:?}: {matches:?}");
                assert_eq!(matches.len(), 5, "{what}");
                assert!(in_order(run.end()), "{what}");
                assert_eq!(run.late, 0, "{what}");
                if program == "below" {
                    let counted: i64 = run
                        .out
                        .iter()
                        .filter(|e| e.event_type.as_ref() == "QW")
                        .filter_map(|e| e.data.get("c").and_then(|c| c.as_int()))
                        .sum();
                    assert_eq!(counted, 5, "{what}");
                }
            }
        }
    }
}
