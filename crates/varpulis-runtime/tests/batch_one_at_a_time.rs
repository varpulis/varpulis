//! A batch gives what its events give one at a time: every stream's
//! results, at their times and in their place among all results, and the
//! same counts, however the input is cut into batches, on the synchronous
//! engine and on the asynchronous one, and around a snapshot restored
//! between two batches.
//!
//! The programs are generated from parts: a stream `S` over `A` in one of
//! several shapes, and streams below it that read what it gives, some of
//! which read `B` too: windows, sessions, patterns, an absence, a merge and
//! a join; and a join, a sequence and an absence below `S` and a second
//! windowed stream over `A`, whose windows one pass closes with those of
//! `S`. The inputs come in time order, out of order, and with events later
//! than any window takes, and their clocks jump: one event, or the end of
//! the input, closes many windows of several streams. Some feed the type
//! `S` gives from outside.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, EvalBudget, Event, LossCounters};

/// A time on the hour, so that windows of a minute, five and ten start on
/// whole numbers of seconds from it.
const BASE: i64 = 1_600_002_000;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(BASE + secs, 0).unwrap()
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

/// An event of the type `S` gives, from outside.
fn outside(event_type: &str, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("u", "x")
        .with_field("n", 100)
        .with_field("v", 0)
}

/// A generator with a fixed seed (xorshift64*): the same programs, inputs
/// and cuts on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + (self.next() % (high - low + 1) as u64) as i64
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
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

";

/// The stream above, `S`, over `A`, each shape giving `u`, `n` and `v`;
/// whether it has a time window, which `.allowed_lateness()` needs. Among
/// them, each operator that makes events from those it takes, which the
/// windows below judge by their times.
const ABOVE: &[(&str, &str, bool)] = &[
    (
        "tumbling",
        "stream S = A{LATE}
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "sliding",
        "stream S = A{LATE}
    .window(2m, sliding: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "session",
        "stream S = A{LATE}
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "tumbling per user",
        "stream S = A{LATE}
    .partition_by(u)
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "sliding per user",
        "stream S = A{LATE}
    .partition_by(u)
    .window(2m, sliding: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "session per user",
        "stream S = A{LATE}
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "held session",
        "stream S = A{LATE}
    .watermark(out_of_order: 2m)
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        true,
    ),
    (
        "events go on",
        "stream S = A{LATE}
    .window(1m)
    {EMIT}(u: u, n: 1, v: v)
",
        true,
    ),
    (
        "count",
        "stream S = A
    .window(3)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "count goes on",
        "stream S = A
    .window(3)
    {EMIT}(u: u, n: 1, v: v)
",
        false,
    ),
    (
        "count thinned",
        "stream S = A
    .window(3)
    .where(v > 1)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "sliding count thinned",
        "stream S = A
    .window(3, sliding: 1)
    .where(v > 1)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "count per user thinned",
        "stream S = A
    .partition_by(u)
    .window(3)
    .where(v > 1)
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "aggregate",
        "stream S = A
    .aggregate(u: last(u), n: count(), v: sum(v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "held filter",
        "stream S = A
    .watermark(out_of_order: 2m)
    .where(v >= 0)
    {EMIT}(u: u, n: v, v: v)
",
        false,
    ),
    (
        "select",
        "stream S = A
    .select(u: u, n: v + 1, v: v)
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "process",
        "fn tag(u: str, v: int):
    emit Tagged(u: u, n: v * 2, v: v)

stream S = A
    .process(tag(u, v))
    {EMIT}(u: u, n: n, v: v)
",
        false,
    ),
    (
        "enrich",
        "connector Api = http(url: \"not a url\")

stream S = A
    .enrich(Api, key: u, fields: [name], timeout: 1s, fallback: \"none\")
    {EMIT}(u: u, n: 1, v: v)
",
        false,
    ),
    (
        "sequence",
        "stream S = A as a
    -> A where u == a.u as b
    .within(5m)
    {EMIT}(u: b.u, n: a.v, v: b.v)
",
        false,
    ),
    (
        "forecast",
        "stream S = A as a
    -> B where u == a.u as b
    .within(5m)
    .forecast(confidence: 0.0, horizon: 1h, warmup: 1)
    {EMIT}(u: u, n: 1, v: 0)
",
        false,
    ),
    (
        "filter",
        "stream S = A
    .where(v > 0)
    {EMIT}(u: u, n: v, v: v)
",
        false,
    ),
    (
        "absence",
        "pattern Lone =
    A as a
    -> NOT B where u == a.u
    within 1m

stream S = Lone
    {EMIT}(u: a.u, n: 1, v: a.v)
",
        false,
    ),
];

/// The streams below `S`, each reading what it gives (`{T}`): windows, a
/// session, a window per user, a window held back a minute, patterns and
/// an absence that read `B` too, a merge with `B`, a join with `B`, which
/// the synchronous engine does not run, and a window below `W`; a join, a
/// sequence and an absence below `S` and a second windowed stream over `A`
/// (`J2`, `P2`, `Q2`).
const BELOW: [(&str, &str); 13] = [
    (
        "W",
        "stream W = {T}{LATE2}
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ),
    (
        "Z",
        "stream Z = {T}
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ),
    (
        "PW",
        "stream PW = {T}
    .partition_by(u)
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ),
    (
        "K",
        "stream K = {T}
    .watermark(out_of_order: 1m)
    .window(2m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ),
    (
        "P",
        "stream P = {T} as s
    -> B as b
    .within(10m)
    .emit(s: s.u, b: b.u)
",
    ),
    (
        "R",
        "stream R = B as b
    -> {T} as s
    .within(10m)
    .emit(b: b.u, s: s.u)
",
    ),
    (
        "Q",
        "pattern Gap =
    {T} as s
    -> NOT B where u == s.u
    within 5m

stream Q = Gap
    .emit(u: s.u, n: s.n)
",
    ),
    (
        "M",
        "stream M = merge({T}, B)
    .window(5m)
    .aggregate(c: count())
    .emit(c: c)
",
    ),
    (
        "J",
        "stream BX = B

stream J = join({T}, BX)
    .on({T}.u == BX.u)
    .window(10m)
    .emit(u: {T}.u, n: {T}.n, w: BX.w)
",
    ),
    (
        "V",
        "stream V = W
    .window(10m)
    .aggregate(k: count(), c: sum(c))
    .emit(k: k, c: c)
",
    ),
    (
        "J2",
        "stream X2 = A
    .where(v > 0)
    .window(3m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

stream J2 = join({T}, X2)
    .on({T}.u == X2.u)
    .window(10m)
    .emit(u: {T}.u, n: {T}.n, m: X2.n)
",
    ),
    (
        "P2",
        "stream X3 = A
    .window(2m, sliding: 1m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

stream P2 = {T} as s
    -> X3 as x
    .within(10m)
    .emit(s: s.u, x: x.n)
",
    ),
    (
        "Q2",
        "stream X4 = A
    .partition_by(u)
    .window(4m)
    .aggregate(u: last(u), n: count())
    .emit(u: u, n: n)

pattern Gap2 =
    {T} as s
    -> NOT X4 where u == s.u
    within 5m

stream Q2 = Gap2
    .emit(u: s.u, n: s.n)
",
    ),
];

/// The streams below `S` and a second windowed stream (see [`BELOW`]).
const BELOW_TWO: [&str; 3] = ["J2", "P2", "Q2"];

/// The streams below that close on the clock, which E017 refuses below a
/// count window whose events go on (see [`GOES_ON`]).
const ON_THE_CLOCK: [&str; 8] = ["W", "Z", "PW", "K", "Q", "M", "V", "Q2"];

/// The shapes above that are count windows whose events go on.
const GOES_ON: [&str; 1] = ["count goes on"];

/// A generated program and what was chosen for it.
struct Program {
    src: String,
    about: String,
    /// It gives `Alert` with `.emit as`, which may come from outside too.
    emit_as: bool,
    /// It has a join, which only the asynchronous engine runs.
    join: bool,
    /// The names of the streams below `S` it has (see [`BELOW`]).
    below: Vec<&'static str>,
}

/// A program over the shape `ABOVE[shape]`, the rest drawn.
fn program(rng: &mut Rng, shape: usize) -> Program {
    let (shape, above, timed) = ABOVE[shape % ABOVE.len()];
    let emit_as = rng.chance(50);
    let late = timed && rng.chance(30);
    let side = late && rng.chance(50);
    let mut below: Vec<usize> = Vec::new();
    while below.len() < 3 {
        let pick = rng.below(BELOW.len());
        if !below.contains(&pick) {
            below.push(pick);
        }
    }
    let names: Vec<&str> = below.iter().map(|&i| BELOW[i].0).collect();
    if names.contains(&"V") && !names.contains(&"W") {
        below.push(0);
    }
    below.sort_unstable();
    let mut names: Vec<&'static str> = below.iter().map(|&i| BELOW[i].0).collect();
    // A stream that reads `S` by its name refuses `.allowed_lateness()`
    // (E024); one that reads the type of an `.emit as` takes it.
    let mut late_below = emit_as && names.contains(&"W") && rng.chance(40);
    if GOES_ON.contains(&shape) {
        // Below a count window whose events go on, each stream drawn that
        // closes on the clock gives its place to the first one not drawn
        // that takes its events in the order they arrive. This comes after
        // the program's last draw, so every case draws the numbers it draws
        // without it, and differs only in these streams.
        for i in 0..below.len() {
            if ON_THE_CLOCK.contains(&BELOW[below[i]].0) {
                below[i] = (0..BELOW.len())
                    .find(|j| !ON_THE_CLOCK.contains(&BELOW[*j].0) && !below.contains(j))
                    .expect("five streams below take their events in the order they arrive");
            }
        }
        below.sort_unstable();
        names = below.iter().map(|&i| BELOW[i].0).collect();
        late_below &= names.contains(&"W");
    }
    let (t, emit) = if emit_as {
        ("Alert", ".emit as Alert")
    } else {
        ("S", ".emit")
    };
    let mut src = format!(
        "{}{EVENTS}{}",
        if side { SIDE } else { "" },
        above
            .replace(
                "{LATE}",
                if late {
                    "\n    .allowed_lateness(1m)"
                } else {
                    ""
                }
            )
            .replace("{EMIT}", emit)
    );
    for &i in &below {
        src.push('\n');
        src.push_str(
            &BELOW[i]
                .1
                .replace(
                    "{LATE2}",
                    if late_below {
                        "\n    .allowed_lateness(2m)"
                    } else {
                        ""
                    },
                )
                .replace("{T}", t),
        );
    }
    Program {
        about: format!(
            "{shape}{}{}{}, below {names:?}{}",
            if emit_as { ", .emit as" } else { "" },
            if late { ", S late 1m" } else { "" },
            if side { " to a side output" } else { "" },
            if late_below { ", W late 2m" } else { "" },
        ),
        src,
        emit_as,
        join: names.contains(&"J") || names.contains(&"J2"),
        below: names,
    }
}

/// How an input comes.
#[derive(Clone, Copy, Debug)]
enum Arrival {
    InOrder,
    OutOfOrder,
    Late,
}

/// Users' events of `A` and `B`, minutes to tens of minutes apart, as
/// `order` says; with `alerts`, a few events of `Alert` from outside. Half
/// the inputs start with one to three events of `B`, before `A` has a
/// clock.
fn input(rng: &mut Rng, order: Arrival, alerts: bool) -> Vec<Event> {
    let users = ["a", "b", "c"];
    let mut t: i64 = 0;
    let mut events = Vec::new();
    let lead = if rng.chance(50) { rng.range(1, 3) } else { 0 };
    for i in 0..28 {
        t += match rng.below(10) {
            0..=5 => rng.range(5, 40),
            6..=8 => rng.range(41, 200),
            _ => rng.range(300, 1500),
        };
        let mut secs = t;
        match order {
            Arrival::InOrder => {}
            Arrival::OutOfOrder => {
                if i > 0 && rng.chance(25) {
                    secs = (t - rng.range(5, 150)).max(0);
                }
            }
            Arrival::Late => {
                if i > 0 && rng.chance(12) {
                    secs = (t - rng.range(400, 2000)).max(0);
                }
            }
        }
        let u = users[rng.below(users.len())];
        if alerts && rng.chance(8) {
            events.push(outside("Alert", (secs - rng.range(0, 30)).max(0)));
        }
        if i >= lead && rng.chance(65) {
            events.push(a(u, secs, rng.range(0, 4)));
        } else {
            events.push(b(u, secs, rng.range(0, 20)));
        }
    }
    events
}

/// What a run gives: each result whole, its type, its time and every
/// field, in the order given; what it counted as lost; the results it
/// counted as emitted.
type Gives = (Vec<String>, LossCounters, u64);

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let nanos = (e.timestamp - at(0)).num_nanoseconds().unwrap_or(i64::MAX);
    format!("{}@{nanos} {}", e.event_type, fields.join(" "))
}

/// How a run cuts its input into batches.
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// Batches of this many events.
    Of(usize),
    /// One batch.
    All,
    /// The first event alone, then the rest in one batch.
    AfterFirst,
    /// Batches of one to eight events, drawn with this seed.
    Random(u64),
}

/// The sizes of the batches `cut` makes of `len` events.
fn sizes(len: usize, cut: Cut) -> Vec<usize> {
    let mut out = Vec::new();
    let mut left = len;
    let mut rng = match cut {
        Cut::Random(seed) => Some(Rng(seed)),
        _ => None,
    };
    while left > 0 {
        let size = match cut {
            Cut::Of(size) => size,
            Cut::All => left,
            Cut::AfterFirst if out.is_empty() => 1,
            Cut::AfterFirst => left,
            Cut::Random(_) => rng.as_mut().map_or(1, |rng| 1 + rng.below(8)),
        }
        .min(left);
        out.push(size);
        left -= size;
    }
    out
}

/// An engine of the asynchronous runtime, fed how.
#[derive(Clone, Copy, Debug)]
enum Feed {
    /// `process`, one event at a time.
    Each,
    /// `process_batch`, cut so.
    Batch(Cut),
    /// `process_batch_shared`, cut so.
    Shared(Cut),
}

/// The first line of a program whose `S` sends what its lateness drops to
/// a side output, `LateA`, which the engine's API sets.
const SIDE: &str = "# S sends what comes too late to LateA\n";

/// The first line of a program each of whose input events may hold
/// [`HELD`] bytes of the events it gives, which the engine's API sets.
const SMALL_BUDGET: &str = "# each input event holds few bytes\n";

/// What an input event may hold under [`SMALL_BUDGET`]: what [`EMITS`]
/// gives for it, and less than a copy of that besides.
const HELD: u64 = 1_300;

fn load(engine: &mut Engine, src: &str) {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
    engine
        .load(&program)
        .unwrap_or_else(|e| panic!("{e}\n{src}"));
    if src.starts_with(SIDE) {
        engine.set_late_data_side_output("S", "LateA");
    }
    if src.starts_with(SMALL_BUDGET) {
        engine.set_event_budget(EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), HELD));
    }
}

fn load_sync(src: &str) -> Engine {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    engine
}

fn load_async(src: &str) -> (Engine, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(1 << 14);
    let mut engine = Engine::new(tx);
    load(&mut engine, src);
    (engine, rx)
}

fn drain(rx: &mut mpsc::Receiver<Event>, out: &mut Vec<Event>) {
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
}

/// Feed `events` to a synchronous engine in batches of `sizes`.
fn feed_sync(engine: &mut Engine, events: &[Event], sizes: &[usize], out: &mut Vec<Event>) {
    let mut rest = events;
    for &size in sizes {
        let (batch, after) = rest.split_at(size);
        out.extend(engine.process_batch_sync_collect(batch.to_vec()).unwrap());
        rest = after;
    }
}

/// Feed `events` to an asynchronous engine as `feed` says.
async fn feed_async(
    engine: &mut Engine,
    rx: &mut mpsc::Receiver<Event>,
    events: &[Event],
    feed: Feed,
    out: &mut Vec<Event>,
) {
    match feed {
        Feed::Each => {
            for event in events {
                engine.process(event.clone()).await.unwrap();
                drain(rx, out);
            }
        }
        Feed::Batch(cut) => {
            let mut rest = events;
            for size in sizes(events.len(), cut) {
                let (batch, after) = rest.split_at(size);
                engine.process_batch(batch.to_vec()).await.unwrap();
                drain(rx, out);
                rest = after;
            }
        }
        Feed::Shared(cut) => {
            let mut rest = events;
            for size in sizes(events.len(), cut) {
                let (batch, after) = rest.split_at(size);
                let shared = batch.iter().cloned().map(Arc::new).collect();
                engine.process_batch_shared(shared).await.unwrap();
                drain(rx, out);
                rest = after;
            }
        }
    }
}

/// `src` over `input` on the synchronous engine, cut so, then the end.
fn run_sync(src: &str, input: &[Event], cut: Cut) -> Gives {
    let mut engine = load_sync(src);
    let mut out = Vec::new();
    feed_sync(&mut engine, input, &sizes(input.len(), cut), &mut out);
    engine.flush_end_of_input_sync().unwrap();
    out.extend(engine.take_collected_outputs());
    (
        out.iter().map(shown).collect(),
        engine.loss_counters(),
        engine.metrics().output_events_emitted,
    )
}

/// `src` over `input` on the asynchronous engine, fed so, then the end.
async fn run_async(src: &str, input: &[Event], feed: Feed) -> Gives {
    let (mut engine, mut rx) = load_async(src);
    let mut out = Vec::new();
    feed_async(&mut engine, &mut rx, input, feed, &mut out).await;
    engine.flush_end_of_input().await.unwrap();
    drain(&mut rx, &mut out);
    (
        out.iter().map(shown).collect(),
        engine.loss_counters(),
        engine.metrics().output_events_emitted,
    )
}

/// Where `got` first parts from `expected`, for a failure's message.
fn first_difference(got: &Gives, expected: &Gives) -> String {
    let at = got
        .0
        .iter()
        .zip(&expected.0)
        .position(|(g, e)| g != e)
        .unwrap_or_else(|| got.0.len().min(expected.0.len()));
    format!(
        "result {at}: got {:?}, one at a time {:?} ({} against {} results); \
         losses {:?} against {:?}; emitted {} against {}",
        got.0.get(at),
        expected.0.get(at),
        got.0.len(),
        expected.0.len(),
        got.1,
        expected.1,
        got.2,
        expected.2,
    )
}

/// The cuts each path runs, besides one event at a time.
fn cuts(seed: u64) -> [Cut; 5] {
    [
        Cut::Of(2),
        Cut::Of(3),
        Cut::Of(7),
        Cut::All,
        Cut::Random(seed),
    ]
}

/// Over generated programs and inputs, every cut of the input into batches
/// gives what one event at a time gives, on the synchronous engine and on
/// the asynchronous one, batches of input events and of shared ones: every
/// stream's results, at their times and in their order among all results,
/// the losses and the emitted count. Some events come late, so the
/// comparison covers what lateness drops. Each shape above gives results,
/// which reach the streams below.
#[tokio::test]
async fn every_cut_of_the_input_gives_what_one_event_at_a_time_gives() {
    let mut rng = Rng(0x5EED_0B47_C4E5);
    let mut failures = Vec::new();
    let (mut runs, mut late, mut results) = (0u64, 0u64, 0usize);
    // The results of `S` each shape gave one event at a time.
    let mut made = vec![0usize; ABOVE.len()];
    let of_s = |gives: &Gives| {
        let of_s = |r: &&String| r.starts_with("S@") || r.starts_with("Alert@");
        gives.0.iter().filter(of_s).count()
    };
    // The results each stream below gave one event at a time.
    let mut gave = vec![0usize; BELOW.len()];
    for case in 0..3 * ABOVE.len() as u64 {
        let program = program(&mut rng, case as usize);
        for order in [Arrival::InOrder, Arrival::OutOfOrder, Arrival::Late] {
            let alerts = program.emit_as && rng.chance(40);
            let input = input(&mut rng, order, alerts);
            let about = format!("case {case}, {}, {order:?}, alerts {alerts}", program.about);
            if !program.join {
                let one = run_sync(&program.src, &input, Cut::Of(1));
                late += one.1.late_events;
                results += one.0.len();
                for cut in cuts(case) {
                    let got = run_sync(&program.src, &input, cut);
                    runs += 1;
                    if got != one {
                        failures.push(format!(
                            "{about}, sync {cut:?}: {}",
                            first_difference(&got, &one)
                        ));
                    }
                }
            }
            let one = run_async(&program.src, &input, Feed::Each).await;
            late += one.1.late_events;
            results += one.0.len();
            made[case as usize % ABOVE.len()] += of_s(&one);
            for (i, (name, _)) in BELOW.iter().enumerate() {
                let at = format!("{name}@");
                gave[i] += one.0.iter().filter(|r| r.starts_with(&at)).count();
            }
            let feeds = cuts(case)
                .into_iter()
                .chain([Cut::Of(1)])
                .map(Feed::Batch)
                .chain([Cut::Of(2), Cut::All, Cut::Random(case + 1)].map(Feed::Shared));
            for feed in feeds {
                let got = run_async(&program.src, &input, feed).await;
                runs += 1;
                if got != one {
                    failures.push(format!(
                        "{about}, async {feed:?}: {}",
                        first_difference(&got, &one)
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {runs} runs differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(late > 0 && results > 1000, "late {late}, results {results}");
    let idle: Vec<&str> = ABOVE
        .iter()
        .zip(&made)
        .filter(|(_, made)| **made == 0)
        .map(|((shape, ..), _)| *shape)
        .collect();
    assert!(idle.is_empty(), "shapes that gave nothing: {idle:?}");
    let quiet: Vec<&str> = BELOW
        .iter()
        .zip(&gave)
        .filter(|(_, gave)| **gave == 0)
        .map(|((name, _), _)| *name)
        .collect();
    assert!(
        quiet.is_empty(),
        "streams below that gave nothing: {quiet:?}"
    );
}

fn snapshot(engine: &Engine) -> EngineCheckpoint {
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    deserialize(&bytes).unwrap()
}

/// The first `cut` events of `input`, a snapshot; then, on an engine just
/// loaded or, `rolled_back`, on the same engine after it went on to the end
/// of the input, the snapshot restored and the rest; then the end. The
/// synchronous engine, one event at a time or, `batched`, the first events
/// in one batch and the rest in batches of three.
fn restored_sync(
    src: &str,
    input: &[Event],
    cut: usize,
    rolled_back: bool,
    batched: bool,
) -> Gives {
    let (head, tail) = input.split_at(cut);
    let (first, rest) = if batched {
        (vec![head.len()], sizes(tail.len(), Cut::Of(3)))
    } else {
        (vec![1; head.len()], vec![1; tail.len()])
    };
    let mut engine = load_sync(src);
    let mut out = Vec::new();
    feed_sync(&mut engine, head, &first, &mut out);
    let snapshot = snapshot(&engine);
    // What the engines counted, less what was counted between the snapshot
    // and its restore.
    let (mut counted, mut set_aside) = (LossCounters::default(), LossCounters::default());
    if rolled_back {
        let at_snapshot = engine.loss_counters();
        feed_sync(&mut engine, tail, &rest, &mut Vec::new());
        engine.flush_end_of_input_sync().unwrap();
        engine.take_collected_outputs();
        engine.restore_checkpoint(&snapshot).unwrap();
        set_aside = engine
            .loss_counters()
            .zip_with(at_snapshot, u64::saturating_sub);
    } else {
        counted = engine.loss_counters();
        engine = load_sync(src);
        engine.restore_checkpoint(&snapshot).unwrap();
    }
    feed_sync(&mut engine, tail, &rest, &mut out);
    engine.flush_end_of_input_sync().unwrap();
    out.extend(engine.take_collected_outputs());
    let losses = counted
        .zip_with(engine.loss_counters(), u64::saturating_add)
        .zip_with(set_aside, u64::saturating_sub);
    (
        out.iter().map(shown).collect(),
        losses,
        engine.metrics().output_events_emitted,
    )
}

/// [`restored_sync`] on the asynchronous engine.
async fn restored_async(
    src: &str,
    input: &[Event],
    cut: usize,
    rolled_back: bool,
    batched: bool,
) -> Gives {
    let (head, tail) = input.split_at(cut);
    let (first, rest) = if batched {
        (Feed::Batch(Cut::All), Feed::Batch(Cut::Of(3)))
    } else {
        (Feed::Each, Feed::Each)
    };
    let (mut engine, mut rx) = load_async(src);
    let mut out = Vec::new();
    feed_async(&mut engine, &mut rx, head, first, &mut out).await;
    let snapshot = snapshot(&engine);
    let (mut counted, mut set_aside) = (LossCounters::default(), LossCounters::default());
    if rolled_back {
        let at_snapshot = engine.loss_counters();
        let mut gone = Vec::new();
        feed_async(&mut engine, &mut rx, tail, rest, &mut gone).await;
        engine.flush_end_of_input().await.unwrap();
        drain(&mut rx, &mut gone);
        engine.restore_checkpoint(&snapshot).unwrap();
        set_aside = engine
            .loss_counters()
            .zip_with(at_snapshot, u64::saturating_sub);
    } else {
        counted = engine.loss_counters();
        (engine, rx) = load_async(src);
        engine.restore_checkpoint(&snapshot).unwrap();
    }
    feed_async(&mut engine, &mut rx, tail, rest, &mut out).await;
    engine.flush_end_of_input().await.unwrap();
    drain(&mut rx, &mut out);
    let losses = counted
        .zip_with(engine.loss_counters(), u64::saturating_add)
        .zip_with(set_aside, u64::saturating_sub);
    (
        out.iter().map(shown).collect(),
        losses,
        engine.metrics().output_events_emitted,
    )
}

/// A snapshot taken between two batches, at every cut of the input, gives
/// once restored what the same snapshot gives fed one event at a time:
/// restored into an engine just loaded, or into the engine that went on
/// past it to the end of the input, then the rest of the input in batches.
/// What the engine gave and counted between the snapshot and its restore
/// is set aside; a snapshot holds the emitted count, not the losses, so
/// those of each engine add up.
#[tokio::test]
async fn a_snapshot_between_two_batches_gives_what_one_event_at_a_time_gives() {
    let mut rng = Rng(0x05EE_D5A9_5407);
    let mut failures = Vec::new();
    let mut runs = 0u64;
    let mut drawn = Vec::new();
    for case in 0..ABOVE.len() as u64 {
        let program = program(&mut rng, case as usize);
        drawn.extend(program.below.iter().copied());
        let order = [Arrival::InOrder, Arrival::OutOfOrder, Arrival::Late][case as usize % 3];
        let alerts = program.emit_as && rng.chance(40);
        let input = input(&mut rng, order, alerts);
        let about = format!("case {case}, {}, {order:?}, alerts {alerts}", program.about);
        for cut in 1..input.len() {
            for rolled_back in [false, true] {
                let at = format!("{about}, cut {cut}, rolled back {rolled_back}");
                if !program.join {
                    let one = restored_sync(&program.src, &input, cut, rolled_back, false);
                    let got = restored_sync(&program.src, &input, cut, rolled_back, true);
                    runs += 1;
                    if got != one {
                        failures.push(format!("{at}, sync: {}", first_difference(&got, &one)));
                    }
                }
                let one = restored_async(&program.src, &input, cut, rolled_back, false).await;
                let got = restored_async(&program.src, &input, cut, rolled_back, true).await;
                runs += 1;
                if got != one {
                    failures.push(format!("{at}, async: {}", first_difference(&got, &one)));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {runs} runs differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    // Among the programs restored, each of those with a second windowed
    // stream above.
    let missing: Vec<&str> = BELOW_TWO
        .into_iter()
        .filter(|name| !drawn.contains(name))
        .collect();
    assert!(missing.is_empty(), "not drawn: {missing:?}");
}

/// `src` one event at a time and on each batch path: one batch, batches of
/// two and three, the first event alone then the rest, on both engines, and
/// batches of shared events. What each path gives against what one event
/// at a time gives, on its engine; the synchronous engine left out when
/// `join`.
async fn every_batch_path(src: &str, input: &[Event], join: bool) -> Vec<(String, Gives, Gives)> {
    let mut out = Vec::new();
    if !join {
        let one = run_sync(src, input, Cut::Of(1));
        for cut in [Cut::Of(2), Cut::Of(3), Cut::All, Cut::AfterFirst] {
            out.push((
                format!("sync {cut:?}"),
                run_sync(src, input, cut),
                one.clone(),
            ));
        }
    }
    let one = run_async(src, input, Feed::Each).await;
    for feed in [
        Feed::Batch(Cut::All),
        Feed::Batch(Cut::Of(2)),
        Feed::Batch(Cut::Of(3)),
        Feed::Batch(Cut::AfterFirst),
        Feed::Shared(Cut::All),
        Feed::Shared(Cut::AfterFirst),
    ] {
        out.push((
            format!("async {feed:?}"),
            run_async(src, input, feed).await,
            one.clone(),
        ));
    }
    out
}

/// The paths of [`every_batch_path`] whose results or counts differ from one
/// event at a time.
fn differing(paths: &[(String, Gives, Gives)]) -> Vec<String> {
    paths
        .iter()
        .filter(|(_, got, one)| got != one)
        .map(|(path, got, one)| format!("{path}: {}", first_difference(got, one)))
        .collect()
}

/// A minute's window over `A`, giving the count and sum of each.
const MINUTES: &str = "stream S = A
    .window(1m)
    .aggregate(n: count(), v: sum(v))
    .emit(n: n, v: v)
";

/// An event stamped before another of its batch is late once that one has
/// closed its window, as one event at a time: the event at 400 s closes the
/// window to 60 s, and the event at 100 s, after it in the batch, comes for
/// a window the clock has passed by more than its length.
#[tokio::test]
async fn an_event_behind_another_of_its_batch_is_late_once_that_one_closed_its_window() {
    let src = format!("{EVENTS}{MINUTES}");
    let input = [a("a", 0, 1), a("a", 400, 2), a("a", 100, 4)];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert_eq!((got.0.len(), got.1.late_events), (2, 1), "{path}: {got:?}");
    }
}

/// An event behind the clocks is judged on the clocks the events before it
/// in its batch moved, closes or not: the event at 1,010 s closes nothing,
/// and the event at 945 s, after it, comes for a window that a clock at
/// 1,010 s has passed by more than its length. One at 1,000 s would not
/// have.
#[tokio::test]
async fn an_event_behind_the_clocks_is_judged_on_the_clock_of_every_event_before_it() {
    let src = format!("{EVENTS}{MINUTES}");
    let input = [
        a("a", 0, 1),
        a("a", 1000, 2),
        a("a", 1010, 4),
        a("a", 945, 8),
    ];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert_eq!((got.0.len(), got.1.late_events), (2, 1), "{path}: {got:?}");
    }
}

/// Three users' events in time order, minutes to an hour apart.
fn users_in_order() -> Vec<Event> {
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

/// A minute's window over `A`, giving the user, count and sum of each.
const USERS_MINUTES: &str = "stream S = A
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    .emit(u: u, n: n, v: v)
";

/// A join below a window takes its results from a batch as from events one
/// at a time: each result of `S` meets the events of `B` before it, and
/// none comes late for the join's window.
#[tokio::test]
async fn a_join_below_a_window_takes_its_results_from_a_batch() {
    let src = format!(
        "{EVENTS}{USERS_MINUTES}
stream BX = B

stream J = join(S, BX)
    .on(S.u == BX.u)
    .window(10m)
    .emit(u: S.u, n: S.n, w: BX.w)
"
    );
    let paths = every_batch_path(&src, &users_in_order(), true).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        let joined = got.0.iter().filter(|r| r.starts_with("J@")).count();
        assert_eq!((joined, got.1.late_events), (3, 0), "{path}: {got:?}");
    }
}

/// An absence below a window is ended by an event of its batch after the
/// result it waits on, as one event at a time: the events of `B` at 210 s
/// and 250 s end the waits of users `b` and `c` that `S`'s results open.
#[tokio::test]
async fn an_absence_below_a_window_is_ended_by_an_event_after_its_result_in_a_batch() {
    let src = format!(
        "{EVENTS}{USERS_MINUTES}
pattern Gap =
    S as s
    -> NOT B where u == s.u
    within 5m

stream Q = Gap
    .emit(u: s.u, n: s.n)
"
    );
    let paths = every_batch_path(&src, &users_in_order(), false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        let gaps = got.0.iter().filter(|r| r.starts_with("Q@")).count();
        assert!(gaps > 0, "{path}: {got:?}");
    }
}

/// A window per user over `A`, and an absence of its results after each
/// event of `A`, whose pattern the results of the window hold back.
const ABSENT_RESULT: &str = "stream S = A
    .select(u: u, n: v + 1, v: v)
    .emit(u: u, n: n, v: v)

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
    .emit(u: s.u, n: s.n)
";

/// An event behind the clocks can open what they have passed already: the
/// event at 300 s starts a wait that ends at 600 s, which the clock of `A`
/// has passed, and the pattern's own clock, held to the results of `X`,
/// has not. One event at a time closes it after that event; so does a
/// batch, before its next event runs.
#[tokio::test]
async fn a_wait_an_event_behind_the_clocks_starts_and_they_passed_ends_before_the_next_event() {
    let src = format!("{EVENTS}{ABSENT_RESULT}");
    let input = vec![
        a("a", 0, 1),
        a("b", 250, 1),
        a("c", 700, 1),
        a("e", 300, 1),
        a("f", 800, 1),
    ];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        let ended = got.0.iter().position(|r| r.starts_with("Q@600000000000 "));
        let next = got.0.iter().position(|r| r.starts_with("S@800000000000 "));
        assert!(ended.is_some() && ended < next, "{path}: {got:?}");
    }
}

/// The results of a batch come in the order its events give them one at a
/// time: a result of `S` reaches the windows below, and what they close
/// goes out, before the next event of the batch runs.
#[tokio::test]
async fn the_results_of_a_batch_come_in_the_order_its_events_give_them() {
    let below = [
        "stream W = S
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
        "stream Z = S
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
        "stream M = S
    .partition_by(u)
    .window(10m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
",
    ];
    for below in below {
        let src = format!("{EVENTS}{USERS_MINUTES}\n{below}");
        let paths = every_batch_path(&src, &users_in_order(), false).await;
        assert_eq!(differing(&paths), Vec::<String>::new(), "{below}");
    }
}

/// A key that a session window per user opens in a batch takes how far back
/// its events can go from the clock the events before it moved, as one
/// event at a time. User `z`'s session opens at 1,055 s with the clock at
/// 1,050 s, which takes its events back to 930 s, two gaps before: its
/// events at 1,000 s and 945 s join it, each less than a gap before the
/// earliest so far, and the one at 890 s comes too late.
#[tokio::test]
async fn a_key_a_session_window_opens_in_a_batch_takes_its_bound_from_the_events_before_it() {
    let src = format!(
        "{EVENTS}stream S = A
    .partition_by(u)
    .window(session: 1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    .emit(u: u, n: n, v: v)
"
    );
    let mut input: Vec<Event> = (0..=5).map(|i| a("x", 1000 + 10 * i, 1)).collect();
    input.extend([
        a("z", 1055, 2),
        a("z", 1000, 4),
        a("z", 945, 8),
        a("z", 890, 16),
    ]);
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        let z: Vec<&String> = got.0.iter().filter(|r| r.contains("u=\"z\"")).collect();
        assert_eq!(z.len(), 1, "{path}: {got:?}");
        assert!(
            z[0].contains("n=3") && z[0].contains("v=14"),
            "{path}: {got:?}"
        );
        assert_eq!(got.1.late_events, 1, "{path}: {got:?}");
    }
}

/// A pattern above that time completes holds back the lateness of a stream
/// below, in a batch as one event at a time. A run of `P1` due at 70 s is
/// completed by `B` at 100 s; the event of `X1` at 10 s, from outside, is
/// then more than the minute it allows behind the clock of the types
/// feeding `W`, and late, whichever events of its batch came before it.
#[tokio::test]
async fn a_pattern_above_holds_back_the_lateness_below_as_one_event_at_a_time() {
    let src = "event A:
    u: str
    v: int

event B:
    u: str
    v: int

event X1:
    u: str
    v: int

pattern P1 = A as a -> NOT B where u == a.u within 1m

stream S1 = P1
    .emit as X1(u: a.u, v: a.v)

stream W = X1
    .allowed_lateness(1m)
    .window(1m)
    .aggregate(c: count(), s: sum(v))
    .emit(c: c, s: s)
";
    let x1 = |secs: i64| {
        Event::new("X1")
            .with_timestamp(at(secs))
            .with_field("u", "x")
            .with_field("v", 100)
    };
    let bz = |secs: i64| b("z", secs, 0);
    let input = [
        bz(0),
        a("a", 10, 1),
        bz(0),
        a("b", 100, 2),
        bz(100),
        x1(10),
        a("c", 300, 3),
        bz(300),
        a("d", 600, 4),
        bz(600),
    ];
    let paths = every_batch_path(src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert_eq!(got.1.late_events, 1, "{path}: {got:?}");
    }
}

/// A second, in the nanoseconds [`shown`] gives times in.
const SECOND: i64 = 1_000_000_000;

/// A count window over `A` (`{WINDOW}`) whose events a filter thins before
/// its `.aggregate()`.
const COUNT_THINNED: &str = "stream C = A{WINDOW}
    .where(v > 5)
    .aggregate(n: count(), v: sum(v))
    .emit(n: n, v: v)
";

/// A window of ten seconds below `C`.
const BELOW_C: &str = "
stream W = C
    .window(10s)
    .aggregate(m: count(), t: sum(v))
    .emit(m: m, t: t)
";

/// A count window's result carries the time of the event that filled the
/// window, whatever events reach its `.aggregate()`: the filter keeps the
/// first event of the window alone, and the result carries the time of the
/// third, at 21 s. The window below takes it at that time, in its window
/// from 21 s, though its clock passed the first event long before. So
/// whether a pass ran after an event or not, nothing below is behind the
/// clocks: a count window, a sliding one and one per user, one event at a
/// time and on every batch path.
#[tokio::test]
async fn a_count_window_result_carries_the_time_of_the_event_that_filled_it() {
    let input = [a("x", 0, 9), a("x", 20, 1), a("x", 21, 1), a("x", 22, 1)];
    for window in [
        "\n    .window(3)",
        "\n    .window(3, sliding: 1)",
        "\n    .partition_by(u)\n    .window(3)",
    ] {
        let src = format!(
            "{EVENTS}{}{BELOW_C}",
            COUNT_THINNED.replace("{WINDOW}", window)
        );
        let paths = every_batch_path(&src, &input, false).await;
        assert_eq!(differing(&paths), Vec::<String>::new(), "{window}");
        let expected = vec![
            format!("C@{} n=1 v=9", 21 * SECOND),
            format!("W@{} m=1 t=9", 31 * SECOND - 1),
        ];
        for (path, got, _) in &paths {
            assert_eq!(got.0, expected, "{window}, {path}");
            assert_eq!(got.1.late_events, 0, "{window}, {path}");
        }
    }
}

/// A count window whose filter drops every event of the window gives
/// nothing for it; the next window gives its result at the time of the
/// event that filled it, one event at a time and on every batch path.
#[tokio::test]
async fn a_count_window_whose_filter_drops_all_its_events_gives_nothing_for_it() {
    let src = format!(
        "{EVENTS}{}",
        COUNT_THINNED.replace("{WINDOW}", "\n    .window(2)")
    );
    let input = [a("x", 0, 1), a("x", 10, 1), a("x", 20, 9), a("x", 30, 1)];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert_eq!(got.0, vec![format!("C@{} n=1 v=9", 30 * SECOND)], "{path}");
    }
}

/// `T` closes on the clock of `B`, and of `A`, which reaches it as `Alert`
/// held back on its way: by `S`'s window, whose events go on at their own
/// times up to ten seconds before `A`'s clock, or by its `.watermark()`.
const FIRST_CLOCK: &str = "{ABOVE}

stream T = merge(
    stream M1 = Alert.where(n > 0),
    stream M2 = B.where(w >= 0)
)
    .window(5s)
    .aggregate(c: count())
    .emit(c: c)
";

/// The first event of a type held back on its way to a stream starts its
/// clock below the others, even in time order, and lowers the time the
/// stream's windows close at. One event at a time, the pass after `B` at
/// 6 s has moved `T`'s windows to 6 s, and the first `A`, at 12 s, which
/// holds `T` back to 2 s, does not move them back: `B` at 0 s comes too
/// late. A batch runs the pass it left out before that first `A`, and
/// judges `B` at 0 s the same, on every batch path.
#[tokio::test]
async fn the_first_event_of_a_type_held_back_on_its_way_judges_a_batch_as_one_at_a_time() {
    let input = [b("x", 6, 1), a("x", 12, 1), b("x", 0, 1), b("x", 40, 1)];
    for above in [
        "stream S = A
    .window(10s)
    .emit as Alert(u: u, n: 1, v: v)",
        "stream S = A
    .watermark(out_of_order: 10s)
    .where(v >= 0)
    .emit as Alert(u: u, n: 1, v: v)",
    ] {
        let src = format!("{EVENTS}{}", FIRST_CLOCK.replace("{ABOVE}", above));
        let paths = every_batch_path(&src, &input, false).await;
        assert_eq!(differing(&paths), Vec::<String>::new(), "{above}");
        for (path, got, _) in &paths {
            assert_eq!(got.1.late_events, 1, "{above}, {path}: {got:?}");
        }
    }
}

/// A type that streams make, `Alert`, has a clock of its own once it comes
/// from outside, which the windows that read it wait for as well. Its
/// first event from outside lowers their clock: behind `A`'s clock, or
/// held back on its way to them, at or after the latest clock. A batch runs
/// the pass it left out before it, and judges it and the events after it
/// as one event at a time, on every batch path.
#[tokio::test]
async fn the_first_event_from_outside_of_a_type_streams_make_judges_a_batch_as_one_at_a_time() {
    let src = format!(
        "{EVENTS}stream S = A
    .window(1m)
    .aggregate(u: last(u), n: count(), v: sum(v))
    .emit as Alert(u: u, n: n, v: v)

stream W = Alert
    .window(5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
    );
    let input = [
        a("x", 0, 1),
        a("x", 100, 2),
        a("x", 130, 4),
        outside("Alert", 70),
        a("x", 200, 8),
        outside("Alert", 50),
        a("x", 700, 16),
    ];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert!(got.0.iter().any(|r| r.starts_with("W@")), "{path}: {got:?}");
    }

    // `H`'s `.watermark()` holds `Alert` back 10 s on its way to `T`, and
    // no `A` comes: the first `Alert`, at 12 s, after `B` at 6 s, holds `T`
    // back to 2 s. One event at a time, the pass after `B` at 6 s has moved
    // `T`'s windows to 6 s, and `B` at 0 s comes too late.
    let src = format!(
        "{EVENTS}stream S = A
    .where(v >= 0)
    .emit as Alert(u: u, n: 1, v: v)

stream H = Alert
    .watermark(out_of_order: 10s)
    .where(n > 0)

stream T = merge(
    stream M1 = H.where(n > 0),
    stream M2 = B.where(w >= 0)
)
    .window(5s)
    .aggregate(c: count())
    .emit(c: c)
"
    );
    let input = [
        b("x", 6, 1),
        outside("Alert", 12),
        b("x", 0, 1),
        b("x", 40, 1),
    ];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert_eq!(got.1.late_events, 1, "{path}: {got:?}");
    }
}

/// A reload comes between two batches, and the batch after it works out
/// what its passes wait for anew: the streams of the program reloaded,
/// which keep their windows, and the stream it adds below them, give what
/// they give with the reload between the same two events one at a time.
#[tokio::test]
async fn a_reload_between_two_batches_gives_what_it_gives_between_two_events() {
    let before = format!("{EVENTS}{USERS_MINUTES}");
    let after = format!(
        "{before}
stream Z = S
    .window(session: 5m)
    .aggregate(c: count(), n: sum(n))
    .emit(c: c, n: n)
"
    );
    let after = varpulis_parser::parse(&after).unwrap();
    let input = users_in_order();
    let (first, then) = input.split_at(9);
    let mut runs: Vec<Gives> = Vec::new();
    for feed in [Feed::Each, Feed::Batch(Cut::All), Feed::Shared(Cut::Of(4))] {
        let (mut engine, mut rx) = load_async(&before);
        let mut out = Vec::new();
        feed_async(&mut engine, &mut rx, first, feed, &mut out).await;
        engine.reload(&after).unwrap();
        feed_async(&mut engine, &mut rx, then, feed, &mut out).await;
        engine.flush_end_of_input().await.unwrap();
        drain(&mut rx, &mut out);
        runs.push((
            out.iter().map(shown).collect(),
            engine.loss_counters(),
            engine.metrics().output_events_emitted,
        ));
    }
    for got in &runs[1..] {
        assert_eq!(got, &runs[0], "{}", first_difference(got, &runs[0]));
    }
    assert!(
        runs[0].0.iter().any(|r| r.starts_with("Z@")),
        "{:?}",
        runs[0]
    );
}

/// A pattern above that time completes holds the windows below back to
/// its earliest deadline, held back further by a window whose events go on
/// between them. A run that an event of a batch starts, at or after the
/// clocks, does not take that below where it was: the windows below judge
/// the events after it as one event at a time, those behind the clocks
/// too.
#[tokio::test]
async fn a_run_a_batch_starts_above_holds_the_windows_below_as_one_event_at_a_time() {
    let src = "event A:
    u: str
    v: int

event B:
    u: str
    w: int

event X1:
    u: str
    v: int

event Y:
    u: str
    v: int

pattern P1 = A as a -> NOT B where u == a.u within 1m

stream S1 = P1
    .emit as X1(u: a.u, v: a.v)

stream G = X1
    .window(5m)
    .emit as Y(u: u, v: v)

stream W = merge(
    stream Y1 = Y.where(v >= 0),
    stream B1 = B.where(w >= 0)
)
    .window(2m)
    .aggregate(c: count())
    .emit(c: c)
";
    let input = [
        b("z", 0, 1),
        a("a", 10, 1),
        b("z", 50, 1),
        a("b", 100, 2),
        b("b", 130, 1),
        b("z", 60, 1),
        a("c", 300, 3),
        b("z", 240, 1),
        a("d", 600, 4),
        b("z", 420, 1),
        b("z", 900, 1),
    ];
    let paths = every_batch_path(src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, _) in &paths {
        assert!(got.0.iter().any(|r| r.starts_with("W@")), "{path}: {got:?}");
    }
}

/// A watermark a host gives comes in a call of its own, which ends with a
/// pass, as a batch does: given between two batches, it closes what it
/// closes between the same two events one at a time, and starts `B`'s
/// clock below `A`'s, held back on its way, with no pass left out before
/// it.
#[tokio::test]
async fn a_watermark_a_host_gives_between_two_batches_closes_as_between_two_events() {
    let src = format!(
        "{EVENTS}{}",
        FIRST_CLOCK.replace(
            "{ABOVE}",
            "stream S = A
    .window(10s)
    .emit as Alert(u: u, n: 1, v: v)"
        )
    );
    let first = [a("x", 25, 1), a("x", 30, 1), a("x", 32, 1)];
    let then = [b("x", 4, 1), b("x", 21, 1), a("x", 60, 1), b("x", 61, 1)];
    let watermark = (BASE + 5) * 1000;
    let mut runs: Vec<Gives> = Vec::new();
    for batched in [false, true] {
        let (mut engine, mut rx) = load_async(&src);
        let mut out = Vec::new();
        let feed = if batched {
            Feed::Batch(Cut::All)
        } else {
            Feed::Each
        };
        feed_async(&mut engine, &mut rx, &first, feed, &mut out).await;
        engine
            .advance_external_watermark("B", watermark)
            .await
            .unwrap();
        feed_async(&mut engine, &mut rx, &then, feed, &mut out).await;
        engine.flush_end_of_input().await.unwrap();
        drain(&mut rx, &mut out);
        runs.push((
            out.iter().map(shown).collect(),
            engine.loss_counters(),
            engine.metrics().output_events_emitted,
        ));
    }
    assert_eq!(runs[1], runs[0], "{}", first_difference(&runs[1], &runs[0]));
    assert!(
        runs[0].0.iter().any(|r| r.starts_with("T@")),
        "{:?}",
        runs[0]
    );
}

/// With an idle grace, the wall clock moves the clock of a type gone quiet
/// between two events of a batch, as between two events one at a time: a
/// pass follows every event. `B` has been quiet past the grace when the
/// batch comes, so the pass after its first event moves `B`'s clock on,
/// which closes `T`'s first window: its result comes before what the next
/// event gives, on every path.
#[tokio::test]
async fn with_an_idle_grace_a_pass_follows_every_event_of_a_batch() {
    let src = format!(
        "{EVENTS}stream E = A
    .where(v >= 0)
    .emit(v: v)

stream T = merge(
    stream M1 = A.where(v >= 0),
    stream M2 = B.where(w >= 0)
)
    .window(400ms)
    .aggregate(c: count())
    .emit(c: c)
"
    );
    let ms = |ms: i64| at(0) + chrono::Duration::milliseconds(ms);
    let first = [
        Event::new("A")
            .with_timestamp(ms(100_000))
            .with_field("u", "x")
            .with_field("v", 1),
        Event::new("B")
            .with_timestamp(ms(100_000))
            .with_field("u", "x")
            .with_field("w", 1),
    ];
    let then: Vec<Event> = [100_600, 100_700]
        .into_iter()
        .map(|when| {
            Event::new("A")
                .with_timestamp(ms(when))
                .with_field("u", "x")
                .with_field("v", 2)
        })
        .collect();
    let grace = std::time::Duration::from_secs(1);
    let mut sync: Vec<(Engine, usize)> = Vec::new();
    for size in [1, 2] {
        let mut engine = load_sync(&src);
        for event in &first {
            engine
                .process_batch_sync_collect(vec![event.clone()])
                .unwrap();
        }
        engine.set_idle_grace(Some(grace));
        sync.push((engine, size));
    }
    let mut asynchronous = Vec::new();
    for feed in [Feed::Each, Feed::Batch(Cut::All), Feed::Shared(Cut::All)] {
        let (mut engine, mut rx) = load_async(&src);
        let mut out = Vec::new();
        feed_async(&mut engine, &mut rx, &first, Feed::Each, &mut out).await;
        engine.set_idle_grace(Some(grace));
        asynchronous.push((engine, rx, feed));
    }
    // Every engine has been quiet past the grace when its batch comes.
    std::thread::sleep(grace + grace / 2);
    let mut runs: Vec<(String, Vec<String>)> = Vec::new();
    for (mut engine, size) in sync {
        let mut out = Vec::new();
        for batch in then.chunks(size) {
            out.extend(engine.process_batch_sync_collect(batch.to_vec()).unwrap());
        }
        runs.push((
            format!("sync, batches of {size}"),
            out.iter().map(shown).collect(),
        ));
    }
    for (mut engine, mut rx, feed) in asynchronous {
        let mut out = Vec::new();
        feed_async(&mut engine, &mut rx, &then, feed, &mut out).await;
        runs.push((format!("{feed:?}"), out.iter().map(shown).collect()));
    }
    let expected = vec![
        format!("E@{} v=2", 100_600_000_000i64),
        format!("T@{} c=2", 100_400_000_000i64 - 1),
        format!("E@{} v=2", 100_700_000_000i64),
    ];
    for (path, got) in &runs {
        assert_eq!(got, &expected, "{path}");
    }
}

/// A stream that gives each event it takes with a string of 40 characters.
const EMITS: &str = "stream S = A
    .emit(u: u, v: v, w: \"0123456789012345678901234567890123456789\")
";

/// What the streams emit for an event goes out once they have all run,
/// moved, one event at a time as in a batch: the output takes no copy of
/// it. So an input event that may hold what it gives, and less than a copy
/// of that besides, gives every result on every path.
#[tokio::test]
async fn under_a_byte_budget_one_event_at_a_time_gives_what_a_batch_gives() {
    let src = format!("{SMALL_BUDGET}{EVENTS}{EMITS}");
    let input = [a("x", 0, 0), a("x", 1, 1), a("x", 2, 2)];
    let paths = every_batch_path(&src, &input, false).await;
    assert_eq!(differing(&paths), Vec::<String>::new());
    for (path, got, one) in &paths {
        assert_eq!(one.0.len(), input.len(), "{path}: {one:?}");
        assert_eq!(got.1.calls_cut, 0, "{path}: {got:?}");
    }
}
