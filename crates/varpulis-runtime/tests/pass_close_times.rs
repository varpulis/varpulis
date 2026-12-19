//! A pass of several streams closes each on the close times it has at its
//! turn.
//!
//! No clock moves in a pass: a pass reads the clocks of the types feeding
//! its streams once, as it starts, and the next pass reads them again,
//! wherever the input, the idle clock, a host's watermark or a restore has
//! taken them since. What does move in a pass is what a pattern waits for:
//! a pattern that has not read a type that holds its waits back holds them
//! all, and the first result of that type the pass gives it releases them
//! there. Once a pattern has read every such type it has until a restore
//! takes it back to before it read one. A pass holds what it gives the
//! patterns from its first close that runs something, a window's or a
//! pattern's, and a reload that brings a pattern into the streams a pass
//! closes makes the passes after it hold what they give it. A call the
//! host drops while its pass waits for room in the output channel leaves
//! the patterns holding: the next pass of several streams holds from its
//! start, with every pattern of its close order, one that a reload since
//! brought in included, gives what they hold and ends the hold.

use std::future::Future as _;
use std::task::{Context, Waker};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_002_000;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(BASE + secs, 0).unwrap()
}

/// An event of `event_type` from user `u` in group `g`, `secs` after the
/// start.
fn ev_of(event_type: &str, u: &str, g: &str, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("g", g)
}

/// An event of `event_type` from user "a" in group "k", `secs` after the
/// start.
fn ev(event_type: &str, secs: i64) -> Event {
    ev_of(event_type, "a", "k", secs)
}

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let nanos = (e.timestamp - at(0)).num_nanoseconds().unwrap_or(i64::MAX);
    format!("{}@{nanos} {}", e.event_type, fields.join(" "))
}

fn of(out: &[Event], types: &[&str]) -> Vec<String> {
    out.iter()
        .filter(|e| types.contains(&e.event_type.as_ref()))
        .map(shown)
        .collect()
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

/// How a run feeds its input.
#[derive(Clone, Copy, Debug)]
enum Feed {
    /// One event at a time.
    Each,
    /// One batch.
    Batch,
}

const FEEDS: [Feed; 2] = [Feed::Each, Feed::Batch];

/// What each call of a run gave, the end of the input last.
type Calls = Vec<Vec<Event>>;

/// `src` over `input` on the synchronous engine, then the end of the
/// input.
fn run_sync(src: &str, input: &[Event], feed: Feed) -> Calls {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    let mut calls = Vec::new();
    match feed {
        Feed::Each => {
            for e in input {
                calls.push(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
            }
        }
        Feed::Batch => calls.push(engine.process_batch_sync_collect(input.to_vec()).unwrap()),
    }
    engine.flush_end_of_input_sync().unwrap();
    calls.push(engine.take_collected_outputs());
    calls
}

/// [`run_sync`] on the asynchronous engine.
async fn run_async(src: &str, input: &[Event], feed: Feed) -> Calls {
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, src);
    let mut calls = Vec::new();
    let mut call = |rx: &mut mpsc::Receiver<Event>| {
        let mut out = Vec::new();
        drain(rx, &mut out);
        calls.push(out);
    };
    match feed {
        Feed::Each => {
            for e in input {
                engine.process(e.clone()).await.unwrap();
                call(&mut rx);
            }
        }
        Feed::Batch => {
            engine.process_batch(input.to_vec()).await.unwrap();
            call(&mut rx);
        }
    }
    engine.flush_end_of_input().await.unwrap();
    call(&mut rx);
    calls
}

/// Each call of `calls`, the results of `types` only, shown.
fn shown_calls(calls: &Calls, types: &[&str]) -> Vec<Vec<String>> {
    calls.iter().map(|call| of(call, types)).collect()
}

const A: &str = "event A:
    u: str
    g: str

";

/// Two windows over `A`, which the clock of `A` closes.
const TWO_WINDOWS: &str = "stream W10 = A
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream W30 = A
    .window(30s)
    .aggregate(n: count())
    .emit(n: n)
";

/// Every event of `A` moves its clock five seconds on and closes a window
/// of one of the two streams or of both. Each pass closes them on the
/// clock its event moved, as each stream closes alone: the same results in
/// the same calls, one event at a time and in one batch, on both engines.
#[tokio::test]
async fn each_pass_of_several_streams_closes_on_the_clock_its_event_moved() {
    let both = format!("{A}{TWO_WINDOWS}");
    let input: Vec<Event> = (0..40).map(|i| ev("A", i * 5)).collect();
    for feed in FEEDS {
        for name in ["W10", "W30"] {
            let alone = TWO_WINDOWS
                .split("\n\n")
                .find(|stream| stream.starts_with(&format!("stream {name} ")))
                .unwrap();
            let alone = format!("{A}{alone}\n");
            let wanted = shown_calls(&run_sync(&alone, &input, feed), &[name]);
            assert!(wanted.iter().map(Vec::len).sum::<usize>() > 3);
            let sync = shown_calls(&run_sync(&both, &input, feed), &[name]);
            assert_eq!(sync, wanted, "sync {feed:?} {name}");
            let run = shown_calls(&run_async(&both, &input, feed).await, &[name]);
            assert_eq!(run, wanted, "async {feed:?} {name}");
        }
    }
}

/// `G` waits 25 s after each result of `Y` for a result of `X` in its
/// group, and `X` holds those waits back until `G` has read it. Every clock
/// is held back ten minutes.
const FIRST_READ: &str = "stream X = A
    .watermark(out_of_order: 10m)
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Y = A
    .watermark(out_of_order: 10m)
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G =
    Y as y
    -> NOT X where g == y.g
    within 25s

stream Q = G
    .emit(n: y.n, g: y.g)
";

/// `A` every five seconds for two and a half minutes, then once at 2,000 s,
/// which closes every window in one pass.
fn first_read_input() -> Vec<Event> {
    let mut input: Vec<Event> = (0..30).map(|i| ev("A", 1 + i * 5)).collect();
    input.push(ev("A", 2000));
    input
}

/// What the pass of the event at 2,000 s gives first: the windows of `Y`
/// up to 61 s start waits; the first result of `X`, at 61 s, is the first
/// `G` reads, and from it on the waits whose ends the clocks have passed
/// are due. Their matches, at 36 s, 46 s and 56 s, come right after it,
/// before the windows of `Y` that close later; the waits that end after
/// 61 s end there, which that result cancels.
const RELEASED: [&str; 11] = [
    "Y@10999999999 g=\"k\" n=2",
    "Y@20999999999 g=\"k\" n=2",
    "Y@30999999999 g=\"k\" n=2",
    "Y@40999999999 g=\"k\" n=2",
    "Y@50999999999 g=\"k\" n=2",
    "Y@60999999999 g=\"k\" n=2",
    "X@60999999999 g=\"k\" n=12",
    "Q@35999999999 g=\"k\" n=2",
    "Q@45999999999 g=\"k\" n=2",
    "Q@55999999999 g=\"k\" n=2",
    "Y@70999999999 g=\"k\" n=2",
];

/// The first result of a type that holds a pattern's waits back, given in
/// the middle of a pass, releases them there: the pass works out again
/// when the pattern below it has something due, and gives the matches
/// right after that result, one event at a time and in one batch, on both
/// engines.
#[tokio::test]
async fn waits_a_first_result_releases_in_the_middle_of_a_pass_complete_right_after_it() {
    let src = format!("{A}{FIRST_READ}");
    let input = first_read_input();
    for feed in FEEDS {
        for (engine, calls) in [
            ("sync", run_sync(&src, &input, feed)),
            ("async", run_async(&src, &input, feed).await),
        ] {
            let pass = &calls[calls.len() - 2];
            let got = of(pass, &["X", "Y", "Q"]);
            assert_eq!(
                got[..RELEASED.len()],
                RELEASED,
                "{engine} {feed:?}: {got:?}"
            );
        }
    }
}

/// A snapshot taken before `G` read `X`, restored into the engine that has
/// read it since, takes `G` back to waiting for `X`: the pass of the event
/// at 2,000 s, fed again, gives what it gives with no restore, the matches
/// right after the first result of `X`; and so does the end of the input.
/// The same snapshot restored into a fresh engine gives the same.
#[test]
fn a_restore_to_before_a_pattern_read_a_type_holds_its_waits_back_again() {
    let src = format!("{A}{FIRST_READ}");
    let input = first_read_input();
    let (before, jump) = input.split_at(input.len() - 1);
    let wanted = shown_calls(&run_sync(&src, &input, Feed::Each), &["X", "Y", "Q"]);
    let wanted = &wanted[wanted.len() - 2..];
    assert_eq!(wanted[0][..RELEASED.len()], RELEASED);

    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    for e in before {
        engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
    }
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    let passed = engine.process_batch_sync_collect(jump.to_vec()).unwrap();
    assert_eq!(of(&passed, &["X", "Y", "Q"])[..RELEASED.len()], RELEASED);
    let mut fresh = Engine::new_sync();
    load(&mut fresh, &src);
    for (how, engine) in [("rolled back", &mut engine), ("fresh", &mut fresh)] {
        engine
            .restore_checkpoint(&deserialize(&bytes).unwrap())
            .unwrap();
        let mut got = vec![of(
            &engine.process_batch_sync_collect(jump.to_vec()).unwrap(),
            &["X", "Y", "Q"],
        )];
        engine.flush_end_of_input_sync().unwrap();
        got.push(of(&engine.take_collected_outputs(), &["X", "Y", "Q"]));
        assert_eq!(got, wanted, "{how}");
    }
}

/// Two windows over `C`, which `ENDED_TOGETHER` does not read.
const C_WINDOWS: &str = "event C:
    u: str
    g: str

stream V10 = C
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)

stream V30 = C
    .window(30s)
    .aggregate(n: count())
    .emit(n: n)
";

/// `X`, a window over `A`, holds every wait of `G` until its first result,
/// which reaches the pattern past all of them; `Q` takes the matches by
/// group.
const ENDED_TOGETHER: &str = "event A:
    u: str
    g: str

event B:
    u: str
    g: str

stream X = A
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G =
    B as y
    -> NOT X where g == y.g
    within 5s

stream Q = G
    .partition_by(g)
    .emit(u: y.u)
";

/// Waits of two groups, whose ends take turns, then `A` at 30 s and at
/// 100 s: the pass of the event at 100 s gives the first result of `X`,
/// which ends every wait as it reaches `G`.
fn ended_together_input() -> Vec<Event> {
    vec![
        ev_of("B", "a1", "ka", 10),
        ev_of("B", "b1", "kb", 15),
        ev_of("B", "a2", "ka", 20),
        ev_of("A", "z", "z", 30),
        ev_of("A", "z", "z", 100),
    ]
}

/// What the pass of the event at 100 s gives: the first result of `X`,
/// then the matches of the waits it ends, in time order, which the pass
/// holds as `G` ends its runs group after group.
const ENDED: [&str; 4] = [
    "X@89999999999 g=\"z\" n=1",
    "Q@15000000000 u=\"a1\"",
    "Q@20000000000 u=\"b1\"",
    "Q@25000000000 u=\"a2\"",
];

/// Passes of two windows with no pattern, then a reload that brings in
/// `G`: the passes after it hold what they give `G`, as on an engine that
/// loaded it first. The same results in the same calls, the matches of the
/// waits the first result of `X` ends right after it, in time order.
#[tokio::test]
async fn a_reload_that_brings_in_a_pattern_holds_what_the_passes_after_it_give_it() {
    let input = ended_together_input();
    let wanted = shown_calls(
        &run_async(ENDED_TOGETHER, &input, Feed::Each).await,
        &["X", "Q"],
    );
    assert_eq!(wanted[wanted.len() - 2], ENDED);

    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, C_WINDOWS);
    for i in 0..10 {
        engine.process(ev("C", i * 5)).await.unwrap();
    }
    let mut before = Vec::new();
    drain(&mut rx, &mut before);
    assert!(of(&before, &["V10"]).len() > 2, "{before:?}");
    let program = varpulis_parser::parse(ENDED_TOGETHER).unwrap();
    engine.reload(&program).unwrap();
    let mut calls = Vec::new();
    for e in &input {
        engine.process(e.clone()).await.unwrap();
        let mut out = Vec::new();
        drain(&mut rx, &mut out);
        calls.push(out);
    }
    engine.flush_end_of_input().await.unwrap();
    let mut out = Vec::new();
    drain(&mut rx, &mut out);
    calls.push(out);
    assert_eq!(shown_calls(&calls, &["X", "Q"]), wanted);
}

/// `X`, the matches of `P`, holds every wait of `G` until its first result,
/// which reaches the pattern past all of them; `Q` takes the matches by
/// group. `P` reads `A` and `C` through `A2` and `C2`, which drop the events
/// that only move the clocks: no event reaches `P` once its wait has begun,
/// and a pass completes it.
const PATTERN_ABOVE: &str = "event A:
    u: str
    g: str

event B:
    u: str
    g: str

event C:
    u: str
    g: str

stream A2 = A
    .where(u == \"z\")

stream C2 = C
    .where(u == \"x\")

pattern P =
    A2 as a
    -> NOT C2 where g == a.g
    within 1m

stream X = P
    .emit(g: a.g)

pattern G =
    B as y
    -> NOT X where g == y.g
    within 5s

stream Q = G
    .partition_by(g)
    .emit(u: y.u)
";

/// `C` in a group of its own, which `P` reads first; waits of `G` in two
/// groups, whose ends take turns; `A` at 30 s, which starts the wait of
/// `P`; then `C` and `A` at 100 s, which `P` does not read and which move
/// the clocks past the end of that wait.
fn pattern_above_input() -> Vec<Event> {
    vec![
        ev_of("C", "x", "zx", 5),
        ev_of("B", "a1", "ka", 10),
        ev_of("B", "b1", "kb", 15),
        ev_of("B", "a2", "ka", 20),
        ev_of("C", "c", "zc", 30),
        ev_of("A", "z", "z", 30),
        ev_of("C", "c", "zc", 100),
        ev_of("A", "s", "zs", 100),
    ]
}

/// What the pass of the event at 100 s gives: the match of `P`, the first
/// result of `X`, then the matches of the waits of `G` it ends, in time
/// order.
const PATTERN_ENDED: [&str; 4] = [
    "X@90000000000 g=\"z\"",
    "Q@15000000000 u=\"a1\"",
    "Q@20000000000 u=\"b1\"",
    "Q@25000000000 u=\"a2\"",
];

/// A pass whose first close that runs something completes a pattern's
/// wait holds from there what it gives the patterns below: the first
/// result of `X` ends every wait of `G`, and their matches come right
/// after it, in time order, one event at a time and in one batch, on both
/// engines.
#[tokio::test]
async fn the_waits_the_first_match_of_a_pattern_ends_in_a_pass_come_in_time_order() {
    let input = pattern_above_input();
    for feed in FEEDS {
        for (engine, calls) in [
            ("sync", run_sync(PATTERN_ABOVE, &input, feed)),
            ("async", run_async(PATTERN_ABOVE, &input, feed).await),
        ] {
            let shown = shown_calls(&calls, &["X", "Q"]);
            let (pass, rest) = shown[..shown.len() - 1].split_last().unwrap();
            assert_eq!(pass, &PATTERN_ENDED, "{engine} {feed:?}: {shown:?}");
            assert!(
                rest.iter().chain(shown.last()).all(Vec::is_empty),
                "{engine} {feed:?}: {shown:?}"
            );
        }
    }
}

/// A window over `C`, and a pattern that time completes: two streams in
/// the close order.
const DROPPED: &str = "event A:
    u: str
    g: str

event B:
    u: str
    g: str

event C:
    u: str
    g: str

stream W = C
    .window(1m)
    .aggregate(n: count())
    .emit(n: n)

pattern Gap =
    A as x
    -> NOT B
    within 10s

stream Q = Gap
    .emit(u: x.u)
";

/// `B` at 0 s and 100 s, and `C` at 1 s between them: nothing to give yet.
fn before_the_drop() -> [Event; 3] {
    [ev("B", 0), ev("C", 1), ev("B", 100)]
}

/// `A` at 50 s, 55 s and 70 s, behind the clock of `Gap`, which `B` at
/// 100 s took there: each starts a wait that clock has passed, which the
/// cleanup of the next event of `Gap` ends.
fn late_waits() -> [Event; 3] {
    [
        ev_of("A", "a50", "k", 50),
        ev_of("A", "a55", "k", 55),
        ev_of("A", "a70", "k", 70),
    ]
}

/// The output channel holds this many events, more than any call of these
/// tests gives.
const ROOM: usize = 8;

/// What the channel holds: what the calls gave since it was last emptied.
fn given(rx: &mut mpsc::Receiver<Event>) -> Vec<Event> {
    let mut out = Vec::new();
    drain(rx, &mut out);
    out
}

/// The call of `e` with the output channel full, as a host whose consumer
/// lags has it: polled once, it waits on the channel, and the host drops
/// it. Then the consumer empties the channel.
fn drop_the_call(
    engine: &mut Engine,
    filler: &mpsc::Sender<Event>,
    rx: &mut mpsc::Receiver<Event>,
    e: Event,
) {
    for _ in 0..ROOM {
        filler.try_send(Event::new("Full")).unwrap();
    }
    {
        let call = std::pin::pin!(engine.process(e));
        let polled = call.poll(&mut Context::from_waker(Waker::noop()));
        assert!(polled.is_pending(), "the call waits on the full channel");
    }
    assert_eq!(given(rx).len(), ROOM, "the call gave nothing");
}

/// The engine after `before` and the call of `C` at 200 s, whose pass
/// closes the window of `W` at 60 s: that call dropped at its wait in the
/// pass (`dropped`), once the close of `W` ran, or run to its end.
async fn after_c_at_200(before: &[Event], dropped: bool) -> (Engine, mpsc::Receiver<Event>) {
    let (tx, mut rx) = mpsc::channel(ROOM);
    let filler = tx.clone();
    let mut engine = Engine::new(tx);
    load(&mut engine, DROPPED);
    for e in before {
        engine.process(e.clone()).await.unwrap();
    }
    assert!(given(&mut rx).is_empty());
    if dropped {
        drop_the_call(&mut engine, &filler, &mut rx, ev("C", 200));
    } else {
        engine.process(ev("C", 200)).await.unwrap();
        assert_eq!(of(&given(&mut rx), &["W"]), ["W@60999999999 n=1"]);
    }
    (engine, rx)
}

/// What the host does after the call of `C` at 200 s.
#[derive(Clone, Copy, Debug)]
enum Then {
    /// The rest one event at a time.
    Each,
    /// The rest in one batch.
    Batch,
    /// A watermark for `C` at 210 s, then the rest one event at a time.
    Watermark,
    /// An idle tick, then the rest one event at a time.
    Tick,
    /// A reload of the program, then the rest one event at a time.
    Reload,
}

/// What each call after the call of `C` at 200 s gives, the end of the
/// input last, when the host does `then`.
async fn calls_after(dropped: bool, then: Then) -> Calls {
    let (mut engine, mut rx) = after_c_at_200(&before_the_drop(), dropped).await;
    let mut calls = Vec::new();
    match then {
        Then::Watermark => {
            let ms = at(210).timestamp_millis();
            engine.advance_external_watermark("C", ms).await.unwrap();
            calls.push(given(&mut rx));
        }
        Then::Tick => {
            engine.tick_sync_at(std::time::Instant::now()).unwrap();
            calls.push(given(&mut rx));
        }
        Then::Reload => {
            engine
                .reload(&varpulis_parser::parse(DROPPED).unwrap())
                .unwrap();
        }
        Then::Each | Then::Batch => {}
    }
    if matches!(then, Then::Batch) {
        engine.process_batch(late_waits().to_vec()).await.unwrap();
        calls.push(given(&mut rx));
    } else {
        for e in late_waits() {
            engine.process(e).await.unwrap();
            calls.push(given(&mut rx));
        }
    }
    engine.flush_end_of_input().await.unwrap();
    calls.push(given(&mut rx));
    calls
}

/// What the calls after the call of `C` at 200 s give, one event at a time:
/// the cleanup of `A` at 55 s ends the wait of `A` at 50 s, whose match
/// comes in that call, and so on; the end of the input ends the last wait
/// and closes the window of `C` at 200 s.
const AFTER: [&[&str]; 4] = [
    &[],
    &["Q@60000000000 u=\"a50\""],
    &["Q@65000000000 u=\"a55\""],
    &["Q@80000000000 u=\"a70\"", "W@259999999999 n=1"],
];

/// A host drops the call of `C` at 200 s while it waits on the full output
/// channel in its pass, once the close of `W` ran: the patterns hold what
/// the pass gives them from there. The calls after it give what they give
/// after that call ran to its end, whatever the host does next: the next
/// pass of several streams gives what the patterns hold and ends the hold.
#[tokio::test]
async fn the_calls_after_a_call_dropped_in_its_pass_give_what_they_give_after_it_ran() {
    for then in [
        Then::Each,
        Then::Batch,
        Then::Watermark,
        Then::Tick,
        Then::Reload,
    ] {
        let ran = shown_calls(&calls_after(false, then).await, &["Q", "W"]);
        let dropped = shown_calls(&calls_after(true, then).await, &["Q", "W"]);
        assert_eq!(dropped, ran, "{then:?}");
    }
    let each = shown_calls(&calls_after(true, Then::Each).await, &["Q", "W"]);
    assert_eq!(each, AFTER);
}

/// A snapshot taken two calls after a dropped call holds what those calls
/// left: the match of the wait of `A` at 50 s comes before it, in the call
/// of `A` at 55 s, and the engine restored from it gives the rest.
#[tokio::test]
async fn a_snapshot_after_a_dropped_call_leaves_no_match_out() {
    for dropped in [false, true] {
        let (mut engine, mut rx) = after_c_at_200(&before_the_drop(), dropped).await;
        let [a50, a55, a70] = late_waits();
        let mut matches = Vec::new();
        for e in [a50, a55] {
            engine.process(e).await.unwrap();
            matches.extend(of(&given(&mut rx), &["Q"]));
        }
        let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
        let (tx, mut rx) = mpsc::channel(ROOM);
        let mut fresh = Engine::new(tx);
        load(&mut fresh, DROPPED);
        fresh
            .restore_checkpoint(&deserialize(&bytes).unwrap())
            .unwrap();
        fresh.process(a70).await.unwrap();
        fresh.flush_end_of_input().await.unwrap();
        matches.extend(of(&given(&mut rx), &["Q"]));
        assert_eq!(
            matches,
            [
                "Q@60000000000 u=\"a50\"",
                "Q@65000000000 u=\"a55\"",
                "Q@80000000000 u=\"a70\""
            ],
            "dropped {dropped}"
        );
    }
}

/// `DROPPED` with `X`, `G` and `R`: `X`, a window over `A`, holds every
/// wait of `G` until its first result, which reaches the pattern past all
/// of them; `R` takes the matches by group.
fn dropped_with_g() -> String {
    format!(
        "{DROPPED}
stream X = A
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G =
    B as y
    -> NOT X where g == y.g
    within 5s

stream R = G
    .partition_by(g)
    .emit(u: y.u)
"
    )
}

/// `A` at 0 s, whose wait `B` at 1 s cancels, `C` at 1 s and `B` at
/// 100 s: as `before_the_drop`, and `A` has a clock.
fn a_clock_before_the_drop() -> [Event; 4] {
    [ev("A", 0), ev("B", 1), ev("C", 1), ev("B", 100)]
}

/// `A` at 201 s, which opens a window of `X`; waits of `G` in two groups,
/// whose ends take turns; then `A` at 270 s, which closes that window. The
/// events before it close nothing, and a batch leaves their passes out.
fn waits_of_g() -> [Event; 5] {
    [
        ev_of("A", "z", "z", 201),
        ev_of("B", "a1", "ka", 202),
        ev_of("B", "b1", "kb", 203),
        ev_of("B", "a2", "ka", 204),
        ev_of("A", "z", "z", 270),
    ]
}

/// A reload after the call of `C` at 200 s brings in `G`, below `X`, and
/// one batch follows: its first pass, the first since that call, gives the
/// first result of `X`, which ends every wait of `G`. When that call
/// dropped in its pass, the pass holds from its start what it gives every
/// pattern of the close order, `G` included: the matches of the waits come
/// right after that result, in time order, as after that call ran to its
/// end.
#[tokio::test]
async fn a_reload_after_a_dropped_call_holds_what_the_next_pass_gives_the_pattern_it_brings_in() {
    let program = varpulis_parser::parse(&dropped_with_g()).unwrap();
    let mut runs = Vec::new();
    for dropped in [false, true] {
        let (mut engine, mut rx) = after_c_at_200(&a_clock_before_the_drop(), dropped).await;
        engine.reload(&program).unwrap();
        engine.process_batch(waits_of_g().to_vec()).await.unwrap();
        let batch = given(&mut rx);
        engine.flush_end_of_input().await.unwrap();
        let calls = vec![batch, given(&mut rx)];
        runs.push(shown_calls(&calls, &["X", "R", "Q", "W"]));
    }
    assert_eq!(runs[1], runs[0]);
    assert_eq!(
        runs[1][0],
        [
            "X@260999999999 g=\"z\" n=1",
            "R@207000000000 u=\"a1\"",
            "R@208000000000 u=\"b1\"",
            "R@209000000000 u=\"a2\""
        ]
    );
}
