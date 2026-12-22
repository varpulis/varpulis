//! The end of the input completes every wait its results pass.
//!
//! At the end of a bounded input nothing more comes. Every wait whose
//! deadline the latest event or result of a type its pattern reads has
//! passed completes, dated at its deadline, whatever `.watermark()` sits
//! above or below the pattern. The results of the windows the end of the
//! input closes count among them, whatever type of the pattern they carry.
//! A result before the deadline that the wait forbids cancels it, as on the
//! clock. A wait whose deadline nothing has passed stays open. Each stream
//! reads its inputs in time order: a stream below the pattern reads the
//! match before any result dated after it, whatever path that result
//! takes, and what the end gives comes in time order. The same on both
//! engines, one event at a time and in one batch, and after a restore.
//!
//! The property: at the end of the input, a program gives what the same
//! input followed by one event of every input type, stamped past every
//! deadline, gives, but for what those events make: the results they start
//! or feed, dated at or after them, and the waits only their time passes,
//! with what those reach below.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_010_000;

fn at_ms(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(BASE * 1000 + ms).unwrap()
}

/// An event of `event_type` from user `u` in group `g`, `ms` milliseconds
/// after the start.
fn ev_ms(event_type: &str, u: &str, g: &str, ms: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at_ms(ms))
        .with_field("u", u)
        .with_field("g", g)
        .with_field("v", 1i64)
}

/// [`ev_ms`], `secs` seconds after the start.
fn ev(event_type: &str, u: &str, g: &str, secs: i64) -> Event {
    ev_ms(event_type, u, g, secs * 1000)
}

/// An event shown with its time in milliseconds after the start, rounded
/// down, and its fields in order.
fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let millis = (e.timestamp - at_ms(0)).num_milliseconds();
    format!("{}@{millis}ms {}", e.event_type, fields.join(" "))
}

/// Milliseconds after the start, rounded down.
fn millis(at: DateTime<Utc>) -> i64 {
    (at - at_ms(0)).num_milliseconds()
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
    /// What each call gave of `types`, shown, the end of the input last.
    fn calls(&self, types: &[&str]) -> Vec<Vec<String>> {
        let mut from = 0;
        self.marks
            .iter()
            .map(|&to| {
                let call = of(&self.out[from..to], types);
                from = to;
                call
            })
            .collect()
    }

    /// Everything it gave of `types`, shown, in order.
    fn of(&self, types: &[&str]) -> Vec<String> {
        of(&self.out, types)
    }
}

fn of(out: &[Event], types: &[&str]) -> Vec<String> {
    out.iter()
        .filter(|e| types.contains(&e.event_type.as_ref()))
        .map(shown)
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Feed {
    OneByOne,
    Batch,
}

fn run_sync(src: &str, input: &[Event], feed: Feed) -> Run {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    let mut out = Vec::new();
    let mut marks = Vec::new();
    match feed {
        Feed::OneByOne => {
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

async fn run_async(src: &str, input: &[Event], feed: Feed) -> Run {
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, src);
    let mut out = Vec::new();
    let mut marks = Vec::new();
    match feed {
        Feed::OneByOne => {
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

/// What `src` gives over `input` of `types`, call by call, one event at a
/// time on the synchronous engine, the end of the input last; the
/// asynchronous engine gives the same call by call, and both give the same
/// in one batch, with nothing dropped as late on any path.
async fn on_every_path(src: &str, input: &[Event], types: &[&str]) -> Vec<Vec<String>> {
    let sync = run_sync(src, input, Feed::OneByOne);
    let wanted = sync.calls(types);
    assert_eq!(sync.late, 0, "late, sync one by one\n{src}");
    let run = run_async(src, input, Feed::OneByOne).await;
    assert_eq!(run.calls(types), wanted, "async, one by one\n{src}");
    assert_eq!(run.late, 0, "late, async one by one\n{src}");
    let all = sync.of(types);
    for run in [
        run_sync(src, input, Feed::Batch),
        run_async(src, input, Feed::Batch).await,
    ] {
        assert_eq!(run.of(types), all, "in one batch\n{src}");
        assert_eq!(run.late, 0, "late, in one batch\n{src}");
    }
    wanted
}

/// What `src` gives of `types` at the end of `input` after a restore: the
/// synchronous engine fed `input` one event at a time, its checkpoint
/// restored into a fresh engine of each kind, which then ends the input.
async fn after_a_restore(src: &str, input: &[Event], types: &[&str]) -> [Vec<String>; 2] {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    for e in input {
        engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
    }
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();

    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    engine
        .restore_checkpoint(&deserialize(&bytes).unwrap())
        .unwrap();
    engine.flush_end_of_input_sync().unwrap();
    let sync = of(&engine.take_collected_outputs(), types);

    let (tx, mut rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, src);
    engine
        .restore_checkpoint(&deserialize(&bytes).unwrap())
        .unwrap();
    engine.flush_end_of_input().await.unwrap();
    let mut out = Vec::new();
    drain(&mut rx, &mut out);
    [sync, of(&out, types)]
}

/// The calls one by one that `input` makes: none before the end, but for
/// the end of the input, which gives `last`.
fn ending_with(input: &[Event], last: &[&str]) -> Vec<Vec<String>> {
    let mut calls = vec![Vec::new(); input.len()];
    calls.push(last.iter().map(|s| (*s).to_string()).collect());
    calls
}

const SALE_SHIP: &str = "event Sale:
    u: str
    g: str
    v: int

event Ship:
    u: str
    g: str
    v: int

";

const SALE_REFUND: &str = "event Sale:
    u: str
    g: str
    v: int

event Refund:
    u: str
    g: str
    v: int

";

const HOLD: &str = "\n    .watermark(out_of_order: 15s)";

/// A shipment with no batch of its group within 25 seconds. The batches
/// come from a 20-second window over the sales, keyed by group when
/// `keyed`; `above` sits in the window's stream, `below` in the stream
/// that reads the pattern.
fn unbatched(above: &str, below: &str, keyed: bool) -> String {
    let key = if keyed { "\n    .partition_by(g)" } else { "" };
    format!(
        "{SALE_SHIP}stream Batch = Sale{above}{key}
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s

stream Alert = Unbatched{below}
    .emit(u: s.u, g: s.g)
"
    )
}

/// Every place of the watermark: none, above the pattern, below it, both.
const PLACES: [(&str, &str); 4] = [("", ""), (HOLD, ""), ("", HOLD), (HOLD, HOLD)];

/// A shipment of `east` at 10 s waits until 35 s for a batch of its group.
/// A sale of `west` at 28 s opens a window that the end of the input
/// closes, and its batch, at 47.999 s, of another group, passes the
/// deadline and cancels nothing: the wait completes, dated at 35 s, right
/// before the batch, as on the clock. A watermark of 15 seconds above the
/// pattern, below it, or both, holds nothing back at the end of the
/// input.
#[tokio::test]
async fn a_result_of_the_end_past_the_deadline_completes_the_wait_whatever_watermark_holds_it() {
    let input = [ev("Ship", "u1", "east", 10), ev("Sale", "u2", "west", 28)];
    let wanted = ending_with(
        &input,
        &[
            "Alert@35000ms g=\"east\" u=\"u1\"",
            "Batch@47999ms g=\"west\" n=1",
        ],
    );
    for (above, below) in PLACES {
        for keyed in [false, true] {
            let src = unbatched(above, below, keyed);
            let got = on_every_path(&src, &input, &["Batch", "Alert"]).await;
            assert_eq!(got, wanted, "{src}");
        }
    }
}

/// The same shipment, with a sale of its own group at 14 s too: the
/// windows are keyed by group, and the end of the input closes the window
/// of `east` first, at 33.999 s, inside the 25 seconds. That batch cancels
/// the wait, and the batch of `west` at 47.999 s that passes the deadline
/// completes nothing, wherever the watermark sits.
#[tokio::test]
async fn a_result_of_the_end_before_the_deadline_cancels_the_wait() {
    let input = [
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 14),
        ev("Sale", "u3", "west", 28),
    ];
    let wanted = ending_with(
        &input,
        &[
            "Batch@33999ms g=\"east\" n=1",
            "Batch@47999ms g=\"west\" n=1",
        ],
    );
    for (above, below) in PLACES {
        let src = unbatched(above, below, true);
        let got = on_every_path(&src, &input, &["Batch", "Alert"]).await;
        assert_eq!(got, wanted, "{src}");
    }
}

/// A shipment waits 8 seconds for a visit of its group, the visits being
/// sessions of clicks 10 seconds apart; `below` sits in the stream that reads
/// the pattern.
fn unvisited(below: &str) -> String {
    format!(
        "{SALE_SHIP}event Click:
    u: str
    g: str
    v: int

stream Visit = Click
    .window(session: 10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unvisited =
    Ship as s
    -> NOT Visit where g == s.g
    within 8s

stream Alert = Unvisited{below}
    .emit(g: s.g)
"
    )
}

/// The sweep of the wall clock closes a visit of another group during the
/// input: its result, at 12 s, is past the shipment's deadline, 9 s, and past
/// every event read, the last at 2 s. The pattern has read it, so the wait
/// completes, dated at its deadline: at the end of the input at the latest,
/// under a watermark that holds the pattern's clock back until then.
#[tokio::test]
async fn a_result_the_pattern_read_during_the_input_passes_its_deadline() {
    let input = [ev("Ship", "u1", "east", 1), ev("Click", "u2", "west", 2)];
    for (below, held) in [("", false), (HOLD, true)] {
        let src = unvisited(below);
        let (tx, mut rx) = mpsc::channel(1 << 16);
        let mut engine = Engine::new(tx);
        load(&mut engine, &src);
        for e in &input {
            engine.process(e.clone()).await.unwrap();
        }
        engine.flush_expired_sessions().await.unwrap();
        let mut swept = Vec::new();
        drain(&mut rx, &mut swept);
        engine.flush_end_of_input().await.unwrap();
        let mut ended = Vec::new();
        drain(&mut rx, &mut ended);
        let types = ["Visit", "Alert"];
        let visit = "Visit@12000ms g=\"west\" n=1";
        let alert = "Alert@9000ms g=\"east\"";
        println!(
            "{below:?}: {:?} then {:?}",
            of(&swept, &types),
            of(&ended, &types)
        );
        if held {
            assert_eq!(of(&swept, &types), [visit], "{src}");
            assert_eq!(of(&ended, &types), [alert], "{src}");
        } else {
            assert_eq!(of(&swept, &types), [visit, alert], "{src}");
            assert!(ended.is_empty(), "{src}");
        }
    }
}

/// The batches of a shipment's group within 25 seconds after it, taken by
/// a closure that ends the pattern: its match comes out when the 25 seconds
/// pass. The batches come from a 20-second window over the sales, keyed by
/// group; `below` sits in the stream that reads the pattern.
fn batched(below: &str) -> String {
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Batched =
    Ship as s
    -> all Batch where g == s.g as b
    within 25s

stream Kept = Batched{below}
    .longest()
    .emit(u: s.u, n: count(b))
"
    )
}

/// A shipment of `east` at 10 s takes the batches of `east` until 35 s. The
/// end of the input closes the window of `east` from 12 s, whose batch, at
/// 31.999 s, the closure takes, then the window of `west` from 28 s, whose
/// batch, at 47.999 s, passes the deadline: the match comes right before
/// it, dated at 35 s, with or without a watermark.
#[tokio::test]
async fn a_closure_ends_on_a_result_of_the_end_past_its_deadline() {
    let input = [
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 12),
        ev("Sale", "u3", "west", 28),
    ];
    let wanted = ending_with(
        &input,
        &[
            "Batch@31999ms g=\"east\" n=1",
            "Kept@35000ms n=1 u=\"u1\"",
            "Batch@47999ms g=\"west\" n=1",
        ],
    );
    for below in ["", HOLD] {
        let src = batched(below);
        let got = on_every_path(&src, &input, &["Batch", "Kept"]).await;
        assert_eq!(got, wanted, "{src}");
    }
}

/// A batch with no refund of its group within 15 seconds: the batches
/// start the pattern, and the refunds, events from outside, hold its
/// deadlines back. `below` sits in the stream that reads the pattern.
fn unrefunded(below: &str) -> String {
    format!(
        "{SALE_REFUND}stream Batch = Sale
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unrefunded =
    Batch as b
    -> NOT Refund where g == b.g
    within 15s

stream Alert = Unrefunded{below}
    .emit(g: b.g, n: b.n)
"
    )
}

/// The sale of `east` at 25 s closes the window from 0 s: its batch, at
/// 19.999 s, waits until 34.999 s. The last refund, of another group, is
/// at 26 s, and nothing from outside passes the deadline; the batch the
/// end of the input gives, at 44.999 s, does, and the wait completes right
/// before it, with or without a watermark. A refund of `east` at 26 s
/// cancels it instead.
#[tokio::test]
async fn a_result_of_the_type_that_starts_the_pattern_completes_an_earlier_wait() {
    let input = [
        ev("Sale", "u1", "east", 0),
        ev("Sale", "u2", "east", 25),
        ev("Refund", "u3", "north", 26),
    ];
    let first = "Batch@19999ms g=\"east\" n=1";
    let last = "Batch@44999ms g=\"east\" n=1";
    for below in ["", HOLD] {
        let src = unrefunded(below);
        let got = on_every_path(&src, &input, &["Batch", "Alert"]).await;
        let alert = "Alert@34999ms g=\"east\" n=1";
        assert_eq!(
            got,
            [vec![], vec![first], vec![], vec![alert, last]],
            "{src}"
        );

        let mut cancelled = input.to_vec();
        cancelled[2] = ev("Refund", "u3", "east", 26);
        let got = on_every_path(&src, &cancelled, &["Batch", "Alert"]).await;
        assert_eq!(got, [vec![], vec![first], vec![], vec![last]], "{src}");
    }
}

/// [`unrefunded`] with its windows keyed by group, and a 6-second window
/// below the pattern that counts its matches.
const BURSTS: &str = "event Sale:
    u: str
    g: str
    v: int

event Refund:
    u: str
    g: str
    v: int

stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unrefunded =
    Batch as b
    -> NOT Refund where g == b.g
    within 15s

stream Alert = Unrefunded
    .emit(g: b.g, n: b.n)

stream Burst = Alert
    .window(6s)
    .aggregate(n: count())
    .emit(n: n)
";

fn bursts_input() -> Vec<Event> {
    vec![
        ev("Sale", "u1", "east", 0),
        ev("Sale", "u2", "west", 5),
        ev("Sale", "u3", "east", 22),
        ev("Sale", "u4", "west", 26),
        ev("Refund", "u5", "north", 35),
        ev("Sale", "u6", "south", 36),
    ]
}

/// The batch of `east` at 19.999 s waits until 34.999 s, and the refund at
/// 35 s completes it: its match opens the 6-second window below, to
/// 40.999 s. The batch of `west` at 24.999 s waits until 39.999 s, which
/// nothing from outside passes. At the end of the input, the batch of
/// `east` at 41.999 s passes that deadline: the window below reads the
/// match, dated at 39.999 s, before it closes at 40.999 s, and counts both
/// matches. What the end gives comes in time order. Nothing is late.
#[tokio::test]
async fn a_window_below_the_pattern_takes_the_match_before_it_closes() {
    let input = bursts_input();
    let got = on_every_path(BURSTS, &input, &["Batch", "Alert", "Burst"]).await;
    let wanted: [&[&str]; 7] = [
        &[],
        &[],
        &["Batch@19999ms g=\"east\" n=1"],
        &["Batch@24999ms g=\"west\" n=1"],
        &["Alert@34999ms g=\"east\" n=1"],
        &[],
        &[
            "Alert@39999ms g=\"west\" n=1",
            "Burst@40999ms n=2",
            "Batch@41999ms g=\"east\" n=1",
            "Batch@45999ms g=\"west\" n=1",
            "Batch@55999ms g=\"south\" n=1",
        ],
    ];
    assert_eq!(got, wanted);
}

/// Three patterns over two windows and three types from outside. `Batch`
/// counts sales over 20 seconds; `Crate` counts shipments over 30 seconds
/// by group, its stream holding a watermark. `Unbatched` waits for a batch
/// after a shipment, under a watermark of 20 seconds; `Unrefunded` waits
/// for a refund after a batch; `Uncrated` waits for a crate after a sale,
/// under a watermark of 30 seconds.
const SEVERAL: &str = "event Sale:
    u: str
    g: str
    v: int

event Ship:
    u: str
    g: str
    v: int

event Refund:
    u: str
    g: str
    v: int

stream Batch = Sale
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Crate = Ship
    .partition_by(g)
    .watermark(out_of_order: 5s)
    .window(30s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s

stream LateShip = Unbatched
    .watermark(out_of_order: 20s)
    .emit(u: s.u, g: s.g)

pattern Unrefunded =
    Batch as b
    -> NOT Refund where g == b.g
    within 15s

stream NoRefund = Unrefunded
    .emit(g: b.g, n: b.n)

pattern Uncrated =
    Sale as x
    -> NOT Crate where g == x.g
    within 40s

stream Loose = Uncrated
    .watermark(out_of_order: 30s)
    .emit(u: x.u, g: x.g)
";

const SEVERAL_TYPES: [&str; 5] = ["Batch", "Crate", "LateShip", "NoRefund", "Loose"];

fn several_input() -> Vec<Event> {
    vec![
        ev("Sale", "a", "east", 0),
        ev("Ship", "b", "west", 4),
        ev("Sale", "c", "west", 21),
        ev("Refund", "d", "north", 27),
        ev("Ship", "e", "east", 30),
    ]
}

/// The input ends at 30 s. The shipment of `west` at 4 s waits until 29 s,
/// which the input passes. The end of the input closes the crate of `west`
/// at 33.999 s, which cancels the wait of the sale of `west` at 21 s; the
/// batch at 40.999 s, past 34.999 s, the deadline of the batch of `east` at
/// 19.999 s; and the crate of `east` at 59.999 s, past 40 s, the deadline
/// of the sale of `east` at 0 s. Each match comes before the result that
/// passes its deadline, and what the end gives comes in time order. The shipment of `east` at 30 s waits until
/// 55 s and the batch at 40.999 s until 55.999 s: what their patterns read
/// stops before, and both stay open.
#[tokio::test]
async fn several_patterns_and_types_complete_what_the_end_passes() {
    let input = several_input();
    let got = on_every_path(SEVERAL, &input, &SEVERAL_TYPES).await;
    let wanted: [&[&str]; 6] = [
        &[],
        &[],
        &["Batch@19999ms g=\"east\" n=1"],
        &[],
        &[],
        &[
            "LateShip@29000ms g=\"west\" u=\"b\"",
            "Crate@33999ms g=\"west\" n=1",
            "NoRefund@34999ms g=\"east\" n=1",
            "Loose@40000ms g=\"east\" u=\"a\"",
            "Batch@40999ms g=\"west\" n=1",
            "Crate@59999ms g=\"east\" n=1",
        ],
    ];
    assert_eq!(got, wanted);
}

/// The pattern below [`below_unbatched`], which reads the alerts and the
/// batches.
#[derive(Clone, Copy)]
enum Below {
    /// An alert with no batch of its group within 10 seconds.
    Unanswered,
    /// The first batch of the alert's group within 10 seconds.
    Answered,
    /// The batches of the alert's group within 10 seconds, taken by a
    /// closure that ends the pattern.
    Gathered,
}

/// [`unbatched`] keyed by group, with the pattern `reader` below it.
/// `alert` sits in the stream of the alerts, `below` in the stream that
/// reads the pattern below.
fn below_unbatched(alert: &str, below: &str, reader: Below) -> String {
    let (pattern, stream) = match reader {
        Below::Unanswered => (
            "pattern Unanswered =
    Alert as a
    -> NOT Batch where g == a.g
    within 10s",
            format!("stream Stale = Unanswered{below}\n    .emit(g: a.g)\n"),
        ),
        Below::Answered => (
            "pattern Answered =
    Alert as a
    -> Batch where g == a.g as b
    within 10s",
            format!("stream Followed = Answered{below}\n    .emit(g: a.g, n: b.n)\n"),
        ),
        Below::Gathered => (
            "pattern Gathered =
    Alert as a
    -> all Batch where g == a.g as b
    within 10s",
            format!(
                "stream Kept = Gathered{below}\n    .longest()\n    .emit(g: a.g, n: count(b))\n"
            ),
        ),
    };
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s

stream Alert = Unbatched{alert}
    .emit(g: s.g)

{pattern}

{stream}"
    )
}

/// What `src` gives of `types` over `input` followed by a shipment and a
/// sale of a group of their own at 1 000 s, whose clocks pass every
/// deadline and every window of `input`, one event at a time.
fn on_the_clock(src: &str, input: &[Event], types: &[&str]) -> Vec<String> {
    let mut clock = input.to_vec();
    clock.extend([
        ev("Ship", "late", "late", 1000),
        ev("Sale", "late", "late", 1000),
    ]);
    run_sync(src, &clock, Feed::OneByOne).of(types)
}

/// The late sale's batch, which the end of the input after it gives.
const LATE_BATCH: &str = "Batch@1019999ms g=\"late\" n=1";

/// The batch of `north`, at 19.999 s, comes during the input. A shipment of
/// `east` at 10 s waits until 35 s for a batch of its group; the sales of
/// `east` at 18 s and of `west` at 27 s open windows that the end of the
/// input closes. The batch of `east`, at 37.999 s, passes the deadline: the
/// alert completes, dated at 35 s, and comes before that batch, to the
/// pattern below as to the output, as on the clock. Inside the 10 seconds
/// after the alert, the batch cancels the wait below, which the batch of
/// `west`, at 46.999 s, would pass; or the pattern below takes it as the
/// first batch of `east` after the alert; or the closure below takes it,
/// and the batch of `west` passes the closure's deadline: its match comes
/// before that batch, dated at 45 s. Wherever a watermark sits, on every
/// path and after a restore.
#[tokio::test]
async fn a_pattern_below_takes_the_match_before_the_result_that_passes_its_deadline() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 18),
        ev("Sale", "u3", "west", 27),
    ];
    let north = "Batch@19999ms g=\"north\" n=1";
    let alert = "Alert@35000ms g=\"east\"";
    let east = "Batch@37999ms g=\"east\" n=1";
    let west = "Batch@46999ms g=\"west\" n=1";
    let followed = "Followed@37999ms g=\"east\" n=1";
    let kept = "Kept@45000ms g=\"east\" n=1";
    for (reader, below, wanted) in [
        (Below::Unanswered, "Stale", vec![alert, east, west]),
        (
            Below::Answered,
            "Followed",
            vec![alert, east, followed, west],
        ),
        (Below::Gathered, "Kept", vec![alert, east, kept, west]),
    ] {
        let types = ["Batch", "Alert", below];
        for (above, held) in PLACES {
            let src = below_unbatched(above, held, reader);
            let got = on_every_path(&src, &input, &types).await;
            let mut calls = ending_with(&input, &wanted);
            calls[3].push(north.to_string());
            assert_eq!(got, calls, "{src}");
            for got in after_a_restore(&src, &input, &types).await {
                assert_eq!(got, wanted, "after a restore\n{src}");
            }
            let clock = [&[north][..], &wanted, &[LATE_BATCH]].concat();
            assert_eq!(on_the_clock(&src, &input, &types), clock, "{src}");
        }
    }
}

/// Three patterns, each below the one before: an alert, [`unbatched`]
/// keyed by group; a stale alert, with no batch of its group within 5
/// seconds after the alert; a lost one, with no batch of its group within
/// 5 seconds after the stale alert, or, `caught`, the first batch of its
/// group within those 5 seconds. `held` sits in the three streams, in that
/// order.
fn three_below(held: [&str; 3], caught: bool) -> String {
    let [alert, stale, last] = held;
    let below = if caught {
        format!(
            "pattern Answered =
    Stale as x
    -> Batch where g == x.g as b
    within 5s

stream Caught = Answered{last}
    .emit(g: x.g, n: b.n)
"
        )
    } else {
        format!(
            "pattern Forgotten =
    Stale as x
    -> NOT Batch where g == x.g
    within 5s

stream Lost = Forgotten{last}
    .emit(g: x.g)
"
        )
    };
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s

stream Alert = Unbatched{alert}
    .emit(g: s.g)

pattern Unanswered =
    Alert as a
    -> NOT Batch where g == a.g
    within 5s

stream Stale = Unanswered{stale}
    .emit(g: a.g)

{below}"
    )
}

/// The batch of `north`, at 19.999 s, comes during the input. A shipment of
/// `east` at 10 s waits until 35 s; the sales of `east` at 21 s and of
/// `west` at 28 s open windows that the end of the input closes. The batch
/// of `east`, at 40.999 s, passes the alert's deadline, and the stale
/// alert's, at 40 s: each pattern takes the match of the one above it
/// before that batch, as on the clock. Inside the 5 seconds after the
/// stale alert, the batch cancels the last wait, which the batch of `west`,
/// at 47.999 s, would pass; or the last pattern takes it as the first batch
/// of `east` after the stale alert. With or without a watermark on each of
/// the three streams, on every path and after a restore.
#[tokio::test]
async fn three_patterns_below_one_another_take_each_match_before_the_result_that_passes_it() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 21),
        ev("Sale", "u3", "west", 28),
    ];
    let north = "Batch@19999ms g=\"north\" n=1";
    let alert = "Alert@35000ms g=\"east\"";
    let stale = "Stale@40000ms g=\"east\"";
    let east = "Batch@40999ms g=\"east\" n=1";
    let west = "Batch@47999ms g=\"west\" n=1";
    let caught = "Caught@40999ms g=\"east\" n=1";
    for (is_caught, last, wanted) in [
        (false, "Lost", vec![alert, stale, east, west]),
        (true, "Caught", vec![alert, stale, east, caught, west]),
    ] {
        let types = ["Batch", "Alert", "Stale", last];
        for placed in 0..8 {
            let held = [0, 1, 2].map(|at| if placed & (1 << at) == 0 { "" } else { HOLD });
            let src = three_below(held, is_caught);
            let got = on_every_path(&src, &input, &types).await;
            let mut calls = ending_with(&input, &wanted);
            calls[2].push(north.to_string());
            assert_eq!(got, calls, "{src}");
            for got in after_a_restore(&src, &input, &types).await {
                assert_eq!(got, wanted, "after a restore\n{src}");
            }
            let clock = [&[north][..], &wanted, &[LATE_BATCH]].concat();
            assert_eq!(on_the_clock(&src, &input, &types), clock, "{src}");
        }
    }
}

/// Two patterns over the batches: a shipment with no batch of its group
/// within 25 seconds, an alert; an order with none within 10 seconds,
/// overdue. A third reads both: an overdue order with no alert of its
/// group within 25 seconds, stale. `overdue_first` declares the overdue
/// orders' pattern first.
fn two_above(overdue_first: bool) -> String {
    let unbatched = "pattern Unbatched =
    Ship as s
    -> NOT Batch where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)
";
    let unpaid = "pattern Unpaid =
    Order as o
    -> NOT Batch where g == o.g
    within 10s

stream Overdue = Unpaid
    .emit(g: o.g)
";
    let (one, other) = if overdue_first {
        (unpaid, unbatched)
    } else {
        (unbatched, unpaid)
    };
    format!(
        "{SALE_SHIP}event Order:
    u: str
    g: str
    v: int

stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

{one}
{other}
pattern Unanswered =
    Overdue as x
    -> NOT Alert where g == x.g
    within 25s

stream Stale = Unanswered
    .emit(g: x.g)
"
    )
}

/// The order of `east` at 0 s is overdue at 10 s, during the input, once
/// the batch of `north` at 19.999 s has come: it waits until 35 s for an
/// alert of its group. The shipment of `east` at 8 s waits until 33 s, the
/// order of `west` at 27 s until 37 s. The batch of `south`, at 39.999 s,
/// which the end of the input gives, passes both: the alert, at 33 s,
/// comes first and cancels the stale order's wait, then the overdue order
/// of `west`, at 37 s, which passes that wait's deadline, whichever
/// pattern comes first in the program. On every path and after a restore.
#[tokio::test]
async fn the_waits_a_result_passes_complete_in_time_order_across_patterns() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Order", "u1", "east", 0),
        ev("Ship", "u2", "east", 8),
        ev("Sale", "u3", "south", 20),
        ev("Order", "u4", "west", 27),
    ];
    let types = ["Batch", "Alert", "Overdue", "Stale"];
    let wanted = [
        "Alert@33000ms g=\"east\"",
        "Overdue@37000ms g=\"west\"",
        "Batch@39999ms g=\"south\" n=1",
    ];
    for overdue_first in [false, true] {
        let src = two_above(overdue_first);
        let got = on_every_path(&src, &input, &types).await;
        let mut calls = ending_with(&input, &wanted);
        calls[3] = vec![
            "Batch@19999ms g=\"north\" n=1".to_string(),
            "Overdue@10000ms g=\"east\"".to_string(),
        ];
        assert_eq!(got, calls, "{src}");
        for got in after_a_restore(&src, &input, &types).await {
            assert_eq!(got, wanted, "after a restore\n{src}");
        }
    }
}

/// A shipment packed with no batch of its group within 25 seconds of the
/// shipment, an alert; an order with no batch of its group within 10
/// seconds, overdue. Below the alerts, an alert with no batch of its group
/// within 10 seconds, stale, or, `answered`, the first batch of its group
/// within those 10 seconds.
fn packed_below(answered: bool) -> String {
    let below = if answered {
        "pattern Answered =
    Alert as a
    -> Batch where g == a.g as b
    within 10s

stream Followed = Answered
    .emit(g: a.g, n: b.n)
"
    } else {
        "pattern Unanswered =
    Alert as a
    -> NOT Batch where g == a.g
    within 10s

stream Stale = Unanswered
    .emit(g: a.g)
"
    };
    format!(
        "{SALE_SHIP}event Pack:
    u: str
    g: str
    v: int

event Order:
    u: str
    g: str
    v: int

stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> Pack where g == s.g as p
    -> NOT Batch where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)

pattern Unpaid =
    Order as o
    -> NOT Batch where g == o.g
    within 10s

stream Overdue = Unpaid
    .emit(g: o.g)

{below}"
    )
}

/// The batch of `north`, at 19.999 s, comes during the input. The shipment
/// of `north` at 3 s, never packed, ends at 28 s without a match; the
/// shipment of `east` at 8 s, packed at 9 s, waits until 33 s for a batch
/// of its group, and the order of `west` at 20 s until 30 s. The batch of
/// `east`, at 37.999 s, which the end of the input gives, passes the three
/// deadlines: the run that ends without a match leaves the alert's wait to
/// complete in its turn, after the overdue order and before that batch, as
/// on the clock. Inside the 10 seconds after the alert, the batch cancels
/// the wait below, which the batch of `west`, at 46.999 s, would pass; or
/// the pattern below takes it as the first batch of `east` after the
/// alert. On every path and after a restore.
#[tokio::test]
async fn a_run_that_ends_without_a_match_leaves_the_waits_after_it_in_time_order() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "north", 3),
        ev("Ship", "u2", "east", 8),
        ev("Pack", "u3", "east", 9),
        ev("Sale", "u4", "east", 18),
        ev("Order", "u5", "west", 20),
        ev("Sale", "u6", "west", 27),
    ];
    let north = "Batch@19999ms g=\"north\" n=1";
    let overdue = "Overdue@30000ms g=\"west\"";
    let alert = "Alert@33000ms g=\"east\"";
    let east = "Batch@37999ms g=\"east\" n=1";
    let west = "Batch@46999ms g=\"west\" n=1";
    let followed = "Followed@37999ms g=\"east\" n=1";
    for (answered, below, wanted) in [
        (false, "Stale", vec![overdue, alert, east, west]),
        (true, "Followed", vec![overdue, alert, east, followed, west]),
    ] {
        let types = ["Batch", "Alert", "Overdue", below];
        let src = packed_below(answered);
        let got = on_every_path(&src, &input, &types).await;
        let mut calls = ending_with(&input, &wanted);
        calls[6].push(north.to_string());
        assert_eq!(got, calls, "{src}");
        for got in after_a_restore(&src, &input, &types).await {
            assert_eq!(got, wanted, "after a restore\n{src}");
        }
        let mut clock = input.to_vec();
        clock.extend(["Ship", "Pack", "Order", "Sale"].map(|ty| ev(ty, "late", "late", 1000)));
        let late = [
            "Overdue@1010000ms g=\"late\"",
            "Batch@1019999ms g=\"late\" n=1",
        ];
        assert_eq!(
            run_sync(&src, &clock, Feed::OneByOne).of(&types),
            [&[north][..], &wanted, &late].concat(),
            "on the clock\n{src}"
        );
    }
}

/// [`below_unbatched`] with a stream between the batches and the two
/// patterns, which both read it: the batches of at least one sale.
fn below_big() -> String {
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Big = Batch
    .where(n > 0)
    .emit(g: g, n: n)

pattern Unbatched =
    Ship as s
    -> NOT Big where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)

pattern Unanswered =
    Alert as a
    -> NOT Big where g == a.g
    within 10s

stream Stale = Unanswered
    .emit(g: a.g)
"
    )
}

/// As in [`a_pattern_below_takes_the_match_before_the_result_that_passes_its_deadline`],
/// through a stream between the batches and the patterns: the big batch
/// of `east`, at 37.999 s, which that stream gives as the end of the input
/// closes the batch, passes the alert's deadline; the alert comes before
/// it to the pattern below, whose wait it cancels. What the end gives comes
/// in time order, the alert first. On every path and after a restore.
#[tokio::test]
async fn a_pattern_below_takes_the_match_before_a_result_of_a_stream_between() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 18),
        ev("Sale", "u3", "west", 27),
    ];
    let types = ["Batch", "Big", "Alert", "Stale"];
    let wanted = [
        "Alert@35000ms g=\"east\"",
        "Batch@37999ms g=\"east\" n=1",
        "Big@37999ms g=\"east\" n=1",
        "Batch@46999ms g=\"west\" n=1",
        "Big@46999ms g=\"west\" n=1",
    ];
    let src = below_big();
    let got = on_every_path(&src, &input, &types).await;
    let mut calls = ending_with(&input, &wanted);
    calls[3] = vec![
        "Batch@19999ms g=\"north\" n=1".to_string(),
        "Big@19999ms g=\"north\" n=1".to_string(),
    ];
    assert_eq!(got, calls, "{src}");
    for got in after_a_restore(&src, &input, &types).await {
        assert_eq!(got, wanted, "after a restore\n{src}");
    }
}

/// An event or result of `event_type`, of group `g`, at `secs` seconds.
fn of_group(event_type: &str, g: &str, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at_ms(secs * 1000))
        .with_field("g", g)
}

/// A pattern whose waits start on the counts of orders over 10 seconds,
/// and that forbids a sale of their group within 5 seconds, which a
/// window of 20 seconds whose events go on gives; below it, the first
/// count within 10 seconds of each match. The count of `east` at 9.999 s
/// waits until 14.999 s. At the end of the input, the pattern reads the
/// sales the window gives, at 1 s and 13 s, before the count of `z` at
/// 19.999 s that passes the deadline. The sale of `east` at 13 s cancels
/// the wait; a sale of `west` does not, and the match, dated at 14.999 s,
/// comes before that count, which the pattern below pairs with it. What
/// the end gives comes in time order. On every path and after a restore.
#[tokio::test]
async fn a_pattern_reads_the_events_of_a_window_above_before_a_later_result() {
    let src = "event Order:
    g: str

event Sale:
    g: str

stream Orders = Order
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Sold = Sale
    .window(20s)
    .emit(g: g)

pattern Unsold =
    Orders as o
    -> NOT Sold where g == o.g
    within 5s

stream Open = Unsold
    .emit(g: o.g)

pattern Recounted =
    Open as x
    -> Orders as c
    within 10s

stream Again = Recounted
    .emit(g: x.g, by: c.g)
";
    let types = ["Orders", "Sold", "Open", "Again"];
    let first = "Sold@1000ms g=\"east\"";
    let count = "Orders@19999ms g=\"z\" n=1";
    for (sold, wanted) in [
        ("east", vec![first, "Sold@13000ms g=\"east\"", count]),
        (
            "west",
            vec![
                first,
                "Sold@13000ms g=\"west\"",
                "Open@14999ms g=\"east\"",
                count,
                "Again@19999ms by=\"z\" g=\"east\"",
            ],
        ),
    ] {
        let input = [
            of_group("Order", "east", 0),
            of_group("Sale", "east", 1),
            of_group("Order", "z", 10),
            of_group("Sale", sold, 13),
        ];
        let mut calls = ending_with(&input, &wanted);
        calls[2] = vec!["Orders@9999ms g=\"east\" n=1".to_string()];
        assert_eq!(
            on_every_path(src, &input, &types).await,
            calls,
            "a sale of {sold}"
        );
        for got in after_a_restore(src, &input, &types).await {
            assert_eq!(got, wanted, "a sale of {sold}, after a restore");
        }
    }
}

/// A pattern below a pattern whose wait the end of the input completes,
/// and below both, the first batch within 30 seconds of each match of the
/// lower one. Batches of orders start waits for an alert of their group
/// within 10 seconds, and the alert comes when a shipment sees no count of
/// sales of its group within 20 seconds, over a window of 60 seconds. The
/// batch of `east` at 19.999 s waits until 29.999 s. At the end of the
/// input, the count of sales at 60.999 s completes the alert at 23 s,
/// which the pattern below reads before the batch of `east` at 44.999 s
/// that passes its deadline. The alert of `east` cancels the wait; an
/// alert of `west` does not, and the match, dated at 29.999 s, comes before
/// that batch, which the stream below pairs with it. What the end gives
/// comes in time order. On every path and after a restore.
#[tokio::test]
async fn a_pattern_below_reads_the_match_of_a_pattern_above_before_a_later_result() {
    let src = "event Order:
    g: str

event Ship:
    g: str

event Sale:
    g: str

stream Batch = Order
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Sold = Sale
    .partition_by(g)
    .window(60s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern Unsold =
    Ship as s
    -> NOT Sold where g == s.g
    within 20s

stream Alert = Unsold
    .emit(g: s.g)

pattern Unalerted =
    Batch as b
    -> NOT Alert where g == b.g
    within 10s

stream Quiet = Unalerted
    .emit(g: b.g)

pattern Requeued =
    Quiet as q
    -> Batch as c
    within 30s

stream Again = Requeued
    .emit(g: q.g, n: c.n)
";
    let types = ["Batch", "Sold", "Alert", "Quiet", "Again"];
    let batch = "Batch@44999ms g=\"east\" n=1";
    let sold = "Sold@60999ms g=\"east\" n=1";
    for (shipped, wanted) in [
        ("east", vec!["Alert@23000ms g=\"east\"", batch, sold]),
        (
            "west",
            vec![
                "Alert@23000ms g=\"west\"",
                "Quiet@29999ms g=\"east\"",
                batch,
                "Again@44999ms g=\"east\" n=1",
                sold,
            ],
        ),
    ] {
        let input = [
            of_group("Order", "east", 0),
            of_group("Sale", "east", 1),
            of_group("Ship", shipped, 3),
            of_group("Order", "east", 25),
        ];
        let mut calls = ending_with(&input, &wanted);
        calls[3] = vec!["Batch@19999ms g=\"east\" n=1".to_string()];
        assert_eq!(
            on_every_path(src, &input, &types).await,
            calls,
            "a shipment of {shipped}"
        );
        for got in after_a_restore(src, &input, &types).await {
            assert_eq!(got, wanted, "a shipment of {shipped}, after a restore");
        }
    }
}

/// A restore after the input, into either engine, then the end of the
/// input: the same results as the end of the input of the engine that
/// never stopped.
#[tokio::test]
async fn a_restore_then_the_end_of_the_input_gives_the_same() {
    let cases: [(String, Vec<Event>, &[&str]); 5] = [
        (
            unbatched(HOLD, HOLD, false),
            vec![ev("Ship", "u1", "east", 10), ev("Sale", "u2", "west", 28)],
            &["Batch", "Alert"],
        ),
        (
            batched(HOLD),
            vec![
                ev("Ship", "u1", "east", 10),
                ev("Sale", "u2", "east", 12),
                ev("Sale", "u3", "west", 28),
            ],
            &["Batch", "Kept"],
        ),
        (
            unrefunded(HOLD),
            vec![
                ev("Sale", "u1", "east", 0),
                ev("Sale", "u2", "east", 25),
                ev("Refund", "u3", "north", 26),
            ],
            &["Batch", "Alert"],
        ),
        (
            BURSTS.to_string(),
            bursts_input(),
            &["Batch", "Alert", "Burst"],
        ),
        (SEVERAL.to_string(), several_input(), &SEVERAL_TYPES),
    ];
    for (src, input, types) in cases {
        let whole = run_sync(&src, &input, Feed::OneByOne).calls(types);
        let end = whole.last().unwrap();
        assert!(!end.is_empty(), "{src}");
        for (engine, got) in ["sync", "async"]
            .iter()
            .zip(after_a_restore(&src, &input, types).await)
        {
            assert_eq!(&got, end, "{engine}\n{src}");
        }
    }
}

// ---------------------------------------------------------------- property

/// A seeded generator (SplitMix64): each run draws the same cases.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `lo..=hi`.
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        let span = u64::try_from(hi - lo + 1).unwrap();
        lo + i64::try_from(self.next() % span).unwrap()
    }

    /// True `percent` times in a hundred.
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        let len = i64::try_from(items.len()).unwrap();
        &items[usize::try_from(self.range(0, len - 1)).unwrap()]
    }
}

/// The types from outside of the generated programs.
const OUTSIDE: [&str; 3] = ["A", "B", "C"];

/// A generated program, with what each stream it gives is compared on.
struct Generated {
    src: String,
    /// Each window over a type from outside: its name and that type.
    windows: Vec<(String, &'static str)>,
    /// Each pattern. A pattern reads only the matches of those before it.
    patterns: Vec<Pattern>,
}

/// A generated pattern.
struct Pattern {
    /// The stream that reads it.
    stream: String,
    /// What it starts with, and what it forbids.
    reads: Vec<String>,
    /// Its `within`, in milliseconds.
    within: i64,
    /// Whether the stream that reads it holds a watermark.
    held: bool,
    /// The stream of the window below it, if any.
    below: Option<String>,
}

impl Generated {
    /// Every stream it gives.
    fn streams(&self) -> Vec<&str> {
        let windows = self.windows.iter().map(|(name, _)| name.as_str());
        let patterns = self.patterns.iter().flat_map(|pattern| {
            std::iter::once(pattern.stream.as_str()).chain(pattern.below.as_deref())
        });
        windows.chain(patterns).collect()
    }

    /// The types from outside that feed the pattern that reads `reads`:
    /// those it reads, those the windows it reads count, and those that feed
    /// the patterns whose matches it reads.
    fn feeding<'a>(&'a self, reads: &'a [String]) -> Vec<&'a str> {
        let mut types = Vec::new();
        for read in reads {
            if let Some((_, over)) = self.windows.iter().find(|(name, _)| name == read) {
                types.push(*over);
            } else if let Some(above) = self.patterns.iter().find(|above| above.stream == *read) {
                types.extend(self.feeding(&above.reads));
            } else {
                types.push(read.as_str());
            }
        }
        types
    }
}

/// `.watermark(out_of_order: ...)` three times in ten, of 1 to 20 seconds.
fn maybe_held(rng: &mut Rng) -> String {
    if rng.chance(30) {
        format!("\n    .watermark(out_of_order: {}s)", rng.range(1, 20))
    } else {
        String::new()
    }
}

/// One or two windows, over `A`, then over `A` or `B`, tumbling, keyed by
/// group or sliding, each maybe under a watermark; one to three patterns,
/// each an absence after a type from outside or a window's result, of a
/// type from outside or a window's result, maybe under a watermark below,
/// and maybe with a window below that counts its matches. No pattern reads
/// another's matches, nor the results of two windows over two types.
///
/// In `chains`, the windows are over `A`, two or three patterns read what
/// [`chained`] says, each maybe the matches of those before it, and only
/// the last maybe under a watermark below.
fn generated(rng: &mut Rng, chains: bool) -> Generated {
    let mut src = String::new();
    for ty in OUTSIDE {
        src.push_str(&format!(
            "event {ty}:\n    u: str\n    g: str\n    v: int\n\n"
        ));
    }
    let mut windows = Vec::new();
    let count = rng.range(1, 2);
    for i in 0..count {
        let name = format!("W{i}");
        let over = if i == 0 || chains {
            "A"
        } else {
            *rng.pick(&["A", "B"])
        };
        let held = maybe_held(rng);
        let size = rng.range(5, 30);
        let window = match rng.range(0, 2) {
            0 => format!("\n    .window({size}s)"),
            1 => format!("\n    .partition_by(g)\n    .window({size}s)"),
            _ => format!(
                "\n    .window({size}s, sliding: {}s)",
                rng.range(1, size - 1)
            ),
        };
        src.push_str(&format!(
            "stream {name} = {over}{held}{window}
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

"
        ));
        windows.push((name, over));
    }
    let readable: Vec<String> = OUTSIDE
        .iter()
        .map(|ty| (*ty).to_string())
        .chain(windows.iter().map(|(name, _)| name.clone()))
        .collect();
    let mut patterns: Vec<Pattern> = Vec::new();
    let over = |read: &str| {
        windows
            .iter()
            .find(|(name, _)| name == read)
            .map(|(_, over)| *over)
    };
    let count = if chains {
        rng.range(2, 3)
    } else {
        rng.range(1, 3)
    };
    for j in 0..count {
        let (start, forbidden) = if chains {
            let forbidden_above = patterns.last().map(|above| &above.reads[1]);
            chained(rng, &windows, j, forbidden_above)
        } else {
            let start = rng.pick(&readable).clone();
            let mut forbidden = rng.pick(&readable).clone();
            // Results of windows over two types from outside: the late
            // events close them in two passes, which give the pattern one
            // window's results before the other's, out of time order, as
            // two events close them on the clock; the end of the input
            // gives them in one pass, in time order.
            if let (Some(one), Some(other)) = (over(&start), over(&forbidden)) {
                if one != other {
                    forbidden = "C".to_string();
                }
            }
            (start, forbidden)
        };
        let within = rng.range(5, 30);
        // In a chain, a watermark below a pattern holds its matches on the
        // clock until a later result passes them: the late events then give
        // the patterns below what the end of the input does not
        // ([`check`]). Only the last pattern holds one.
        let held = if chains && j + 1 < count {
            String::new()
        } else {
            maybe_held(rng)
        };
        src.push_str(&format!(
            "pattern P{j} =
    {start} as x
    -> NOT {forbidden} where g == x.g
    within {within}s

stream Q{j} = P{j}{held}
    .emit(g: x.g)

"
        ));
        let below = rng.chance(40).then(|| {
            let size = rng.range(2, 20);
            src.push_str(&format!(
                "stream R{j} = Q{j}
    .window({size}s)
    .aggregate(n: count())
    .emit(n: n)

"
            ));
            format!("R{j}")
        });
        patterns.push(Pattern {
            stream: format!("Q{j}"),
            reads: vec![start, forbidden],
            within: within * 1000,
            held: !held.is_empty(),
            below,
        });
    }
    Generated {
        src,
        windows,
        patterns,
    }
}

/// What the pattern `j` of a chain reads: the event it starts with and the
/// one it forbids. Seven times in ten, the pattern before it gives the
/// first, and then, half the time, the pattern forbids what the one before
/// it forbids; or, three times in ten of those, the pattern before it
/// gives the second. What a pattern forbids is a window's result or a
/// match of a pattern before it: the late event of `A` gives them all in
/// one pass, in time order, as the end of the input does. A late event of
/// the type a pattern forbids would reach the patterns below it before the
/// matches it completes, which come out after it.
fn chained(
    rng: &mut Rng,
    windows: &[(String, &str)],
    j: i64,
    forbidden_above: Option<&String>,
) -> (String, String) {
    let above: Vec<String> = (0..j).map(|i| format!("Q{i}")).collect();
    let derived: Vec<String> = windows
        .iter()
        .map(|(name, _)| name.clone())
        .chain(above.iter().cloned())
        .collect();
    let any: Vec<String> = OUTSIDE
        .iter()
        .map(|ty| (*ty).to_string())
        .chain(derived.iter().cloned())
        .collect();
    match (above.last(), forbidden_above) {
        (Some(last), Some(forbidden)) if rng.chance(70) => {
            if rng.chance(70) {
                let forbids = if rng.chance(50) {
                    forbidden.clone()
                } else {
                    rng.pick(&derived).clone()
                };
                (last.clone(), forbids)
            } else {
                (rng.pick(&any).clone(), last.clone())
            }
        }
        _ => (rng.pick(&any).clone(), rng.pick(&derived).clone()),
    }
}

/// Three to twenty-four events of the types from outside, in time order,
/// half a second to eight seconds apart or at the same time, in two groups.
fn generated_input(rng: &mut Rng) -> Vec<Event> {
    let mut ms = 0;
    (0..rng.range(3, 24))
        .map(|i| {
            ms += rng.range(0, 16) * 500;
            let ty = *rng.pick(&OUTSIDE);
            let group = *rng.pick(&["k", "m"]);
            ev_ms(ty, &format!("u{i}"), group, ms)
        })
        .collect()
}

/// An event of `A` of a group of its own at 0 s, whose windows give results
/// during the input that the patterns of a chain read, then eight to
/// twenty-four events of the types from outside, in time order, half a
/// second to eight seconds apart or at the same time, three in four of
/// one group.
fn chain_input(rng: &mut Rng) -> Vec<Event> {
    let mut ms = 0;
    let mut input = vec![ev_ms("A", "first", "n", 0)];
    input.extend((0..rng.range(8, 24)).map(|i| {
        ms += rng.range(0, 16) * 500;
        let ty = *rng.pick(&OUTSIDE);
        let group = if rng.chance(75) { "k" } else { "m" };
        ev_ms(ty, &format!("u{i}"), group, ms)
    }));
    input
}

/// What `src` gives over `input` one event at a time on the synchronous
/// engine; the other paths give the same results in the same order, with
/// as many dropped as late.
async fn alike_on_every_path(src: &str, input: &[Event], types: &[&str]) -> Run {
    let sync = run_sync(src, input, Feed::OneByOne);
    let all = sync.of(types);
    for (path, run) in [
        (
            "async one by one",
            run_async(src, input, Feed::OneByOne).await,
        ),
        ("sync batch", run_sync(src, input, Feed::Batch)),
        ("async batch", run_async(src, input, Feed::Batch).await),
    ] {
        assert_eq!(run.of(types), all, "{path}\n{src}");
        assert_eq!(run.late, sync.late, "late, {path}\n{src}");
    }
    sync
}

/// The results of `ty` in `run` dated before `until`, shown, in order of
/// what they show.
fn before(run: &Run, ty: &str, until: DateTime<Utc>) -> Vec<String> {
    let mut results: Vec<String> = run
        .out
        .iter()
        .filter(|e| &*e.event_type == ty && e.timestamp < until)
        .map(shown)
        .collect();
    results.sort();
    results
}

/// What a case of the property met.
#[derive(Default)]
struct Met {
    /// Matches of a pattern dated past every event from outside that feeds
    /// it: the end of the input gave each, on the results it gives.
    past_the_input: usize,
    /// Results of a window below a pattern, dated before the pattern's
    /// release, that count such a match.
    below_past_the_input: usize,
    /// Of `past_the_input`, those of a pattern that reads the matches of
    /// another, dated before its cutoff.
    chained_past_the_input: usize,
    /// Matches the end of the input gives that a pattern below starts a
    /// wait on, which a result the end gives, dated later in that wait and
    /// no later than the result that completes the match, cancels: the
    /// pattern below takes the match before that result.
    cancelled_below: usize,
    /// Patterns below one whose forbidden type the input never gave, cut
    /// off at the first match the late events give of the one above.
    cut_off_below: usize,
}

impl Met {
    fn add(&mut self, case: Met) {
        self.past_the_input += case.past_the_input;
        self.below_past_the_input += case.below_past_the_input;
        self.chained_past_the_input += case.chained_past_the_input;
        self.cancelled_below += case.cancelled_below;
        self.cut_off_below += case.cut_off_below;
    }
}

/// The property on one case: `program` over `input`, ended, against the
/// same input followed by one event of each type from outside, of a group
/// of its own, stamped 1 000 seconds after the last, past every deadline
/// and every window, then ended. The late event of `A`, whose windows the
/// patterns read, comes last: the pass that closes them reads the clocks
/// of the other types past every deadline already.
///
/// - A window gives the same results, but for those dated at or after the
///   late events, which they make.
/// - A pattern is released at the end of the input to the latest time of
///   the events from outside that feed it and of the windows' results and
///   matches it reads. It gives nothing dated at or after that time: a
///   wait whose deadline is later stays open, and only the late events'
///   time passes it. Before its cutoff, it gives the same matches as the
///   longer input: the cutoff is its release, or the cutoff of a pattern
///   whose matches it reads, if earlier. Past that, the late events
///   complete the pattern above, and what the pattern below reads differs.
/// - A window below a pattern gives the same results before that time.
/// - Nothing is dropped as late on either.
async fn check(program: &Generated, input: &[Event]) -> Met {
    let types = program.streams();
    let last = input.last().map_or(0, |e| millis(e.timestamp));
    let late_at = last + 1_000_000;
    let mut longer = input.to_vec();
    longer.extend(
        OUTSIDE
            .iter()
            .rev()
            .map(|ty| ev_ms(ty, "late", "late", late_at)),
    );
    let ended = alike_on_every_path(&program.src, input, &types).await;
    let then = alike_on_every_path(&program.src, &longer, &types).await;
    let src = &program.src;
    let shown_input: Vec<String> = input.iter().map(shown).collect();
    let all = DateTime::<Utc>::MAX_UTC;
    for (window, _) in &program.windows {
        assert_eq!(
            before(&ended, window, all),
            before(&then, window, at_ms(late_at)),
            "{window}\n{src}\n{shown_input:#?}"
        );
    }
    let mut met = Met::default();
    // Each pattern's stream, and the cutoff of what reads its matches.
    let mut cutoffs: Vec<(&str, DateTime<Utc>)> = Vec::new();
    // The patterns whose matches the late events may give a stream below
    // after the result that completed them, and the patterns below those.
    let mut unordered: Vec<&str> = Vec::new();
    let read_in_the_input = |ty: &str| {
        input.iter().any(|e| &*e.event_type == ty)
            || given_by(&ended, ..input.len())
                .iter()
                .any(|e| &*e.event_type == ty)
    };
    let late = given_by(&then, input.len()..);
    for pattern in &program.patterns {
        let (stream, reads) = (&pattern.stream, &pattern.reads);
        let feeding = program.feeding(reads);
        let outside = input
            .iter()
            .filter(|e| feeding.contains(&&*e.event_type))
            .map(|e| e.timestamp)
            .max();
        let results = ended
            .out
            .iter()
            .filter(|e| reads.iter().any(|read| **read == *e.event_type))
            .map(|e| e.timestamp)
            .max();
        let Some(released) = outside.max(results) else {
            continue;
        };
        let cutoff = cutoffs
            .iter()
            .filter(|(above, _)| reads.iter().any(|read| read == above))
            .map(|(_, at)| *at)
            .fold(released, DateTime::min);
        // On the clock, a pattern that has read nothing of what it forbids
        // holds its waits until the first of it comes, and completes them
        // as that first result reaches it; a watermark below a pattern
        // holds its matches until a later result passes them. Either way,
        // a stream below that reads that result may take it before the
        // matches. The late events then give the patterns below what the
        // end of the input does not, from the first match they give on.
        let below_unordered = reads.iter().any(|read| unordered.contains(&&**read));
        if below_unordered {
            met.cut_off_below += 1;
        }
        if !read_in_the_input(&reads[1]) || pattern.held || below_unordered {
            unordered.push(stream);
            let first = late
                .iter()
                .filter(|e| *e.event_type == **stream)
                .map(|e| e.timestamp)
                .min();
            cutoffs.push((stream, first.map_or(cutoff, |at| at.min(cutoff))));
        } else {
            cutoffs.push((stream, cutoff));
        }
        let matches = before(&ended, stream, all);
        assert_eq!(
            matches,
            before(&ended, stream, released),
            "{stream}, released at {}ms\n{src}\n{shown_input:#?}",
            millis(released)
        );
        assert_eq!(
            before(&ended, stream, cutoff),
            before(&then, stream, cutoff),
            "{stream}, released at {}ms, cut off at {}ms\n{src}\n{shown_input:#?}",
            millis(released),
            millis(cutoff)
        );
        let past: Vec<DateTime<Utc>> = ended
            .out
            .iter()
            .filter(|e| *e.event_type == **stream && outside.is_none_or(|at| e.timestamp > at))
            .map(|e| e.timestamp)
            .collect();
        met.past_the_input += past.len();
        let chained = cutoffs
            .iter()
            .any(|(above, _)| *above == reads[0] || *above == reads[1]);
        if chained {
            met.chained_past_the_input += past.iter().filter(|at| **at < cutoff).count();
        }
        if let Some(above) = program
            .patterns
            .iter()
            .find(|above| above.stream == reads[0])
        {
            let end = given_by(&ended, input.len()..);
            met.cancelled_below += cancelled_below(end, above, &reads[1], pattern.within)
                .filter(|at| *at < cutoff)
                .count();
        }
        if let Some(below) = &pattern.below {
            let counted = before(&ended, below, cutoff);
            assert_eq!(
                counted,
                before(&then, below, cutoff),
                "{below}, cut off at {}ms\n{src}\n{shown_input:#?}",
                millis(cutoff)
            );
            if past.iter().any(|at| *at < cutoff) {
                met.below_past_the_input += counted.len();
            }
        }
    }
    assert_eq!(ended.late, then.late, "late\n{src}\n{shown_input:#?}");
    met
}

/// What the calls of `run` in `calls` gave: the input's first, the end of
/// the input last.
fn given_by(run: &Run, calls: impl std::ops::RangeBounds<usize>) -> &[Event] {
    let at = |call: usize| if call == 0 { 0 } else { run.marks[call - 1] };
    let from = match calls.start_bound() {
        std::ops::Bound::Included(&call) => at(call),
        std::ops::Bound::Excluded(&call) => at(call + 1),
        std::ops::Bound::Unbounded => 0,
    };
    let to = match calls.end_bound() {
        std::ops::Bound::Included(&call) => at(call + 1),
        std::ops::Bound::Excluded(&call) => at(call),
        std::ops::Bound::Unbounded => run.out.len(),
    };
    &run.out[from..to]
}

/// The deadlines of the waits on the matches of `above` in `given`, which
/// a result of `forbidden` in `given` of the same group cancels: dated
/// later within `within` milliseconds, and no later than the first result
/// in `given` of what `above` forbids past the match, which passes its
/// deadline.
fn cancelled_below<'a>(
    given: &'a [Event],
    above: &'a Pattern,
    forbidden: &'a str,
    within: i64,
) -> impl Iterator<Item = DateTime<Utc>> + 'a {
    let group = |e: &Event| e.get("g").cloned();
    given
        .iter()
        .filter(move |x| *x.event_type == *above.stream)
        .filter(move |x| {
            let Some(passes) = given
                .iter()
                .filter(|r| *r.event_type == *above.reads[1] && r.timestamp > x.timestamp)
                .map(|r| millis(r.timestamp))
                .min()
            else {
                return false;
            };
            given.iter().any(|f| {
                &*f.event_type == forbidden
                    && group(f) == group(x)
                    && f.timestamp > x.timestamp
                    && millis(f.timestamp) <= (millis(x.timestamp) + within).min(passes)
            })
        })
        .map(move |x| at_ms(millis(x.timestamp) + within))
}

/// The property over 400 generated programs, each over its own input.
#[tokio::test]
async fn the_end_of_the_input_gives_what_a_late_event_of_every_type_lets_complete() {
    let mut rng = Rng(0x5EED_A3E0);
    let mut met = Met::default();
    let cases = 400;
    for _ in 0..cases {
        let program = generated(&mut rng, false);
        let input = generated_input(&mut rng);
        met.add(check(&program, &input).await);
    }
    println!(
        "{cases} cases: {} matches past the input, {} results below that count one",
        met.past_the_input, met.below_past_the_input
    );
    assert!(met.past_the_input >= 40, "{}", met.past_the_input);
    assert!(
        met.below_past_the_input >= 5,
        "{}",
        met.below_past_the_input
    );
}

/// The property over 400 generated programs whose patterns read the matches
/// of those before them, in chains of two or three, each over its own
/// input: a pattern below takes each match the end of the input gives
/// before the result that passes its deadline, as on the clock.
#[tokio::test]
async fn patterns_below_patterns_take_at_the_end_what_a_late_event_lets_complete() {
    let mut rng = Rng(0x5EED_A3E1);
    let mut met = Met::default();
    let cases = 400;
    for _ in 0..cases {
        let program = generated(&mut rng, true);
        let input = chain_input(&mut rng);
        met.add(check(&program, &input).await);
    }
    println!(
        "{cases} cases: {} matches past the input, {} of a pattern below another, \
         {} cancelled below by a later result, {} results below that count one, \
         {} patterns below cut off",
        met.past_the_input,
        met.chained_past_the_input,
        met.cancelled_below,
        met.below_past_the_input,
        met.cut_off_below
    );
    assert!(
        met.chained_past_the_input >= 40,
        "{}",
        met.chained_past_the_input
    );
    assert!(met.cancelled_below >= 3, "{}", met.cancelled_below);
}

/// Below an alert: a wait for no result of `read` of its group within 10
/// seconds, or (`answered`) the first such result within 10 seconds.
fn below_the_alert(read: &str, answered: bool) -> String {
    if answered {
        format!(
            "pattern Answered =
    Alert as a
    -> {read} where g == a.g as b
    within 10s

stream Followed = Answered
    .emit(g: a.g, n: b.n)
"
        )
    } else {
        format!(
            "pattern Unanswered =
    Alert as a
    -> NOT {read} where g == a.g
    within 10s

stream Stale = Unanswered
    .emit(g: a.g)
"
        )
    }
}

/// Batches of sales by group over 20 seconds; `between`, which reads them;
/// an alert when a shipment sees no result of `above` of its group within
/// 25 seconds; and below it, [`below_the_alert`] reading `below`.
fn alert_between(between: &str, above: &str, below: &str, answered: bool) -> String {
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

{between}
pattern Unbatched =
    Ship as s
    -> NOT {above} where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)

{}",
        below_the_alert(below, answered)
    )
}

const BIG: &str = "stream Big = Batch\n    .where(n > 0)\n    .emit(g: g, n: n)\n\n";
const COPY: &str = "stream Copy = Batch\n    .emit(g: g, n: n)\n\n";

/// [`on_the_clock`], dated before the shipment and the sale at 1 000 s.
fn on_the_clock_before_them(src: &str, input: &[Event], types: &[&str]) -> Vec<String> {
    let mut clock = input.to_vec();
    clock.extend([
        ev("Ship", "late", "late", 1000),
        ev("Sale", "late", "late", 1000),
    ]);
    let run = run_sync(src, &clock, Feed::OneByOne);
    let before: Vec<Event> = run
        .out
        .into_iter()
        .filter(|e| e.timestamp < at_ms(1_000_000))
        .collect();
    of(&before, types)
}

/// `src` over `input` gives `wanted` of the alerts and of the stream below
/// them at the end of the input, as the clock does: on every path, after a
/// restore.
async fn the_alert_comes_first(src: &str, input: &[Event], wanted: &[&str]) {
    let types = ["Alert", "Stale", "Followed"];
    let got = on_every_path(src, input, &types).await;
    assert_eq!(got, ending_with(input, wanted), "{src}");
    for got in after_a_restore(src, input, &types).await {
        assert_eq!(got, wanted, "after a restore\n{src}");
    }
    assert_eq!(
        on_the_clock_before_them(src, input, &types),
        wanted,
        "on the clock\n{src}"
    );
}

/// The pattern above forbids the results of a stream between the batches
/// and it, a filter or a projection; the pattern below reads the batches.
/// The shipment of `east` at 10 s waits until 35 s. At the end of the
/// input, the big batch of `east` at 37.999 s passes that deadline, and the
/// alert, dated at 35 s, reaches the pattern below before the batch of
/// `east` at 37.999 s, inside its 10 seconds: that batch cancels the wait
/// below, or the pattern below pairs them.
#[tokio::test]
async fn a_pattern_below_reads_the_match_before_a_result_a_stream_between_gives_the_pattern_above()
{
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 18),
        ev("Sale", "u3", "west", 27),
    ];
    let between = [BIG, "stream Big = Batch\n    .emit(g: g, n: n)\n\n"];
    for between in between {
        let src = alert_between(between, "Big", "Batch", false);
        the_alert_comes_first(&src, &input, &["Alert@35000ms g=\"east\""]).await;
        let src = alert_between(between, "Big", "Batch", true);
        let wanted = [
            "Alert@35000ms g=\"east\"",
            "Followed@37999ms g=\"east\" n=1",
        ];
        the_alert_comes_first(&src, &input, &wanted).await;
    }
}

/// The pattern above forbids the results of one stream between, the
/// pattern below those of another, whichever the program declares first;
/// or a `.process()` between gives both, `Hi` to the pattern above and
/// `Lo` to the pattern below, whichever it emits first. The alert of
/// `east`, at 35 s, reaches the pattern below before the result of the
/// batch of `east` at 37.999 s, which cancels the wait below.
#[tokio::test]
async fn a_pattern_below_reads_the_match_before_a_result_of_another_stream_between() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 18),
        ev("Sale", "u3", "west", 27),
    ];
    let alert = ["Alert@35000ms g=\"east\""];
    for between in [format!("{BIG}{COPY}"), format!("{COPY}{BIG}")] {
        let src = alert_between(&between, "Big", "Copy", false);
        the_alert_comes_first(&src, &input, &alert).await;
    }
    for (one, two) in [("Hi", "Lo"), ("Lo", "Hi")] {
        let between = format!(
            "fn split(g: str, n: int):
    emit {one}(g: g, n: n)
    emit {two}(g: g, n: n)

stream Sorted = Batch
    .process(split(g, n))

"
        );
        let src = alert_between(&between, "Hi", "Lo", false);
        the_alert_comes_first(&src, &input, &alert).await;
    }
}

/// The pattern above forbids the results of a window over the batches,
/// over 40 seconds by group; the pattern below reads the batches. The
/// shipment of `east` at 70 s waits until 95 s, and the window of `x` from
/// 81.999 s, which the end of the input closes, passes that deadline at
/// 121.999 s. The alert, dated at 95 s, reaches the pattern below before
/// the batch of `east` at 99.999 s, inside its 10 seconds: that batch
/// cancels the wait below, or the pattern below pairs them.
#[tokio::test]
async fn a_pattern_below_reads_the_match_before_a_result_of_a_window_over_the_window_above() {
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Sale", "u1", "north", 25),
        ev("Sale", "u2", "x", 62),
        ev("Ship", "u3", "east", 70),
        ev("Sale", "u4", "east", 80),
        ev("Sale", "u5", "west", 90),
    ];
    let daily = "stream Daily = Batch
    .partition_by(g)
    .window(40s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

";
    let src = alert_between(daily, "Daily", "Batch", false);
    the_alert_comes_first(&src, &input, &["Alert@95000ms g=\"east\""]).await;
    let src = alert_between(daily, "Daily", "Batch", true);
    let wanted = [
        "Alert@95000ms g=\"east\"",
        "Followed@99999ms g=\"east\" n=1",
    ];
    the_alert_comes_first(&src, &input, &wanted).await;
}

/// A pattern below reads the matches of a pattern above and a type that
/// has nothing to do with them: the session of `B` the end of the input
/// closes at 11 s pairs with the match at 3 s, which the session of `A` at
/// 5 s completes, as on the clock.
#[tokio::test]
async fn a_pattern_below_reads_the_match_before_a_result_of_an_unrelated_type() {
    let src = "event A:
    u: str
    g: str
    v: int

event B:
    u: str
    g: str
    v: int

stream W2 = A
    .window(session: 5s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern P0 =
    A as x
    -> NOT W2 where g == x.g
    within 3s

stream Q0 = P0
    .emit(g: x.g)

stream W1 = B
    .partition_by(g)
    .window(session: 10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern P1 =
    Q0 as x
    -> W1 where g == x.g as y
    within 28s

stream Q1 = P1
    .emit(g: x.g)
";
    let input = [ev("A", "u0", "k", 0), ev("B", "u1", "k", 1)];
    let types = ["W2", "Q0", "W1", "Q1"];
    let wanted = [
        "Q0@3000ms g=\"k\"",
        "W2@5000ms g=\"k\" n=1",
        "W1@11000ms g=\"k\" n=1",
        "Q1@11000ms g=\"k\"",
    ];
    assert_eq!(
        on_every_path(src, &input, &types).await,
        ending_with(&input, &wanted)
    );
    for got in after_a_restore(src, &input, &types).await {
        assert_eq!(got, wanted, "after a restore");
    }
}

/// A window below reads the alerts and the batches merged: at the end of
/// the input it reads the alert at 35 s before the batches, at 37.999 s
/// and 46.999 s, closes each window before what comes past its end, and
/// drops nothing as late.
#[tokio::test]
async fn a_window_below_reads_the_match_and_the_results_merged_in_time_order() {
    let src = format!(
        "{SALE_SHIP}stream Batch = Sale
    .partition_by(g)
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

{BIG}pattern Unbatched =
    Ship as s
    -> NOT Big where g == s.g
    within 25s

stream Alert = Unbatched
    .emit(g: s.g)

stream Mix = merge(Alert, Batch)
    .window(5s)
    .aggregate(n: count())
    .emit(n: n)
"
    );
    let input = [
        ev("Sale", "u0", "north", 0),
        ev("Ship", "u1", "east", 10),
        ev("Sale", "u2", "east", 18),
        ev("Sale", "u3", "west", 27),
    ];
    let types = ["Batch", "Alert", "Mix"];
    let wanted = [
        "Mix@24999ms n=1",
        "Alert@35000ms g=\"east\"",
        "Batch@37999ms g=\"east\" n=1",
        "Mix@39999ms n=2",
        "Batch@46999ms g=\"west\" n=1",
        "Mix@51999ms n=1",
    ];
    let mut calls = ending_with(&input, &wanted);
    calls[3] = vec!["Batch@19999ms g=\"north\" n=1".to_string()];
    assert_eq!(on_every_path(&src, &input, &types).await, calls, "{src}");
    for got in after_a_restore(&src, &input, &types).await {
        assert_eq!(got, wanted, "after a restore\n{src}");
    }
}

/// Sales in a window of 20 seconds whose events go on, and in windows of
/// 10 seconds by group, which a stream below copies.
const IN_TIME_ORDER: &str = "connector Out = console()

event Sale:
    u: str
    g: str
    v: int

stream Sold = Sale
    .window(20s)
    .emit(g: g)
    .to(Out)

stream Batch = Sale
    .partition_by(g)
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Copy = Batch
    .emit(g: g, n: n)
    .to(Out)
";

/// The end of the input gives its results in time order, upstream first at
/// one instant: the sales the window of 20 seconds gives, dated at their
/// own times, before the batches of the windows of 10 seconds, which close
/// first, and each batch before its copy.
#[tokio::test]
async fn the_end_of_the_input_gives_its_results_in_time_order() {
    let input = [
        ev("Sale", "u0", "a", 1),
        ev("Sale", "u1", "b", 3),
        ev("Sale", "u2", "a", 7),
    ];
    let wanted = [
        "Sold@1000ms g=\"a\"",
        "Sold@3000ms g=\"b\"",
        "Sold@7000ms g=\"a\"",
        "Batch@10999ms g=\"a\" n=2",
        "Copy@10999ms g=\"a\" n=2",
        "Batch@12999ms g=\"b\" n=1",
        "Copy@12999ms g=\"b\" n=1",
    ];
    let types = ["Sold", "Batch", "Copy"];
    assert_eq!(
        on_every_path(IN_TIME_ORDER, &input, &types).await,
        ending_with(&input, &wanted)
    );
    for got in after_a_restore(IN_TIME_ORDER, &input, &types).await {
        assert_eq!(got, wanted, "after a restore");
    }
}

#[derive(Default)]
struct Capture(std::sync::Mutex<Vec<Event>>);

#[async_trait::async_trait]
impl varpulis_runtime::sink::Sink for Capture {
    fn name(&self) -> &str {
        "capture"
    }

    async fn send(&self, event: &Event) -> Result<(), varpulis_runtime::sink::SinkError> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }

    async fn flush(&self) -> Result<(), varpulis_runtime::sink::SinkError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), varpulis_runtime::sink::SinkError> {
        Ok(())
    }
}

/// What a stream sends through `.to()` at the end of the input goes stream
/// by stream, each in time order: the sales, at their own times, all
/// together, and the copies of the batches, all together, in time order.
#[tokio::test]
async fn at_the_end_each_stream_sends_what_it_gives_in_time_order() {
    let (tx, _rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, IN_TIME_ORDER);
    let sink = std::sync::Arc::new(Capture::default());
    engine.inject_sink("Out", sink.clone());
    for e in [
        ev("Sale", "u0", "a", 1),
        ev("Sale", "u1", "b", 3),
        ev("Sale", "u2", "a", 7),
    ] {
        engine.process(e).await.unwrap();
    }
    assert!(sink.0.lock().unwrap().is_empty());
    engine.flush_end_of_input().await.unwrap();
    let sent = of(&sink.0.lock().unwrap(), &["Sold", "Copy"]);
    let sold = [
        "Sold@1000ms g=\"a\"",
        "Sold@3000ms g=\"b\"",
        "Sold@7000ms g=\"a\"",
    ];
    let copies = ["Copy@10999ms g=\"a\" n=2", "Copy@12999ms g=\"b\" n=1"];
    let sold_first = [&sold[..], &copies[..]].concat();
    let copies_first = [&copies[..], &sold[..]].concat();
    assert!(sent == sold_first || sent == copies_first, "{sent:?}");
}

/// Sales in a window of 30 seconds whose events go on, and below it a
/// stream that sends each sale through `.to()`, then counts the sales in
/// windows of 5 seconds and sends each count too.
const SENT_BEFORE_ITS_WINDOW: &str = "connector Out = console()

event Sale:
    u: str
    g: str
    v: int

stream Sold = Sale
    .window(30s)
    .emit(g: g)

stream Tally = Sold
    .to(Out)
    .window(5s)
    .aggregate(n: count())
    .emit(n: n)
    .to(Out)
";

/// At the end of the input, the stream below reads the sales at 6 s, 13 s
/// and 20 s, and before each it closes its windows that end by then: it
/// sends the count of the window from 13 s, at 17.999 s, before the sale at
/// 20 s, so what it sends comes in time order, as what the end of the input
/// gives does.
#[tokio::test]
async fn at_the_end_a_stream_closes_its_windows_before_it_reads_past_them() {
    let input = [
        ev("Sale", "u0", "a", 6),
        ev("Sale", "u1", "a", 13),
        ev("Sale", "u2", "a", 20),
    ];
    let wanted = [
        "Sold@6000ms g=\"a\"",
        "Tally@10999ms n=1",
        "Sold@13000ms g=\"a\"",
        "Tally@17999ms n=1",
        "Sold@20000ms g=\"a\"",
        "Tally@24999ms n=1",
    ];
    let (tx, _rx) = mpsc::channel(1 << 16);
    let mut engine = Engine::new(tx);
    load(&mut engine, SENT_BEFORE_ITS_WINDOW);
    let sink = std::sync::Arc::new(Capture::default());
    engine.inject_sink("Out", sink.clone());
    for e in input.clone() {
        engine.process(e).await.unwrap();
    }
    assert!(sink.0.lock().unwrap().is_empty());
    engine.flush_end_of_input().await.unwrap();
    let types = ["Sold", "Tally"];
    assert_eq!(of(&sink.0.lock().unwrap(), &types), wanted);
    assert_eq!(
        on_every_path(SENT_BEFORE_ITS_WINDOW, &input, &types).await,
        ending_with(&input, &wanted)
    );
}

/// Batches of a 20-second window over the sales, two streams that read
/// them, `first` declared before `second`, and below both a pattern that
/// pairs a big batch with the copy of its group that follows it.
fn read_by_two(first: &str, second: &str) -> String {
    format!(
        "{SALE_SHIP}stream Batch = Sale
    .window(20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

{first}{second}pattern Paired =
    Big as x
    -> Copy where g == x.g as y
    within 4s

stream Both = Paired
    .emit(g: x.g)
"
    )
}

/// At the end of the input, the batch of `east` at 29.999 s reaches the big
/// batches and the copies at once. At that instant the two streams give what
/// they make of it in the order the program declares them, as on the clock:
/// the pattern below pairs the big batch with the copy when the big batches
/// come first, and not when the copies do.
#[tokio::test]
async fn at_one_instant_the_streams_that_read_a_result_give_in_the_order_they_are_declared() {
    let input = [ev("Sale", "u0", "east", 10)];
    let types = ["Big", "Copy", "Both"];
    let big = "Big@29999ms g=\"east\" n=1";
    let copy = "Copy@29999ms g=\"east\" n=1";
    for (src, wanted) in [
        (
            read_by_two(BIG, COPY),
            vec![big, copy, "Both@29999ms g=\"east\""],
        ),
        (read_by_two(COPY, BIG), vec![copy, big]),
    ] {
        let got = on_every_path(&src, &input, &types).await;
        assert_eq!(got, ending_with(&input, &wanted), "{src}");
        for got in after_a_restore(&src, &input, &types).await {
            assert_eq!(got, wanted, "after a restore\n{src}");
        }
        assert_eq!(
            on_the_clock_before_them(&src, &input, &types),
            wanted,
            "on the clock\n{src}"
        );
    }
}
