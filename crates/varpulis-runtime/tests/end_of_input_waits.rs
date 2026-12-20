//! The end of the input completes every wait its results pass.
//!
//! At the end of a bounded input nothing more comes. Every wait whose
//! deadline the latest event or result of a type its pattern reads has
//! passed completes, dated at its deadline, whatever `.watermark()` sits
//! above or below the pattern. The results of the windows the end of the
//! input closes count among them, whatever type of the pattern they carry.
//! A result before the deadline that the wait forbids cancels it, as on the
//! clock. A wait whose deadline nothing has passed stays open. A stream
//! below the pattern takes the match before it closes the window that
//! holds its time. The same on both engines, one event at a time and in one
//! batch, and after a restore.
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
/// after the batch. A watermark of 15 seconds above the pattern, below it,
/// or both, holds nothing back at the end of the input.
#[tokio::test]
async fn a_result_of_the_end_past_the_deadline_completes_the_wait_whatever_watermark_holds_it() {
    let input = [ev("Ship", "u1", "east", 10), ev("Sale", "u2", "west", 28)];
    let wanted = ending_with(
        &input,
        &[
            "Batch@47999ms g=\"west\" n=1",
            "Alert@35000ms g=\"east\" u=\"u1\"",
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
/// batch, at 47.999 s, passes the deadline: the match comes right after it,
/// dated at 35 s, with or without a watermark.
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
            "Batch@47999ms g=\"west\" n=1",
            "Kept@35000ms n=1 u=\"u1\"",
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
/// after it, with or without a watermark. A refund of `east` at 26 s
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
            [vec![], vec![first], vec![], vec![last, alert]],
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
/// nothing from outside passes. At the end of the input, the window below
/// would close at 40.999 s, before the batch of `east` at 41.999 s that
/// passes that deadline: it waits for that batch and the match it
/// completes, and counts both matches. Nothing is late.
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
            "Batch@41999ms g=\"east\" n=1",
            "Alert@39999ms g=\"west\" n=1",
            "Burst@40999ms n=2",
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
/// of the sale of `east` at 0 s. Each match comes right after the result
/// that passes its deadline. The shipment of `east` at 30 s waits until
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
            "Batch@40999ms g=\"west\" n=1",
            "NoRefund@34999ms g=\"east\" n=1",
            "Crate@59999ms g=\"east\" n=1",
            "Loose@40000ms g=\"east\" u=\"a\"",
        ],
    ];
    assert_eq!(got, wanted);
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
    /// Each stream that reads a pattern: its name, the types its pattern
    /// reads, and the stream of the window below it, if any.
    patterns: Vec<(String, Vec<String>, Option<String>)>,
}

impl Generated {
    /// Every stream it gives.
    fn streams(&self) -> Vec<&str> {
        let windows = self.windows.iter().map(|(name, _)| name.as_str());
        let patterns = self
            .patterns
            .iter()
            .flat_map(|(name, _, below)| std::iter::once(name.as_str()).chain(below.as_deref()));
        windows.chain(patterns).collect()
    }

    /// The types from outside that feed the pattern that reads `reads`:
    /// those it reads, and those the windows it reads count.
    fn feeding<'a>(&'a self, reads: &'a [String]) -> Vec<&'a str> {
        reads
            .iter()
            .map(|read| {
                self.windows
                    .iter()
                    .find(|(name, _)| name == read)
                    .map_or(read.as_str(), |(_, over)| over)
            })
            .collect()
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
fn generated(rng: &mut Rng) -> Generated {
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
        let over = if i == 0 { "A" } else { *rng.pick(&["A", "B"]) };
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
    let mut patterns = Vec::new();
    let over = |read: &str| {
        windows
            .iter()
            .find(|(name, _)| name == read)
            .map(|(_, over)| *over)
    };
    for j in 0..rng.range(1, 3) {
        let start = rng.pick(&readable).clone();
        let mut forbidden = rng.pick(&readable).clone();
        // Results of windows over two types from outside: the late events
        // close them in two passes, which give the pattern one window's
        // results before the other's, out of time order, as two events
        // close them on the clock; the end of the input gives them in one
        // pass, in time order.
        if let (Some(one), Some(other)) = (over(&start), over(&forbidden)) {
            if one != other {
                forbidden = "C".to_string();
            }
        }
        let within = rng.range(5, 30);
        let held = maybe_held(rng);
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
        patterns.push((format!("Q{j}"), vec![start, forbidden], below));
    }
    Generated {
        src,
        windows,
        patterns,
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
}

/// The property on one case: `program` over `input`, ended, against the
/// same input followed by one event of each type from outside, of a group
/// of its own, stamped 1 000 seconds after the last, past every deadline
/// and every window, then ended.
///
/// - A window gives the same results, but for those dated at or after the
///   late events, which they make.
/// - A pattern is released at the end of the input to the latest time of
///   the events from outside that feed it and of the windows' results it
///   reads. It gives the same matches as the longer input gives before
///   that time; a wait whose deadline is later stays open, and only the
///   late events' time passes it.
/// - A window below a pattern gives the same results before that time.
/// - Nothing is dropped as late on either.
async fn check(program: &Generated, input: &[Event]) -> Met {
    let types = program.streams();
    let last = input.last().map_or(0, |e| millis(e.timestamp));
    let late_at = last + 1_000_000;
    let mut longer = input.to_vec();
    longer.extend(OUTSIDE.map(|ty| ev_ms(ty, "late", "late", late_at)));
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
    for (stream, reads, below) in &program.patterns {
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
        let matches = before(&ended, stream, all);
        assert_eq!(
            matches,
            before(&then, stream, released),
            "{stream}, released at {}ms\n{src}\n{shown_input:#?}",
            millis(released)
        );
        let past: Vec<DateTime<Utc>> = ended
            .out
            .iter()
            .filter(|e| *e.event_type == **stream && outside.is_none_or(|at| e.timestamp > at))
            .map(|e| e.timestamp)
            .collect();
        met.past_the_input += past.len();
        if let Some(below) = below {
            let counted = before(&ended, below, released);
            assert_eq!(
                counted,
                before(&then, below, released),
                "{below}, released at {}ms\n{src}\n{shown_input:#?}",
                millis(released)
            );
            if past.iter().any(|at| *at < released) {
                met.below_past_the_input += counted.len();
            }
        }
    }
    assert_eq!(ended.late, then.late, "late\n{src}\n{shown_input:#?}");
    met
}

/// The property over 400 generated programs, each over its own input.
#[tokio::test]
async fn the_end_of_the_input_gives_what_a_late_event_of_every_type_lets_complete() {
    let mut rng = Rng(0x5EED_A3E0);
    let mut met = Met::default();
    let cases = 400;
    for _ in 0..cases {
        let program = generated(&mut rng);
        let input = generated_input(&mut rng);
        let case = check(&program, &input).await;
        met.past_the_input += case.past_the_input;
        met.below_past_the_input += case.below_past_the_input;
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
