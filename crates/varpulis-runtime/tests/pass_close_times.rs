//! A pass of several streams closes each on the close times it has at its
//! turn.
//!
//! No clock of an input type moves in a pass: a pass reads the clocks of the
//! types feeding its streams once, as it starts, and the next pass reads
//! them again, wherever the input, the idle clock or a restore has taken
//! them since. What does move in a pass is the clock of an absence below
//! another one: it waits for the earliest deadline of the one above, until
//! the pass has given its match.

use chrono::{DateTime, Utc};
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

/// `src` over `input`, then the end of the input.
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
/// the same calls, one event at a time and in one batch.
#[test]
fn each_pass_of_several_streams_closes_on_the_clock_its_event_moved() {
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
            let run = shown_calls(&run_sync(&both, &input, feed), &[name]);
            assert_eq!(run, wanted, "{feed:?} {name}");
        }
    }
}

/// `G` waits 25 s after each result of `Y` for a result of `X` in its
/// group. Every clock is held back ten minutes.
const TWO_ABOVE: &str = "stream X = A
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
fn two_above_input() -> Vec<Event> {
    let mut input: Vec<Event> = (0..30).map(|i| ev("A", 1 + i * 5)).collect();
    input.push(ev("A", 2000));
    input
}

/// What the pass of the event at 2,000 s gives first: the windows of `Y`
/// and the waits their results start, each at its time. The first result of
/// `X`, at 61 s, cancels the waits that end after it. It comes before the one
/// `Y` gives at that instant, as the program declares them.
const IN_ORDER: [&str; 11] = [
    "Y@10999999999 g=\"k\" n=2",
    "Y@20999999999 g=\"k\" n=2",
    "Y@30999999999 g=\"k\" n=2",
    "Q@35999999999 g=\"k\" n=2",
    "Y@40999999999 g=\"k\" n=2",
    "Q@45999999999 g=\"k\" n=2",
    "Y@50999999999 g=\"k\" n=2",
    "Q@55999999999 g=\"k\" n=2",
    "X@60999999999 g=\"k\" n=12",
    "Y@60999999999 g=\"k\" n=2",
    "Y@70999999999 g=\"k\" n=2",
];

/// The waits below two windows end at their deadlines, between the closes
/// of those windows, before `X` has given anything: what feeds it has been
/// read past them. One event at a time and in one batch.
#[test]
fn the_waits_below_two_windows_end_between_their_closes() {
    let src = format!("{A}{TWO_ABOVE}");
    let input = two_above_input();
    for feed in FEEDS {
        let calls = run_sync(&src, &input, feed);
        let pass = &calls[calls.len() - 2];
        let got = of(pass, &["X", "Y", "Q"]);
        assert_eq!(got[..IN_ORDER.len()], IN_ORDER, "{feed:?}: {got:?}");
    }
}

/// A snapshot taken before the event at 2,000 s, restored into the engine
/// that has read it since, takes the clocks back: the pass of that event,
/// fed again, gives what it gives with no restore, and so does the end of
/// the input. The same snapshot restored into a fresh engine gives the same.
#[test]
fn a_restore_to_before_a_pass_gives_it_again() {
    let src = format!("{A}{TWO_ABOVE}");
    let input = two_above_input();
    let (before, jump) = input.split_at(input.len() - 1);
    let wanted = shown_calls(&run_sync(&src, &input, Feed::Each), &["X", "Y", "Q"]);
    let wanted = &wanted[wanted.len() - 2..];
    assert_eq!(wanted[0][..IN_ORDER.len()], IN_ORDER);

    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    for e in before {
        engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
    }
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    let passed = engine.process_batch_sync_collect(jump.to_vec()).unwrap();
    assert_eq!(of(&passed, &["X", "Y", "Q"])[..IN_ORDER.len()], IN_ORDER);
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

/// `G` waits five seconds after each `B` for a result of `X`, a window over
/// `A`; `Q` takes the matches by group.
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

/// `A` at 5 s, waits of two groups, whose ends take turns, then `A` at
/// 100 s, whose pass ends them all.
fn ended_together_input() -> Vec<Event> {
    vec![
        ev_of("A", "z", "z", 5),
        ev_of("B", "a1", "ka", 10),
        ev_of("B", "b1", "kb", 15),
        ev_of("B", "a2", "ka", 20),
        ev_of("A", "z", "z", 100),
    ]
}

/// What the pass of the event at 100 s gives: the matches of the waits, by
/// their deadlines and not group after group, then the result of `X`, which
/// ends later.
const ENDED: [&str; 4] = [
    "Q@15000000000 u=\"a1\"",
    "Q@20000000000 u=\"b1\"",
    "Q@25000000000 u=\"a2\"",
    "X@64999999999 g=\"z\" n=1",
];

/// The waits of several groups that one pass ends come in time order, and in
/// time order with the window above them, one event at a time and in one
/// batch.
#[test]
fn the_waits_a_pass_ends_come_in_time_order_whatever_their_group() {
    let input = ended_together_input();
    for feed in FEEDS {
        let calls = shown_calls(&run_sync(ENDED_TOGETHER, &input, feed), &["X", "Q"]);
        let (end, pass) = (calls.last().unwrap(), &calls[calls.len() - 2]);
        assert_eq!(pass, &ENDED, "{feed:?}: {calls:?}");
        // The window that opens at 100 s.
        assert_eq!(end, &["X@159999999999 g=\"z\" n=1"], "{feed:?}: {calls:?}");
    }
}

/// `G` waits five seconds after each `B` for a result of `X`, the matches of
/// `P`; `Q` takes the matches by group. `P` reads `A` and `C` through `A2`
/// and `C2`, which drop the events that only move the clocks. They give what
/// they keep under their own names (`EMIT`), or only filter, and `P` reads
/// `A` and `C` themselves.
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
    .where(u == \"z\")EMIT

stream C2 = C
    .where(u == \"x\")EMIT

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

/// `A` at 8 s, which starts the wait of `P`, up to 68 s; waits of `G` in
/// three groups, two of which begin around that end; then `A` and `C` at
/// 100 s, which `P` does not read and which move the clocks past them all.
fn pattern_above_input() -> Vec<Event> {
    vec![
        ev_of("C", "x", "zx", 5),
        ev_of("A", "z", "z", 8),
        ev_of("B", "a1", "ka", 10),
        ev_of("B", "b1", "kb", 15),
        ev_of("B", "a2", "ka", 20),
        ev_of("B", "z1", "z", 66),
        ev_of("B", "b2", "kb", 70),
        ev_of("A", "s", "zs", 100),
        ev_of("C", "c", "zc", 100),
    ]
}

/// What the pass of the last event gives: the matches of the waits of `G`
/// that end before the wait of `P`, then the match of `P`, which cancels the
/// wait of its group, then the match of the wait that ends after it.
const PATTERN_ENDED: [&str; 5] = [
    "Q@15000000000 u=\"a1\"",
    "Q@20000000000 u=\"b1\"",
    "Q@25000000000 u=\"a2\"",
    "X@68000000000 g=\"z\"",
    "Q@75000000000 u=\"b2\"",
];

/// The waits below an absence end at their deadlines as the pass goes, none
/// past the earliest deadline of the absence above before it has given its
/// match, which cancels the wait it falls in. One event at a time and in one
/// batch.
#[test]
fn the_waits_below_an_absence_end_around_its_match_in_time_order() {
    let input = pattern_above_input();
    for emit in ["\n    .emit(g: g)", ""] {
        let src = PATTERN_ABOVE.replace("EMIT", emit);
        for feed in FEEDS {
            let calls = run_sync(&src, &input, feed);
            let shown = shown_calls(&calls, &["X", "Q"]);
            let (pass, rest) = shown[..shown.len() - 1].split_last().unwrap();
            assert_eq!(pass, &PATTERN_ENDED, "{emit} {feed:?}: {shown:?}");
            assert!(
                rest.iter().chain(shown.last()).all(Vec::is_empty),
                "{emit} {feed:?}: {shown:?}"
            );
        }
    }
}
