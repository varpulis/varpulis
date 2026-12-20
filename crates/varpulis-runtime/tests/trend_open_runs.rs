//! One run per trend. A trend has one run per group: it starts at the last
//! event before the trend's first point, and while the trend lasts an event
//! that does not continue it opens no other run. A trend that ends the
//! pattern ends at the first event of its type that does not continue it;
//! that event is not in the trend, and opens the next run, under `.stnm()`
//! as under the default.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_core::ast::Stmt;
use varpulis_core::Value;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::engine::compiler::compile_sase_pattern_expr;
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::sase::{EmissionMode, MatchResult, SaseEngine, SasePattern};
use varpulis_runtime::{Engine, Event, LossCounters};

const BASE: i64 = 1_600_002_000;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(BASE + secs, 0).unwrap()
}

/// An event of `event_type` from user `u` in group `g`, `secs` after the
/// start, with the value `v`.
fn ev(event_type: &str, u: &str, g: &str, v: i64, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("g", g)
        .with_field("v", v)
}

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let millis = (e.timestamp - at(0)).num_milliseconds();
    format!("{}@{millis}ms {}", e.event_type, fields.join(" "))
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

/// What a run of the program gave: its results in order, and where the
/// results stood after each call, the end of the input last.
struct Run {
    out: Vec<Event>,
    marks: Vec<usize>,
}

impl Run {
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

/// What each call gave of `types`, the end of the input last.
fn calls(run: &Run, types: &[&str]) -> Vec<Vec<String>> {
    let mut from = 0;
    run.marks
        .iter()
        .map(|&to| {
            let call = of(&run.out[from..to], types);
            from = to;
            call
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Feed {
    Each,
    Batch,
}

const FEEDS: [Feed; 2] = [Feed::Each, Feed::Batch];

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
    Run { out, marks }
}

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
    Run { out, marks }
}

/// What `src` gives over `input` on both engines, one event at a time and
/// in one batch: the matches of `matches`, the same on every path, and
/// what each call gives one event at a time, the end of the input last.
async fn on_every_path(
    src: &str,
    input: &[Event],
    matches: &[&str],
) -> (Vec<String>, Vec<Vec<String>>) {
    let one_by_one = run_sync(src, input, Feed::Each);
    let wanted = one_by_one.of(matches);
    let per_call = calls(&one_by_one, matches);
    assert_eq!(
        calls(&run_async(src, input, Feed::Each).await, matches),
        per_call,
        "async, one at a time"
    );
    for feed in FEEDS {
        assert_eq!(
            run_sync(src, input, feed).of(matches),
            wanted,
            "sync {feed:?}"
        );
        assert_eq!(
            run_async(src, input, feed).await.of(matches),
            wanted,
            "async {feed:?}"
        );
    }
    (wanted, per_call)
}

const T1: &str = "event T1:
    u: str
    g: str
    v: int

";

const EVENTS: &str = "event T1:
    u: str
    g: str
    v: int

event U1:
    u: str
    g: str

";

/// T1 events of group `k`, one a second from the start, with these
/// values, each named after its place (`e0`, `e1`, ...).
fn series(values: &[i64]) -> Vec<Event> {
    values
        .iter()
        .enumerate()
        .map(|(i, &v)| ev("T1", &format!("e{i}"), "k", v, i as i64))
        .collect()
}

/// [`series`], then a U1 a second after the last.
fn then_u(values: &[i64]) -> Vec<Event> {
    let mut input = series(values);
    input.push(
        Event::new("U1")
            .with_timestamp(at(values.len() as i64))
            .with_field("u", "u")
            .with_field("g", "k"),
    );
    input
}

/// A U1 from `u`, of group `k`, `secs` after the start.
fn u1(u: &str, secs: i64) -> Event {
    Event::new("U1")
        .with_timestamp(at(secs))
        .with_field("u", u)
        .with_field("g", "k")
}

/// A fall from 10 to 1, then a rise from 2 to 11, then 0.
fn fall_then_rise() -> Vec<i64> {
    let mut values: Vec<i64> = (1..=10).rev().collect();
    values.extend(2..=11);
    values.push(0);
    values
}

/// What `stream R = <pattern>` gives over `input` on every path.
async fn gives(pattern: &str, input: &[Event]) -> Vec<String> {
    program_gives(&format!("stream R = {pattern}\n"), input).await
}

/// What the stream `R` of `program` gives over `input` on every path.
async fn program_gives(program: &str, input: &[Event]) -> Vec<String> {
    let src = format!("{EVENTS}{program}");
    on_every_path(&src, input, &["R"]).await.0
}

/// A pattern that starts with a trend of T1, then a U1, read by `R`;
/// `bounds` after the pattern (`within 5s`).
fn trend_then_u(bounds: &str) -> String {
    format!(
        "pattern P = all T1.increasing(v) as t -> U1 as u{bounds}
stream R = P
    .emit(first: first(t).v, top: t.v, n: count(t))
"
    )
}

/// A run waiting for its trend's first point gives way to an event that its
/// trend's comparison refuses: the 1 at 13 s, not above the 1 at 9 s, opens
/// the run that takes the place of the 9 s one, and that run gives the
/// match, as without the 1 at 9 s.
#[tokio::test]
async fn an_event_a_waiting_run_refuses_opens_the_run_that_takes_its_place() {
    let t1 = |u: &str, v: i64, secs: i64| ev("T1", u, "k", v, secs);
    let patterns = [
        (
            "increasing",
            "stream R = T1 as s
    -> all T1.increasing(v) as t
    .partition_by(g)
    .within(5s)
    .emit(u: s.u, n: count(t))
",
        ),
        (
            "written out",
            "stream R = T1 as s
    -> all T1 where v > t.v as t
    .partition_by(g)
    .within(5s)
    .longest()
    .emit(u: s.u, n: count(t))
",
        ),
    ];
    let wanted = ["R@18000ms n=1 u=\"b\""];
    for (name, pattern) in patterns {
        let src = format!("{T1}{pattern}");
        let without_a = vec![t1("b", 1, 13), t1("c", 2, 15), t1("z", 0, 40)];
        let (got, _) = on_every_path(&src, &without_a, &["R"]).await;
        assert_eq!(got, wanted, "{name}, without a");
        let with_a = vec![
            t1("a", 1, 9),
            t1("b", 1, 13),
            t1("c", 2, 15),
            t1("z", 0, 40),
        ];
        let (got, _) = on_every_path(&src, &with_a, &["R"]).await;
        assert_eq!(got, wanted, "{name}, with a, whose run takes nothing");
    }
}

/// A run of one group keeps no run of another group from opening, whether
/// the condition compares with the anchor (`v > s.v`) or with the closure's
/// own alias (`v > t.v`): the run of group `k` refuses the events of `m` on
/// the key, and `m`'s run gives its match, as without `k`'s.
#[tokio::test]
async fn a_run_of_one_group_keeps_no_run_of_another_from_opening() {
    let t1 = |u: &str, g: &str, v: i64, secs: i64| ev("T1", u, g, v, secs);
    let pattern = |cond: &str| {
        format!(
            "stream R = T1 as s
    -> all T1 where g == s.g and {cond} as t
    .within(5s)
    .longest()
    .emit(u: s.u, n: count(t))
"
        )
    };
    let wanted = ["R@15000ms n=1 u=\"b\""];
    let without_a = vec![
        t1("b", "m", 1, 10),
        t1("c", "m", 2, 11),
        t1("z", "m", 0, 40),
    ];
    let with_a = vec![
        t1("a", "k", 1, 9),
        t1("b", "m", 1, 10),
        t1("c", "m", 2, 11),
        t1("z", "m", 0, 40),
    ];
    // The condition on `s`: `a` changes nothing.
    let on_s = format!("{T1}{}", pattern("v > s.v"));
    assert_eq!(on_every_path(&on_s, &without_a, &["R"]).await.0, wanted);
    assert_eq!(on_every_path(&on_s, &with_a, &["R"]).await.0, wanted);
    // The condition on `t`, its own alias.
    let on_t = format!("{T1}{}", pattern("v > t.v"));
    assert_eq!(
        on_every_path(&on_t, &without_a, &["R"]).await.0,
        wanted,
        "without a"
    );
    assert_eq!(
        on_every_path(&on_t, &with_a, &["R"]).await.0,
        wanted,
        "with a, of another group"
    );
}

/// A run that refuses an event of another group refuses it on the group's
/// condition, not on the trend's comparison: it keeps its place, and the
/// run that event opens takes nothing from it.
#[tokio::test]
async fn a_run_waiting_for_its_trend_keeps_its_place_against_another_group() {
    let t1 = |u: &str, g: &str, v: i64, secs: i64| ev("T1", u, g, v, secs);
    let input = vec![
        t1("a", "k", 1, 9),
        t1("b", "m", 1, 10),
        t1("c", "k", 2, 11),
        t1("z", "k", 0, 40),
    ];
    let keyed = "T1 as s
    -> all T1 where g == s.g and v > t.v as t
    .within(5s)
    .emit(u: s.u, n: count(t))";
    assert_eq!(gives(keyed, &input).await, ["R@14000ms n=1 u=\"a\""]);
    let partitioned = "T1 as s
    -> all T1.increasing(v) as t
    .partition_by(g)
    .within(5s)
    .emit(u: s.u, n: count(t))";
    assert_eq!(gives(partitioned, &input).await, ["R@14000ms n=1 u=\"a\""]);
}

/// A fall, then a rise: the rise's run starts at its lowest point, the last
/// event before its first point. Each point of the fall opened a run that
/// gave way to the next, lower one.
#[tokio::test]
async fn a_trend_starts_at_the_last_event_before_its_first_point() {
    let input = series(&fall_then_rise());
    let pattern = "T1 as s
    -> all T1.increasing(v) as t
    .emit(s: s.v, first: first(t).v, top: t.v, n: count(t))";
    assert_eq!(
        gives(pattern, &input).await,
        ["R@20000ms first=2 n=10 s=1 top=11"]
    );
    // `within` ends the trend as it ends its run, and the next event
    // starts the next.
    let within = "T1 as s
    -> all T1.increasing(v) as t
    .within(5s)
    .emit(s: s.v, first: first(t).v, top: t.v, n: count(t))";
    assert_eq!(
        gives(within, &input).await,
        [
            "R@14000ms first=2 n=5 s=1 top=6",
            "R@20000ms first=8 n=4 s=7 top=11"
        ]
    );
}

/// A pattern that starts with a trend: a run that holds only the trend's
/// first point gives way to a lower one, so the trend starts at the last
/// event before its rise; once the trend has risen, an event that does not
/// continue it opens no run.
#[tokio::test]
async fn a_pattern_that_starts_with_a_trend_starts_it_at_the_last_event_before_its_rise() {
    let program = trend_then_u("");
    // A rise with dips: the dips open no run.
    assert_eq!(
        program_gives(&program, &then_u(&[10, 20, 15, 30, 25, 40, 35, 50, 0])).await,
        ["R@9000ms first=10 n=5 top=50"]
    );
    // A fall, then a rise.
    assert_eq!(
        program_gives(&program, &then_u(&fall_then_rise())).await,
        ["R@21000ms first=1 n=11 top=11"]
    );
    // Two rises, the second below the first's top: its points are dips.
    assert_eq!(
        program_gives(&program, &then_u(&[1, 2, 3, 0, 1, 2, -1])).await,
        ["R@7000ms first=1 n=3 top=3"]
    );
    // `within` bounds the trend's run from its first point: the run of
    // the rise from 1 ends at 14 s, the one from 7 (15 s) does not reach
    // the U at 21 s, and the 0, a dip of the second rise, opens no run.
    assert_eq!(
        program_gives(&trend_then_u(" within 5s"), &then_u(&fall_then_rise())).await,
        Vec::<String>::new()
    );
}

/// A run that holds only its trend's base gives way though it has started
/// an alternative of the `or` after the trend: the alternative goes on
/// without it. The 2 takes the place of the 3, and the trend from the 2
/// alone reaches the `d`.
#[tokio::test]
async fn a_run_that_gives_way_leaves_the_alternatives_it_started() {
    let program = "pattern P = all T1.increasing(v) as t
    -> ((U1 as u -> U1 as w) or T1 where v < 0 as d)
stream R = P
    .emit(first: first(t).v, top: t.v, n: count(t), d: d.v)
";
    let t1 = |v: i64, secs: i64| ev("T1", "t", "k", v, secs);
    let input = vec![t1(3, 0), u1("u1", 1), t1(2, 2), t1(4, 3), t1(-1, 4)];
    assert_eq!(
        program_gives(program, &input).await,
        ["R@4000ms d=-1 first=2 n=2 top=4"]
    );
}

/// A rise, then a drop below its base: the base is the last event before
/// the rise, and the dips of the rise open no run.
#[tokio::test]
async fn a_rise_then_a_drop_measures_the_drop_from_the_base_of_the_rise() {
    let pattern = "T1 as s
    -> all T1.increasing(v) as t
    -> T1 where v < s.v as d
    .emit(s: s.v, top: t.v, n: count(t), d: d.v)";
    assert_eq!(
        gives(pattern, &series(&[20, 15, 25, 18, 10])).await,
        ["R@4000ms d=10 n=1 s=15 top=25"]
    );
    assert_eq!(
        gives(pattern, &series(&[30, 15, 18, 20, 12])).await,
        ["R@4000ms d=12 n=2 s=15 top=20"]
    );
    assert_eq!(
        gives(pattern, &series(&[10, 20, 15, 30, 25, 40, 5])).await,
        ["R@6000ms d=5 n=3 s=10 top=40"]
    );
}

/// The event that ends a trend is not in it: under `.stnm()` it opens the
/// next run, as under the default.
#[tokio::test]
async fn under_stnm_the_event_that_ends_a_trend_opens_the_next_run() {
    for strategy in ["", "\n    .stnm()"] {
        let pattern = format!(
            "T1 as s
    -> all T1.increasing(v) as t{strategy}
    .emit(s: s.v, top: t.v, n: count(t))"
        );
        assert_eq!(
            gives(&pattern, &series(&[10, 20, 15, 30, 25, 40, 35, 50, 0])).await,
            [
                "R@2000ms n=1 s=10 top=20",
                "R@4000ms n=1 s=15 top=30",
                "R@6000ms n=1 s=25 top=40",
                "R@8000ms n=1 s=35 top=50"
            ],
            "{strategy:?}"
        );
        assert_eq!(
            gives(&pattern, &series(&[1, 2, 3, 0, 1, 2, -1])).await,
            ["R@3000ms n=2 s=1 top=3", "R@6000ms n=2 s=0 top=2"],
            "{strategy:?}"
        );
    }
}

/// The anchor of a trend is the last event before its first point, also
/// for a condition that reads the anchor otherwise. Under
/// `v < s.v + 10`, the 12 rises from the 5, not from the 10 before it; the
/// 16, too far above the 5, starts no trend, though it is within 10 of the
/// 10.
#[tokio::test]
async fn a_condition_on_the_anchor_reads_the_last_event_before_the_trend() {
    let pattern = "T1 as s
    -> all T1 where v > t.v and v < s.v + 10 as t
    .emit(s: s.v, top: t.v, n: count(t))";
    assert_eq!(
        gives(pattern, &series(&[10, 5, 12, 0])).await,
        ["R@3000ms n=1 s=5 top=12"]
    );
    assert_eq!(
        gives(pattern, &series(&[10, 5, 16, 0])).await,
        Vec::<String>::new()
    );
}

/// A step before the anchor follows the selection: under the default,
/// each event that starts the pattern opens a run, whatever runs are open,
/// and each run takes its own anchor and trend. The trend's comparison
/// reads no event of another type, though it carries the field compared.
#[tokio::test]
async fn an_event_of_another_type_opens_its_run_while_a_trend_lasts() {
    let pattern = "U1 as a
    -> T1 as s
    -> all T1.increasing(v) as t
    .emit(a: a.u, s: s.v, top: t.v, n: count(t))";
    let t1 = |v: i64, secs: i64| ev("T1", "t", "k", v, secs);
    let start = |u: &str, secs: i64| u1(u, secs).with_field("v", 9);
    let input = vec![
        start("a0", 0),
        t1(1, 1),
        t1(2, 2),
        start("a1", 3),
        t1(3, 4),
        t1(4, 5),
        t1(0, 6),
    ];
    assert_eq!(
        gives(pattern, &input).await,
        [
            "R@6000ms a=\"a0\" n=3 s=1 top=4",
            "R@6000ms a=\"a1\" n=1 s=3 top=4"
        ]
    );
}

/// A run gives way only to a run the event opens at its own step. A run
/// waiting for its trend past the first step keeps its place when the
/// event opens a run at the first step, and its anchor stays the event its
/// step took.
#[tokio::test]
async fn a_run_past_the_first_step_keeps_its_place() {
    let pattern = "T1 as a
    -> U1 as u
    -> T1 as s
    -> all T1.increasing(v) as t
    .emit(a: a.v, s: s.v, top: t.v, n: count(t))";
    let t1 = |v: i64, secs: i64| ev("T1", "t", "k", v, secs);
    let input = vec![t1(1, 0), u1("u", 1), t1(5, 2), t1(3, 3), t1(7, 4), t1(0, 5)];
    assert_eq!(gives(pattern, &input).await, ["R@5000ms a=1 n=1 s=5 top=7"]);
}

/// The statements without a value `losses` counts.
fn statements(losses: &LossCounters) -> Option<u64> {
    losses
        .iter()
        .find(|(kind, _)| *kind == "statements_without_value")
        .map(|(_, n)| n)
}

/// Whether a trend refuses an event on its comparison alone is read once
/// more, the closure's alias unknown; that reading counts nothing. Each
/// call of `kept` counts one statement without a value: the run calls it
/// for the 4 and the 6, which pass the comparison, and not for the 3 and the
/// 5, which do not.
#[test]
fn the_reading_of_a_trend_s_comparison_counts_no_statement() {
    let src = format!(
        "{EVENTS}fn kept(k: int) -> int:
    var c = 1
    c := k / 0
    return c

stream R = T1 as s
    -> all T1 where v > t.v and kept(v) == 1 as t
    -> U1 as u
    .emit(s: s.v, top: t.v, n: count(t))
"
    );
    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    let out = engine
        .process_batch_sync_collect(then_u(&[5, 3, 4, 6, 5]))
        .unwrap();
    assert_eq!(of(&out, &["R"]), ["R@5000ms n=2 s=3 top=6"]);
    let losses = engine.loss_counters();
    assert_eq!(statements(&losses), Some(2));
    assert_eq!(losses.filters_without_value, 0);
}

/// The same reading counts no condition without a value. `inv(v)` has none
/// for the 3, which the run refuses on its comparison before it reads
/// `inv`. The 3 is refused on another part than the trend's comparison, as
/// an event of another group is: it opens a run of its own, which the 9
/// continues.
#[test]
fn the_reading_of_a_trend_s_comparison_counts_no_condition_without_a_value() {
    let src = format!(
        "{EVENTS}fn inv(k: int) -> int:
    return 100 / (k - 3)

stream R = T1 as s
    -> all T1 where v > t.v and inv(v) > 0 as t
    -> U1 as u
    .emit(s: s.v, top: t.v, n: count(t))
"
    );
    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    let out = engine
        .process_batch_sync_collect(then_u(&[5, 6, 8, 3, 9]))
        .unwrap();
    assert_eq!(
        of(&out, &["R"]),
        ["R@5000ms n=3 s=5 top=9", "R@5000ms n=1 s=3 top=9"]
    );
    let losses = engine.loss_counters();
    assert_eq!(losses.filters_without_value, 0);
    assert_eq!(losses.values_left_out, 0);
}

fn snapshot(engine: &Engine) -> EngineCheckpoint {
    let bytes = serialize(&engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
    deserialize(&bytes).unwrap()
}

/// A snapshot taken anywhere in a trend, restored into an engine just
/// loaded, goes on as the engine that never stopped.
#[test]
fn a_trend_restored_at_every_cut_goes_on_as_without_a_restore() {
    let cases = [
        (
            "stream R = T1 as s
    -> all T1.increasing(v) as t
    .emit(s: s.v, top: t.v, n: count(t))
"
            .to_string(),
            series(&fall_then_rise()),
        ),
        (trend_then_u(""), then_u(&fall_then_rise())),
        (
            "stream R = T1 as s
    -> all T1.increasing(v) as t
    -> T1 where v < s.v as d
    .emit(s: s.v, top: t.v, n: count(t), d: d.v)
"
            .to_string(),
            series(&[30, 15, 18, 20, 12, 40, 11, 30, 9]),
        ),
        (
            "stream R = T1 as s
    -> all T1.increasing(v) as t
    .stnm()
    .emit(s: s.v, top: t.v, n: count(t))
"
            .to_string(),
            series(&[1, 2, 3, 0, 1, 2, -1]),
        ),
    ];
    for (program, input) in cases {
        let pattern = program.as_str();
        let src = format!("{EVENTS}{program}");
        let whole = run_sync(&src, &input, Feed::Each).of(&["R"]);
        assert!(!whole.is_empty(), "{pattern}");
        for cut in 0..=input.len() {
            let mut engine = Engine::new_sync();
            load(&mut engine, &src);
            let mut out = Vec::new();
            for e in &input[..cut] {
                out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
            }
            let snapshot = snapshot(&engine);
            let mut engine = Engine::new_sync();
            load(&mut engine, &src);
            engine.restore_checkpoint(&snapshot).unwrap();
            for e in &input[cut..] {
                out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            assert_eq!(of(&out, &["R"]), whole, "{pattern}, cut at {cut}");
        }
    }
}

// ------------------------------------------------- the engine's own ways in

fn compiled(src: &str) -> SasePattern {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    let expr = program
        .statements
        .into_iter()
        .find_map(|s| match s.node {
            Stmt::PatternDecl { expr, .. } => Some(expr),
            _ => None,
        })
        .expect("a pattern declaration");
    compile_sase_pattern_expr(&expr, None).expect("compiles")
}

/// A match as its events' names, by alias.
fn described(m: &MatchResult) -> String {
    let named = |e: &Event| match e.get("u") {
        Some(Value::Str(u)) => u.to_string(),
        _ => e.event_type.to_string(),
    };
    let mut parts: Vec<String> = Vec::new();
    for entry in &m.stack {
        let alias = entry.alias.as_deref().unwrap_or("?");
        parts.push(format!("{alias}={}", named(&entry.event)));
    }
    parts.join(" ")
}

#[derive(Clone, Copy, Debug)]
enum Entry {
    Process,
    WithResult,
    Instrumented,
}

/// What `engine` gives over `input` through `entry`: each match, and the
/// runs it holds after each event.
fn through(mut engine: SaseEngine, entry: Entry, input: &[Event]) -> (Vec<String>, Vec<usize>) {
    let mut found = Vec::new();
    let mut held = Vec::new();
    for e in input {
        let matches = match entry {
            Entry::Process => engine.process(e),
            Entry::WithResult => engine.process_with_result(e).matches,
            Entry::Instrumented => engine.process_instrumented(e),
        };
        found.extend(matches.iter().map(described));
        held.push(engine.stats().active_runs);
    }
    (found, held)
}

/// Every way into the engine keeps one run per trend, and one run for a
/// closure that starts and ends the pattern: one event at a time, with its
/// result or instrumented; with the predicate index or without; on the
/// events' time or on the clock's. Each gives the same matches and holds
/// the same runs.
#[test]
fn every_way_into_the_engine_keeps_one_run_per_trend() {
    let cases = [
        (
            "pattern P = T1 as s -> all T1.increasing(v) as t",
            None,
            series(&fall_then_rise()),
            vec!["s=e9 t=e10 t=e11 t=e12 t=e13 t=e14 t=e15 t=e16 t=e17 t=e18 t=e19"],
        ),
        (
            "pattern P = all T1.increasing(v) as t -> U1 as u",
            None,
            then_u(&fall_then_rise()),
            vec!["t=e9 t=e10 t=e11 t=e12 t=e13 t=e14 t=e15 t=e16 t=e17 t=e18 t=e19 u=u"],
        ),
        (
            "pattern P = T1 as s -> all T1.increasing(v) as t -> T1 where v < s.v as d",
            None,
            series(&[20, 15, 25, 18, 10]),
            vec!["s=e1 t=e2 d=e4"],
        ),
        // Under `.each()`, a trend that starts and ends the pattern gives
        // a match at each point, its first included.
        (
            "pattern P = all T1.increasing(v) as t",
            Some(EmissionMode::Each),
            series(&[1, 2, 3, 0, 1]),
            vec!["t=e0", "t=e0 t=e1", "t=e0 t=e1 t=e2", "t=e3", "t=e3 t=e4"],
        ),
        // A closure that starts and ends the pattern without a trend has
        // one run (ADR-006): each event it takes opens no other.
        (
            "pattern P = all T1 as t",
            Some(EmissionMode::Each),
            series(&[1, 2, 3]),
            vec!["t=e0", "t=e0 t=e1", "t=e0 t=e1 t=e2"],
        ),
    ];
    for (src, mode, input, wanted) in cases {
        let pattern = compiled(src);
        let mut reference = None;
        for entry in [Entry::Process, Entry::WithResult, Entry::Instrumented] {
            for index in [false, true] {
                for event_time in [false, true] {
                    let mut engine = SaseEngine::new(pattern.clone()).with_predicate_index(index);
                    if event_time {
                        engine = engine.with_event_time();
                    }
                    if let Some(mode) = mode {
                        engine = engine.with_emission_mode(mode);
                    }
                    let got = through(engine, entry, &input);
                    assert_eq!(
                        got.0, wanted,
                        "{src}: {entry:?}, index {index}, event time {event_time}"
                    );
                    assert!(
                        got.1.iter().all(|&n| n <= 1),
                        "{src}: {entry:?} held {:?}",
                        got.1
                    );
                    match &reference {
                        None => reference = Some(got),
                        Some(first) => assert_eq!(
                            &got, first,
                            "{src}: {entry:?}, index {index}, event time {event_time}"
                        ),
                    }
                }
            }
        }
    }
}

/// The predicate index files a run away only at a plain step, never at a
/// trend nor just before one: whether it is parked or visited, a run
/// waiting for its anchor keeps no other run from opening. Each A opens
/// its run, as every event that starts the pattern does, and both runs
/// take the trend.
#[test]
fn a_run_parked_before_the_anchor_keeps_no_other_from_opening() {
    let src = "pattern P = A1 as a -> T1 where g == a.g as s -> all T1.increasing(v) as t";
    let pattern = compiled(src);
    let input = vec![
        ev("A1", "a0", "k", 0, 0),
        ev("A1", "a1", "k", 0, 1),
        ev("T1", "s", "k", 1, 2),
        ev("T1", "t", "k", 2, 3),
        ev("T1", "z", "k", 0, 4),
    ];
    for index in [false, true] {
        let mut engine = SaseEngine::new(pattern.clone())
            .with_predicate_index(index)
            .with_event_time();
        let mut found = Vec::new();
        let mut parked = 0;
        for e in &input {
            found.extend(engine.process(e).iter().map(described));
            parked = parked.max(engine.parked_run_count());
        }
        found.sort();
        assert_eq!(found, ["a=a0 s=s t=t", "a=a1 s=s t=t"], "index {index}");
        assert_eq!(parked > 0, index, "index {index}: runs parked");
    }
}

// ------------------------------------------------------------- the model

/// A generator with a fixed seed (xorshift64*): the same shapes and inputs
/// on every run.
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

    fn range(&mut self, low: i64, high: i64) -> i64 {
        low + (self.next() % (high - low + 1) as u64) as i64
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trend {
    Increasing,
    Decreasing,
    /// `all T1 where v > t.v`.
    Written,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum After {
    /// The trend ends the pattern.
    Nothing,
    /// `-> U1 as u`.
    Step,
    /// `-> T1 where v < s.v as d`, past the anchor the other way.
    Drop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keys {
    None,
    /// `.partition_by(g)`.
    Partition,
    /// `g == s.g` in each step after the anchor.
    Condition,
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    anchor: bool,
    trend: Trend,
    after: After,
    keys: Keys,
    within: Option<i64>,
    stnm: bool,
}

impl Shape {
    fn all() -> Vec<Self> {
        let mut shapes = Vec::new();
        for anchor in [true, false] {
            for trend in [Trend::Increasing, Trend::Decreasing, Trend::Written] {
                for after in [After::Nothing, After::Step, After::Drop] {
                    for keys in [Keys::None, Keys::Partition, Keys::Condition] {
                        // Both read the anchor.
                        if !anchor && (after == After::Drop || keys == Keys::Condition) {
                            continue;
                        }
                        for within in [None, Some(4)] {
                            for stnm in [false, true] {
                                shapes.push(Self {
                                    anchor,
                                    trend,
                                    after,
                                    keys,
                                    within,
                                    stnm,
                                });
                            }
                        }
                    }
                }
            }
        }
        shapes
    }

    fn rising(&self) -> bool {
        self.trend != Trend::Decreasing
    }

    /// The program: a stream whose pattern starts with the anchor, or a
    /// named pattern that starts with the trend (a stream cannot start
    /// with one), read by the stream `R`.
    fn source(&self) -> String {
        let keyed = self.keys == Keys::Condition;
        let key = if keyed { "g == s.g and " } else { "" };
        let mut src = String::from(
            "event T1:
    i: int
    g: str
    v: int

event U1:
    i: int
    g: str

",
        );
        if self.anchor {
            src.push_str("stream R = T1 as s\n    -> ");
        } else {
            src.push_str("pattern P = ");
        }
        let operator = |name: &str| {
            let filter = if keyed { " where g == s.g" } else { "" };
            format!("all T1.{name}(v){filter} as t")
        };
        src.push_str(&match self.trend {
            Trend::Increasing => operator("increasing"),
            Trend::Decreasing => operator("decreasing"),
            Trend::Written => format!("all T1 where {key}v > t.v as t"),
        });
        let mut emit = String::from("ts: collect(t.i)");
        if self.anchor {
            emit.push_str(", s: s.i");
        }
        match self.after {
            After::Nothing => {}
            After::Step => {
                src.push_str("\n    -> U1 as u");
                emit.push_str(", x: u.i");
            }
            After::Drop => {
                let op = if self.rising() { "<" } else { ">" };
                src.push_str(&format!("\n    -> T1 where {key}v {op} s.v as d"));
                emit.push_str(", x: d.i");
            }
        }
        if self.anchor {
            if self.keys == Keys::Partition {
                src.push_str("\n    .partition_by(g)");
            }
            if let Some(w) = self.within {
                src.push_str(&format!("\n    .within({w}s)"));
            }
        } else {
            if let Some(w) = self.within {
                src.push_str(&format!(" within {w}s"));
            }
            if self.keys == Keys::Partition {
                src.push_str(" partition by g");
            }
            src.push_str("\nstream R = P");
        }
        if self.stnm {
            src.push_str("\n    .stnm()");
        }
        src.push_str(&format!("\n    .emit({emit})\n"));
        src
    }
}

/// An event of the generated inputs, a T1 (`v`) or a U1: its place, its
/// group, its second.
#[derive(Clone, Copy, Debug)]
struct Point {
    i: i64,
    g: &'static str,
    v: Option<i64>,
    secs: i64,
}

impl Point {
    fn event(&self) -> Event {
        let e = match self.v {
            Some(v) => Event::new("T1").with_field("v", v),
            None => Event::new("U1"),
        };
        e.with_timestamp(at(self.secs))
            .with_field("i", self.i)
            .with_field("g", self.g)
    }
}

fn generated(rng: &mut Rng, shape: &Shape) -> Vec<Point> {
    let n = rng.range(4, 16);
    let mut secs = 0;
    (0..n)
        .map(|i| {
            secs += if rng.chance(15) { rng.range(2, 5) } else { 1 };
            let g = if rng.chance(50) { "k" } else { "m" };
            let u = shape.after == After::Step && rng.chance(15);
            Point {
                i,
                g,
                v: (!u).then(|| rng.range(0, 6)),
                secs,
            }
        })
        .collect()
}

/// A match: the anchor's place, the trend's, the place of the step after
/// it.
type Found = (Option<i64>, Vec<i64>, Option<i64>);

/// The run a group holds in the model: its first event's second, its
/// anchor, the trend's points.
#[derive(Clone, Debug)]
struct Held {
    start: i64,
    anchor: Option<Point>,
    points: Vec<Point>,
}

impl Held {
    fn found(&self, after: Option<i64>) -> Found {
        (
            self.anchor.map(|a| a.i),
            self.points.iter().map(|p| p.i).collect(),
            after,
        )
    }
}

/// The matches of `shape` over `input`, by the rule alone: a trend has one
/// run per group, which starts at the last event before the trend's first
/// point (a later event the run cannot rise from replaces it); while the
/// trend lasts, an event that does not continue it opens no other run.
/// A trend that ends the pattern ends at an event of its type it does not
/// take, with its match, and that event opens the next run; `within` ends
/// a run, a trend that ends the pattern with its match; the end of the
/// input ends none (the docs: where a log stops says nothing about the
/// time after it). Under `.stnm()`, an event a run takes opens no run.
fn model(shape: &Shape, input: &[Point]) -> Vec<Found> {
    let rising = shape.rising();
    let rises = |e: &Point, from: &Point| {
        if rising {
            e.v > from.v
        } else {
            e.v < from.v
        }
    };
    let opened = |e: &Point| Held {
        start: e.secs,
        anchor: shape.anchor.then_some(*e),
        points: if shape.anchor { Vec::new() } else { vec![*e] },
    };
    let ends_with_match = |h: &Held| shape.after == After::Nothing && !h.points.is_empty();
    let mut held: BTreeMap<&str, Held> = BTreeMap::new();
    let mut found = Vec::new();
    for e in input {
        if let Some(w) = shape.within {
            held.retain(|_, h| {
                let lives = e.secs <= h.start + w;
                if !lives && ends_with_match(h) {
                    found.push(h.found(None));
                }
                lives
            });
        }
        let Some(_) = e.v else {
            // A U1: the step after a trend, for every group it reaches.
            if shape.after != After::Step {
                continue;
            }
            let groups: Vec<&str> = match shape.keys {
                Keys::Partition => vec![e.g],
                Keys::None | Keys::Condition => held.keys().copied().collect(),
            };
            for g in groups {
                if held.get(g).is_some_and(|h| !h.points.is_empty()) {
                    let h = held.remove(g).expect("held");
                    found.push(h.found(Some(e.i)));
                }
            }
            continue;
        };
        let group = if shape.keys == Keys::None { "" } else { e.g };
        if shape.keys == Keys::Condition && shape.after == After::Nothing {
            // An event of another group, which its key refuses, is of the
            // trend's type: it ends a trend that has begun.
            let ended: Vec<&str> = held
                .iter()
                .filter(|(g, h)| **g != group && !h.points.is_empty())
                .map(|(g, _)| *g)
                .collect();
            for g in ended {
                let h = held.remove(g).expect("held");
                found.push(h.found(None));
            }
        }
        let Some(h) = held.get_mut(group) else {
            held.insert(group, opened(e));
            continue;
        };
        let last = h
            .points
            .last()
            .copied()
            .or(h.anchor)
            .expect("a run holds an event");
        if rises(e, &last) {
            h.points.push(*e);
            continue;
        }
        // Holds only the trend's base: the anchor, or the trend's first
        // point when there is no anchor.
        let base_only = h.points.len() == usize::from(!shape.anchor);
        match shape.after {
            After::Nothing => {
                if !h.points.is_empty() {
                    found.push(h.found(None));
                }
                *h = opened(e);
            }
            _ if base_only => *h = opened(e),
            After::Drop if h.anchor.is_some_and(|a| rises(&a, e)) => {
                found.push(h.found(Some(e.i)));
                if shape.stnm {
                    held.remove(group);
                } else {
                    *h = opened(e);
                }
            }
            // A dip: the trend skips it.
            After::Step | After::Drop => {}
        }
    }
    found.sort();
    found
}

fn int(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::Int(n)) => Some(*n),
        _ => None,
    }
}

/// The matches the engine gave, as the model writes them.
fn engine_found(out: &[Event]) -> Vec<Found> {
    let mut found: Vec<Found> = out
        .iter()
        .filter(|e| &*e.event_type == "R")
        .map(|e| {
            let ts = match e.get("ts") {
                Some(Value::Array(items)) => items.iter().filter_map(|v| int(Some(v))).collect(),
                other => panic!("ts: {other:?}"),
            };
            (int(e.get("s")), ts, int(e.get("x")))
        })
        .collect();
    found.sort();
    found
}

/// The rule, written apart from the engine ([`model`]), against the
/// engine, over every shape of trend pattern: `.increasing()`,
/// `.decreasing()` or a `where` that reads the closure's alias; with an
/// anchor or not; ending the pattern, or followed by a step of another type
/// or by a drop past the anchor; without keys, by `.partition_by()` or by a
/// condition on the anchor's key; with `within` or not; under the default or
/// `.stnm()`. Inputs of up to 16 events, of two groups, with values that
/// repeat, gaps that `within` reaches, fed one event at a time or in one
/// batch.
#[test]
fn one_run_per_trend_gives_what_a_model_of_the_rule_gives() {
    const INPUTS: usize = 60;
    let mut rng = Rng(0x7e4d_2a1b_9c3f_5e61);
    let (mut programs, mut events, mut matches) = (0, 0, 0);
    let mut failures = Vec::new();
    for shape in Shape::all() {
        let src = shape.source();
        let program = varpulis_parser::parse(&src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
        programs += 1;
        for n in 0..INPUTS {
            let input = generated(&mut rng, &shape);
            let events_in: Vec<Event> = input.iter().map(Point::event).collect();
            let mut engine = Engine::new_sync();
            engine
                .load(&program)
                .unwrap_or_else(|e| panic!("{e}\n{src}"));
            let mut out = Vec::new();
            if n % 2 == 0 {
                for e in &events_in {
                    out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
                }
            } else {
                out.extend(engine.process_batch_sync_collect(events_in).unwrap());
            }
            engine.flush_end_of_input_sync().unwrap();
            out.extend(engine.take_collected_outputs());
            let got = engine_found(&out);
            let wanted = model(&shape, &input);
            events += input.len();
            matches += wanted.len();
            if got != wanted && failures.len() < 5 {
                failures.push(format!(
                    "{src}input {input:?}\nengine {got:?}\nmodel  {wanted:?}\n"
                ));
            }
        }
    }
    eprintln!(
        "{programs} programs, {} inputs, {events} events, {matches} matches",
        programs * INPUTS
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
