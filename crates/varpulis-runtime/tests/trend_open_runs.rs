//! One run per trend. A trend has one run per group: it starts at the last
//! event before the trend's first point, and while the trend lasts an event
//! that does not continue it opens no other run. A group is the trend's
//! partition, its run of the steps before its anchor, and the keys its
//! condition writes at its top (`g == s.g`). A trend that ends the pattern
//! ends at the first event of its type and group that does not continue
//! it; that event is not in the trend, and opens the next run, under
//! `.stnm()` as under the default. An event without the value the trend
//! compares, or stamped before the latest event of its group's run, opens
//! no run in a group that has one.

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_core::ast::Stmt;
use varpulis_core::Value;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::engine::compiler::compile_sase_pattern_expr;
use varpulis_runtime::engine::evaluator::RuntimeExprEvaluator;
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::sase::{EmissionMode, MatchResult, SaseEngine, SasePattern};
use varpulis_runtime::{Engine, EvalBudget, Event, LossCounters};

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

/// A run waiting for its trend's first point gives way to an event of its
/// group that the trend does not take as its first point: the 1 at 13 s,
/// not above the 1 at 9 s, opens the run that takes the place of the 9 s
/// one, and that run gives the match, as without the 1 at 9 s.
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
/// own alias (`v > t.v`): `g == s.g` makes the groups, and `m`'s run gives
/// its match, as without `k`'s.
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

/// An event of another group leaves a run waiting for its trend as it is:
/// the run keeps its place, and the run the event opens takes nothing from
/// it.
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
/// `v < s.v + 10`, the 12 rises from the 5, not from the 10 before it. The
/// 16, too far above the 5, is not the trend's first point: it becomes the
/// base, and a 20 rises from it, a 14 does not.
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
    assert_eq!(
        gives(pattern, &series(&[10, 5, 16, 20, 0])).await,
        ["R@4000ms n=1 s=16 top=20"]
    );
    assert_eq!(
        gives(pattern, &series(&[10, 5, 16, 14, 0])).await,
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

/// Past the pattern's first step, a run waiting for its trend's first
/// point takes the new base in place: the 3, which the trend does not take
/// after the 5, becomes its anchor, and the run keeps its first steps. The
/// 5 and the 3 also open runs at the first step, as every event that
/// starts the pattern does, and those wait for a U1.
#[tokio::test]
async fn a_run_past_the_first_step_takes_its_new_anchor_in_place() {
    let pattern = "T1 as a
    -> U1 as u
    -> T1 as s
    -> all T1.increasing(v) as t
    .emit(a: a.v, s: s.v, top: t.v, n: count(t))";
    let t1 = |v: i64, secs: i64| ev("T1", "t", "k", v, secs);
    let input = vec![t1(1, 0), u1("u", 1), t1(5, 2), t1(3, 3), t1(7, 4), t1(0, 5)];
    assert_eq!(gives(pattern, &input).await, ["R@5000ms a=1 n=1 s=3 top=7"]);
}

/// The statements without a value `losses` counts.
fn statements(losses: &LossCounters) -> Option<u64> {
    losses
        .iter()
        .find(|(kind, _)| *kind == "statements_without_value")
        .map(|(_, n)| n)
}

/// A trend reads its condition once for each event a run offers it, and
/// counts what that reading counts. Each call of `kept` counts one
/// statement without a value: the run calls it for the 4 and the 6, which
/// pass the comparison, and not for the 3 and the 5, which do not.
#[test]
fn a_trend_reads_its_condition_once_per_event() {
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

/// A dip is read as any event, once. `inv(v)` has no value for the 3,
/// which the run refuses on its comparison before it reads `inv`, so no
/// condition without a value is counted. The 3 is a dip of the trend: it
/// opens no run.
#[test]
fn a_dip_counts_no_condition_without_a_value() {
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
    assert_eq!(of(&out, &["R"]), ["R@5000ms n=3 s=5 top=9"]);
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

// ---------------------------------------- one run per group, case by case

/// A T1 numbered `i`, of group `k`, `secs` after the start, with `ok` 1
/// and no `v`.
fn reading_without_v(i: i64, secs: i64) -> Event {
    numbered_event("T1", i, secs).with_field("ok", 1)
}

/// A T1 numbered `i`, of group `k`, `secs` after the start, with the
/// value `v`.
fn reading(i: i64, secs: i64, v: i64) -> Event {
    reading_without_v(i, secs).with_field("v", v)
}

/// A T1 numbered `i`, of group `k`, `secs` after the start, whose `v` is
/// `null`.
fn reading_with_null(i: i64, secs: i64) -> Event {
    reading_without_v(i, secs).with_field("v", Value::Null)
}

/// An event of `event_type` numbered `i`, of group `k`, `secs` after the
/// start.
fn numbered_event(event_type: &str, i: i64, secs: i64) -> Event {
    Event::new(event_type)
        .with_timestamp(at(secs))
        .with_field("i", i)
        .with_field("g", "k")
}

/// `e` in group `g`.
fn in_group(e: Event, g: &'static str) -> Event {
    e.with_field("g", g)
}

/// Numbers, and lists of them, as a match reads.
fn numbers(value: &Value) -> String {
    match value {
        Value::Int(n) => n.to_string(),
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(numbers).collect();
            format!("[{}]", items.join(","))
        }
        other => panic!("not a number: {other:?}"),
    }
}

/// A result of `R` as the events it holds, by their numbers: `p` the step
/// before the anchor, `s` the anchor, `ts` the trend's points, `ds` a
/// second trend's, `x` the step after.
fn numbered(e: &Event) -> String {
    ["p", "s", "ts", "ds", "x"]
        .iter()
        .filter_map(|name| e.get(name).map(|v| format!("{name}={}", numbers(v))))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A match of the engine itself, read as [`numbered`] reads a result: by
/// the aliases `p`, `s`, `t`, `d` and `x`.
fn numbered_match(m: &MatchResult) -> String {
    let mut parts = Vec::new();
    for (alias, name, closure) in [
        ("p", "p", false),
        ("s", "s", false),
        ("t", "ts", true),
        ("d", "ds", true),
        ("x", "x", false),
    ] {
        let held: Vec<String> = m
            .stack
            .iter()
            .filter(|entry| entry.alias.as_deref() == Some(alias))
            .map(|entry| numbers(entry.event.get("i").expect("numbered")))
            .collect();
        match (held.as_slice(), closure) {
            ([], _) => {}
            (_, true) => parts.push(format!("{name}=[{}]", held.join(","))),
            ([one], false) => parts.push(format!("{name}={one}")),
            (many, false) => panic!("{alias} holds {many:?}"),
        }
    }
    parts.join(" ")
}

/// The results of `R` in `out`, numbered.
fn numbered_of(out: &[Event]) -> Vec<String> {
    out.iter()
        .filter(|e| &*e.event_type == "R")
        .map(numbered)
        .collect()
}

/// The runs the program's patterns hold, read from a snapshot.
fn runs_held(engine: &Engine) -> usize {
    engine
        .create_checkpoint()
        .sase_states
        .values()
        .map(|s| s.active_runs.len() + s.partitioned_runs.values().map(Vec::len).sum::<usize>())
        .sum()
}

/// What `src` gives over `input` when the engine is restored, after the
/// first `cut` events, from a snapshot into an engine just loaded.
fn restored_at(src: &str, input: &[Event], cut: usize) -> Vec<String> {
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    let mut out = Vec::new();
    for e in &input[..cut] {
        out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
    }
    let snapshot = snapshot(&engine);
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    engine.restore_checkpoint(&snapshot).unwrap();
    for e in &input[cut..] {
        out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
    }
    engine.flush_end_of_input_sync().unwrap();
    out.extend(engine.take_collected_outputs());
    numbered_of(&out)
}

/// What the pattern `P` of `src` gives over `input` through each entry of
/// the engine itself, with the predicate index and without, on the events'
/// time and, for an input in time order, on the clock's: the same matches
/// on each, numbered and sorted, and the most runs held after an event.
fn through_every_entry(src: &str, input: &[Event], in_order: bool) -> (Vec<String>, usize) {
    let pattern = compiled(src);
    let mut reference: Option<Vec<String>> = None;
    let mut most = 0;
    for entry in [Entry::Process, Entry::WithResult, Entry::Instrumented] {
        for index in [false, true] {
            for event_time in [true, false] {
                if !event_time && !in_order {
                    continue;
                }
                let mut engine = SaseEngine::new(pattern.clone()).with_predicate_index(index);
                engine = if event_time {
                    engine.with_event_time()
                } else {
                    engine.with_processing_time()
                };
                engine.set_evaluator(Arc::new(RuntimeExprEvaluator));
                let mut found = Vec::new();
                for e in input {
                    let matches = match entry {
                        Entry::Process => engine.process(e),
                        Entry::WithResult => engine.process_with_result(e).matches,
                        Entry::Instrumented => engine.process_instrumented(e),
                    };
                    found.extend(matches.iter().map(numbered_match));
                    most = most.max(engine.stats().active_runs);
                }
                found.sort();
                match &reference {
                    None => reference = Some(found),
                    Some(first) => assert_eq!(
                        &found, first,
                        "{entry:?}, index {index}, event time {event_time}\n{src}"
                    ),
                }
            }
        }
    }
    (reference.expect("a way in"), most)
}

/// `src` gives `wanted` over `input` on every way in, and holds at most
/// `most_runs` runs after any event: on both engines of the runtime, one
/// event at a time and in one batch; restored from a snapshot after any
/// number of events (every few events of a long input); and, for a program
/// that declares no function, through each entry of the engine itself,
/// with the predicate index and without, on the events' time and, for an
/// input in time order, on the clock's. The runs the runtime holds at the
/// end of the input.
async fn case(
    src: &str,
    input: &[Event],
    in_order: bool,
    wanted: &[&str],
    most_runs: usize,
) -> usize {
    let mut wanted: Vec<String> = wanted.iter().map(|w| w.to_string()).collect();
    wanted.sort();
    let mut one_by_one = Vec::new();
    for feed in FEEDS {
        let sync = numbered_of(&run_sync(src, input, feed).out);
        let concurrent = numbered_of(&run_async(src, input, feed).await.out);
        assert_eq!(sync, concurrent, "{feed:?}\n{src}");
        let mut sorted = sync.clone();
        sorted.sort();
        assert_eq!(sorted, wanted, "{feed:?}\n{src}");
        if feed == Feed::Each {
            one_by_one = sync;
        } else {
            assert_eq!(sync, one_by_one, "one batch\n{src}");
        }
    }
    let mut engine = Engine::new_sync();
    load(&mut engine, src);
    for (n, e) in input.iter().enumerate() {
        engine.process_batch_sync_collect(vec![e.clone()]).unwrap();
        let held = runs_held(&engine);
        assert!(held <= most_runs, "{held} runs held after event {n}\n{src}");
    }
    let held_at_end = runs_held(&engine);
    let every = (input.len() / 25).max(1);
    for cut in (0..=input.len()).step_by(every) {
        let mut restored = restored_at(src, input, cut);
        restored.sort();
        assert_eq!(restored, wanted, "restored after {cut} events\n{src}");
    }
    if !src.lines().any(|line| line.starts_with("fn ")) {
        let (found, most) = through_every_entry(src, input, in_order);
        assert_eq!(found, wanted, "the engine itself\n{src}");
        assert!(
            most <= most_runs,
            "the engine itself held {most} runs\n{src}"
        );
    }
    held_at_end
}

const FINAL_TREND: &str = "pattern P = T1 as s -> all T1.increasing(v) as t
stream R = P
    .emit(s: s.i, ts: collect(t.i))
";

const FOLLOWED_TREND: &str = "pattern P = T1 as s -> all T1.increasing(v) as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";

/// An event stamped before the latest event of its group's run is hidden
/// from the run: it neither continues nor ends the trend, nor moves its
/// base, and it opens no run. The 0 stamped at 15 s, while the trend's
/// latest point is at 30 s, and the 7 stamped at 5 s, before the base at
/// 10 s, are in no match.
#[tokio::test]
async fn an_event_stamped_before_its_group_s_run_opens_no_run() {
    let rise = vec![
        reading(0, 10, 1),
        reading(1, 20, 2),
        reading(2, 30, 3),
        reading(3, 15, 0),
        reading(4, 40, 4),
    ];
    let mut ends = rise.clone();
    ends.push(reading(5, 50, 0));
    case(FINAL_TREND, &ends, false, &["s=0 ts=[1,2,4]"], 1).await;
    let mut followed = rise;
    followed.push(numbered_event("U1", 5, 50));
    case(FOLLOWED_TREND, &followed, false, &["s=0 ts=[1,2,4] x=5"], 1).await;
    let before_the_first_point = [
        reading(0, 10, 5),
        reading(1, 5, 7),
        reading(2, 20, 8),
        numbered_event("U1", 3, 30),
    ];
    case(
        FOLLOWED_TREND,
        &before_the_first_point,
        false,
        &["s=0 ts=[2] x=3"],
        1,
    )
    .await;
}

/// A reading without the value the trend compares, or whose value is
/// `null`, says nothing about the trend: it neither moves the base,
/// continues, ends nor dips the trend, and it opens no run in a group that
/// has one.
#[tokio::test]
async fn an_event_without_the_compared_value_says_nothing_about_the_trend() {
    for silent in [reading_without_v(3, 4), reading_with_null(3, 4)] {
        let input = [
            reading(0, 1, 1),
            reading(1, 2, 2),
            reading(2, 3, 3),
            silent,
            reading(4, 5, 4),
            numbered_event("U1", 5, 6),
        ];
        case(FOLLOWED_TREND, &input, true, &["s=0 ts=[1,2,4] x=5"], 1).await;
        let mut input = input;
        input[5] = reading(5, 6, 0);
        case(FINAL_TREND, &input, true, &["s=0 ts=[1,2,4]"], 1).await;
    }
    for silent in [reading_without_v(1, 2), reading_with_null(1, 2)] {
        let input = [
            reading(0, 1, 5),
            silent,
            reading(2, 3, 6),
            numbered_event("U1", 3, 4),
        ];
        case(FOLLOWED_TREND, &input, true, &["s=0 ts=[2] x=3"], 1).await;
    }
    // A rise in which every other reading has no value: one run, one match.
    let mut input: Vec<Event> = (0..40)
        .map(|i| {
            if i % 2 == 0 {
                reading(i, i, i)
            } else {
                reading_without_v(i, i)
            }
        })
        .collect();
    input.push(numbered_event("U1", 40, 40));
    let points: Vec<String> = (2..40).step_by(2).map(|i| i.to_string()).collect();
    let wanted = format!("s=0 ts=[{}] x=40", points.join(","));
    case(FOLLOWED_TREND, &input, true, &[&wanted], 1).await;
}

/// An absence between the anchor and the trend changes nothing: the 3,
/// which the trend does not take after the 5, becomes the base, and the
/// absence is watched from it.
#[tokio::test]
async fn an_absence_before_the_trend_lets_its_base_move() {
    let src = "pattern P = T1 as s -> NOT X1 -> all T1.increasing(v) as t -> U1 as x within 1m
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        reading(0, 1, 5),
        reading(1, 2, 3),
        reading(2, 3, 6),
        numbered_event("U1", 3, 4),
    ];
    case(src, &input, true, &["s=1 ts=[2] x=3"], 1).await;
    // Past the first step, the run watches the absence from its new
    // anchor: an X1 stamped between the 5 and the 3 that took its place is
    // before the anchor, and leaves the run as it is.
    let src = "pattern P = S1 as p -> T1 as s -> NOT X1 -> all T1.increasing(v) as t -> U1 as x
stream R = P
    .emit(p: p.i, s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        numbered_event("S1", 0, 1),
        reading(1, 2, 5),
        reading(2, 4, 3),
        numbered_event("X1", 3, 3),
        reading(4, 5, 6),
        numbered_event("U1", 5, 6),
    ];
    case(src, &input, false, &["p=0 s=2 ts=[4] x=5"], 1).await;
}

/// While the trend lasts, an event of its group that another part of its
/// condition refuses (`ok == 1`) does not continue it: in a trend followed
/// by a step, it is a dip, which opens no run.
#[tokio::test]
async fn an_event_another_part_refuses_is_a_dip() {
    let src = "pattern P = T1 as s -> all T1.increasing(v) where ok == 1 as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        reading(0, 1, 1),
        reading(1, 2, 2),
        reading(2, 3, 0).with_field("ok", 0),
        reading(3, 4, 3),
        numbered_event("U1", 4, 5),
    ];
    case(src, &input, true, &["s=0 ts=[1,3] x=4"], 1).await;
}

/// Past the pattern's first step, the run takes each new base in place,
/// keeping its first step: the 9 and the 8, which the trend does not take,
/// become the anchor in turn. Each run of the step before the anchor is a
/// group of its own, as the selection opens them: two S1, two matches.
#[tokio::test]
async fn past_the_first_step_the_anchor_moves_in_place() {
    let src = "pattern P = S1 as p -> T1 as s -> all T1.increasing(v) as t
stream R = P
    .emit(p: p.i, s: s.i, ts: collect(t.i))
";
    let input = [
        numbered_event("S1", 0, 1),
        reading(1, 2, 10),
        reading(2, 3, 9),
        reading(3, 4, 8),
        reading(4, 5, 9),
        reading(5, 6, 12),
        reading(6, 7, 11),
    ];
    case(src, &input, true, &["p=0 s=3 ts=[4,5]"], 1).await;
    let input = [
        numbered_event("S1", 0, 1),
        numbered_event("S1", 1, 2),
        reading(2, 3, 10),
        reading(3, 4, 12),
        reading(4, 5, 11),
    ];
    case(src, &input, true, &["p=0 s=2 ts=[3]", "p=1 s=2 ts=[3]"], 2).await;
}

/// A key written at the top of the trend's condition (`g == s.g`) makes
/// groups: a reading of `m` leaves `k`'s trend as it is, whether the trend
/// ends the pattern or a step follows it, and opens a run of its own.
#[tokio::test]
async fn a_key_in_the_condition_keeps_groups_apart() {
    let ends = "pattern P = T1 as s -> all T1.increasing(v) where g == s.g as t
stream R = P
    .emit(s: s.i, ts: collect(t.i))
";
    let input = [
        reading(0, 1, 1),
        reading(1, 2, 2),
        in_group(reading(2, 3, 9), "m"),
        reading(3, 4, 3),
        reading(4, 5, 0),
    ];
    case(ends, &input, true, &["s=0 ts=[1,3]"], 2).await;
    let followed =
        "pattern P = T1 as s -> all T1 where g == s.g and v > t.v as t -> U1 where g == s.g as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        reading(0, 1, 1),
        in_group(reading(1, 2, 5), "m"),
        reading(2, 3, 2),
        numbered_event("U1", 3, 4),
    ];
    case(followed, &input, true, &["s=0 ts=[2] x=3"], 2).await;
    // A key on the closure's own alias, after a base without `v`: the
    // comparison has no value, the key has one, and the reading of `m` is
    // not the trend's first point.
    let own = "pattern P = T1 as s -> all T1 where g == t.g and v > t.v as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        reading_without_v(0, 1),
        in_group(reading(1, 2, 5), "m"),
        reading(2, 3, 3),
        numbered_event("U1", 3, 4),
    ];
    case(own, &input, true, &["s=0 ts=[2] x=3"], 2).await;
}

/// An anchor of another type than the trend's: each S1 the trend does not
/// take moves the base, until the trend's first point, unless it is stamped
/// before the base; while the trend lasts, an S1, which does not continue
/// it nor takes the step after it, is a dip, and opens no run.
#[tokio::test]
async fn an_anchor_of_another_type_moves_and_keeps_the_group() {
    let src = "pattern P = S1 as s -> all T1.increasing(v) as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        numbered_event("S1", 0, 10),
        numbered_event("S1", 1, 11),
        numbered_event("S1", 2, 5),
        reading(3, 12, 5),
        numbered_event("S1", 4, 13),
        reading(5, 14, 6),
        numbered_event("U1", 6, 15),
    ];
    case(src, &input, false, &["s=1 ts=[3,5] x=6"], 1).await;
}

/// A key inside a function is a condition like any other, and makes no
/// group: the reading of `m`, which the trend does not take after `k`'s
/// base, becomes the base, then `k`'s 2 does, and nothing rises after it.
#[tokio::test]
async fn a_key_inside_a_function_makes_no_group() {
    let src = "fn up(g: str, sg: str, v: int, tv: int) -> bool:
    return g == sg and v > tv

pattern P = T1 as s -> all T1 where up(g, s.g, v, t.v) as t -> U1 where g == s.g as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let input = [
        reading(0, 1, 1),
        in_group(reading(1, 2, 5), "m"),
        reading(2, 3, 2),
        numbered_event("U1", 3, 4),
    ];
    case(src, &input, true, &[], 1).await;
}

/// An anchor that is an `or` at the pattern's first step: the S2, which
/// the trend does not take after the S1, becomes the base, though the run
/// it opens stands at the other alternative, and the trend rises from it
/// alone.
#[tokio::test]
async fn an_anchor_of_either_type_moves_the_base() {
    let src = "pattern P = (S1 as p or S2 as s) -> all T1.increasing(v) as t
stream R = P
    .emit(s: s.i, ts: collect(t.i))
";
    let input = [
        numbered_event("S1", 0, 1).with_field("v", 5),
        numbered_event("S2", 1, 2).with_field("v", 3),
        reading(2, 3, 4),
        reading(3, 4, 6),
        reading(4, 5, 0),
    ];
    case(src, &input, true, &["s=1 ts=[2,3]"], 1).await;
}

/// Two trends, one after the other: the first's points are the second's
/// base, and an event neither takes is a dip of the first. The 3 takes the
/// 5's place, the 4 and the 6 rise, the second 6 is a dip, the 2 and the 1
/// fall, and the 3 ends the fall.
#[tokio::test]
async fn two_trends_one_after_the_other() {
    let src = "pattern P = T1 as s -> all T1.increasing(v) as t -> all T1.decreasing(v) as d
stream R = P
    .emit(s: s.i, ts: collect(t.i), ds: collect(d.i))
";
    let input: Vec<Event> = [5, 3, 4, 6, 6, 2, 1, 3]
        .iter()
        .zip(0..)
        .map(|(&v, i)| reading(i, i + 1, v))
        .collect();
    case(src, &input, true, &["s=1 ts=[2,3] ds=[5,6]"], 1).await;
}

/// Until the trend's first point, the base moves to each event of its
/// group that the trend does not take, whatever part of the condition
/// refuses it: a climb past the anchor's bound (`v < s.v + 10`) moves it
/// up, a fall below the anchor (`v > s.v`) moves it down, and the trend
/// starts at the last of them, with one run throughout.
#[tokio::test]
async fn the_base_moves_whatever_part_refuses_the_event() {
    let bounded = "pattern P = T1 as s -> all T1 where v > t.v and v < s.v + 10 as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let mut input: Vec<Event> = (0..30).map(|i| reading(i, i, 20 * i)).collect();
    input.extend([
        reading(30, 30, 5),
        reading(31, 31, 7),
        numbered_event("U1", 32, 32),
    ]);
    let held = case(bounded, &input, true, &["s=30 ts=[31] x=32"], 1).await;
    assert_eq!(held, 0, "the U1 completes the one run");
    let fall_then_rise: Vec<Event> = (0..20)
        .map(|i| reading(i, i, if i < 10 { 10 - i } else { i - 8 }))
        .collect();
    let rise: Vec<String> = (10..20).map(|i| i.to_string()).collect();
    let rise = rise.join(",");
    let followed = "pattern P = T1 as s -> all T1 where v > t.v and v > s.v as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";
    let mut input = fall_then_rise.clone();
    input.push(numbered_event("U1", 20, 20));
    case(
        followed,
        &input,
        true,
        &[&format!("s=9 ts=[{rise}] x=20")],
        1,
    )
    .await;
    let ends = "pattern P = T1 as s -> all T1 where v > t.v and v > s.v as t
stream R = P
    .emit(s: s.i, ts: collect(t.i))
";
    let mut input = fall_then_rise;
    input.push(reading(20, 20, 0));
    case(ends, &input, true, &[&format!("s=9 ts=[{rise}]")], 1).await;
}

const HEAVY: &str = "fn heavy(k: int) -> int:
    var c = 0
    for i in 0..k:
        c := c + 1
    return c

pattern P = T1 as s -> all T1 where v > t.v and heavy(w) >= 0 as t -> U1 as x
stream R = P
    .emit(s: s.i, ts: collect(t.i), x: x.i)
";

/// A rise, a dip whose `heavy(w)` would spend more than a budget of 20,000
/// steps, then a point, and a U1.
fn heavy_dip() -> Vec<Event> {
    vec![
        reading(0, 1, 1).with_field("w", 1),
        reading(1, 2, 2).with_field("w", 1),
        reading(2, 3, 0).with_field("w", 50_000),
        reading(3, 4, 3).with_field("w", 1),
        numbered_event("U1", 4, 5),
    ]
}

/// A dip is read as any event, once: after its comparison is false,
/// `heavy(w)` is not called, and a budget the call would exceed cuts
/// nothing.
#[test]
fn a_dip_is_read_once_under_a_budget() {
    let mut engine = Engine::new_sync();
    load(&mut engine, HEAVY);
    engine.set_eval_budget(EvalBudget::new(20_000, 64 << 20));
    let mut out = Vec::new();
    for e in heavy_dip() {
        out.extend(engine.process_batch_sync_collect(vec![e]).unwrap());
    }
    assert_eq!(numbered_of(&out), ["s=0 ts=[1,3] x=4"]);
    assert_eq!(engine.loss_counters().calls_cut, 0);
}

/// The same, under the default budget, on every way in.
#[tokio::test]
async fn a_dip_is_read_once() {
    case(HEAVY, &heavy_dip(), true, &["s=0 ts=[1,3] x=4"], 1).await;
}

/// Readings of three groups with values that repeat, readings without `v`
/// or with a `null` one, a U1 now and then, and events stamped before
/// others.
fn noisy_readings(count: i64) -> Vec<Event> {
    let mut rng = Rng(0x369c_0de5_1e57_0001);
    let mut secs = 0;
    (0..count)
        .map(|i| {
            secs += 1;
            let stamped = if rng.chance(10) {
                secs - rng.range(1, 5)
            } else {
                secs
            };
            let g = ["a", "b", "c"][rng.range(0, 2) as usize];
            if rng.chance(5) {
                return in_group(numbered_event("U1", i, stamped), g);
            }
            let e = match rng.range(0, 9) {
                0 => reading_without_v(i, stamped),
                1 => reading_with_null(i, stamped),
                _ => reading(i, stamped, rng.range(0, 9)),
            };
            in_group(e, g)
        })
        .collect()
}

/// Runs held never outnumber the groups, on inputs that grow: a climb past
/// the anchor's bound, a rise with a `null` reading every other one, a
/// rise each reading of which a part on the anchor refuses (`v < s.v`),
/// and noisy readings of three groups, keyed by the condition or by
/// `.partition_by()`, in patterns with an anchor or that start with the
/// trend; one event at a time, with the predicate index and without.
#[test]
fn runs_held_never_outnumber_the_groups() {
    let followed_by = |condition: &str| {
        format!(
            "pattern P = T1 as s -> all T1{condition} as t -> U1 as x
stream R = P
    .emit(s: s.i)
"
        )
    };
    let every_other_null: Vec<Event> = (0..1000)
        .map(|i| {
            if i % 2 == 0 {
                reading(i, i, i)
            } else {
                reading_with_null(i, i)
            }
        })
        .collect();
    let rows: Vec<(String, Option<&str>, Vec<Event>, usize)> = vec![
        (
            followed_by(".increasing(v) where v < s.v + 10"),
            None,
            (0..200).map(|i| reading(i, i, 20 * i)).collect(),
            1,
        ),
        (followed_by(".increasing(v)"), None, every_other_null, 1),
        (
            followed_by(" where v > t.v and v < s.v"),
            None,
            (0..1000).map(|i| reading(i, i, i)).collect(),
            1,
        ),
        (
            followed_by(".increasing(v) where g == s.g"),
            None,
            noisy_readings(1000),
            3,
        ),
        (
            "pattern P = T1 as s -> all T1.increasing(v) where g == s.g as t
stream R = P
    .emit(s: s.i)
"
            .to_string(),
            None,
            noisy_readings(1000),
            3,
        ),
        (
            followed_by(".increasing(v)"),
            Some("g"),
            noisy_readings(1000),
            3,
        ),
        (
            "pattern P = all T1.increasing(v) as t -> U1 as x
stream R = P
    .emit(ts: collect(t.i))
"
            .to_string(),
            Some("g"),
            noisy_readings(1000),
            3,
        ),
    ];
    for (src, partition, input, groups) in rows {
        let pattern = compiled(&src);
        for index in [false, true] {
            let mut engine = SaseEngine::new(pattern.clone())
                .with_predicate_index(index)
                .with_event_time();
            if let Some(field) = partition {
                engine = engine.with_partition_by(field.to_string());
            }
            engine.set_evaluator(Arc::new(RuntimeExprEvaluator));
            for (n, e) in input.iter().enumerate() {
                engine.process(e);
                let held = engine.stats().active_runs;
                assert!(
                    held <= groups,
                    "{held} runs held after event {n}, index {index}, by {partition:?}\n{src}"
                );
            }
        }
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

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.range(0, items.len() as i64 - 1) as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trend {
    Increasing,
    Decreasing,
    /// `all T1 where v > t.v`.
    Written,
}

/// A part of the trend's condition beside its comparison and its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    None,
    /// `ok == 1`, which reads the event alone.
    Ok,
    /// `v < s.v + 10`.
    BelowAnchorPlus10,
    /// `v > s.v`, or `v < s.v` under a falling trend.
    PastAnchor,
    /// `same(g, s.g)`: a key inside a function, a condition like any other.
    KeyInFunction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum After {
    /// The trend ends the pattern.
    Nothing,
    /// `-> U1 as x`.
    Step,
    /// `-> T1 where v < s.v as x`, past the anchor the other way.
    Drop,
}

/// The alias a key `g == <alias>.g` compares with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyOf {
    /// The anchor, `s`.
    Anchor,
    /// The closure's own alias, `t`.
    Own,
    /// The step before the anchor, `p`.
    Before,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keys {
    None,
    /// `partition by g`.
    Partition,
    /// A key at the top of the trend's condition, and of the drop's; of
    /// the step after the trend too when `keyed_step`.
    Condition {
        of: KeyOf,
        keyed_step: bool,
    },
}

/// A pattern with a trend:
/// `[S1 as p ->] [T1 as s ->] [NOT X1 ->] <trend> [-> <after>]`.
#[derive(Clone, Copy, Debug)]
struct Shape {
    before: bool,
    anchor: bool,
    negation: bool,
    trend: Trend,
    part: Part,
    after: After,
    keys: Keys,
    within: Option<i64>,
    stnm: bool,
}

impl Shape {
    /// A shape drawn from all of them: what reads the anchor or the step
    /// before it comes with them.
    fn drawn(rng: &mut Rng) -> Self {
        let anchor = rng.chance(75);
        let before = anchor && rng.chance(25);
        let negation = anchor && rng.chance(25);
        let trend = rng.pick(&[Trend::Increasing, Trend::Decreasing, Trend::Written]);
        let part = if anchor {
            rng.pick(&[
                Part::None,
                Part::Ok,
                Part::BelowAnchorPlus10,
                Part::PastAnchor,
                Part::KeyInFunction,
            ])
        } else {
            rng.pick(&[Part::None, Part::Ok])
        };
        let after = if anchor {
            rng.pick(&[After::Nothing, After::Step, After::Drop])
        } else {
            rng.pick(&[After::Nothing, After::Step])
        };
        let mut aliases = vec![KeyOf::Own];
        if anchor {
            aliases.push(KeyOf::Anchor);
        }
        if before {
            aliases.push(KeyOf::Before);
        }
        let keys = match rng.range(0, 2) {
            0 => Keys::None,
            1 => Keys::Partition,
            _ => Keys::Condition {
                of: rng.pick(&aliases),
                keyed_step: rng.chance(50),
            },
        };
        Self {
            before,
            anchor,
            negation,
            trend,
            part,
            after,
            keys,
            within: rng.chance(40).then_some(4),
            stnm: rng.chance(30),
        }
    }

    fn rising(&self) -> bool {
        self.trend != Trend::Decreasing
    }

    /// The groups of an input whose events are of two groups, `a` and `b`:
    /// one, or two when `g` keys the trend. Each run of the step before the
    /// anchor is a group of its own: `None`.
    fn groups(&self) -> Option<usize> {
        if self.before {
            None
        } else if self.keys == Keys::None {
            Some(1)
        } else {
            Some(2)
        }
    }

    /// The program: a pattern `P`, read by the stream `R`.
    fn source(&self) -> String {
        let key = match self.keys {
            Keys::Condition {
                of: KeyOf::Anchor, ..
            } => Some("g == s.g"),
            Keys::Condition { of: KeyOf::Own, .. } => Some("g == t.g"),
            Keys::Condition {
                of: KeyOf::Before, ..
            } => Some("g == p.g"),
            Keys::None | Keys::Partition => None,
        };
        let (above, below) = if self.rising() {
            (">", "<")
        } else {
            ("<", ">")
        };
        let part = match self.part {
            Part::None => None,
            Part::Ok => Some("ok == 1".to_string()),
            Part::BelowAnchorPlus10 => Some("v < s.v + 10".to_string()),
            Part::PastAnchor => Some(format!("v {above} s.v")),
            Part::KeyInFunction => Some("same(g, s.g)".to_string()),
        };
        let mut steps = Vec::new();
        if self.before {
            steps.push("S1 as p".to_string());
        }
        if self.anchor {
            steps.push("T1 as s".to_string());
        }
        if self.negation {
            steps.push("NOT X1".to_string());
        }
        let mut condition: Vec<String> = key.iter().map(|k| k.to_string()).collect();
        steps.push(match self.trend {
            Trend::Written => {
                condition.push("v > t.v".to_string());
                condition.extend(part);
                format!("all T1 where {} as t", condition.join(" and "))
            }
            Trend::Increasing | Trend::Decreasing => {
                condition.extend(part);
                let name = if self.rising() {
                    "increasing"
                } else {
                    "decreasing"
                };
                let filter = if condition.is_empty() {
                    String::new()
                } else {
                    format!(" where {}", condition.join(" and "))
                };
                format!("all T1.{name}(v){filter} as t")
            }
        });
        match self.after {
            After::Nothing => {}
            After::Step => {
                let filter = match (self.keys, key) {
                    (
                        Keys::Condition {
                            keyed_step: true, ..
                        },
                        Some(key),
                    ) => format!(" where {key}"),
                    _ => String::new(),
                };
                steps.push(format!("U1{filter} as x"));
            }
            After::Drop => {
                let key = key.map(|key| format!("{key} and ")).unwrap_or_default();
                steps.push(format!("T1 where {key}v {below} s.v as x"));
            }
        }
        let mut src =
            String::from("fn same(a: str, b: str) -> bool:\n    return a == b\n\npattern P = ");
        src.push_str(&steps.join(" -> "));
        if let Some(w) = self.within {
            src.push_str(&format!(" within {w}s"));
        }
        if self.keys == Keys::Partition {
            src.push_str(" partition by g");
        }
        src.push_str("\nstream R = P");
        if self.stnm {
            src.push_str("\n    .stnm()");
        }
        let mut emit = Vec::new();
        if self.before {
            emit.push("p: p.i");
        }
        if self.anchor {
            emit.push("s: s.i");
        }
        emit.push("ts: collect(t.i)");
        if self.after != After::Nothing {
            emit.push("x: x.i");
        }
        src.push_str(&format!("\n    .emit({})\n", emit.join(", ")));
        src
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    T,
    U,
    S,
    X,
}

/// The value of a T1's `v`: a number, no field, or `null`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Val {
    Int(i64),
    Missing,
    Null,
}

impl Val {
    fn int(self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(n),
            Self::Missing | Self::Null => None,
        }
    }
}

/// An event of the generated inputs: its type, its place, its group, a
/// T1's `v` and `ok`, its second.
#[derive(Clone, Copy, Debug)]
struct Point {
    kind: Kind,
    i: i64,
    g: &'static str,
    v: Val,
    ok: i64,
    secs: i64,
}

impl Point {
    fn event(&self) -> Event {
        let event_type = match self.kind {
            Kind::T => "T1",
            Kind::U => "U1",
            Kind::S => "S1",
            Kind::X => "X1",
        };
        let e = in_group(numbered_event(event_type, self.i, self.secs), self.g);
        if self.kind != Kind::T {
            return e;
        }
        let e = e.with_field("ok", self.ok);
        match self.v {
            Val::Int(v) => e.with_field("v", v),
            Val::Null => e.with_field("v", Value::Null),
            Val::Missing => e,
        }
    }
}

/// Up to 17 events of two groups, T1s with values that repeat, without
/// `v` or with a `null` one, the types the shape reads besides, gaps that
/// `within` reaches and, without `within`, events stamped before others.
fn generated(rng: &mut Rng, shape: &Shape) -> Vec<Point> {
    let n = rng.range(4, 17);
    let mut secs = 0;
    (0..n)
        .map(|i| {
            secs += rng.range(1, 3);
            let late = shape.within.is_none() && rng.chance(12);
            let kind = if shape.before && i == 0 {
                Kind::S
            } else {
                match rng.range(0, 99) {
                    0..=11 if shape.after == After::Step => Kind::U,
                    12..=17 if shape.negation => Kind::X,
                    18..=27 if shape.before => Kind::S,
                    _ => Kind::T,
                }
            };
            let v = match rng.range(0, 99) {
                0..=7 => Val::Missing,
                8..=14 => Val::Null,
                _ => Val::Int(rng.range(0, 6)),
            };
            Point {
                kind,
                i,
                g: if rng.chance(50) { "a" } else { "b" },
                v,
                ok: i64::from(rng.chance(80)),
                secs: if late { secs - rng.range(1, 4) } else { secs },
            }
        })
        .collect()
}

/// A match: the places of the step before the anchor, of the anchor, of
/// the trend's points and of the step after it.
type Found = (Option<i64>, Option<i64>, Vec<i64>, Option<i64>);

/// A run in the model: its partition, its events, its first event's
/// second and its latest's.
#[derive(Clone, Debug)]
struct Held {
    partition: &'static str,
    p: Option<Point>,
    anchor: Option<Point>,
    points: Vec<Point>,
    start: i64,
    latest: i64,
}

impl Held {
    fn found(&self, after: Option<i64>) -> Found {
        (
            self.p.map(|e| e.i),
            self.anchor.map(|e| e.i),
            self.points.iter().map(|e| e.i).collect(),
            after,
        )
    }
}

/// One run per group, written apart from the engine, on the events' time:
///
/// 1. a trend's group is its partition, its run of the step before the
///    anchor, and its keys (`g == s.g`, `g == t.g`, `g == p.g`): the
///    base's `g`, or the step before the anchor's;
/// 2. until the trend's first point, an event of the run's group that the
///    anchor's step takes and the trend does not becomes the base: at the
///    pattern's first step, the run the event opens takes the run's place;
///    past it, the run takes the event as its anchor in place;
/// 3. while the trend lasts, a T1 of its group that does not continue it
///    ends a trend that ends the pattern (the event opens the next run),
///    and is a dip of a trend followed by a step that does not take it;
/// 4. a T1 without `v`, or with a `null` one, and an event stamped before
///    the latest event of a run leave the run as it is, and open no run in
///    a group that has one;
/// 5. an event of another group goes to its group's run, or opens one;
/// 6. a group holds at most one run.
///
/// `within` ends a run once the latest time read is past it, a trend that
/// ends the pattern with its match; the end of the input ends none. Under
/// `.stnm()`, an event a run takes opens no run. An absence (`NOT X1`)
/// ends a run waiting for its trend.
struct Model<'a> {
    shape: &'a Shape,
    runs: Vec<Held>,
    watermark: Option<i64>,
    found: Vec<Found>,
}

impl<'a> Model<'a> {
    fn new(shape: &'a Shape) -> Self {
        Self {
            shape,
            runs: Vec::new(),
            watermark: None,
            found: Vec::new(),
        }
    }

    fn above(&self, a: i64, b: i64) -> bool {
        if self.shape.rising() {
            a > b
        } else {
            a < b
        }
    }

    /// The run holds its trend's base and no point: its anchor, or, in a
    /// pattern that starts with a trend another step follows, the trend's
    /// first event.
    fn waiting(&self, r: &Held) -> bool {
        if self.shape.anchor {
            r.anchor.is_some() && r.points.is_empty()
        } else {
            r.points.len() == 1 && self.shape.after != After::Nothing
        }
    }

    /// The value of `g` a key compares with, as the run holds it.
    fn key_value(r: &Held, of: KeyOf) -> Option<&'static str> {
        match of {
            KeyOf::Anchor => r.anchor.map(|a| a.g),
            KeyOf::Own => r.points.last().or(r.anchor.as_ref()).map(|e| e.g),
            KeyOf::Before => r.p.map(|p| p.g),
        }
    }

    /// Whether `e` is of the run's group, as far as keys go: a partition
    /// offers a run only its own events.
    fn same_group(&self, r: &Held, e: &Point) -> bool {
        match self.shape.keys {
            Keys::Condition { of, .. } => Self::key_value(r, of).is_none_or(|g| g == e.g),
            Keys::None | Keys::Partition => true,
        }
    }

    /// The part of the trend's condition beside its comparison and its key.
    fn part_holds(&self, r: &Held, e: &Point) -> bool {
        let v = e.v.int();
        let anchor = r.anchor.and_then(|a| a.v.int());
        match self.shape.part {
            Part::None => true,
            Part::Ok => e.ok == 1,
            Part::BelowAnchorPlus10 => matches!((v, anchor), (Some(v), Some(a)) if v < a + 10),
            Part::PastAnchor => matches!((v, anchor), (Some(v), Some(a)) if self.above(v, a)),
            Part::KeyInFunction => r.anchor.is_some_and(|a| a.g == e.g),
        }
    }

    /// The trend takes `e` after what the run holds. A base without `v`
    /// gives the comparison no value, and it refuses nothing; a `null` one
    /// refuses every value.
    fn trend_takes(&self, r: &Held, e: &Point) -> bool {
        if e.kind != Kind::T || !self.same_group(r, e) || !self.part_holds(r, e) {
            return false;
        }
        let Some(v) = e.v.int() else {
            return false;
        };
        match r.points.last().or(r.anchor.as_ref()).map(|p| p.v) {
            Some(Val::Int(p)) => self.above(v, p),
            Some(Val::Missing) | None => true,
            Some(Val::Null) => false,
        }
    }

    /// The pattern's first step takes `e`: the step before the anchor, the
    /// anchor, or the trend's first point.
    fn start_takes(&self, e: &Point) -> bool {
        if self.shape.before {
            e.kind == Kind::S
        } else if self.shape.anchor {
            e.kind == Kind::T
        } else {
            e.kind == Kind::T && e.v.int().is_some() && (self.shape.part != Part::Ok || e.ok == 1)
        }
    }

    fn drop_takes(&self, r: &Held, e: &Point) -> bool {
        if e.kind != Kind::T || !self.same_group(r, e) {
            return false;
        }
        match (e.v.int(), r.anchor.and_then(|a| a.v.int())) {
            (Some(v), Some(a)) => self.above(a, v),
            _ => false,
        }
    }

    fn step_takes(&self, r: &Held, e: &Point) -> bool {
        e.kind == Kind::U
            && match self.shape.keys {
                Keys::Condition {
                    keyed_step: true, ..
                } => self.same_group(r, e),
                _ => true,
            }
    }

    /// The group, by its key, of a run `e` would open: `None` without a
    /// key on the event's run.
    fn group_of(&self, e: &Point) -> Option<&'static str> {
        match self.shape.keys {
            Keys::Condition {
                of: KeyOf::Anchor | KeyOf::Own,
                ..
            } => Some(e.g),
            _ => None,
        }
    }

    fn says_nothing(e: &Point) -> bool {
        e.kind == Kind::T && e.v.int().is_none()
    }

    /// End the runs whose `within` the latest time read has passed.
    fn expire(&mut self, watermark: i64) {
        let Some(w) = self.shape.within else {
            return;
        };
        let ends_pattern = self.shape.after == After::Nothing;
        let (passed, kept): (Vec<Held>, Vec<Held>) = std::mem::take(&mut self.runs)
            .into_iter()
            .partition(|r| watermark > r.start + w);
        self.runs = kept;
        for r in passed {
            if ends_pattern && !r.points.is_empty() {
                self.found.push(r.found(None));
            }
        }
    }

    fn offer(&mut self, e: &Point) {
        let watermark = self.watermark.map_or(e.secs, |w| w.max(e.secs));
        self.watermark = Some(watermark);
        self.expire(watermark);
        let partition = if self.shape.keys == Keys::Partition {
            e.g
        } else {
            ""
        };
        let mut consumed = false;
        let mut gone: Vec<usize> = Vec::new();
        let mut giving_way: Vec<usize> = Vec::new();
        for at in 0..self.runs.len() {
            let r = self.runs[at].clone();
            if r.partition != partition || e.secs < r.latest {
                continue;
            }
            match e.kind {
                Kind::S => {}
                Kind::X => {
                    if self.shape.negation && self.waiting(&r) {
                        gone.push(at);
                    }
                }
                Kind::U => {
                    if self.shape.after == After::Step
                        && !r.points.is_empty()
                        && self.step_takes(&r, e)
                    {
                        self.found.push(r.found(Some(e.i)));
                        gone.push(at);
                        consumed = true;
                    }
                }
                Kind::T => {
                    if r.anchor.is_none() && self.shape.anchor {
                        // Past the step before the anchor: the anchor's
                        // step takes any T1.
                        let run = &mut self.runs[at];
                        run.anchor = Some(*e);
                        run.latest = e.secs;
                        consumed = true;
                        continue;
                    }
                    if !self.same_group(&r, e) || Self::says_nothing(e) {
                        continue;
                    }
                    if self.trend_takes(&r, e) {
                        let run = &mut self.runs[at];
                        run.points.push(*e);
                        run.latest = e.secs;
                        consumed = true;
                        continue;
                    }
                    if self.waiting(&r) {
                        if self.shape.before {
                            let run = &mut self.runs[at];
                            run.anchor = Some(*e);
                            run.latest = e.secs;
                            consumed = true;
                        } else {
                            giving_way.push(at);
                        }
                        continue;
                    }
                    match self.shape.after {
                        After::Nothing => {
                            self.found.push(r.found(None));
                            gone.push(at);
                        }
                        After::Drop if self.drop_takes(&r, e) => {
                            self.found.push(r.found(Some(e.i)));
                            gone.push(at);
                            consumed = true;
                        }
                        // A dip.
                        After::Step | After::Drop => {}
                    }
                }
            }
        }
        // A run of the event's group that is left, other than one giving
        // way, keeps the event from opening one.
        let group = self.group_of(e);
        let blocked = e.kind == Kind::T
            && self.runs.iter().enumerate().any(|(at, r)| {
                !gone.contains(&at)
                    && !giving_way.contains(&at)
                    && r.partition == partition
                    && match (group, self.shape.keys) {
                        (Some(g), Keys::Condition { of, .. }) => Self::key_value(r, of) == Some(g),
                        _ => true,
                    }
            });
        let opens = self.start_takes(e) && !(self.shape.stnm && consumed) && !blocked;
        if opens {
            gone.extend(giving_way);
        }
        gone.sort_unstable();
        gone.dedup();
        for at in gone.into_iter().rev() {
            self.runs.remove(at);
        }
        if opens {
            self.runs.push(Held {
                partition,
                p: (e.kind == Kind::S).then_some(*e),
                anchor: (e.kind == Kind::T && self.shape.anchor).then_some(*e),
                points: if e.kind == Kind::T && !self.shape.anchor {
                    vec![*e]
                } else {
                    Vec::new()
                },
                start: e.secs,
                latest: e.secs,
            });
        }
    }
}

/// The matches of `shape` over `input`, by the model.
fn model(shape: &Shape, input: &[Point]) -> Vec<Found> {
    let mut model = Model::new(shape);
    for e in input {
        model.offer(e);
    }
    let mut found = model.found;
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
            (int(e.get("p")), int(e.get("s")), ts, int(e.get("x")))
        })
        .collect();
    found.sort();
    found
}

/// The rule, written apart from the engine ([`Model`]), against the engine,
/// over patterns drawn from every shape of trend pattern ([`Shape`]): with
/// a step before the anchor or not, an anchor or not, an absence before the
/// trend or not; `.increasing()`, `.decreasing()` or a `where` that reads
/// the closure's alias, with a part beside the comparison or not; ending
/// the pattern, or followed by a step of another type or by a drop past the
/// anchor; without keys, by `partition by` or by a key on the anchor, on
/// the closure's own alias or on the step before the anchor; with `within`
/// or not; under the default or `.stnm()`. Inputs of up to 17 events of two
/// groups, with values that repeat, readings without `v` or with a `null`
/// one, gaps that `within` reaches and, without `within`, events stamped
/// before others, fed one event at a time or in one batch. One event at a
/// time, the runs held never outnumber the groups.
/// `VARPULIS_TREND_MODEL_INPUTS` sets the number of inputs.
#[test]
fn one_run_per_group_gives_what_a_model_of_the_rule_gives() {
    let inputs: usize = std::env::var("VARPULIS_TREND_MODEL_INPUTS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(3000);
    let mut rng = Rng(0x7e4d_2a1b_9c3f_5e62);
    let mut programs = BTreeSet::new();
    let (mut events, mut matches, mut late, mut silent) = (0, 0, 0, 0);
    let mut failures = Vec::new();
    for n in 0..inputs {
        let shape = Shape::drawn(&mut rng);
        let src = shape.source();
        let input = generated(&mut rng, &shape);
        let program = varpulis_parser::parse(&src).unwrap_or_else(|e| panic!("{e:?}\n{src}"));
        let mut engine = Engine::new_sync();
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{e}\n{src}"));
        let events_in: Vec<Event> = input.iter().map(Point::event).collect();
        let mut out = Vec::new();
        if n % 2 == 0 {
            for (k, e) in events_in.into_iter().enumerate() {
                out.extend(engine.process_batch_sync_collect(vec![e]).unwrap());
                let held = runs_held(&engine);
                if shape.groups().is_some_and(|groups| held > groups) && failures.len() < 5 {
                    failures.push(format!(
                        "{src}input {input:?}\n{held} runs held after event {k}\n"
                    ));
                }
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
        let mut latest = i64::MIN;
        for p in &input {
            late += usize::from(p.secs < latest);
            latest = latest.max(p.secs);
            silent += usize::from(Model::says_nothing(p));
        }
        if got != wanted && failures.len() < 5 {
            failures.push(format!(
                "{src}input {input:?}\nengine {got:?}\nmodel  {wanted:?}\n"
            ));
        }
        programs.insert(src);
    }
    eprintln!(
        "{} programs, {inputs} inputs, {events} events ({late} stamped before an earlier \
         one, {silent} readings without a value), {matches} matches",
        programs.len()
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
