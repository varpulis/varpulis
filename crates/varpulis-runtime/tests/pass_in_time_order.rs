//! One pass takes its closes in time order.
//!
//! A pass closes what the clocks have passed in every stream that holds a
//! time window or an absence: before an event is read, once more after it
//! for a wait it started behind the clocks, and at an idle tick. When one
//! pass closes the windows of several streams, it takes their closes in time
//! order, and what each gives reaches the streams below, and the output, in
//! that order. An absence takes its place at its deadline. So it gives the
//! results of `.aggregate()`s and the matches of absences in time order, but
//! for two things that come after their time: a window that a `.watermark()`
//! keeps behind an absence above it closes right after the match or the
//! cancellation that lets it, and a window whose events go on gives them at
//! their own times when it closes, with what they start or feed. The end of
//! the input gives what it closes in the same order. Within the pass, a join, a
//! sequence or an absence below two windowed streams takes their results
//! as it takes the same results fed in time order after what the earlier
//! passes gave it, but for those two things. A result behind the clock its
//! type has reached is late, and the lateness rules apply to it as to an
//! input event.

use std::time::{Duration as StdDuration, Instant};

use chrono::{DateTime, Duration, Utc};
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

/// `src` over `input`, then the end of the input.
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
fn fed_in_time_order(src: &str, results: &[Event]) -> Run {
    run_sync(src, results, Feed::Each)
}

/// One event closes many windows of two streams in one pass: the join below
/// both takes their results in time order, as it takes them fed in time
/// order, and drops none as late; and as the same windows closed one by
/// one give it. The pass gives them, and what the join makes of them, in
/// time order.
#[test]
fn one_event_that_closes_many_windows_of_two_streams_gives_the_join_below_them_in_time_order() {
    let src = format!("{AB}{TWO_HELD}{JOIN}");
    let input = held_input();
    let one_by_one = run_sync(&src, &stepped(&input), Feed::Each);
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let fed = in_time_order(&run.out, &["WA", "WB"]);
        let reference = fed_in_time_order(JOIN_FED, &fed);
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
#[test]
fn the_end_of_the_input_gives_the_join_below_two_windowed_streams_in_time_order() {
    let src = format!("{AB}{TWO_MERGED}{JOIN}");
    let input = quiet_input();
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let fed = in_time_order(&run.out, &["WA", "WB"]);
        let reference = fed_in_time_order(JOIN_FED, &fed);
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

/// A sequence and an absence below two windowed streams:
/// one event that closes many windows of both gives what the same windows
/// closed one by one give, every result in the same place, and the pass
/// gives them in time order.
#[test]
fn a_sequence_and_an_absence_below_two_windowed_streams_take_one_pass_in_time_order() {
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
        assert_eq!(run.of(&types), one_by_one.of(&types), "{feed:?}");
        assert!(in_order(run.last_call()), "{feed:?}");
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

/// A window whose events go on without an `.aggregate()` gives each at its
/// own time, up to its size before the instant that closes it: a window
/// below waits for them, and drops none as late, however many windows of
/// both one event closes.
#[test]
fn a_window_below_one_whose_events_go_on_waits_for_them() {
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
        let run = run_sync(&src, &input, feed);
        assert_eq!(run.late, 0, "{feed:?}: {:?}", run.of(&["V"]));
        let windows = run.of(&["V"]);
        assert_eq!(windows.len(), 11, "{feed:?}: {windows:?}");
        assert!(
            windows[..10].iter().all(|w| w.ends_with("c=3")),
            "{feed:?}: {windows:?}"
        );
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
/// `B` at the start, when `with_b`: the absences wait for its clock, which
/// the events of `A` do not move.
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
#[test]
fn the_end_of_the_input_closes_a_window_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let input = gap_input(false);
    for feed in FEEDS {
        interleaved(run_sync(&src, &input, feed).end(), &format!("{feed:?}"));
    }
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
/// clock their earliest deadline holds back: the idle clock, which brings
/// `B` to 605 s and then to 1 200 s, completes many absences in one pass,
/// and the window closes between them once that deadline moves past its
/// end, in time order.
#[test]
fn a_window_an_earlier_pass_opened_closes_between_the_absences_above_it() {
    let src = format!("{AB}{GAP_BELOW}");
    let mut engine = Engine::new_sync();
    load(&mut engine, &src);
    engine.set_idle_grace(Some(StdDuration::from_secs(10)));
    let mut out = Vec::new();
    for e in gap_input(true) {
        out.extend(engine.process_batch_sync_collect(vec![e]).unwrap());
    }
    engine
        .tick_sync_at(Instant::now() + StdDuration::from_secs(614))
        .unwrap();
    out.extend(engine.take_collected_outputs());
    let shown = of(&out, &["G", "W"]);
    assert_eq!(of(&out, &["G"]).len(), 1, "{shown:?}");
    assert!(of(&out, &["W"]).is_empty(), "{shown:?}");
    out.clear();
    engine
        .tick_sync_at(Instant::now() + StdDuration::from_secs(1209))
        .unwrap();
    out.extend(engine.take_collected_outputs());
    let shown = of(&out, &["G", "W"]);
    assert_eq!(of(&out, &["G"]).len(), 6, "{shown:?}");
    assert!(of(&out, &["W"]).len() >= 4, "{shown:?}");
    assert!(in_order(&out), "{shown:?}");
}

/// A window below a window, the one above held back ten minutes: the end
/// of the input closes the windows of both, and the window below takes
/// each result above before it closes past it, in time order.
#[test]
fn the_end_of_the_input_closes_a_window_below_a_window_in_time_order() {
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
        let run = run_sync(&src, &input, feed);
        let end = run.end();
        let shown = of(end, &["W1", "W2"]);
        assert_eq!(of(end, &["W1"]).len(), 10, "{feed:?}: {shown:?}");
        assert_eq!(of(end, &["W2"]).len(), 4, "{feed:?}: {shown:?}");
        assert!(in_order(end), "{feed:?}: {shown:?}");
        assert_eq!(run.late, 0, "{feed:?}");
    }
}

/// The results of one pass keep the times each carries: the pass that
/// closes many windows of two streams dates each at its window's last
/// instant, as the same windows closed one by one date them.
#[test]
fn one_pass_dates_each_result_at_its_last_instant() {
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

/// The waits go by the clock of `A`, which feeds `X`. An event 700 s behind that
/// clock, at 1,000 s, starts a wait due at 600 s: the pass after it
/// completes the wait at its end, its match dated at 600 s. The window
/// below, whose clock an earlier pass took past 600 s, takes the match as
/// late, as `X` takes the event that started it.
#[test]
fn a_wait_an_event_behind_the_patterns_clock_starts_waits_as_much_longer() {
    let src = format!("{AB}{BEHIND_ITS_CLOCK}");
    let input = vec![
        ev("A", "a", "k", 0),
        ev("A", "b", "k", 250),
        ev("A", "c", "k", 700),
        ev("A", "d", "k", 1000),
        ev("A", "e", "k", 300),
        ev("A", "f", "k", 1300),
        ev("A", "g", "k", 1301),
    ];
    let types = ["Q", "W"];
    let one_by_one = run_sync(&src, &input, Feed::Each);
    let calls = calls(&one_by_one, &types);
    // The pass before the event at 1,301 s, and none sooner.
    assert!(calls[..6].iter().all(Vec::is_empty), "{calls:?}");
    assert_eq!(calls[6], ["Q@600000000000 u=\"e\""], "{calls:?}");
    assert!(calls[7..].iter().all(Vec::is_empty), "{calls:?}");
    // `X` takes the event at 300 s as late, and `W` the match.
    assert_eq!(one_by_one.late, 2, "{calls:?}");
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        assert_eq!(run.of(&types), one_by_one.of(&types), "{feed:?}");
        assert_eq!(run.late, 2, "{feed:?}");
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

/// One event half an hour on closes both windows of `U1`, held back ten
/// minutes. Each result starts a wait behind the clock of `A`, which the
/// waits go by, and which ends 40 s on: the pass completes it there, and
/// the window below takes its match and closes before the next window of
/// `U1`. The join below both windows takes their results in time order and
/// drops none as late, one event at a time and in one batch.
#[test]
fn a_join_below_a_window_that_an_absence_holds_back_takes_the_pass_in_time_order() {
    let src = format!("{AB}{HELD_BY_AN_ABSENCE}");
    let input = vec![
        ev("A", "c", "k", 0),
        ev("A", "b", "k", 10),
        ev("A", "c", "k", 95),
        ev("A", "b", "k", 200),
        ev("A", "c", "k", 600),
        // No stream reads these: the first closes the last session of
        // `U2`, the second moves the clock of `A` half an hour on.
        ev("A", "z", "k", 700),
        ev("A", "z", "k", 1800),
    ];
    // Five seconds later, the session of the third event ends at 130, just
    // after the first result of `U1`, and cancels the wait that it starts.
    let mut cancelled = input.clone();
    cancelled[2] = ev("A", "c", "k", 100);
    let types = ["T1", "Q0", "QW", "J"];
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let pass: Vec<Event> = in_time_order(run.last_call(), &types);
        let shown = of(run.last_call(), &types);
        assert_eq!(of(&pass, &["T1"]).len(), 2, "{feed:?}: {shown:?}");
        assert_eq!(of(&pass, &["QW"]).len(), 2, "{feed:?}: {shown:?}");
        assert_eq!(of(&pass, &types), shown, "{feed:?}");
        assert_eq!(run.late, 0, "{feed:?}: {shown:?}");
        let given = run_sync(&src, &cancelled, feed).of(&["Q0"]);
        assert_eq!(given, ["Q0@359999999999 g=\"k\" n=1"], "{feed:?}");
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

/// The clock of `A`, which the waits go by, moves on while `B` is quiet;
/// then the end of the input, or an event of `B` half an hour on, closes
/// both windows of `X`. Their results start waits behind the pattern's
/// clock, which end at 100 s and 170 s: the pass completes each at its
/// end, and the window below takes both matches before it closes the
/// window they fall in, one event at a time and in one batch.
#[test]
fn the_waits_a_pass_starts_behind_the_patterns_clock_reach_the_window_below_in_time() {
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
            let run = run_sync(&src, &input, feed);
            let shown = run.of(&types);
            let what = format!("{closed_by} {feed:?}: {shown:?}");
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

/// [`WAITS_BELOW_B`] over `A` alone.
fn waits_below_a() -> String {
    format!("{AB}{WAITS_BELOW_B}").replace("stream X = B", "stream X = A")
}

/// The end of the input completes every wait whose end the clocks have
/// passed: the clock of `A` is at 500 s, and the results of `X` that the
/// end closes start waits behind it, which end at 100 s and 170 s. The
/// window below takes both matches, one event at a time and in one batch.
#[test]
fn the_end_of_the_input_completes_the_waits_it_starts_behind_the_patterns_clock() {
    let src = waits_below_a();
    let mut input = vec![ev("A", "a", "k", 0), ev("A", "a", "k", 70)];
    input.extend((2..=5).map(|i| ev("A", "c", "m", i * 100)));
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let shown = run.of(&["XE", "Q", "QW"]);
        let what = format!("{feed:?}: {shown:?}");
        assert_eq!(of(run.end(), &["Q"]).len(), 2, "{what}");
        assert_eq!((counted(&run), run.late), (2, 0), "{what}");
        assert!(in_order(run.end()), "{what}");
    }
}

/// The clock of `B` moves on by events of no user: at 670 s and 730 s it
/// closes the windows of `X`, whose results start waits that end at 100 s
/// and 170 s. They go by the clock of `A`, which passes those ends at 110 s
/// and at 200 s. A snapshot restored after any event gives what the engine
/// gives without one: each match in the same call, the rest the same.
#[test]
fn a_wait_completes_after_a_restore_as_without_one() {
    let src = format!("{AB}{WAITS_BELOW_B}");
    let input = [
        ev("B", "a", "k", 0),
        ev("B", "a", "k", 70),
        ev("A", "c", "m", 20),
        ev("B", "z", "k", 670),
        ev("A", "c", "m", 80),
        ev("A", "c", "m", 110),
        ev("B", "z", "k", 730),
        ev("A", "c", "m", 150),
        ev("A", "c", "m", 200),
        ev("B", "z", "k", 900),
    ];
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
    let given = [
        (3, "XE@59999999999 g=\"k\" n=1"),
        (5, "Q@99999999999 g=\"k\" n=1"),
        (6, "XE@129999999999 g=\"k\" n=1"),
        (8, "Q@169999999999 g=\"k\" n=1"),
    ];
    for (call, result) in given {
        assert_eq!(wanted[call], [result], "{wanted:?}");
    }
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
/// one event at a time and in one batch.
#[test]
fn the_waits_events_out_of_order_start_complete_in_time_order() {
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
            let run = run_sync(src, &input, feed);
            let matches = of(run.end(), &["Q"]);
            let what = format!("{program} {feed:?}: {matches:?}");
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

/// An absence after each event of `A`, which the events of `B` hold back.
const ONE_STREAM_WAIT: &str = "pattern G =
    A as x
    -> NOT B where u == x.u
    within 10s

stream Q = G
    .emit(u: x.u)
";

/// One stream, one event at a time: `B` takes the clock the waits go by to
/// 500 s. An event of `A` at 300 s, the latest of its type, starts a wait
/// that ends at 310 s, which that clock has passed: the pass after the
/// event completes it, and its match comes in that event's call. Read after
/// an `A` at 700 s, the event is 400 s behind its type, and its wait lasts as
/// much longer. One batch gives the same matches.
#[test]
fn a_wait_an_event_behind_the_patterns_clock_starts_completes_in_its_call() {
    let src = format!("{AB}{ONE_STREAM_WAIT}");
    let input = vec![
        ev("A", "a", "k", 0),
        ev("B", "q", "k", 500),
        ev("A", "c", "k", 300),
        ev("A", "d", "k", 710),
    ];
    let one_by_one = run_sync(&src, &input, Feed::Each);
    let wanted = calls(&one_by_one, &["Q"]);
    assert_eq!(wanted[2], ["Q@310000000000 u=\"c\""], "{wanted:?}");
    assert!(wanted[3].is_empty(), "{wanted:?}");
    let run = run_sync(&src, &input, Feed::Batch);
    assert_eq!(run.of(&["Q"]), one_by_one.of(&["Q"]));

    let mut behind = input;
    behind.insert(2, ev("A", "b", "k", 700));
    behind.push(ev("B", "q", "k", 710));
    behind.push(ev("B", "q", "k", 711));
    let one_by_one = run_sync(&src, &behind, Feed::Each);
    let wanted = calls(&one_by_one, &["Q"]);
    assert!(wanted[3..6].iter().all(Vec::is_empty), "{wanted:?}");
    let late_first = ["Q@310000000000 u=\"c\"", "Q@710000000000 u=\"b\""];
    assert_eq!(wanted[6], late_first, "{wanted:?}");
    let run = run_sync(&src, &behind, Feed::Batch);
    assert_eq!(run.of(&["Q"]), one_by_one.of(&["Q"]));
}

/// The waits go by the clock of `A`, which feeds `X`, while `B` is quiet
/// after its first event; the end of the input closes every window of `Y`,
/// each result starting a wait behind that clock, which ends 25 s on,
/// after the next two results. A join below the matches and `Y`.
const WAITS_CLOSE_TOGETHER: &str = "stream X = A
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Y = merge(A, B)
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

const JOIN_QY: &str = "
stream J = join(Q, Y)
    .on(Q.g == Y.g)
    .window(1s)
    .emit(q: Q.n, y: Y.n)
";

/// [`JOIN_QY`] over `Q` and `Y` as input events.
const JOIN_QY_FED: &str = "event Q:
    n: int
    g: str

event Y:
    n: int
    g: str

stream J = join(Q, Y)
    .on(Q.g == Y.g)
    .window(1s)
    .emit(q: Q.n, y: Y.n)
";

/// `B` once, then `A` every five seconds for five minutes.
fn close_together_input() -> Vec<Event> {
    let mut input = vec![ev("B", "b", "k", 0)];
    input.extend((0..60).map(|i| ev("A", "a", "k", 1 + i * 5)));
    input
}

/// The pass that closes the windows of `Y` completes each wait they start
/// behind the pattern's clock at its end: each match comes in time order
/// among the results of `Y`, after the two results before its end, one
/// event at a time and in one batch, with a join below and without one. The
/// join drops none as late, as it drops none of the same results fed in
/// time order.
#[test]
fn the_waits_a_pass_starts_behind_the_patterns_clock_end_at_their_end() {
    let without_join = format!("{AB}{WAITS_CLOSE_TOGETHER}");
    let with_join = format!("{without_join}{JOIN_QY}");
    let input = close_together_input();
    for feed in FEEDS {
        for (src, joined) in [(&without_join, false), (&with_join, true)] {
            let run = run_sync(src, &input, feed);
            let end = of(run.end(), &["Y", "Q"]);
            let what = format!("joined {joined}, {feed:?}: {end:?}");
            assert!(of(run.end(), &["Q"]).len() >= 10, "{what}");
            assert!(in_order(&in_time_order(run.end(), &["Y", "Q"])), "{what}");
            assert_eq!(
                of(&in_time_order(run.end(), &["Y", "Q"]), &["Y", "Q"]),
                end,
                "{what}"
            );
            assert_eq!(run.late, 0, "{what}");
            if joined {
                let reference =
                    fed_in_time_order(JOIN_QY_FED, &in_time_order(&run.out, &["Q", "Y"]));
                assert_eq!(run.of(&["J"]), reference.of(&["J"]), "{what}");
                assert_eq!(reference.late, 0, "{what}");
            }
        }
    }
}

/// Two windows feed what an absence waits not to see: one over `C`, which
/// gives its first result, at 1,010 s, while the input runs, and one over
/// `B`, quiet after its first event. The end of the input closes the
/// windows of `Y` and the one of `XB`.
const ENDED_BEHIND: &str = "event C:
    u: str
    g: str

stream XC = C
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream XB = B
    .window(8s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream XT = merge(XC, XB)
    .emit(g: g, n: n)

stream Y = merge(A, B)
    .window(5s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G =
    Y as y
    -> NOT XT where g == y.g
    within 25s

stream Q = G
    .emit(g: y.g, n: y.n)
";

/// `B` once, then `A` every five seconds for 100 s, then `C` at 1,000 and
/// 1,100 s.
fn ended_behind_input() -> Vec<Event> {
    let mut input = vec![ev("B", "b", "k", 0)];
    input.extend((0..20).map(|i| ev("A", "a", "k", 1 + i * 5)));
    input.extend([1000, 1100].map(|secs| ev("C", "c", "x", secs)));
    input
}

/// What `event_type` gives for the result `of`, `secs` on, with its fields.
fn result_of(event_type: &str, of: &Event, secs: i64) -> String {
    let mut result = of.clone();
    result.event_type = event_type.into();
    result.timestamp = of.timestamp + Duration::seconds(secs);
    shown(&result)
}

/// The waits go by the slower source of `XT`, `B`, and stand until the end
/// of the input. There, the first result of `Y`, at 5 s, starts a wait that
/// ends at 30 s, and the result of `XB` at 8 s, though it comes after that
/// of `XC` at 1,010 s, cancels it. Each later result of `Y` gives its match
/// 25 s on, in time order among the results of `Y` and `XT`, one event at a
/// time and in one batch.
#[test]
fn a_result_of_the_slower_source_cancels_the_wait_it_falls_in_at_the_end() {
    let src = format!("{AB}{ENDED_BEHIND}");
    let input = ended_behind_input();
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let end = of(run.end(), &["Y", "XT", "Q"]);
        let what = format!("{feed:?}: {end:?}");
        assert!(
            end.iter().any(|x| x.starts_with("XT@7999999999 ")),
            "{what}"
        );
        let mut got = run.of(&["Q"]);
        let mut wanted: Vec<String> = run
            .out
            .iter()
            .filter(|e| e.event_type.as_ref() == "Y")
            .skip(1)
            .map(|y| result_of("Q", y, 25))
            .collect();
        got.sort();
        wanted.sort();
        assert_eq!(got, wanted, "{what}");
        assert_eq!(
            of(
                &in_time_order(run.end(), &["Y", "XT", "Q"]),
                &["Y", "XT", "Q"]
            ),
            end,
            "{what}"
        );
    }
}

/// What a closure over `Z` takes: the results of a window over `C`, which
/// goes far on, and of one over `B`, which a quiet `D` holds back until the
/// end of the input.
const CLOSURE_BEHIND: &str = "event C:
    u: str
    g: str

event D:
    u: str
    g: str

stream ZF = C
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream ZS = merge(B, D)
    .window(5s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream Z = merge(ZF, ZS)
    .emit(g: g, n: n)

";

/// A closure that ends at its `within`: `A` at 1 s opens a run, which
/// takes the results of `Z` at 5 s and at 12 s, that of `ZF` waiting for
/// that of `ZS`. The end of the input closes the windows of `ZS`, which `D`
/// held back, and completes the run at its `within`, 26 s. Under
/// `.longest()` and `.subsets()`, the pass gives the
/// match at 26 s, in time order among the results of `Z`, one event at a
/// time and in one batch.
#[test]
fn a_closure_that_ends_at_its_within_takes_its_place_in_the_pass() {
    let mut input = vec![
        ev("D", "d", "k", 0),
        ev("A", "a", "k", 1),
        ev("C", "c", "k", 2),
    ];
    input.push(ev("B", "b", "k", 3));
    input.extend([8, 13, 18, 23, 28, 33].map(|secs| ev("B", "b", "m", secs)));
    input.push(ev("C", "c", "x", 1000));
    let [one, both] = [1, 2].map(|n| format!("R@26000000000 g=\"k\" n={n}"));
    for (mode, wanted) in [
        ("longest", vec![both.clone()]),
        ("subsets", vec![one.clone(), one, both]),
    ] {
        let src = format!(
            "{AB}{CLOSURE_BEHIND}stream R = A as a
    -> all Z where g == a.g as z
    .within(25s)
    .{mode}()
    .emit(g: a.g, n: count(z))
"
        );
        for feed in FEEDS {
            let run = run_sync(&src, &input, feed);
            let end = of(run.end(), &["Z", "R"]);
            let what = format!("{mode} {feed:?}: {end:?}");
            assert_eq!(run.of(&["R"]), wanted, "{what}");
            assert_eq!(of(run.end(), &["R"]), run.of(&["R"]), "{what}");
            assert!(of(run.end(), &["Z"]).len() >= 7, "{what}");
            assert_eq!(
                of(&in_time_order(run.end(), &["Z", "R"]), &["Z", "R"]),
                end,
                "{what}"
            );
        }
    }
}

/// [`WAITS_CLOSE_TOGETHER`]'s results as input events.
const CLOSE_TOGETHER_FED: &str = "event Y:
    n: int
    g: str

event X:
    n: int
    g: str

event X2:
    n: int
    g: str

";

/// The same results fed one at a time, in the order given, to `src`,
/// which reads them as input events; then the end of the input.
fn fed_as_given(src: &str, results: &[Event]) -> Run {
    run_sync(src, results, Feed::Each)
}

/// [`WAITS_CLOSE_TOGETHER`]'s absence in other forms: partitioned, with a
/// `.not()` clause, below the stream's own `.watermark()`, and below a
/// window with `.allowed_lateness()`. Each pass gives every match at its
/// place, in time order among the results above, one event at a time and
/// in one batch; and the matches are those the same results give the
/// pattern fed one at a time in time order.
#[test]
fn each_kind_of_absence_takes_its_place_in_the_pass() {
    let windows = WAITS_CLOSE_TOGETHER.split("pattern G").next().unwrap();
    let pattern = "pattern G =
    Y as y
    -> NOT X where g == y.g
    within 25s

";
    let x2 = "stream X2 = A
    .window(90s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

";
    let lateness = windows.replace(
        "stream Y = merge(A, B)\n",
        "stream Y = merge(A, B)\n    .allowed_lateness(1m)\n",
    );
    assert_ne!(lateness, windows);
    let kinds = [
        (
            "partitioned",
            windows.to_string(),
            "stream Q = G
    .partition_by(g)
    .emit(n: y.n, g: y.g)
",
        ),
        (
            "with a .not() clause",
            format!("{windows}{x2}"),
            "stream Q = G
    .not(X2 where g == y.g)
    .emit(n: y.n, g: y.g)
",
        ),
        (
            "below its own .watermark()",
            windows.to_string(),
            "stream Q = G
    .watermark(out_of_order: 1m)
    .emit(n: y.n, g: y.g)
",
        ),
        (
            "below .allowed_lateness()",
            lateness,
            "stream Q = G
    .emit(n: y.n, g: y.g)
",
        ),
    ];
    let input = close_together_input();
    // At one instant, as the program declares them.
    let above = ["X", "Y", "X2"];
    let place = |e: &Event| above.iter().position(|name| *name == &*e.event_type);
    let shown_types = ["Y", "X", "X2", "Q"];
    for (kind, windows, below) in &kinds {
        let src = format!("{AB}{windows}{pattern}{below}");
        let fed = format!("{CLOSE_TOGETHER_FED}{pattern}{below}");
        for feed in FEEDS {
            let run = run_sync(&src, &input, feed);
            let end = of(run.end(), &shown_types);
            let what = format!("{kind} {feed:?}: {end:?}");
            assert!(of(run.end(), &["Q"]).len() >= 8, "{what}");
            assert_eq!(
                of(&in_time_order(run.end(), &shown_types), &shown_types),
                end,
                "{what}"
            );
            let mut given: Vec<Event> = run
                .out
                .iter()
                .filter(|e| place(e).is_some())
                .cloned()
                .collect();
            given.sort_by_key(|e| (e.timestamp, place(e)));
            let mut wanted = fed_as_given(&fed, &given).of(&["Q"]);
            let mut got = run.of(&["Q"]);
            wanted.sort();
            got.sort();
            assert_eq!(got, wanted, "{what}");
        }
    }
    // With a count of `X2` every 30 s, one comes in each wait and cancels it.
    let (_, windows, below) = &kinds[1];
    let often = windows.replace("window(90s)", "window(30s)");
    assert_ne!(often, *windows);
    for feed in FEEDS {
        let run = run_sync(&format!("{AB}{often}{pattern}{below}"), &input, feed);
        assert!(run.of(&["Q"]).is_empty(), "{feed:?}: {:?}", run.of(&["Q"]));
    }
}

/// `src` over `input` one event at a time: what each call gives of `types`,
/// the end of the input last. One batch gives the same results in the same
/// order.
fn calls_one_by_one(src: &str, input: &[Event], types: &[&str]) -> Vec<Vec<String>> {
    let one_by_one = run_sync(src, input, Feed::Each);
    let run = run_sync(src, input, Feed::Batch);
    assert_eq!(run.of(types), one_by_one.of(types));
    calls(&one_by_one, types)
}

/// Calls that give nothing, but `given` at the call `at`.
fn calls_giving(n: usize, given: &[(usize, &str)]) -> Vec<Vec<String>> {
    let mut calls = vec![Vec::new(); n];
    for &(at, result) in given {
        calls[at].push(result.to_string());
    }
    calls
}

/// One event at a time, raw events only: `B` at 500 s passes the end of
/// the wait that `A` at 0 s starts, and its call completes it, with its
/// match at 10 s. `B` at 5 s, which arrives after, is late, and cancels
/// nothing. The same with the pattern partitioned, and below the stream's
/// own `.watermark()`.
#[test]
fn one_event_at_a_time_a_late_event_cancels_no_wait_that_has_completed() {
    let input = [
        ev("A", "a", "k", 0),
        ev("B", "z", "k", 500),
        ev("B", "a", "k", 5),
    ];
    let wanted = calls_giving(4, &[(1, "Q@10000000000 u=\"a\"")]);
    for on_the_stream in [
        "",
        "\n    .partition_by(u)",
        "\n    .watermark(out_of_order: 1m)",
    ] {
        let stream = format!("stream Q = G{on_the_stream}");
        let src = format!("{AB}{}", ONE_STREAM_WAIT.replace("stream Q = G", &stream));
        assert_eq!(calls_one_by_one(&src, &input, &["Q"]), wanted, "{stream}");
    }
}

/// The same with a `.not()` clause, whose type passes the end last: `C` at
/// 500 s completes the wait, and `C` at 5 s, after it, cancels nothing.
#[test]
fn one_event_at_a_time_a_late_event_of_a_not_clause_cancels_nothing() {
    let src = format!(
        "{AB}event C:
    u: str
    g: str

{}",
        ONE_STREAM_WAIT.replace("stream Q = G", "stream Q = G\n    .not(C where u == x.u)")
    );
    let input = [
        ev("A", "a", "k", 0),
        ev("B", "z", "k", 500),
        ev("C", "z", "k", 500),
        ev("C", "a", "k", 5),
    ];
    let wanted = calls_giving(5, &[(2, "Q@10000000000 u=\"a\"")]);
    assert_eq!(calls_one_by_one(&src, &input, &["Q"]), wanted);
}

/// `A` starts the waits, and its clock, at 3 s, does not hold them: `B` at
/// 500 s passes both ends, and its call completes the two.
#[test]
fn one_event_at_a_time_the_type_that_starts_the_waits_does_not_hold_them() {
    let src = format!("{AB}{ONE_STREAM_WAIT}");
    let input = [
        ev("A", "a", "k", 0),
        ev("A", "b", "k", 3),
        ev("B", "z", "k", 500),
    ];
    let wanted = calls_giving(
        4,
        &[(2, "Q@10000000000 u=\"a\""), (2, "Q@13000000000 u=\"b\"")],
    );
    assert_eq!(calls_one_by_one(&src, &input, &["Q"]), wanted);
}

/// A closure that ends at its `within`, which `B` at 500 s has passed: the
/// late events of `B` at 2 and 4 s do not extend it, under `.longest()` and
/// `.subsets()`, and nothing matches.
#[test]
fn one_event_at_a_time_a_closure_the_clock_has_passed_takes_no_late_event() {
    let input = [
        ev("B", "z", "k", 500),
        ev("A", "a", "k", 0),
        ev("B", "a", "k", 2),
        ev("B", "a", "k", 4),
    ];
    for mode in ["longest", "subsets"] {
        let src = format!(
            "{AB}stream R = A as x
    -> all B where u == x.u as b
    .within(10s)
    .{mode}()
    .emit(u: x.u, n: count(b))
"
        );
        assert_eq!(
            calls_one_by_one(&src, &input, &["R"]),
            calls_giving(5, &[]),
            "{mode}"
        );
    }
}

/// A run waits for the clock of the type it needs: `B` at 5 s finds the run
/// of `A` at 0 s, whose `within` the latest time read, `A` at 20 s, has
/// passed. Once `B` has been read past it, at 11 s, a `B` that comes behind
/// that one finds nothing.
#[test]
fn one_event_at_a_time_a_run_waits_for_the_clock_of_its_step() {
    let src = format!(
        "{AB}pattern P =
    A as x
    -> B where u == x.u
    within 10s

stream R = P
    .emit(u: x.u)
"
    );
    let input = [
        ev("A", "z", "k", 20),
        ev("A", "a", "k", 0),
        ev("B", "a", "k", 5),
    ];
    assert_eq!(
        calls_one_by_one(&src, &input, &["R"]),
        calls_giving(4, &[(2, "R@5000000000 u=\"a\"")])
    );
    let input = [
        ev("A", "a", "k", 0),
        ev("A", "z", "k", 20),
        ev("B", "b", "k", 11),
        ev("B", "a", "k", 5),
    ];
    assert_eq!(calls_one_by_one(&src, &input, &["R"]), calls_giving(5, &[]));
}

/// A window over a window whose events go on, beside an absence of their
/// results: one event at a time, the event at 195 s closes the first window
/// of `U1`, whose events fill the first window of `M0`.
const BELOW_GO_ON_AND_ABSENCE: &str = "stream U0 = B
    .partition_by(u)
    .window(2m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream U1 = A
    .window(2m)
    .emit(g: g, u: u)

stream M0 = merge(U0, U1)
    .window(1m)
    .aggregate(c: count())
    .emit(c: c)

pattern G1 =
    U0 as x
    -> NOT U1 where g == x.g
    within 90s

stream Q1 = G1
    .emit(n: x.n, g: x.g)
";

/// The event at 195 s gives the first window of `U1`, and closes the window
/// of `M0` that its events fill, in the same call, with or without the
/// absence.
#[test]
fn one_event_at_a_time_a_window_below_one_whose_events_go_on_closes_in_the_same_call() {
    let input = vec![
        ev("A", "c", "k", 0),
        ev("A", "a", "k", 15),
        ev("B", "b", "l", 31),
        ev("A", "b", "k", 45),
        ev("B", "c", "l", 62),
        ev("B", "b", "k", 75),
        ev("B", "a", "l", 91),
        ev("A", "b", "k", 195),
        ev("A", "b", "l", 212),
        ev("B", "c", "l", 227),
    ];
    let with = format!("{AB}{BELOW_GO_ON_AND_ABSENCE}");
    let without = with.split("pattern G1").next().unwrap().to_string();
    for (program, src) in [("with the absence", with), ("without it", without)] {
        let run = run_sync(&src, &input, Feed::Each);
        let calls = calls(&run, &["M0"]);
        let first = calls.iter().position(|call| !call.is_empty());
        assert_eq!(first, Some(7), "{program}: {calls:?}");
        assert_eq!(calls[7][0], "M0@59999999999 c=3", "{program}");
    }
}

/// An absence of the results of one window after the sessions of another,
/// both over `A`, and a window below it.
const BELOW_A_MADE_DUE: &str = "stream U0 = A
    .window(90s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream U1 = A
    .window(session: 20s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G0 =
    U1 as x
    -> NOT U0 where g == x.g
    within 40s

stream Q0 = G0
    .emit(n: x.n, g: x.g)

stream QW0 = Q0
    .window(100s)
    .aggregate(g: last(g), c: count())
    .emit(g: g, c: c)
";

/// A window over `A` whose result comes after those of `QW0`.
const AFTER_QW0: &str = "
stream U3 = A
    .window(200s)
    .aggregate(n: count())
    .emit(n: n)
";

/// What `QW0` counted, in order.
fn counts(run: &Run) -> Vec<i64> {
    run.out
        .iter()
        .filter(|e| e.event_type.as_ref() == "QW0")
        .filter_map(|e| e.data.get("c").and_then(|c| c.as_int()))
        .collect()
}

/// `A` at 0, 10, 100 and 105 s: the sessions of `U1` end at 30 s and 125
/// s, each starting a wait that ends 40 s on. The end of the input closes
/// the second session, whose wait ends at 165 s, past the latest event:
/// the result of `U0` at 190 s completes it, and the window of `QW0` from
/// 70 s waits for its match, which comes right after that result. The
/// window counts both matches, none late, one event at a time and in one
/// batch. An event at 1,000 s instead of the end of the input gives the
/// same counts: the clocks pass the wait's end, and the pass completes it
/// there.
///
/// With `A` at 85 and 89 s in place of the last two, the second wait ends
/// at 149 s, and no result to come can complete it: the end of the input
/// closes the window from 70 s with the one match, at its place, before
/// the result of a window over `A` that ends after it.
#[test]
fn a_window_below_an_absence_waits_for_a_match_a_later_result_makes_due() {
    let src = format!("{AB}{BELOW_A_MADE_DUE}");
    let after = format!("{src}{AFTER_QW0}");
    let input = [0, 10, 100, 105].map(|secs| ev("A", "a", "k", secs));
    let mut jump = input.to_vec();
    jump.push(ev("A", "a", "k", 1000));
    let never = [0, 10, 85, 89].map(|secs| ev("A", "a", "k", secs));
    let types = ["U0", "U1", "Q0", "QW0", "U3"];
    for (what, src, input, wanted) in [
        ("the end of the input", &src, &input[..], vec![2]),
        ("an event far on", &src, &jump[..], vec![2, 1]),
        ("no wait to complete", &after, &never[..], vec![1]),
    ] {
        for feed in FEEDS {
            let run = run_sync(src, input, feed);
            let shown = run.of(&types);
            let what = format!("{what} {feed:?}: {shown:?}");
            assert_eq!(counts(&run), wanted, "{what}");
            assert_eq!(run.late, 0, "{what}");
            if src == &after {
                assert_eq!(of(run.end(), &["U3"]).len(), 1, "{what}");
                assert_eq!(
                    of(&in_time_order(run.end(), &types), &types),
                    of(run.end(), &types),
                    "{what}"
                );
            }
        }
    }
}

/// A window of results held back ten minutes, a window over them whose
/// events go on, and a window of results over those.
const GO_ON_CHAIN: &str = "stream U = A
    .watermark(out_of_order: 10m)
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream V = U
    .window(1m)
    .emit(g: g, n: n)

stream W = V
    .window(30s)
    .aggregate(g: last(g), c: count())
    .emit(g: g, c: c)
";

/// A join below `W` and `U`.
const JOIN_WU: &str = "
stream J = join(W, U)
    .on(W.g == U.g)
    .window(20s)
    .emit(c: W.c, n: U.n)
";

/// `A` every second for 150 s, then one event half an hour on, which
/// closes every window of the three. `V` gives the events of its first
/// window after the result of `U` at 60 s, and the first result of `W`,
/// which they fill, comes right after them, before the next result of `U`;
/// so does every result of `W`, right after the events of `V` that fill
/// it. So it is one event at a time and in one batch, with a join below `W`
/// and `U` and without one. The join drops none as late.
#[test]
fn a_window_below_one_whose_events_go_on_closes_right_after_it_gives_them() {
    let without_join = format!("{AB}{GO_ON_CHAIN}");
    let with_join = format!("{without_join}{JOIN_WU}");
    let mut input: Vec<Event> = (0..150).map(|i| ev("A", "a", "k", i)).collect();
    input.push(ev("A", "z", "k", 1800));
    for feed in FEEDS {
        for (src, joined) in [(&without_join, false), (&with_join, true)] {
            let run = run_sync(src, &input, feed);
            let pass = run.last_call();
            let shown = of(pass, &["U", "V", "W"]);
            let what = format!("joined {joined}, {feed:?}: {shown:?}");
            let at = |prefix: &str| shown.iter().position(|e| e.starts_with(prefix));
            let last_of_v = at("V@59999999999").expect(&what);
            assert_eq!(at("W@39999999998"), Some(last_of_v + 1), "{what}");
            assert!(at("W@39999999998") < at("U@69999999999"), "{what}");
            assert_eq!(of(pass, &["W"]).len(), 5, "{what}");
            for (i, result) in shown.iter().enumerate() {
                if result.starts_with('W') {
                    let before = i.checked_sub(1).map(|j| shown[j].as_str());
                    assert!(
                        before.is_some_and(|before| !before.starts_with('U')),
                        "{result} after {before:?}: {what}"
                    );
                }
            }
            assert_eq!(run.late, 0, "{what}");
            assert_eq!(run.of(&["J"]).is_empty(), !joined, "{what}");
        }
    }
}

/// The waits of `G` go by the clock of `A`, which feeds `X`, whether `X` has
/// given a result or not.
const ENDED_TOGETHER: &str = "stream X = A
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

pattern G =
    B as y
    -> NOT X where g == y.g
    within 5s

";

/// `A` at 30 s ends every wait of `G` at once, before `X` has given
/// anything: two keys whose waits end in turn, and starts out of order. Its
/// call gives the matches in time order, whatever their key and the order
/// they started in, one event at a time and in one batch.
#[test]
fn the_waits_one_event_ends_come_in_time_order() {
    let cases: [(&str, &str, Vec<Event>, &[&str]); 2] = [
        (
            "partitioned",
            "stream Q = G\n    .partition_by(g)\n    .emit(u: y.u)\n",
            vec![
                ev("B", "a1", "ka", 10),
                ev("B", "b1", "kb", 15),
                ev("B", "a2", "ka", 20),
            ],
            &[
                "Q@15000000000 u=\"a1\"",
                "Q@20000000000 u=\"b1\"",
                "Q@25000000000 u=\"a2\"",
            ],
        ),
        (
            "out of order",
            "stream Q = G\n    .emit(u: y.u)\n",
            vec![ev("B", "b12", "k1", 12), ev("B", "b10", "k2", 10)],
            &["Q@15000000000 u=\"b10\"", "Q@17000000000 u=\"b12\""],
        ),
    ];
    for (kind, below, starts, wanted) in cases {
        let src = format!("{AB}{ENDED_TOGETHER}{below}");
        let mut input = starts;
        input.push(ev("A", "z", "z", 30));
        for feed in FEEDS {
            let run = run_sync(&src, &input, feed);
            let ended = of(run.last_call(), &["X", "Q"]);
            let what = format!("{kind} {feed:?}: {ended:?}");
            assert_eq!(ended, wanted, "{what}");
            assert_eq!(run.late, 0, "{what}");
        }
    }
}

/// `U` over `A`, its results two at a time through `C`, a count window
/// that gives one result for each two, at the time of the second, into
/// `V`, held back five minutes; `W`, over other events of `A`, held back
/// three minutes.
const BELOW_A_COUNT: &str = "stream U = A
    .where(u == \"a\")
    .window(1m)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

stream C = U
    .window(2)
    .aggregate(g: last(g), n: sum(n))
    .emit(g: g, n: n)

stream V = C
    .watermark(out_of_order: 5m)
    .window(30s)
    .aggregate(c: count())
    .emit(c: c)

stream W = A
    .where(u == \"w\")
    .watermark(out_of_order: 3m)
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)
";

/// `A` every ten seconds for four minutes, and once from `w`, then one
/// event half an hour on. Before it, `C` has given `V` its result for the
/// first two results of `U` and holds the third. The event closes the
/// window of `W`, due before the last window of `U`, which puts the pass
/// in order; the first window of `V`; that window of `U`, whose result
/// fills `C`; and the window of `V` that result falls in, which waits for
/// it. `V` counts each result of `C` in its window, none late, one event
/// at a time and in one batch.
#[test]
fn a_window_below_a_count_window_waits_for_the_streams_above() {
    let src = format!("{AB}{BELOW_A_COUNT}");
    let mut input: Vec<Event> = (0..24).map(|i| ev("A", "a", "k", i * 10)).collect();
    input.insert(11, ev("A", "w", "k", 100));
    input.push(ev("A", "z", "k", 1800));
    for feed in FEEDS {
        let run = run_sync(&src, &input, feed);
        let pass = of(run.last_call(), &["U", "V", "W"]);
        let what = format!("{feed:?}: {pass:?}");
        let at = |prefix: &str| {
            pass.iter()
                .position(|e| e.starts_with(prefix))
                .expect(&what)
        };
        assert!(at("W@109999999999") < at("U@239999999999"), "{what}");
        assert!(at("V@149999999998") < at("U@239999999999"), "{what}");
        assert!(at("U@239999999999") < at("V@269999999998"), "{what}");
        assert_eq!(
            run.of(&["V"]),
            ["V@149999999998 c=1", "V@269999999998 c=1"],
            "{what}"
        );
        assert_eq!(run.late, 0, "{what}");
    }
}

/// `W1`, a time window whose events go on, read by `C` through a count
/// window of one event when `one`, or directly; below `C`, a session window
/// per group and a sequence to `B`, and over `B` a window of its own.
fn below_one(one: bool) -> String {
    let window = if one {
        "    .window(1, sliding: 1)\n"
    } else {
        ""
    };
    format!(
        "{AB}stream W1 = A
    .window(20s)

stream C = W1
{window}    .emit(u: u, g: g)

stream R0 = C
    .partition_by(g)
    .window(session: 15s)
    .aggregate(c: count())
    .emit(c: c)

stream R1 = C as a
    -> B where g == a.g as b
    .within(20s)
    .emit(a: a.u, b: b.u)

stream WB = B
    .window(25s)
    .aggregate(c: count())
    .emit(c: c)
"
    )
}

/// The streams of [`below_one`].
const BELOW_ONE: [&str; 5] = ["W1", "C", "R0", "R1", "WB"];

/// A count window of one event gives each event on as it comes: a stream
/// below it closes, within each call, as it does with that window taken
/// out, in time order with the streams above. Each call gives what it
/// gives without the window, in the same order, one event at a time and in
/// one batch. One event at a time, the event at 45 s closes `W1`'s window
/// [20 s, 40 s), which gives `C` the event at 25 s, and moves the clock of
/// `R0` past both sessions: they close at 15 s and 21 s, before that close.
/// `R1` then reads the event of `C`, and that of `B` at 32 s after it.
#[test]
fn below_a_count_window_of_one_event_a_stream_closes_as_without_it() {
    let input = vec![
        ev("A", "7", "x", 0),
        ev("A", "3", "y", 0),
        ev("A", "2", "y", 3),
        ev("A", "1", "y", 6),
        ev("B", "2", "x", 6),
        ev("B", "1", "x", 9),
        ev("B", "8", "y", 22),
        ev("A", "1", "x", 25),
        ev("B", "6", "x", 32),
        ev("A", "4", "x", 45),
    ];
    let (one, none) = (below_one(true), below_one(false));
    for feed in FEEDS {
        let with = run_sync(&one, &input, feed);
        let without = run_sync(&none, &input, feed);
        assert_eq!(
            calls(&with, &BELOW_ONE),
            calls(&without, &BELOW_ONE),
            "{feed:?}"
        );
        assert_eq!(with.late, without.late, "{feed:?}");
    }
    let each = calls(&run_sync(&one, &input, Feed::Each), &BELOW_ONE);
    let at_45: Vec<&str> = each[9]
        .iter()
        .map(|r| r.split(' ').next().unwrap_or_default())
        .collect();
    assert_eq!(
        at_45,
        [
            "R0@15000000000",
            "R0@21000000000",
            "C@25000000000",
            "R1@32000000000"
        ]
    );
}

/// A ladder of `steps` below `S`, a time window whose events go on: at
/// each step a time window whose events go on, written first, and a filter
/// read the step above, and a merge reads the two. `R`, a minute window,
/// reads the last merge, or `S` when there is no step. The ways down to
/// `R` double at each step.
fn ladder(steps: u32) -> String {
    let mut src = format!("{AB}stream S = A\n    .window(10s)\n\n");
    let mut above = "S".to_string();
    for i in 1..=steps {
        src += &format!(
            "stream X{i} = {above}\n    .window({}s)\n\n\
             stream Y{i} = {above}\n    .where(g == \"x\")\n\n\
             stream M{i} = merge(X{i}, Y{i})\n\n",
            1u64 << (steps + 1 - i)
        );
        above = format!("M{i}");
    }
    src + &format!(
        "stream R = {above}\n    .window(1m)\n    .aggregate(c: count())\n    .emit(c: c)\n"
    )
}

/// The windows of `R` in `run`: when each closes, and its count.
fn minutes(run: &Run) -> Vec<(String, i64)> {
    run.out
        .iter()
        .filter(|e| e.event_type.as_ref() == "R")
        .map(|e| {
            let at = shown(e).split(' ').next().unwrap_or_default().to_string();
            (at, e.data.get("c").and_then(|c| c.as_int()).unwrap_or(-1))
        })
        .collect()
}

/// Down a ladder of five or of seven merges, the walk that works out how
/// far back what a close gives can reach each stream reaches the streams
/// of the last steps further back more times than there are streams, and
/// stops there: a pass holds them back until the streams above have closed
/// all they have due. Nothing is lost: each window of `R` closes when it
/// closes over `S` alone, and counts each event in it once for each way
/// down, none late, one event at a time and in one batch.
#[test]
fn down_a_ladder_of_merges_a_stream_held_back_without_a_bound_loses_nothing() {
    let input: Vec<Event> = (0..40).map(|i| ev("A", "a", "x", i * 7)).collect();
    let alone = minutes(&run_sync(&ladder(0), &input, Feed::Each));
    assert_eq!(alone.len(), 5, "{alone:?}");
    for steps in [5u32, 7] {
        let src = ladder(steps);
        let want: Vec<(String, i64)> = alone
            .iter()
            .map(|(at, c)| (at.clone(), c << steps))
            .collect();
        for feed in FEEDS {
            let run = run_sync(&src, &input, feed);
            assert_eq!(minutes(&run), want, "{steps} steps, {feed:?}");
            assert_eq!(run.late, 0, "{steps} steps, {feed:?}");
        }
    }
}
