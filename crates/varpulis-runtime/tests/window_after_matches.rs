//! What comes after a pattern, or after a window, in one stream.
//!
//! A window in the stream of a pattern reads the pattern's matches as a
//! window in a stream below it does. One event can complete several
//! matches, and one moment several absences: a count window still gives one
//! result per window it fills. And a time window waits for the matches the
//! pattern holds back until a type it waits for is read.
//!
//! A `.pattern()` matcher sees the events of its window, each alone where
//! its stream has none.

use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_010_000;

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(BASE + secs, 0).unwrap()
}

fn event(ty: &str, g: &str, v: i64, secs: i64) -> Event {
    Event::new(ty)
        .with_timestamp(at(secs))
        .with_field("g", g)
        .with_field("v", v)
}

const TYPES: &str = "event A:
    g: str
    v: int

event B:
    g: str
    v: int

event C:
    g: str
    v: int

pattern Late =
    A as x
    -> NOT C where g == x.g
    within 6s

";

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let after = e.timestamp - at(0);
    format!("{} at {} ms", fields.join(" "), after.num_milliseconds())
}

/// What the stream `name` of `src` gives over `input`, then the end of the
/// input, in order: the same on both engines, one event at a time and in
/// one batch. Nothing comes late.
async fn results(src: &str, name: &str, input: &[Event]) -> Vec<Event> {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut runs: Vec<Vec<Event>> = Vec::new();
    for (batch, sync) in [(false, true), (true, true), (false, false), (true, false)] {
        let (tx, mut rx) = mpsc::channel(1 << 16);
        let mut engine = Engine::new(tx);
        engine
            .load_with_source(src, &program)
            .unwrap_or_else(|e| panic!("{e}\n{src}"));
        match (batch, sync) {
            (true, true) => engine.process_batch_sync(input.to_vec()).unwrap(),
            (true, false) => engine.process_batch(input.to_vec()).await.unwrap(),
            (false, true) => {
                for e in input {
                    engine.process_batch_sync(vec![e.clone()]).unwrap();
                }
            }
            (false, false) => {
                for e in input {
                    engine.process(e.clone()).await.unwrap();
                }
            }
        }
        if sync {
            engine.flush_end_of_input_sync().unwrap();
        } else {
            engine.flush_end_of_input().await.unwrap();
        }
        assert_eq!(engine.loss_counters().late_events, 0, "{src}");
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            if &*e.event_type == name {
                out.push(e);
            }
        }
        runs.push(out);
    }
    let first = runs.swap_remove(0);
    for run in &runs {
        let run: Vec<String> = run.iter().map(shown).collect();
        assert_eq!(run, first.iter().map(shown).collect::<Vec<_>>(), "{src}");
    }
    first
}

/// [`results`], as text.
async fn given(src: &str, name: &str, input: &[Event]) -> Vec<String> {
    results(src, name, input).await.iter().map(shown).collect()
}

/// `B` completes a match with each `A` before it.
const PAIRS: &str = "A as x
    -> B as y
    .within(1m)";

/// `pattern` with a window over its matches' `v`: in its own stream, `S`,
/// then in a stream below, also `S`.
fn both(pattern: &str, partition: bool, window: &str, then: &str) -> [String; 2] {
    let by = if partition {
        "\n    .partition_by(g)"
    } else {
        ""
    };
    let over = format!("{by}\n    .window({window}){then}");
    [
        format!("{TYPES}stream S = {pattern}{by}\n    .select(g: x.g, v: x.v)\n    .window({window}){then}\n"),
        format!("{TYPES}stream M = {pattern}{by}\n    .emit(g: x.g, v: x.v)\n\nstream S = M{over}\n"),
    ]
}

const SUMMED: &str = "
    .aggregate(n: count(), first: first(v), last: last(v), sum: sum(v))
    .emit(n: n, first: first, last: last, sum: sum)";

/// One event completes four matches: a count window of two gives two
/// results, one that slides by one three, one per key two per key.
#[tokio::test]
async fn a_count_window_gives_one_result_per_window_however_many_matches_come_at_once() {
    let mut input: Vec<Event> = (0..4).map(|n| event("A", "k", n + 1, n)).collect();
    input.push(event("B", "k", 0, 9));
    let twos = [
        "first=1 last=2 n=2 sum=3 at 9000 ms",
        "first=3 last=4 n=2 sum=7 at 9000 ms",
    ];
    let slides = [
        "first=1 last=2 n=2 sum=3 at 9000 ms",
        "first=2 last=3 n=2 sum=5 at 9000 ms",
        "first=3 last=4 n=2 sum=7 at 9000 ms",
    ];
    for (partition, window, wanted) in [
        (false, "2", &twos[..]),
        (true, "2", &twos[..]),
        (false, "2, sliding: 1", &slides[..]),
        (true, "2, sliding: 1", &slides[..]),
    ] {
        for src in both(PAIRS, partition, window, SUMMED) {
            assert_eq!(given(&src, "S", &input).await, wanted, "{src}");
        }
    }
}

/// One event passes the deadlines of four absences: each result is of one
/// window, dated at the match that fills it.
#[tokio::test]
async fn a_count_window_after_absences_is_dated_at_the_one_that_fills_it() {
    let mut input = vec![event("C", "other", 0, 0)];
    input.extend((0..4).map(|n| event("A", "k", n + 1, n)));
    input.push(event("A", "other", 9, 50));
    input.push(event("C", "other", 0, 50));
    let wanted = [
        "first=1 last=2 n=2 sum=3 at 7000 ms",
        "first=3 last=4 n=2 sum=7 at 9000 ms",
    ];
    for src in both("Late", false, "2", SUMMED) {
        assert_eq!(given(&src, "S", &input).await, wanted, "{src}");
    }
}

/// `C` is not read before the end, which completes the absences: the time
/// windows they go into have waited for them.
#[tokio::test]
async fn a_time_window_waits_for_the_matches_its_pattern_holds() {
    let input: Vec<Event> = [0, 3, 30, 60, 90]
        .map(|secs| event("A", "k", secs, secs))
        .to_vec();
    for (window, wanted) in [
        (
            "5s",
            &[
                "first=0 last=3 n=2 sum=3 at 10999 ms",
                "first=30 last=30 n=1 sum=30 at 40999 ms",
                "first=60 last=60 n=1 sum=60 at 70999 ms",
            ][..],
        ),
        (
            "session: 5s",
            &[
                "first=0 last=3 n=2 sum=3 at 14000 ms",
                "first=30 last=30 n=1 sum=30 at 41000 ms",
                "first=60 last=60 n=1 sum=60 at 71000 ms",
            ][..],
        ),
    ] {
        for partition in [false, true] {
            for src in both("Late", partition, window, SUMMED) {
                assert_eq!(given(&src, "S", &input).await, wanted, "{src}");
            }
        }
    }
}

/// A xorshift generator: the cases are the same on every run.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize]
    }
}

/// Over generated inputs in time order, a window in the pattern's stream
/// gives what the same window gives in a stream below it, and so does the
/// stream that reads it.
#[tokio::test]
async fn a_window_in_the_stream_of_a_pattern_is_one_in_a_stream_below_it() {
    let mut rng = Rng(0x2026_1222);
    let mut results = 0;
    for _ in 0..200 {
        let pattern = rng.pick(&[PAIRS, "Late", "Late"]);
        let timed = ["5s", "10s, sliding: 5s", "session: 4s"];
        let counted = ["2", "3", "3, sliding: 1", "3, sliding: 2"];
        let by_time = rng.below(2) == 0;
        let window = if by_time {
            rng.pick(&timed)
        } else {
            rng.pick(&counted)
        };
        // The events of a time window go on at their own times.
        let then = if by_time && window == "5s" && rng.below(3) == 0 {
            "\n    .emit(n: 1, sum: v)"
        } else {
            SUMMED
        };
        let below = "\nstream U = S\n    .window(20s)\n    .aggregate(n: count(), sum: sum(sum))\n    .emit(n: n, sum: sum)\n";
        // `C` is read from the start, from some point on, or never.
        let c_from = rng.pick(&[0, 40, 1_000]);
        let mut secs = 0;
        let input: Vec<Event> = (0..10 + rng.below(30))
            .map(|n| {
                secs += rng.pick(&[0, 0, 1, 2, 3, 7, 12]);
                let ty = match rng.pick(&["A", "A", "A", "B", "C"]) {
                    "C" if secs < c_from => "A",
                    ty => ty,
                };
                event(ty, rng.pick(&["k", "m"]), n as i64, secs)
            })
            .collect();
        let partition = rng.below(2) == 0;
        let [one, two] = both(pattern, partition, window, then).map(|src| src + below);
        for name in ["S", "U"] {
            let wanted = given(&two, name, &input).await;
            results += wanted.len();
            assert_eq!(given(&one, name, &input).await, wanted, "{one}");
        }
    }
    assert!(results > 1_000, "{results} results");
}

/// What each of `names` gives of `src` as a live host runs it, a tick a
/// second and an idle grace of a minute, in the order of the calls that gave
/// it. Nothing comes late.
fn live(src: &str, names: &[&str], input: &[Event]) -> Vec<String> {
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut engine = Engine::new_sync();
    engine
        .load_with_source(src, &program)
        .unwrap_or_else(|e| panic!("{e}\n{src}"));
    engine.set_idle_grace(Some(Duration::from_mins(1)));
    let start = Instant::now();
    let mut out = Vec::new();
    for (i, e) in input.iter().enumerate() {
        out.extend(engine.process_batch_sync_collect(vec![e.clone()]).unwrap());
        let since = |t: DateTime<Utc>| (t - input[0].timestamp).num_seconds() as u64;
        let next = input
            .get(i + 1)
            .map_or(since(e.timestamp) + 200, |next| since(next.timestamp));
        for secs in since(e.timestamp)..next {
            engine
                .tick_sync_at(start + Duration::from_secs(secs))
                .unwrap();
            out.extend(engine.take_collected_outputs());
        }
    }
    assert_eq!(engine.loss_counters().late_events, 0, "{src}");
    out.iter()
        .filter(|e| names.contains(&&*e.event_type))
        .map(|e| format!("{} {}", e.event_type, shown(e)))
        .collect()
}

/// `C` never comes: a live host completes the absences a grace after their
/// deadline. The windows they go into close no sooner and no later than
/// those of a stream below, so what reads them takes nothing late.
#[test]
fn an_idle_grace_moves_the_windows_of_a_pattern_as_those_of_a_stream_below_it() {
    let quiet = "\npattern Quiet =\n    S as s\n    -> NOT S\n    within 15s\n\nstream U = Quiet\n    .emit(n: 1, sum: s.sum)\n";
    let wider = "\nstream U = S\n    .window(30s)\n    .aggregate(n: count(), sum: sum(sum))\n    .emit(n: n, sum: sum)\n";
    let mut rng = Rng(0x2026_1222);
    let (mut gave, mut alerts) = (0, 0);
    for case in 0..60 {
        let (window, then) = [
            ("10s", SUMMED),
            ("10s, sliding: 5s", SUMMED),
            ("session: 4s", SUMMED),
            ("10s", "\n    .emit(n: 1, sum: v)"),
        ][case % 4];
        let below = if rng.below(2) == 0 { quiet } else { wider };
        let mut secs = 0;
        let input: Vec<Event> = (0..10 + rng.below(20))
            .map(|n| {
                secs += rng.pick(&[1, 2, 3, 4, 6, 20, 80]);
                event("A", rng.pick(&["k", "m"]), n as i64, secs)
            })
            .collect();
        let partition = rng.below(2) == 0;
        let [one, two] = both("Late", partition, window, then).map(|src| src + below);
        let wanted = live(&two, &["S", "U"], &input);
        assert_eq!(live(&one, &["S", "U"], &input), wanted, "{one}\n{input:?}");
        gave += wanted.len();
        alerts += wanted.iter().filter(|e| e.starts_with("U ")).count();
    }
    assert!(gave > 500 && alerts > 100, "{gave} results, {alerts} below");
}

/// A matcher after a window lets the window's events through or drops them
/// together. The windows of more than two events are told apart by an
/// `.aggregate()`: each holds the events of its key from its first to its
/// last, which `v` numbers.
#[tokio::test]
async fn a_matcher_sees_the_events_of_its_window() {
    let mut rng = Rng(0x2026_1222);
    let mut passed = 0;
    for _ in 0..60 {
        let mut secs = 0;
        let input: Vec<Event> = (0..10 + rng.below(30))
            .map(|n| {
                secs += rng.pick(&[0, 1, 1, 2, 3, 7, 12]);
                event("A", rng.pick(&["k", "m"]), n as i64, secs)
            })
            .collect();
        for window in [
            "5s",
            "10s, sliding: 5s",
            "session: 3s",
            "4",
            "4, sliding: 2",
        ] {
            for by in ["", "\n    .partition_by(g)"] {
                let over = format!("{TYPES}stream S = A{by}\n    .window({window})");
                let told = format!(
                    "{over}
    .aggregate(n: count(), g: last(g), first: first(v), last: last(v))
    .having(n > 2)
    .emit(g: g, first: first, last: last)
"
                );
                let matched = format!(
                    "{over}
    .pattern(many: events => len(events) > 2)
    .emit(v: v)
"
                );
                let mut wanted = Vec::new();
                for w in results(&told, "S", &input).await {
                    let (first, last) = (w.get_int("first").unwrap(), w.get_int("last").unwrap());
                    for e in &input[first as usize..=last as usize] {
                        if by.is_empty() || e.get("g") == w.get("g") {
                            wanted.push(e.get_int("v").unwrap());
                        }
                    }
                }
                passed += wanted.len();
                let got = results(&matched, "S", &input).await;
                let mut got: Vec<i64> = got.iter().map(|e| e.get_int("v").unwrap()).collect();
                // Each window's events keep their times, so what several
                // windows give at the end of the input comes out mingled.
                got.sort_unstable();
                wanted.sort_unstable();
                assert_eq!(got, wanted, "{matched}\n{input:?}");
            }
        }
    }
    assert!(passed > 1_000, "{passed} events passed");
}

/// With no window before it, a matcher sees each event alone, those that
/// come at once too.
#[tokio::test]
async fn a_matcher_with_no_window_sees_each_match_alone() {
    let mut input: Vec<Event> = (0..4).map(|n| event("A", "k", n + 1, n)).collect();
    input.push(event("B", "k", 0, 9));
    let src = format!(
        "{TYPES}stream S = {PAIRS}
    .select(v: x.v)
    .pattern(late: events => len(events) == 1 and events[0].v > 2)
    .emit(v: v)
"
    );
    let wanted = ["v=3 at 9000 ms", "v=4 at 9000 ms"];
    assert_eq!(given(&src, "S", &input).await, wanted);
}
