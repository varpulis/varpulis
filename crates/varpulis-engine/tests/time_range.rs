//! The range of the engine's clocks: nanoseconds since the epoch in an
//! `i64`, from 1677-09-21T00:12:43.145224192Z to
//! 2262-04-11T23:47:16.854775807Z.
//!
//! A payload's time outside that range is no time, in every accepted form:
//! the event is marked, counted in `times_unreadable`, placed by the engine,
//! and moves no clock, in each construct that reads time. A time inside it,
//! up to either end, is the event's time. A deadline the engine computes
//! past the range is held at its last instant, which no time read is after,
//! and a snapshot keeps it there.

use chrono::TimeDelta;
use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, DateTime, Emit, Program, TimerClock, Utc};
use varpulis_runtime::codec;
use varpulis_runtime::persistence::EngineCheckpoint;

/// The first and the last instant the clocks hold.
const FIRST: &str = "1677-09-21T00:12:43.145224192Z";
const LAST: &str = "2262-04-11T23:47:16.854775807Z";

fn at(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339).unwrap().to_utc()
}

fn ms(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap()
}

/// 2026-12-01T10:00:00Z, plus `secs`.
fn t(secs: i64) -> String {
    (at("2026-12-01T10:00:00Z") + TimeDelta::seconds(secs)).to_rfc3339()
}

/// A payload with key `k` and one time field, given as JSON (`"ts": 5`).
fn payload(k: &str, time: &str) -> String {
    format!(r#"{{"k": "{k}", {time}}}"#)
}

fn stamped(k: &str, rfc3339: &str) -> String {
    payload(k, &format!(r#""@timestamp": "{rfc3339}""#))
}

/// Times outside the clocks' range, in each form a payload gives one.
fn outside() -> Vec<String> {
    let date_last_ms = DateTime::<Utc>::MAX_UTC.timestamp_millis();
    let date_first_ms = DateTime::<Utc>::MIN_UTC.timestamp_millis();
    vec![
        // Epoch milliseconds: the first one past each end of the range, the
        // ends of what a date holds, and the ends of an i64.
        r#""ts": 9223372036855"#.to_string(),
        r#""timestamp": -9223372036855"#.to_string(),
        format!(r#""ts": {date_last_ms}"#),
        format!(r#""ts": {}"#, date_last_ms - 1),
        format!(r#""timestamp": {date_first_ms}"#),
        format!(r#""ts": {}"#, i64::MAX),
        format!(r#""ts": {}"#, i64::MIN),
        // RFC 3339: a nanosecond past each end, and years outside it.
        r#""@timestamp": "2262-04-11T23:47:16.854775808Z""#.to_string(),
        r#""@timestamp": "1677-09-21T00:12:43.145224191Z""#.to_string(),
        r#""@timestamp": "9999-12-31T23:59:59.999999999Z""#.to_string(),
        r#""@timestamp": "1600-01-01T00:00:00Z""#.to_string(),
        r#""timestamp": "3000-01-01T00:00:00+02:00""#.to_string(),
        r#""timestamp": "0000-01-01T00:00:00Z""#.to_string(),
        // `UtcTime`, with no offset.
        r#""UtcTime": "2262-04-11 23:47:16.854775808""#.to_string(),
        r#""UtcTime": "9999-12-31 23:59:59.999""#.to_string(),
    ]
}

/// Times inside the range, up to its ends, and the time each one is.
fn inside() -> Vec<(String, DateTime<Utc>)> {
    vec![
        (r#""ts": 9223372036854"#.to_string(), ms(9_223_372_036_854)),
        (
            r#""timestamp": -9223372036854"#.to_string(),
            ms(-9_223_372_036_854),
        ),
        (r#""ts": -1000"#.to_string(), at("1969-12-31T23:59:59Z")),
        (format!(r#""@timestamp": "{LAST}""#), at(LAST)),
        (format!(r#""@timestamp": "{FIRST}""#), at(FIRST)),
        (
            r#""UtcTime": "2262-04-11 23:47:16.854775807""#.to_string(),
            at(LAST),
        ),
        (
            r#""UtcTime": "1677-09-21 00:12:43.145224192""#.to_string(),
            at(FIRST),
        ),
    ]
}

/// Each emit as its stream and its fields, sorted: the streams an event
/// reaches emit in no fixed order.
fn show(emits: &[Emit]) -> Vec<String> {
    let mut shown: Vec<String> = emits
        .iter()
        .map(|e| {
            let mut fields = e.to_json();
            if let Value::Object(map) = &mut fields {
                for key in ["timestamp", "event_type", "@time_unreadable"] {
                    map.remove(key);
                }
            }
            format!("{} {fields}", e.stream)
        })
        .collect();
    shown.sort();
    shown
}

/// Whether an emit carries the mark of an event with no usable time.
fn marked(emit: &Emit) -> bool {
    match emit.to_json().get("@time_unreadable") {
        None => false,
        Some(Value::Bool(true)) => true,
        Some(other) => panic!("@time_unreadable: {other}"),
    }
}

/// A snapshot as JSON, read with the codec that wrote it: JSON, or
/// MessagePack with `--features varpulis-runtime/binary-codec`.
fn snapshot_json(bytes: &[u8]) -> Value {
    let checkpoint: EngineCheckpoint = codec::deserialize(bytes).unwrap();
    serde_json::to_value(&checkpoint).unwrap()
}

/// The engine's clocks, as a snapshot keeps them.
fn clocks(program: &Program) -> Value {
    let snapshot = snapshot_json(&program.snapshot().unwrap());
    let pick = |state: &Value, keys: &[&str]| -> Value {
        keys.iter()
            .map(|k| ((*k).to_string(), state[*k].clone()))
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    let each = |states: &Value, keys: &[&str]| -> Value {
        states
            .as_object()
            .map(|states| {
                states
                    .iter()
                    .map(|(name, state)| (name.clone(), pick(state, keys)))
                    .collect::<serde_json::Map<_, _>>()
            })
            .unwrap_or_default()
            .into()
    };
    json!({
        "engine": pick(&snapshot, &[
            "latest_event_time",
            "latest_event_time_by_type",
            "source_clocks",
            "watermark_state",
        ]),
        "timers": snapshot["timers"].clone(),
        "sequences": each(&snapshot["sase_states"], &["watermark_ms", "max_timestamp_ms", "type_clocks_ms"]),
        "windows": each(&snapshot["window_states"], &[
            "clock_ms",
            "clock_ns",
            "window_start_ms",
            "window_start_ns",
            "closed_through_ms",
            "closed_through_ns",
        ]),
    })
}

/// A construct that reads time, the events that come before the payload
/// under test, and the events after it with what each one gives: what they
/// give when the payload moved no clock.
struct Construct {
    name: &'static str,
    vpl: &'static str,
    timers: bool,
    /// The type of the payload under test; the program passes its events to
    /// a stream `Seen`.
    kind: &'static str,
    before: Vec<(&'static str, String)>,
    after: Vec<(&'static str, String, Vec<&'static str>)>,
}

impl Construct {
    fn compile(&self) -> Program {
        let options = if self.timers {
            CompileOptions::new().timer_clock(TimerClock::EventTime)
        } else {
            CompileOptions::new()
        };
        Program::compile_with(self.vpl, &options).unwrap_or_else(|e| panic!("{}: {e}", self.name))
    }
}

fn constructs() -> Vec<Construct> {
    vec![
        Construct {
            name: "a sequence with .within()",
            vpl: "event A:\n    k: str\nevent B:\n    k: str\n\n\
                  stream Seq = A as a\n    -> B where k == a.k as b\n    .within(1m)\n    \
                  .emit(k: b.k)\n\n\
                  stream Seen = B\n    .emit(k: k)\n",
            timers: false,
            kind: "B",
            before: vec![("A", stamped("a", &t(0)))],
            // Had the clock moved, the run would be over.
            after: vec![(
                "B",
                stamped("a", &t(30)),
                vec![r#"Seen {"k":"a"}"#, r#"Seq {"k":"a"}"#],
            )],
        },
        Construct {
            name: "a window",
            vpl: "event A:\n    k: str\n\n\
                  stream W = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
                  stream Seen = A\n    .emit(k: k)\n",
            timers: false,
            kind: "A",
            before: vec![("A", stamped("a", &t(0)))],
            // The event is placed at 0 s, in the first window, which is
            // still open at 30 s.
            after: vec![
                ("A", stamped("b", &t(30)), vec![r#"Seen {"k":"b"}"#]),
                (
                    "A",
                    stamped("c", &t(60)),
                    vec![r#"Seen {"k":"c"}"#, r#"W {"n":3}"#],
                ),
            ],
        },
        Construct {
            name: "an absence",
            vpl: "event A:\n    k: str\nevent B:\n    k: str\n\n\
                  pattern Unanswered =\n    A as a\n    -> NOT B where k == a.k\n    within 30m\n\n\
                  stream Alerts = Unanswered\n    .emit(k: a.k)\n\n\
                  stream Seen = B\n    .emit(k: k)\n",
            timers: false,
            kind: "B",
            before: vec![("A", stamped("a", &t(0)))],
            // Had the clock of B moved, the alert would have come with the
            // payload. The first B past the absence's end decides it.
            after: vec![
                ("B", stamped("b", &t(60)), vec![r#"Seen {"k":"b"}"#]),
                (
                    "B",
                    stamped("c", &t(1860)),
                    vec![r#"Alerts {"k":"a"}"#, r#"Seen {"k":"c"}"#],
                ),
            ],
        },
        Construct {
            name: "a timer on event time",
            vpl: "event A:\n    k: str\n\n\
                  stream Beat = timer(30s)\n    .emit(kind: \"beat\")\n\n\
                  stream Seen = A\n    .emit(k: k)\n",
            timers: true,
            kind: "A",
            before: vec![("A", stamped("a", &t(0)))],
            after: vec![
                ("A", stamped("b", &t(20)), vec![r#"Seen {"k":"b"}"#]),
                (
                    "A",
                    stamped("c", &t(30)),
                    vec![r#"Beat {"kind":"beat"}"#, r#"Seen {"k":"c"}"#],
                ),
            ],
        },
        Construct {
            name: "a forecast",
            vpl: "event A:\n    k: str\nevent B:\n    k: str\nevent C:\n    k: str\n\n\
                  stream F = A as a\n    -> B as b\n    -> C as c\n    .within(1m)\n    \
                  .forecast(mode: \"fast\", confidence: 0.5, warmup: 1, max_depth: 3)\n    \
                  .emit(p: forecast_probability)\n\n\
                  stream Seen = A\n    .emit(k: k)\n",
            timers: false,
            kind: "A",
            before: (0..4)
                .flat_map(|round| {
                    let s = round * 10;
                    [
                        ("A", stamped("a", &t(s))),
                        ("B", stamped("a", &t(s + 1))),
                        ("C", stamped("a", &t(s + 2))),
                    ]
                })
                .collect(),
            // What the forecast gives is not fixed; its sequence is.
            after: vec![],
        },
    ]
}

fn feed(program: &mut Program, kind: &str, json: &str) -> Vec<Emit> {
    program
        .feed_json(kind, json.as_bytes())
        .unwrap_or_else(|e| panic!("{kind} {json}: {e}"))
}

#[test]
fn a_time_outside_the_range_is_no_time_in_each_construct() {
    for construct in constructs() {
        for time in outside() {
            let case = format!("{}, {time}", construct.name);
            let mut program = construct.compile();
            for (kind, json) in &construct.before {
                feed(&mut program, kind, json);
            }
            let clocks_before = clocks(&program);
            let deadline_before = program.next_deadline();

            let emits = feed(&mut program, construct.kind, &payload("x", &time));

            assert_eq!(show(&emits), [r#"Seen {"k":"x"}"#], "{case}");
            assert!(marked(&emits[0]), "{case}: marked");
            let losses = program.losses();
            assert_eq!(losses.times_unreadable, 1, "{case}");
            assert_eq!(losses.timer_periods_skipped, 0, "{case}");
            assert_eq!(clocks(&program), clocks_before, "{case}: no clock moved");
            assert_eq!(program.next_deadline(), deadline_before, "{case}");

            for (kind, json, expected) in &construct.after {
                assert_eq!(
                    show(&feed(&mut program, kind, json)),
                    *expected,
                    "{case}, then {json}"
                );
            }
        }
    }
}

#[test]
fn a_time_inside_the_range_up_to_its_ends_is_the_events_time_in_each_construct() {
    for construct in constructs() {
        for (time, expected) in inside() {
            let case = format!("{}, {time}", construct.name);
            let mut program = construct.compile();
            let emits = feed(&mut program, construct.kind, &payload("x", &time));
            assert_eq!(show(&emits), [r#"Seen {"k":"x"}"#], "{case}");
            assert!(!marked(&emits[0]), "{case}");
            assert_eq!(emits[0].event.timestamp, expected, "{case}");
            assert_eq!(program.losses().times_unreadable, 0, "{case}");

            // What comes after, and a snapshot taken there, at either end
            // of the range.
            for (kind, json) in &construct.before {
                feed(&mut program, kind, json);
            }
            feed(&mut program, construct.kind, &payload("y", &time));
            let snapshot = program.snapshot().unwrap();
            let mut restored = construct.compile();
            restored.restore(&snapshot).unwrap();
            assert_eq!(clocks(&restored), clocks(&program), "{case}: restored");
            feed(&mut restored, construct.kind, &payload("z", &time));
        }
    }
}

// =========================================================================
// A deadline past the range
// =========================================================================

const WITHIN: &str = "event A:\n    k: str\nevent B:\n    k: str\n\n\
    stream Seq = A as a\n    -> B where k == a.k as b\n    .within(1m)\n    .emit(k: b.k)\n";

const ABSENCE: &str = "event A:\n    k: str\nevent B:\n    k: str\n\n\
    pattern Unanswered =\n    A as a\n    -> NOT B where k == a.k\n    within 30m\n\n\
    stream Alerts = Unanswered\n    .emit(k: a.k)\n";

/// The times of the one run a snapshot holds.
fn run_times(snapshot: &[u8]) -> Value {
    let snapshot = snapshot_json(snapshot);
    let states = snapshot["sase_states"].as_object().unwrap();
    assert_eq!(states.len(), 1, "{snapshot}");
    let runs = states.values().next().unwrap()["active_runs"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(runs.len(), 1, "{runs:?}");
    let run = &runs[0];
    json!({
        "event_time_started_at_ms": run["event_time_started_at_ms"],
        "event_time_deadline_ms": run["event_time_deadline_ms"],
        "event_time_within_ns": run["event_time_within_ns"],
        "latest_event_ns": run["latest_event_ns"],
        "earliest_event_ns": run["earliest_event_ns"],
    })
}

/// The millisecond the last instant falls in, as a snapshot keeps it.
const LAST_MS: i64 = 9_223_372_036_854;

#[test]
fn a_within_that_ends_past_the_range_is_held_at_its_last_instant() {
    let mut program = Program::compile(WITHIN).unwrap();
    // The run ends a minute after A, past the last instant.
    assert!(feed(&mut program, "A", &stamped("a", "2262-04-11T23:47:00Z")).is_empty());
    let snapshot = program.snapshot().unwrap();
    let times = run_times(&snapshot);
    assert_eq!(times["event_time_deadline_ms"], json!(LAST_MS), "{times}");
    assert_eq!(
        times["event_time_within_ns"],
        json!(60_000_000_000_u64),
        "{times}"
    );

    // A snapshot keeps the run where it was.
    let mut restored = Program::compile(WITHIN).unwrap();
    restored.restore(&snapshot).unwrap();
    assert_eq!(run_times(&restored.snapshot().unwrap()), times);

    // No time read is after the last instant: a B there is inside the run.
    for program in [&mut program, &mut restored] {
        assert_eq!(
            show(&feed(program, "B", &stamped("a", LAST))),
            [r#"Seq {"k":"a"}"#]
        );
    }
}

#[test]
fn an_absence_that_ends_past_the_range_never_ends() {
    let mut program = Program::compile(ABSENCE).unwrap();
    assert!(feed(&mut program, "A", &stamped("a", "2262-04-11T23:40:00Z")).is_empty());
    let snapshot = program.snapshot().unwrap();
    assert_eq!(
        run_times(&snapshot)["event_time_deadline_ms"],
        json!(LAST_MS)
    );
    let mut restored = Program::compile(ABSENCE).unwrap();
    restored.restore(&snapshot).unwrap();
    for program in [&mut program, &mut restored] {
        // An event at the last instant does not pass the absence's end, and
        // one outside the range moves no clock.
        assert!(feed(program, "B", &stamped("other", LAST)).is_empty());
        assert!(feed(program, "B", &payload("other", r#""ts": 9223372036855"#)).is_empty());
        // The absence is still watched: a B for its key ends it.
        assert!(feed(program, "B", &stamped("a", LAST)).is_empty());
        assert!(feed(program, "A", &stamped("b", LAST)).is_empty());
    }
}

// =========================================================================
// Any time, at random
// =========================================================================

/// A small seeded generator (SplitMix64), as the silent-results harness
/// carries: the cases a seed gives do not change with a dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// A number in `lo..=hi`.
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        let span = hi.abs_diff(lo).saturating_add(1);
        lo.wrapping_add_unsigned(self.next() % span)
    }
}

/// Epoch milliseconds: any i64, or one near an end of the range, of what a
/// date holds, or of today.
fn random_millis(rng: &mut Rng) -> i64 {
    let near = |rng: &mut Rng, end: i64| end.saturating_add(rng.range(-3, 3));
    match rng.below(6) {
        0 => rng.next() as i64,
        1 => near(rng, 9_223_372_036_854),
        2 => near(rng, -9_223_372_036_854),
        3 => near(rng, DateTime::<Utc>::MAX_UTC.timestamp_millis()),
        4 => near(rng, DateTime::<Utc>::MIN_UTC.timestamp_millis()),
        _ => 1_795_000_000_000 + rng.range(-86_400_000, 86_400_000),
    }
}

/// A time field and, when the clocks hold it, the time it gives.
fn random_time(rng: &mut Rng) -> (String, Option<DateTime<Utc>>) {
    let in_range = |t: Option<DateTime<Utc>>| t.filter(|t| t.timestamp_nanos_opt().is_some());
    match rng.below(4) {
        0 | 1 => {
            let ms = random_millis(rng);
            let field = if rng.below(2) == 0 { "ts" } else { "timestamp" };
            (
                format!(r#""{field}": {ms}"#),
                in_range(DateTime::from_timestamp_millis(ms)),
            )
        }
        2 => {
            // Any year RFC 3339 writes, with an offset.
            let year = match rng.below(3) {
                0 => rng.range(0, 9999),
                1 => rng.range(1676, 1678),
                _ => rng.range(2261, 2263),
            };
            let digits = rng.below(10) as usize;
            let fraction: String = (0..digits)
                .map(|_| char::from(b'0' + rng.below(10) as u8))
                .collect();
            let offset = match rng.below(3) {
                0 => "Z".to_string(),
                sign => format!(
                    "{}{:02}:{:02}",
                    if sign == 1 { '+' } else { '-' },
                    rng.below(24),
                    rng.below(60)
                ),
            };
            let text = format!(
                "{year:04}-{:02}-{:02}T{:02}:{:02}:{:02}{}{fraction}{offset}",
                rng.range(1, 12),
                rng.range(1, 28),
                rng.below(24),
                rng.below(60),
                rng.below(60),
                if digits > 0 { "." } else { "" },
            );
            let time = DateTime::parse_from_rfc3339(&text).ok().map(|t| t.to_utc());
            let field = if rng.below(2) == 0 {
                "@timestamp"
            } else {
                "timestamp"
            };
            (format!(r#""{field}": "{text}""#), in_range(time))
        }
        _ => {
            let year = match rng.below(2) {
                0 => rng.range(0, 9999),
                _ => rng.range(2261, 2263),
            };
            let text = format!(
                "{year:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
                rng.range(1, 12),
                rng.range(1, 28),
                rng.below(24),
                rng.below(60),
                rng.below(60),
                rng.below(1000),
            );
            let time = chrono::NaiveDateTime::parse_from_str(&text, "%Y-%m-%d %H:%M:%S%.f")
                .ok()
                .map(|t| t.and_utc());
            (format!(r#""UtcTime": "{text}""#), in_range(time))
        }
    }
}

/// A sequence with `.within()`, an absence, windows of each kind, a timer
/// and a pass-through of each type, on event time.
const EVERYTHING: &str = "event A:\n    k: str\n    i: int\nevent B:\n    k: str\n    i: int\n\
    event C:\n    k: str\n    i: int\n\n\
    stream Seq = A as a\n    -> B where k == a.k as b\n    -> C as c\n    .within(1m)\n    \
    .emit(k: a.k)\n\n\
    pattern Unanswered =\n    A as a\n    -> NOT B where k == a.k\n    within 30m\n\n\
    stream Alerts = Unanswered\n    .emit(k: a.k)\n\n\
    stream Tumbling = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
    stream Sliding = B\n    .window(5m, sliding: 1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
    stream Sessions = C\n    .window(session: 10s)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
    stream Late = B\n    .watermark(out_of_order: 5s)\n    .allowed_lateness(10s)\n    \
    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\n\
    stream Beat = timer(30s)\n    .emit(kind: \"beat\")\n\n\
    stream SeenA = A\n    .emit(i: i)\n\n\
    stream SeenB = B\n    .emit(i: i)\n\n\
    stream SeenC = C\n    .emit(i: i)\n";

fn compile_everything() -> Program {
    Program::compile_with(
        EVERYTHING,
        &CompileOptions::new().timer_clock(TimerClock::EventTime),
    )
    .unwrap()
}

/// Random times, from every form, fed through every construct: each event
/// whose time the clocks do not hold is marked, counted and placed inside
/// the range, each other one keeps its time, and every feed and snapshot
/// succeeds. Events a host stamps itself, at any time a date holds, and
/// snapshots restored into a new program, are mixed in.
#[test]
fn any_time_in_any_form_is_read_or_marked() {
    let cases: u64 = std::env::var("VARPULIS_FULL_SWEEPS").map_or(200, |_| 2000);
    for seed in 0..cases {
        let mut rng = Rng(seed);
        let mut program = compile_everything();
        let mut unreadable = 0;
        for i in 0..rng.range(1, 40) {
            let kind = ["A", "B", "C"][rng.below(3) as usize];
            let k = ["p", "q"][rng.below(2) as usize];
            let case = format!("seed {seed}, event {i}");
            let (what, expected, emits) = match rng.below(10) {
                // A snapshot, restored into a new program, which counts its
                // losses from its own start.
                0 => {
                    let snapshot = program.snapshot().unwrap_or_else(|e| panic!("{case}: {e}"));
                    program = compile_everything();
                    program
                        .restore(&snapshot)
                        .unwrap_or_else(|e| panic!("{case}: {e}"));
                    unreadable = program.losses().times_unreadable;
                    continue;
                }
                // A host stamps the event itself, at any time a date holds.
                1 => {
                    let mut event = varpulis_engine::event_from_json(
                        kind,
                        format!(r#"{{"k": "{k}", "i": {i}}}"#).as_bytes(),
                    )
                    .unwrap();
                    event.timestamp = match rng.below(3) {
                        0 => DateTime::<Utc>::MAX_UTC,
                        1 => DateTime::<Utc>::MIN_UTC,
                        _ => DateTime::from_timestamp_millis(random_millis(&mut rng))
                            .unwrap_or(DateTime::<Utc>::MAX_UTC),
                    };
                    let at = event.timestamp;
                    let emits = program
                        .feed(event)
                        .unwrap_or_else(|e| panic!("{case}, at {at}: {e}"));
                    (
                        format!("stamped {at}"),
                        Some(at).filter(|t| t.timestamp_nanos_opt().is_some()),
                        emits,
                    )
                }
                _ => {
                    let (time, expected) = random_time(&mut rng);
                    let json = format!(r#"{{"k": "{k}", "i": {i}, {time}}}"#);
                    let emits = program
                        .feed_json(kind, json.as_bytes())
                        .unwrap_or_else(|e| panic!("{case}, {json}: {e}"));
                    (json, expected, emits)
                }
            };
            let seen: Vec<&Emit> = emits
                .iter()
                .filter(|e| e.stream == format!("Seen{kind}"))
                .collect();
            assert_eq!(seen.len(), 1, "{case}, {what}: {:?}", show(&emits));
            match expected {
                Some(time) => {
                    assert!(!marked(seen[0]), "{case}, {what}");
                    assert_eq!(seen[0].event.timestamp, time, "{case}, {what}");
                }
                None => {
                    assert!(marked(seen[0]), "{case}, {what}");
                    assert!(
                        seen[0].event.timestamp.timestamp_nanos_opt().is_some(),
                        "{case}, {what}: placed in the range"
                    );
                    unreadable += 1;
                }
            }
            assert_eq!(program.losses().times_unreadable, unreadable, "{case}");
        }
    }
}
