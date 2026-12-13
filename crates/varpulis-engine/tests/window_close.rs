//! A time window closes when the event time of the types feeding it passes
//! its end, not only when a later event reaches that same window.
//!
//! Windows used to close on arrival: a window over a filtered stream stayed
//! open until the next event that passed the filter, and a partitioned window
//! until the next event of the same partition. On a live stream a brute force
//! that ended in a success, or simply stopped, never raised its count, since
//! nothing reached its window again; `simulate` hid it by closing every window
//! at the end of the file. With `.watermark()` the window did close on event
//! time, but on the slowest of the program's event types: one type that went
//! quiet held back every window of the others.

use varpulis_engine::Program;

fn feed(program: &mut Program, event_type: &str, json: &str) -> Vec<serde_json::Value> {
    program
        .feed_json(event_type, json.as_bytes())
        .unwrap()
        .iter()
        .map(|emit| emit.to_json())
        .collect()
}

fn security(time: &str, event_id: i64, ip: &str) -> String {
    format!(r#"{{"@timestamp": "2026-09-23T{time}Z", "EventID": {event_id}, "IpAddress": "{ip}"}}"#)
}

const BRUTE_FORCE: &str = r"
stream Failed = Security
    .where(EventID == 4625)

stream Brute = Failed
    .partition_by(IpAddress)
    .window(5m)
    .aggregate(ip: last(IpAddress), n: count())
    .where(n >= 3)
    .emit(ip: ip, n: n)
";

#[test]
fn a_brute_force_that_ends_in_a_success_is_raised_once_its_window_is_over() {
    let mut program = Program::compile(BRUTE_FORCE).unwrap();
    for time in ["10:00:00", "10:00:10", "10:00:20"] {
        assert!(feed(&mut program, "Security", &security(time, 4625, "10.0.0.66")).is_empty());
    }
    // The attacker gets in and stops: no failure ever reaches the window again.
    assert!(feed(
        &mut program,
        "Security",
        &security("10:00:30", 4624, "10.0.0.66")
    )
    .is_empty());
    // Any later Security event moves the clock of Security past the window's end.
    let alerts = feed(
        &mut program,
        "Security",
        &security("10:06:00", 4624, "10.0.0.7"),
    );
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0]["ip"], "10.0.0.66");
    assert_eq!(alerts[0]["n"], 3);
}

#[test]
fn each_partition_closes_on_the_clock_with_its_own_count() {
    let mut program = Program::compile(BRUTE_FORCE).unwrap();
    for time in ["10:00:00", "10:00:10", "10:00:20"] {
        feed(&mut program, "Security", &security(time, 4625, "10.0.0.66"));
    }
    // A failure from another address, well after the first window: the first
    // address's window closes on its own, not merged with this one.
    let alerts = feed(
        &mut program,
        "Security",
        &security("10:06:00", 4625, "10.0.0.9"),
    );
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0]["ip"], "10.0.0.66");
    assert_eq!(alerts[0]["n"], 3);
}

#[test]
fn a_window_closes_after_the_windows_above_it_have_passed_on_what_they_held() {
    let mut program = Program::compile(
        r#"
stream Uploads = Web
    .where(uri == "/upload")

stream Burst = Uploads
    .window(30s)
    .aggregate(n: count())
    .where(n >= 3)
    .emit(n: n)

stream BurstsPerMinute = Burst
    .window(1m)
    .aggregate(bursts: count())
    .emit(bursts: bursts)
"#,
    )
    .unwrap();
    for time in ["10:00:05", "10:00:06", "10:00:07"] {
        feed(
            &mut program,
            "Web",
            &format!(r#"{{"@timestamp": "2026-09-23T{time}Z", "uri": "/upload"}}"#),
        );
    }
    // One later event is past both windows. The burst closes first and its
    // result reaches the minute window, which then closes holding it.
    let out = feed(
        &mut program,
        "Web",
        r#"{"@timestamp": "2026-09-23T10:02:00Z", "uri": "/logout"}"#,
    );
    assert!(out.iter().any(|e| e["n"] == 3), "burst not closed: {out:?}");
    assert!(
        out.iter().any(|e| e["bursts"] == 1),
        "the minute window closed before the burst reached it: {out:?}"
    );
}

#[test]
fn a_quiet_event_type_does_not_hold_back_the_windows_of_the_others() {
    let mut program = Program::compile(
        r"
stream CountA = TypeA
    .watermark(out_of_order: 0s)
    .window(30s)
    .aggregate(n: count())
    .emit(a: n)

stream CountB = TypeB
    .watermark(out_of_order: 0s)
    .window(30s)
    .aggregate(n: count())
    .emit(b: n)
",
    )
    .unwrap();
    feed(
        &mut program,
        "TypeB",
        r#"{"@timestamp": "2026-09-23T09:59:00Z"}"#,
    );
    feed(
        &mut program,
        "TypeA",
        r#"{"@timestamp": "2026-09-23T10:00:00Z"}"#,
    );
    feed(
        &mut program,
        "TypeA",
        r#"{"@timestamp": "2026-09-23T10:00:05Z"}"#,
    );
    // TypeB has gone quiet; TypeA's first window is over all the same.
    let out = feed(
        &mut program,
        "TypeA",
        r#"{"@timestamp": "2026-09-23T10:05:00Z"}"#,
    );
    assert!(
        out.iter().any(|e| e["a"] == 2),
        "window of TypeA still open: {out:?}"
    );
}

#[test]
fn a_declared_out_of_orderness_holds_the_window_that_much_longer() {
    let mut program = Program::compile(
        r"
stream Count = Log
    .watermark(out_of_order: 1m)
    .window(30s)
    .aggregate(n: count())
    .emit(n: n)
",
    )
    .unwrap();
    feed(
        &mut program,
        "Log",
        r#"{"@timestamp": "2026-09-23T10:00:00Z"}"#,
    );
    feed(
        &mut program,
        "Log",
        r#"{"@timestamp": "2026-09-23T10:00:10Z"}"#,
    );
    // 10:01:00 is past the window's end but not past end + 1 minute.
    let early = feed(
        &mut program,
        "Log",
        r#"{"@timestamp": "2026-09-23T10:01:00Z"}"#,
    );
    assert!(
        early.is_empty(),
        "closed before its out-of-orderness: {early:?}"
    );
    let late = feed(
        &mut program,
        "Log",
        r#"{"@timestamp": "2026-09-23T10:01:31Z"}"#,
    );
    assert!(late.iter().any(|e| e["n"] == 2), "{late:?}");
}

#[test]
fn a_sliding_window_closes_each_window_at_its_end() {
    // The windows start at the first event, a slide apart, and each closes
    // once the clock passes its end: none while the events come, all at the
    // end of the input. They used to close at an event's arrival, with the
    // events of the size before it.
    let mut program = Program::compile(
        r"
stream Rate = Log
    .window(5m, sliding: 1m)
    .aggregate(n: count())
    .emit(n: n)
",
    )
    .unwrap();
    let live: Vec<serde_json::Value> = ["10:00:00", "10:00:30", "10:01:00", "10:01:10", "10:02:05"]
        .iter()
        .flat_map(|time| {
            feed(
                &mut program,
                "Log",
                &format!(r#"{{"@timestamp": "2026-09-23T{time}Z"}}"#),
            )
        })
        .collect();
    assert!(live.is_empty(), "{live:?}");
    // [10:00, 10:05), [10:01, 10:06) and [10:02, 10:07).
    let counts: Vec<i64> = program
        .end_of_input()
        .unwrap()
        .iter()
        .map(|e| e.to_json()["n"].as_i64().unwrap())
        .collect();
    assert_eq!(counts, vec![5, 3, 1]);
}

const SESSIONS: &str = r#"
stream Visits = Web
    .where(uri != "/health")

stream Session = Visits
    .partition_by(user)
    .window(session: 5m)
    .aggregate(user: last(user), pages: count())
    .emit(user: user, pages: pages)
"#;

fn visit(time: &str, user: &str, uri: &str) -> String {
    format!(r#"{{"@timestamp": "2026-09-23T{time}Z", "user": "{user}", "uri": "{uri}"}}"#)
}

#[test]
fn a_session_ends_on_the_clock_once_the_gap_has_passed() {
    let mut program = Program::compile(SESSIONS).unwrap();
    feed(&mut program, "Web", &visit("10:00:00", "alice", "/a"));
    feed(&mut program, "Web", &visit("10:02:00", "alice", "/b"));
    // Only health checks from then on: they never reach the session's stream.
    assert!(feed(&mut program, "Web", &visit("10:06:00", "probe", "/health")).is_empty());
    let out = feed(&mut program, "Web", &visit("10:07:01", "probe", "/health"));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["user"], "alice");
    assert_eq!(out[0]["pages"], 2);
}

#[test]
fn an_event_right_at_the_gap_still_belongs_to_the_session() {
    // Guard: the clock closes a session as an arrival would, only once more
    // than the gap has passed.
    let mut program = Program::compile(SESSIONS).unwrap();
    feed(&mut program, "Web", &visit("10:00:00", "alice", "/a"));
    assert!(feed(&mut program, "Web", &visit("10:05:00", "alice", "/b")).is_empty());
    let out = feed(&mut program, "Web", &visit("10:10:01", "bob", "/c"));
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0]["pages"], 2);
}

/// M20: a stream with no `.emit()`, `.to()` or `.process()` outputs nothing
/// when the clock closes its window; the stream that reads it gets the result.
#[test]
fn a_window_without_emit_outputs_nothing_when_the_clock_closes_it() {
    let mut program = Program::compile(
        "stream W = Web\n    .window(1m)\n    .aggregate(n: count())\n\
         stream R = W\n    .emit(n: n)\n",
    )
    .unwrap();
    for time in ["10:00:00", "10:00:10", "10:00:20"] {
        assert!(feed(&mut program, "Web", &visit(time, "alice", "/a")).is_empty());
    }
    let out = feed(&mut program, "Web", &visit("10:01:30", "bob", "/b"));
    assert_eq!(out.len(), 1, "R's emit only: {out:?}");
    assert_eq!(out[0]["event_type"], "R");
    assert_eq!(out[0]["n"], 3);
}

/// How a test cuts its input.
#[derive(Clone, Copy, Debug)]
enum Cut {
    OneByOne,
    InPairs,
    OneBatch,
    /// One at a time, the program snapshotted and restored after each.
    RestoredEach,
}

const CUTS: [Cut; 4] = [
    Cut::OneByOne,
    Cut::InPairs,
    Cut::OneBatch,
    Cut::RestoredEach,
];

/// A second, in the milliseconds the inputs below are stamped in.
const S: i64 = 1000;

/// Run `vpl` over `input` (`(type, milliseconds, fields)`, in time order)
/// cut as `cut`, to the end of the input: what each stream gave, in order,
/// as `"<seconds> <fields>"`, and the events dropped as late.
fn run_cut(
    vpl: &str,
    input: &[(&str, i64, &str)],
    cut: Cut,
) -> (std::collections::BTreeMap<String, Vec<String>>, u64) {
    let event = |(event_type, ms, fields): &(&str, i64, &str)| {
        let json = if fields.is_empty() {
            format!(r#"{{"ts": {ms}}}"#)
        } else {
            format!(r#"{{"ts": {ms}, {fields}}}"#)
        };
        varpulis_engine::event_from_json(event_type, json.as_bytes()).unwrap()
    };
    let mut program = Program::compile(vpl).unwrap();
    let mut late = 0;
    let mut emits = Vec::new();
    match cut {
        Cut::OneByOne | Cut::RestoredEach => {
            for (i, item) in input.iter().enumerate() {
                emits.extend(program.feed(event(item)).unwrap());
                if matches!(cut, Cut::RestoredEach) && i + 1 < input.len() {
                    let snapshot = program.snapshot().unwrap();
                    late += program.losses().late_events;
                    program = Program::compile(vpl).unwrap();
                    program.restore(&snapshot).unwrap();
                }
            }
        }
        Cut::InPairs | Cut::OneBatch => {
            let size = if matches!(cut, Cut::InPairs) {
                2
            } else {
                input.len()
            };
            for chunk in input.chunks(size) {
                emits.extend(
                    program
                        .feed_batch(chunk.iter().map(event).collect())
                        .unwrap(),
                );
            }
        }
    }
    emits.extend(program.end_of_input().unwrap());
    late += program.losses().late_events;
    let mut by_stream = std::collections::BTreeMap::<String, Vec<String>>::new();
    for emit in emits {
        let mut fields = emit.to_json();
        let fields = fields.as_object_mut().unwrap();
        fields.remove("timestamp");
        fields.remove("event_type");
        let secs = emit.event.timestamp.timestamp_millis() / S;
        by_stream
            .entry(emit.stream.clone())
            .or_default()
            .push(format!(
                "{secs} {}",
                serde_json::Value::Object(fields.clone())
            ));
    }
    (by_stream, late)
}

/// A chain of streams gives the same results however its input is cut,
/// drops nothing as late, and its stream `last` gives `expected`.
fn assert_chain(vpl: &str, input: &[(&str, i64, &str)], last: &str, expected: &[&str]) {
    let (straight, late) = run_cut(vpl, input, Cut::OneByOne);
    assert_eq!(late, 0, "{straight:?}");
    assert_eq!(straight.get(last).cloned().unwrap_or_default(), expected);
    for cut in CUTS {
        assert_eq!(run_cut(vpl, input, cut), (straight.clone(), 0), "{cut:?}");
    }
}

/// R1: a window dates a result at its window's last event, up to its span
/// before its own clock. The window below keeps its clock that much
/// behind, so a result that reaches it after other keys' events moved the
/// clock is still in time: here a's, closed by c at 61 minutes and dated 0.
#[test]
fn a_window_over_a_partitioned_window_keeps_each_key_s_result() {
    assert_chain(
        "stream W1 = A.partition_by(u).window(1h).aggregate(n: count()).emit(u: u, n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""u": "a""#),
            ("A", 1800 * S, r#""u": "b""#),
            ("A", 3540 * S, r#""u": "b""#),
            ("A", 3660 * S, r#""u": "c""#),
        ],
        "W2",
        &[r#"0 {"m":1,"s":1.0}"#, r#"3660 {"m":2,"s":3.0}"#],
    );
}

/// R12: a type that reaches a window both directly and through a window
/// holds that window's clock by the longer path. W2 reads A's events and
/// W1's results, which W1 dates up to an hour before A's clock: a's
/// result, closed by c at 61 minutes and dated 0, still joins W2's first
/// window, with A's event of 0.
#[test]
fn a_window_fed_directly_and_through_a_window_waits_for_the_longer_path() {
    assert_chain(
        "stream W1 = A.partition_by(u).window(1h).aggregate(n: count()).emit(u: u, n: n)\n\
         stream W2 = merge(A, W1).window(5m).aggregate(m: count()).emit(m: m)\n",
        &[
            ("A", 0, r#""u": "a""#),
            ("A", 1800 * S, r#""u": "b""#),
            ("A", 3540 * S, r#""u": "b""#),
            ("A", 3660 * S, r#""u": "c""#),
        ],
        "W2",
        &[r#"0 {"m":2}"#, r#"1800 {"m":1}"#, r#"3660 {"m":4}"#],
    );
}

/// R10: a sequence takes results in the order they come out. A result of
/// W2 comes out once the clock is an hour past its window, after W1's
/// results of that hour, so a sequence over both pairs a result with what
/// comes out after it and is not dated before it (H45), and the results of
/// a batch come out at its end, W1's before W2's. The windows give the same
/// results in every cut.
#[test]
fn a_sequence_over_a_window_and_the_window_over_it_pairs_them_as_they_come_out() {
    const CHAIN: &str = "stream W1 = A.window(1h).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n";
    let input = [
        ("A", 0, ""),
        ("A", 1800 * S, ""),
        ("A", 3660 * S, ""),
        ("A", 7500 * S, ""),
        ("A", 12000 * S, ""),
    ];
    // Each sequence, with its matches fed one by one and in one batch.
    let cases: [(&str, &[&str], &[&str]); 2] = [
        // W2's result of 30 minutes comes out after W1's of 61 minutes, and
        // takes W1's next, of 125 minutes; in one batch, after W1's of 125
        // minutes too, and the next is past its 2 hours.
        (
            "stream P = W2 as y -> W1 as x .within(2h).emit(s: y.s, n: x.n)\n",
            &[r#"7500 {"n":1,"s":2.0}"#, r#"12000 {"n":1,"s":1.0}"#],
            &[r#"12000 {"n":1,"s":1.0}"#],
        ),
        (
            "stream P = W1 as x -> W2 as y .within(2h)\n    \
             .emit(n: x.n, s: y.s, xt: x.timestamp, yt: y.timestamp)\n",
            // W2's result of 30 minutes comes out after W1's of 61
            // minutes, and is dated before it: W1's of 61 minutes takes W2's
            // of 61 minutes, and W1's of 125 minutes W2's of 125 minutes.
            &[
                r#"1800 {"n":2,"s":2.0,"xt":1800000,"yt":1800000}"#,
                r#"3660 {"n":1,"s":1.0,"xt":3660000,"yt":3660000}"#,
                r#"7500 {"n":1,"s":1.0,"xt":7500000,"yt":7500000}"#,
                r#"12000 {"n":1,"s":1.0,"xt":12000000,"yt":12000000}"#,
            ],
            // In one batch the same: W1's results of 61 and 125 minutes
            // used to take W2's of 30 minutes, dated before them.
            &[
                r#"1800 {"n":2,"s":2.0,"xt":1800000,"yt":1800000}"#,
                r#"3660 {"n":1,"s":1.0,"xt":3660000,"yt":3660000}"#,
                r#"7500 {"n":1,"s":1.0,"xt":7500000,"yt":7500000}"#,
                r#"12000 {"n":1,"s":1.0,"xt":12000000,"yt":12000000}"#,
            ],
        ),
    ];
    for (sequence, one_by_one, in_one_batch) in cases {
        let vpl = format!("{CHAIN}{sequence}");
        let (straight, late) = run_cut(&vpl, &input, Cut::OneByOne);
        assert_eq!(late, 0, "{straight:?}");
        assert_eq!(straight["P"], one_by_one, "{sequence}");
        let (batch, late) = run_cut(&vpl, &input, Cut::OneBatch);
        assert_eq!(late, 0, "{batch:?}");
        assert_eq!(batch["P"], in_one_batch, "{sequence}");
        assert_eq!(batch["W1"], straight["W1"]);
        assert_eq!(batch["W2"], straight["W2"]);
        assert_eq!(
            run_cut(&vpl, &input, Cut::RestoredEach),
            (straight.clone(), 0),
            "{sequence}"
        );
    }
}

/// R1 under session windows: a session is dated at its last event, up to
/// its gap before its stream's clock.
#[test]
fn a_window_over_sessions_keeps_each_session() {
    assert_chain(
        "stream W1 = A.partition_by(u).window(session: 10m).aggregate(n: count()).emit(u: u, n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""u": "a""#),
            ("A", 60 * S, r#""u": "a""#),
            ("A", 300 * S, r#""u": "b""#),
            ("A", 600 * S, r#""u": "b""#),
            ("A", 780 * S, r#""u": "b""#),
            ("A", 900 * S, r#""u": "c""#),
            ("A", 1500 * S, r#""u": "c""#),
        ],
        "W2",
        &[
            r#"60 {"m":1,"s":2.0}"#,
            r#"780 {"m":1,"s":3.0}"#,
            r#"1500 {"m":1,"s":2.0}"#,
        ],
    );
}

/// R1 under sliding windows: each window is dated at its last event, up to
/// a window's size before its stream's clock, whatever the slide.
#[test]
fn a_window_over_partitioned_sliding_windows_keeps_each_window() {
    assert_chain(
        "stream W1 = A.partition_by(u).window(10m, sliding: 5m).aggregate(n: count()).emit(u: u, n: n)\n\
         stream W2 = W1.window(1m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""u": "a""#),
            ("A", 360 * S, r#""u": "b""#),
            ("A", 540 * S, r#""u": "b""#),
            ("A", 660 * S, r#""u": "c""#),
        ],
        "W2",
        &[
            r#"0 {"m":1,"s":1.0}"#,
            r#"540 {"m":1,"s":2.0}"#,
            r#"660 {"m":1,"s":1.0}"#,
        ],
    );
}

/// R1 under a watermark: the window above closes 5 minutes behind the
/// clock, and the window below waits for it.
#[test]
fn a_window_over_a_watermarked_window_waits_for_its_watermark() {
    assert_chain(
        "stream W1 = A.window(1h).watermark(out_of_order: 5m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(1m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 1800 * S, r#""x": 1"#),
            ("A", 3700 * S, r#""x": 1"#),
            ("A", 4000 * S, r#""x": 1"#),
            ("A", 7500 * S, r#""x": 1"#),
        ],
        "W2",
        &[
            r#"1800 {"m":1,"s":2.0}"#,
            r#"4000 {"m":1,"s":2.0}"#,
            r#"7500 {"m":1,"s":1.0}"#,
        ],
    );
    // A result dated at the start of its window, which closes at 66:40,
    // its watermark 5 minutes behind. A clock below held back by the hour
    // alone would have passed the result's minute at 61:40, the event
    // before.
    assert_chain(
        "stream W1 = A.window(1h).watermark(out_of_order: 5m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(1m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 3700 * S, r#""x": 1"#),
            ("A", 4000 * S, r#""x": 1"#),
        ],
        "W2",
        &[r#"0 {"m":1,"s":1.0}"#, r#"4000 {"m":1,"s":2.0}"#],
    );
}

/// R1 without keys: a session or a sliding window dates what it gives up
/// to its gap or its size before its clock. An event the filter drops
/// moves the clock all the same, so the window below waits that long.
#[test]
fn a_window_over_an_unkeyed_session_or_sliding_window_waits_for_its_span() {
    assert_chain(
        "stream W1 = A.where(x > 0).window(session: 10m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 400 * S, r#""x": 0"#),
            ("A", 900 * S, r#""x": 1"#),
        ],
        "W2",
        &[r#"0 {"m":1,"s":1.0}"#, r#"900 {"m":1,"s":1.0}"#],
    );
    assert_chain(
        "stream W1 = A.where(x > 0).window(5m, sliding: 2m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(1m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 120 * S, r#""x": 0"#),
            ("A", 400 * S, r#""x": 1"#),
        ],
        "W2",
        &[r#"0 {"m":1,"s":1.0}"#, r#"400 {"m":1,"s":1.0}"#],
    );
}

/// A pattern whose absences wait for a type not read yet dates each at its
/// deadline when the end of the input releases it: the window below waits
/// for the earliest deadline still open.
#[test]
fn a_window_over_an_absence_keeps_what_time_completes_late() {
    assert_chain(
        "pattern Lone =\n    A as a\n    -> NOT B\n    within 5m\n\n\
         stream P = Lone\n    .emit(x: a.x)\n\n\
         stream W = P\n    .window(1m)\n    .aggregate(m: count(), s: sum(x))\n    .emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 600 * S, r#""x": 2"#),
            ("A", 1800 * S, r#""x": 4"#),
        ],
        "W",
        &[r#"300 {"m":1,"s":1.0}"#, r#"900 {"m":1,"s":2.0}"#],
    );
    // The same per key: each key's runs wait apart.
    assert_chain(
        "pattern Lone =\n    A as a\n    -> NOT B\n    within 5m\n    partition by u\n\n\
         stream P = Lone\n    .emit(x: a.x)\n\n\
         stream W = P\n    .window(1m)\n    .aggregate(m: count(), s: sum(x))\n    .emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""u": "a", "x": 1"#),
            ("A", 600 * S, r#""u": "b", "x": 2"#),
            ("A", 1800 * S, r#""u": "a", "x": 4"#),
        ],
        "W",
        &[r#"300 {"m":1,"s":1.0}"#, r#"900 {"m":1,"s":2.0}"#],
    );
}

/// `A -> all B`, under `.longest()` and `.strict()`, per key, with a
/// `.not(C)` whose type is never read and so holds every deadline, and a
/// window below it.
const CLOSURES_HELD: &str = "event A:\n    u: str\n    x: int\nevent B:\n    u: str\n    x: int\n\
    event C:\n    u: str\n\n\
    stream P = A as a\n    -> all B where x > 0 as b\n    .within(5m)\n    \
    .longest()\n    .strict()\n    .partition_by(u)\n    .not(C)\n    \
    .emit(n: count(b))\n\n\
    stream W = P\n    .window(10s)\n    .aggregate(m: count())\n    .emit(m: m)\n";

/// An event of key `u` and field `x` at `secs` seconds after 09:00.
fn at(secs: u32, u: &str, x: i64) -> String {
    format!(
        r#"{{"@timestamp": "2026-12-01T09:{:02}:{:02}Z", "u": "{u}", "x": {x}}}"#,
        secs / 60,
        secs % 60
    )
}

/// [`CLOSURES_HELD`]: the run of `k1` ends at a B that does not extend it,
/// before its deadline. The window below waits for the earliest deadline of
/// the runs still open, `k2`'s, in the program that never stopped as in one
/// restored from a snapshot: the window of 09:05:00 closes once the clocks
/// of A and B have passed its end.
#[test]
fn a_window_below_a_pattern_waits_only_for_the_runs_still_open() {
    let mut program = Program::compile(CLOSURES_HELD).unwrap();
    feed(&mut program, "A", &at(0, "k1", 1));
    feed(&mut program, "B", &at(10, "k1", 1));
    assert_eq!(feed(&mut program, "B", &at(20, "k1", 0)).len(), 1);
    feed(&mut program, "A", &at(30, "k2", 1));
    let snapshot = program.snapshot().unwrap();
    let mut restored = Program::compile(CLOSURES_HELD).unwrap();
    restored.restore(&snapshot).unwrap();
    let mut last = Vec::new();
    for (event_type, json) in [
        ("A", at(200, "k3", 1)),
        ("B", at(301, "k3", 1)),
        ("B", at(305, "k3", 0)),
        ("A", at(320, "k4", 1)),
        ("B", at(320, "k9", 1)),
    ] {
        last = feed(&mut program, event_type, &json);
        assert_eq!(last, feed(&mut restored, event_type, &json), "{json}");
    }
    assert_eq!(last.len(), 1, "{last:?}");
    assert_eq!(last[0]["m"], 1);
}

/// [`CLOSURES_HELD`] with one run per key at most: an A of `k1` stamped
/// before the run `k1` holds is dropped. The window below waits for the
/// deadlines of the runs there are, `k1`'s at 09:06:00 once `k2`'s run has
/// ended, in the program that never stopped as in one restored from a
/// snapshot.
#[test]
fn a_window_below_a_pattern_does_not_wait_for_a_run_the_cap_dropped() {
    let mut program = Program::compile(CLOSURES_HELD).unwrap();
    program.set_max_runs(1);
    feed(&mut program, "A", &at(60, "k1", 1));
    feed(&mut program, "A", &at(0, "k1", 1));
    feed(&mut program, "A", &at(30, "k2", 1));
    assert_eq!(program.losses().runs_dropped, 1);
    let snapshot = program.snapshot().unwrap();
    let mut restored = Program::compile(CLOSURES_HELD).unwrap();
    restored.set_max_runs(1);
    restored.restore(&snapshot).unwrap();
    let mut last = Vec::new();
    for (event_type, json) in [
        ("B", at(301, "k2", 1)),
        ("B", at(302, "k2", 0)),
        ("A", at(320, "k3", 1)),
        ("B", at(320, "k9", 1)),
    ] {
        last = feed(&mut program, event_type, &json);
        assert_eq!(last, feed(&mut restored, event_type, &json), "{json}");
    }
    assert_eq!(last.len(), 1, "{last:?}");
    assert_eq!(last[0]["m"], 1);
}

/// A session that has given its result takes nothing within its gap: an
/// event exactly at its last event plus the gap is late. One just after it
/// joins the next session.
#[test]
fn an_event_at_a_closed_session_s_end_plus_its_gap_is_late() {
    let vpl =
        "stream W = A.window(session: 5s).aggregate(n: count(), f: first(i)).emit(n: n, f: f)";
    let at_the_gap = [
        ("A", 0, r#""i": 1"#),
        ("A", 2 * S, r#""i": 2"#),
        ("A", 10 * S, r#""i": 3"#),
        ("A", 7 * S, r#""i": 4"#),
    ];
    let (out, late) = run_cut(vpl, &at_the_gap, Cut::OneByOne);
    assert_eq!(out["W"], [r#"2 {"f":1,"n":2}"#, r#"10 {"f":3,"n":1}"#]);
    assert_eq!(late, 1);
    let mut after_it = at_the_gap;
    after_it[3].1 = 7 * S + 1;
    let (out, late) = run_cut(vpl, &after_it, Cut::OneByOne);
    assert_eq!(out["W"], [r#"2 {"f":1,"n":2}"#, r#"10 {"f":4,"n":2}"#]);
    assert_eq!(late, 0);
}

/// An event that would open a window whose end the clock has reached is
/// late; a millisecond later, its window is still open.
#[test]
fn an_event_whose_window_would_end_at_the_clock_is_late() {
    let vpl = "stream W = A.window(5s).aggregate(n: count(), f: first(i)).emit(n: n, f: f)";
    let (out, late) = run_cut(
        vpl,
        &[("A", 10 * S, r#""i": 1"#), ("A", 5 * S, r#""i": 2"#)],
        Cut::OneByOne,
    );
    assert_eq!(out["W"], [r#"10 {"f":1,"n":1}"#]);
    assert_eq!(late, 1);
    let (out, late) = run_cut(
        vpl,
        &[("A", 10 * S, r#""i": 1"#), ("A", 5 * S + 1, r#""i": 2"#)],
        Cut::OneByOne,
    );
    assert_eq!(out["W"], [r#"10 {"f":2,"n":2}"#]);
    assert_eq!(late, 0);
}
