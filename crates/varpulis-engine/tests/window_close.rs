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
    /// The first event alone, then the rest in one batch.
    FirstAlone,
    /// One at a time, the program snapshotted and restored after each.
    RestoredEach,
}

const CUTS: [Cut; 5] = [
    Cut::OneByOne,
    Cut::InPairs,
    Cut::OneBatch,
    Cut::FirstAlone,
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
        Cut::InPairs | Cut::OneBatch | Cut::FirstAlone => {
            let sizes = match cut {
                Cut::InPairs => vec![2; input.len().div_ceil(2)],
                Cut::FirstAlone => vec![1, input.len()],
                _ => vec![input.len()],
            };
            let mut rest = input;
            for size in sizes {
                let (chunk, after) = rest.split_at(size.min(rest.len()));
                rest = after;
                if !chunk.is_empty() {
                    emits.extend(
                        program
                            .feed_batch(chunk.iter().map(event).collect())
                            .unwrap(),
                    );
                }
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

/// R1: a window's result carries its window's last instant, which the
/// clock that closes the window has just passed, so the window below waits
/// for nothing: a's result, closed by c at 61 minutes, carries 59:59.999
/// and opens a window of W2 then. Each key's result keeps its own window.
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
        &[
            r#"3899 {"m":1,"s":1.0}"#,
            r#"5699 {"m":1,"s":2.0}"#,
            r#"7559 {"m":1,"s":1.0}"#,
        ],
    );
}

/// R12: a type that reaches a window both directly and through a window
/// that feeds an `.aggregate()` holds it by its own clock: each result of
/// W1 carries the last instant of its window, which A's clock has just
/// passed. a's result, closed by c at 61 minutes, carries 59:59.999 and
/// joins the window of W2 open then, with A's events of 59:00 and 61:00.
#[test]
fn a_window_fed_directly_and_through_a_window_takes_each_result_at_its_last_instant() {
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
        &[
            r#"299 {"m":1}"#,
            r#"2099 {"m":1}"#,
            r#"3839 {"m":3}"#,
            r#"5699 {"m":1}"#,
            r#"7559 {"m":1}"#,
        ],
    );
}

/// A count window's result carries the time of the event that filled its
/// window, whatever events reach its `.aggregate()`: the filter keeps the
/// window's first event alone, at 0 s, and the result carries 21 s, the
/// time of the third. The window below opens with it, though its clock
/// passed 10 s at the event before, and gives it at 30.999 s, however the
/// input is cut.
#[test]
fn a_count_window_result_carries_the_time_of_the_event_that_filled_it() {
    assert_chain(
        "stream C = A.window(3).where(v > 5).aggregate(n: count(), s: sum(v))\n\
         stream W = C.window(10s).aggregate(m: count(), t: sum(s)).emit(m: m, t: t)\n",
        &[
            ("A", 0, r#""v": 9"#),
            ("A", 20 * S, r#""v": 1"#),
            ("A", 21 * S, r#""v": 1"#),
            ("A", 22 * S, r#""v": 1"#),
        ],
        "W",
        &[r#"30 {"m":1,"t":9.0}"#],
    );
}

/// R10: a sequence takes results in the order they come out, and its steps
/// go forward in time (H45). Each result of W1 carries the last instant of
/// its hour and opens a window of W2, which comes out once the clock is 5
/// minutes past it, after the results W1 gives in the same pass. A batch
/// gives what its events give one by one.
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
    let cases: [(&str, &[&str]); 2] = [
        // W2's result of the first hour, at 64:59.999, comes out after W1's
        // of the second, and takes W1's of the third, at 184:59.999. W2's
        // of the second and third hours take W1's of the fourth.
        (
            "stream P = W2 as y -> W1 as x .within(3h).emit(s: y.s, n: x.n)\n",
            &[
                r#"11099 {"n":1,"s":2.0}"#,
                r#"15599 {"n":1,"s":1.0}"#,
                r#"15599 {"n":1,"s":1.0}"#,
            ],
        ),
        (
            "stream P = W1 as x -> W2 as y .within(2h)\n    \
             .emit(n: x.n, s: y.s, xt: x.timestamp, yt: y.timestamp)\n",
            // Each result of W1 takes the result of W2 that counted it: W2's
            // of the first hour comes out after W1's of the second, and is
            // dated before it, so W1's of the second takes W2's of the
            // second.
            &[
                r#"3899 {"n":2,"s":2.0,"xt":3599999,"yt":3899999}"#,
                r#"7559 {"n":1,"s":1.0,"xt":7259999,"yt":7559999}"#,
                r#"11399 {"n":1,"s":1.0,"xt":11099999,"yt":11399999}"#,
                r#"15899 {"n":1,"s":1.0,"xt":15599999,"yt":15899999}"#,
            ],
        ),
    ];
    for (sequence, expected) in cases {
        let vpl = format!("{CHAIN}{sequence}");
        let (straight, late) = run_cut(&vpl, &input, Cut::OneByOne);
        assert_eq!(late, 0, "{straight:?}");
        assert_eq!(straight["P"], expected, "{sequence}");
        assert_eq!(
            run_cut(&vpl, &input, Cut::OneBatch),
            (straight.clone(), 0),
            "{sequence}"
        );
        assert_eq!(
            run_cut(&vpl, &input, Cut::RestoredEach),
            (straight.clone(), 0),
            "{sequence}"
        );
    }
}

/// R1 under session windows: a session's result carries its last event
/// plus the gap, which the clock that closes it has just passed.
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
            r#"959 {"m":1,"s":2.0}"#,
            r#"1679 {"m":1,"s":3.0}"#,
            r#"2399 {"m":1,"s":2.0}"#,
        ],
    );
}

/// R1 under sliding windows: each window's result carries its last
/// instant, whatever the slide.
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
            r#"659 {"m":1,"s":1.0}"#,
            r#"1019 {"m":1,"s":2.0}"#,
            r#"1319 {"m":1,"s":1.0}"#,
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
            r#"3659 {"m":1,"s":2.0}"#,
            r#"7359 {"m":1,"s":2.0}"#,
            r#"11159 {"m":1,"s":1.0}"#,
        ],
    );
    // The first hour closes at 66:40, its watermark 5 minutes behind, and
    // its result carries 59:59.999. A clock below not held back by the
    // watermark would have passed the result's minute at 61:40, the event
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
        &[r#"3659 {"m":1,"s":1.0}"#, r#"7359 {"m":1,"s":2.0}"#],
    );
}

/// R1 without keys: a session or a sliding window gives its result at its
/// window's last instant, which the clock that closes the window has just
/// passed, so the window below waits for nothing. An event the filter
/// drops moves the clock all the same.
#[test]
fn a_window_over_an_unkeyed_session_or_sliding_window_takes_each_result_at_its_last_instant() {
    assert_chain(
        "stream W1 = A.where(x > 0).window(session: 10m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, r#""x": 1"#),
            ("A", 400 * S, r#""x": 0"#),
            ("A", 900 * S, r#""x": 1"#),
        ],
        "W2",
        &[r#"899 {"m":1,"s":1.0}"#, r#"1799 {"m":1,"s":1.0}"#],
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
        &[r#"359 {"m":1,"s":1.0}"#, r#"759 {"m":1,"s":1.0}"#],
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
        &[r#"359 {"m":1,"s":1.0}"#, r#"959 {"m":1,"s":2.0}"#],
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
        &[r#"359 {"m":1,"s":1.0}"#, r#"959 {"m":1,"s":2.0}"#],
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
/// event exactly at its last event plus the gap, the time its result
/// carries, is late. One just after it joins the next session.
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
    assert_eq!(out["W"], [r#"7 {"f":1,"n":2}"#, r#"15 {"f":3,"n":1}"#]);
    assert_eq!(late, 1);
    let mut after_it = at_the_gap;
    after_it[3].1 = 7 * S + 1;
    let (out, late) = run_cut(vpl, &after_it, Cut::OneByOne);
    assert_eq!(out["W"], [r#"7 {"f":1,"n":2}"#, r#"15 {"f":4,"n":2}"#]);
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
    assert_eq!(out["W"], [r#"14 {"f":1,"n":1}"#]);
    assert_eq!(late, 1);
    let (out, late) = run_cut(
        vpl,
        &[("A", 10 * S, r#""i": 1"#), ("A", 5 * S + 1, r#""i": 2"#)],
        Cut::OneByOne,
    );
    assert_eq!(out["W"], [r#"10 {"f":2,"n":2}"#]);
    assert_eq!(late, 0);
}

/// What [`feed_each`] gives: each result as `(stream, nanoseconds, fields)`,
/// in the order they come out; the events dropped as late while the input
/// ran; and how many of the results came before the end of the input.
type FedEach = (Vec<(String, i64, serde_json::Value)>, u64, usize);

/// Run `vpl` over `input` (`(type, milliseconds, fields)`) one event at a
/// time, then the end of the input.
fn feed_each(vpl: &str, input: &[(&str, i64, String)]) -> FedEach {
    fn take(out: &mut Vec<(String, i64, serde_json::Value)>, emits: Vec<varpulis_engine::Emit>) {
        for emit in emits {
            let mut fields = emit.to_json();
            let fields = fields.as_object_mut().unwrap();
            fields.remove("timestamp");
            fields.remove("event_type");
            let ns = emit.event.timestamp.timestamp_nanos_opt().unwrap();
            out.push((
                emit.stream.clone(),
                ns,
                serde_json::Value::Object(fields.clone()),
            ));
        }
    }
    let mut program = Program::compile(vpl).unwrap();
    let mut out = Vec::new();
    for (event_type, ms, fields) in input {
        let json = format!(r#"{{"ts": {ms}, {fields}}}"#);
        let event = varpulis_engine::event_from_json(event_type, json.as_bytes()).unwrap();
        take(&mut out, program.feed(event).unwrap());
    }
    let late = program.losses().late_events;
    let before_end = out.len();
    take(&mut out, program.end_of_input().unwrap());
    (out, late, before_end)
}

/// A millisecond and a second, in nanoseconds.
const MS_NS: i64 = 1_000_000;
const S_NS: i64 = 1_000 * MS_NS;

/// A partitioned window gives its results in time order: each carries its
/// window's last instant, and the windows of all keys close by it, by key
/// when two end together. Made-up input in time order, ten keys whose
/// windows open and end at various times, fed one event at a time.
#[test]
fn a_partitioned_window_gives_its_results_in_time_order() {
    let vpl = "stream W = A.partition_by(u).window(1m)\n    \
        .aggregate(n: count(), f: first(t))\n    .emit(u: u, n: n, f: f)\n";
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move |below: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((seed >> 33) % below) as i64
    };
    let mut ms = 0;
    let input: Vec<(&str, i64, String)> = (0..400)
        .map(|_| {
            ms += 1 + next(20_000);
            ("A", ms, format!(r#""u": "k{}", "t": {ms}"#, next(10)))
        })
        .collect();
    let (out, late, _) = feed_each(vpl, &input);
    assert_eq!(late, 0);
    assert_eq!(
        out.iter()
            .map(|(_, _, f)| f["n"].as_i64().unwrap())
            .sum::<i64>(),
        400
    );
    for pair in out.windows(2) {
        let ((_, t1, f1), (_, t2, f2)) = (&pair[0], &pair[1]);
        assert!(
            (t1, f1["u"].as_str()) < (t2, f2["u"].as_str()),
            "out of order: {pair:?}"
        );
    }
    for (_, t, fields) in &out {
        let first = fields["f"].as_i64().unwrap();
        assert_eq!(*t, first * MS_NS + 60 * S_NS - 1, "{fields}");
    }
}

/// Nested windows: a 5-minute window over the results of a 1-minute window
/// groups the minute windows inside its span. The first minute's last event
/// is early in it, at 10 s; the minute from 5:00 ends where the 5-minute
/// window that opened at the first minute's last instant ends, and goes to
/// the next.
#[test]
fn a_window_over_minute_windows_groups_those_inside_its_span() {
    assert_chain(
        "stream W1 = A.window(1m).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
        &[
            ("A", 0, ""),
            ("A", 10 * S, ""),
            ("A", 70 * S, ""),
            ("A", 180 * S, ""),
            ("A", 190 * S, ""),
            ("A", 200 * S, ""),
            ("A", 300 * S, ""),
        ],
        "W2",
        &[r#"359 {"m":3,"s":6.0}"#, r#"659 {"m":1,"s":1.0}"#],
    );
}

/// A count per 5 minutes over a count per hour gives its result in the
/// pass that closes the hour, when that pass moves the clock past the 5
/// minutes from the hour's last instant: it waits for nothing more.
#[test]
fn a_window_over_an_hourly_count_closes_in_the_pass_that_closes_the_hour() {
    let mut program = Program::compile(
        "stream W1 = A.window(1h).aggregate(n: count()).emit(n: n)\n\
         stream W2 = W1.window(5m).aggregate(m: count(), s: sum(n)).emit(m: m, s: s)\n",
    )
    .unwrap();
    let at = |secs: i64| format!(r#"{{"ts": {}}}"#, secs * S);
    assert!(feed(&mut program, "A", &at(0)).is_empty());
    assert!(feed(&mut program, "A", &at(1800)).is_empty());
    let out = feed(&mut program, "A", &at(3900));
    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(out[0]["n"], 2);
    assert_eq!(
        (out[1]["m"].as_i64(), out[1]["s"].as_f64()),
        (Some(1), Some(2.0))
    );
}

/// A tumbling or sliding window whose events go on gives each event at its
/// own time when its window closes. The window below holds back by the
/// window's length, and takes every event, fed one by one or cut any way.
#[test]
fn a_window_below_a_window_whose_events_go_on_takes_every_event() {
    let input = [
        ("A", 0, ""),
        ("A", 5 * S, ""),
        ("A", 12 * S, ""),
        ("A", 50 * S, ""),
        ("A", 61 * S, ""),
        ("A", 75 * S, ""),
        ("A", 130 * S, ""),
    ];
    // The minutes from 0, 61 and 130 pass on 4, 2 and 1 events.
    assert_chain(
        "stream W1 = A.window(1m)\n\
         stream W2 = W1.window(10s).aggregate(n: count()).emit(n: n)\n",
        &input,
        "W2",
        &[
            r#"9 {"n":2}"#,
            r#"21 {"n":1}"#,
            r#"59 {"n":1}"#,
            r#"70 {"n":1}"#,
            r#"84 {"n":1}"#,
            r#"139 {"n":1}"#,
        ],
    );
    // The windows from 0, 30 and 60 pass on 4, 3 and 2 events, 50, 61 and
    // 75 twice each; 130, past them all, opens a new series.
    assert_chain(
        "stream W1 = A.window(1m, sliding: 30s)\n\
         stream W2 = W1.window(10s).aggregate(n: count()).emit(n: n)\n",
        &input,
        "W2",
        &[
            r#"9 {"n":2}"#,
            r#"21 {"n":1}"#,
            r#"59 {"n":2}"#,
            r#"70 {"n":2}"#,
            r#"84 {"n":2}"#,
            r#"139 {"n":1}"#,
        ],
    );
}

/// A minute per key, and a session of a minute per key: the program the
/// close paths are checked on, here and in varpulis-runtime's
/// `window_result_time.rs`.
const CLOSE_PATHS: &str = "stream T = A.partition_by(u).window(1m)\n    \
    .aggregate(n: count())\n    .emit(u: u, n: n)\n\
    stream S = A.partition_by(u).window(session: 1m)\n    \
    .aggregate(n: count())\n    .emit(u: u, n: n)\n";

/// What [`CLOSE_PATHS`] gives for a at 0 and 40 s and b at 20 s, sorted:
/// each minute at its end less a nanosecond, each session at its last
/// event plus a minute.
const CLOSE_PATHS_GIVE: [(&str, &str, i64); 4] = [
    ("S", "a", 100 * S_NS),
    ("S", "b", 80 * S_NS),
    ("T", "a", 60 * S_NS - 1),
    ("T", "b", 80 * S_NS - 1),
];

/// Each result as `(stream, key, nanoseconds)`, sorted.
fn close_path_results(emits: Vec<varpulis_engine::Emit>) -> Vec<(String, String, i64)> {
    let mut out: Vec<_> = emits
        .iter()
        .map(|emit| {
            let key = emit.to_json()["u"].as_str().unwrap().to_string();
            let ns = emit.event.timestamp.timestamp_nanos_opt().unwrap();
            (emit.stream.clone(), key, ns)
        })
        .collect();
    out.sort();
    out
}

/// Every close path of a `Program` dates a result at its window's last
/// instant: the clock the input moves, the clock a quiet source's idle
/// grace moves (`tick_at`), and the end of the input.
#[test]
fn every_close_path_of_a_program_dates_a_result_at_its_last_instant() {
    let expected: Vec<(String, String, i64)> = CLOSE_PATHS_GIVE
        .iter()
        .map(|(s, k, t)| (s.to_string(), k.to_string(), *t))
        .collect();
    let event = |u: &str, secs: i64| {
        let json = format!(r#"{{"ts": {}, "u": "{u}"}}"#, secs * S);
        varpulis_engine::event_from_json("A", json.as_bytes()).unwrap()
    };
    let started = |program: &mut Program| {
        for (u, secs) in [("a", 0), ("b", 20), ("a", 40)] {
            assert!(program.feed(event(u, secs)).unwrap().is_empty());
        }
    };

    let mut program = Program::compile(CLOSE_PATHS).unwrap();
    started(&mut program);
    let clock = program.feed(event("c", 1000)).unwrap();
    assert_eq!(close_path_results(clock), expected, "the clock");

    let mut program = Program::compile(CLOSE_PATHS).unwrap();
    program.set_idle_grace(Some(std::time::Duration::from_secs(1)));
    started(&mut program);
    let idle = program
        .tick_at(std::time::Instant::now() + std::time::Duration::from_hours(1))
        .unwrap();
    assert_eq!(close_path_results(idle), expected, "the idle clock");

    let mut program = Program::compile(CLOSE_PATHS).unwrap();
    started(&mut program);
    let end = program.end_of_input().unwrap();
    assert_eq!(close_path_results(end), expected, "the end of the input");
}

/// An aggregate over a window whose events a `.where()` drops carries the
/// window's last instant, also when the one event left is early in it, and
/// a window with no event left gives nothing: no result carries the wall
/// clock.
#[test]
fn an_aggregate_over_a_filtered_window_carries_its_last_instant_or_nothing() {
    let input: Vec<(&str, i64, String)> = [(0, 1), (20, 200), (1000, 1)]
        .into_iter()
        .map(|(secs, x)| ("A", secs * S, format!(r#""u": "a", "x": {x}"#)))
        .collect();
    let one = serde_json::json!({"n": 1});
    for (vpl, at) in [
        ("A.window(1m)", 60 * S_NS - 1),
        ("A.window(session: 30s)", 50 * S_NS),
        ("A.partition_by(u).window(1m)", 60 * S_NS - 1),
    ] {
        let vpl = format!("stream W = {vpl}.where(x > 100).aggregate(n: count()).emit(n: n)\n");
        let (out, late, _) = feed_each(&vpl, &input);
        assert_eq!(late, 0);
        assert_eq!(out, [("W".to_string(), at, one.clone())], "{vpl}");
    }
}

/// A pattern whose last `->` part holds two steps after an `or`, and ends
/// in a closure under `.longest()`: time completes its matches, the
/// closure's `within` passing.
const OR_THEN_CLOSURE: &str =
    "pattern P = (Visits as s or Nope as n) -> Visits as x -> all Visits \
     as b within 10m\nstream R = P\n    .longest()\n    .emit(s: s.x, x: x.x, nb: count(b))\n";

/// A stream that time completes reads no session window whose events go
/// on, however the pattern's steps are joined: E017 refuses
/// [`OR_THEN_CLOSURE`] over one, as it refuses the same pattern without the
/// `or`. Read at their own time, clicks at 0, 1, 2, 8, 9, 12, 16, ..., 32
/// and 40 minutes give the runs from 0, 1 and 2 minutes the clicks at 8 and
/// 9 minutes: the session window would pass those two on when their session
/// closes, at 40 minutes, once the runs' 10 minutes have passed.
#[test]
fn a_closure_that_ends_a_pattern_after_an_or_is_refused_over_a_session_window() {
    const SESSION: &str = "stream Visits = Click\n    .window(session: 5m)\n";
    let refused = |vpl: &str| {
        let err = Program::compile(vpl).err().map(|e| e.to_string());
        let err = err.unwrap_or_default();
        assert!(
            err.contains("E017") && err.contains("stream 'R' closes on the clock"),
            "{vpl}: {err:?}"
        );
    };
    refused(&format!("{SESSION}{OR_THEN_CLOSURE}"));
    refused(&format!(
        "{SESSION}{}",
        OR_THEN_CLOSURE.replace("(Visits as s or Nope as n)", "Visits as s")
    ));
    // The trend form, with no mode written, runs under `.longest()` too.
    refused(&format!(
        "{SESSION}{}",
        OR_THEN_CLOSURE
            .replace("all Visits as b", "all Visits where x > b.x as b")
            .replace("    .longest()\n", "")
    ));

    let mut minutes: Vec<i64> = vec![0, 1, 2, 8, 9];
    minutes.extend((12..=32).step_by(4));
    minutes.push(40);
    let input: Vec<(&str, i64, String)> = minutes
        .iter()
        .map(|m| ("Click", m * 60 * S, format!(r#""x": {m}"#)))
        .collect();
    let input: Vec<(&str, i64, &str)> = input
        .iter()
        .map(|(t, ms, f)| (*t, *ms, f.as_str()))
        .collect();
    let (direct, late) = run_cut(
        &format!("stream Visits = Click\n{OR_THEN_CLOSURE}"),
        &input,
        Cut::OneByOne,
    );
    assert_eq!(late, 0);
    assert_eq!(
        direct["R"][..3],
        [
            r#"600 {"nb":3,"s":0,"x":1}"#,
            r#"660 {"nb":2,"s":1,"x":2}"#,
            r#"720 {"nb":2,"s":2,"x":8}"#,
        ]
    );
}

/// A closure whose condition reads a field named like its alias (`b > 3`
/// reads the field `b`) is no trend: with no mode written it runs under
/// `.each()`, which time does not complete, so it loads over a session
/// window whose events go on, as it does with `.each()` written.
#[test]
fn a_closure_that_reads_a_field_named_like_its_alias_loads_over_a_session_window() {
    for mode in ["", "    .each()\n"] {
        let vpl = format!(
            "stream Visits = Click\n    .window(session: 5m)\n\
             pattern P = Visits as s -> all Visits where b > 3 as b within 10m\n\
             stream R = P\n{mode}    .emit(s: s.x, nb: count(b))\n"
        );
        if let Err(e) = Program::compile(&vpl) {
            panic!("{vpl}: {e}");
        }
    }
}
