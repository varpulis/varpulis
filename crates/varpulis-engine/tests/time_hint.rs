//! A time the host knows for an event, given with its payload
//! (`Program::feed_json_with_time`): an override is the event's time
//! whatever its fields hold, a fallback is its time when they give none.
//! Each test checks the time the engine judges by, on the emit and in a
//! sequence's `.within()`, not only on the decoded event.

use chrono::TimeDelta;
use serde_json::Value;
use varpulis_engine::{DateTime, Emit, Program, TimeHint, Utc};
use varpulis_runtime::codec;
use varpulis_runtime::persistence::EngineCheckpoint;

const LOGINS: &str = r"
event Login:
    user: str

stream Logins = Login
    .emit(user: user)
";

/// A sequence over two types, its `.within()` judged in event time, and
/// the time of each step in the match.
const BURST: &str = r"
event Login:
    user: str

event Fail:
    user: str

stream Burst = Login as l
    -> Fail where user == l.user as f
    .within(1m)
    .emit(user: l.user, login_at: l.timestamp, fail_at: f.timestamp)
";

/// 2026-12-01T10:00:00Z, the time the host gives in these tests.
fn t0() -> DateTime<Utc> {
    at("2026-12-01T10:00:00Z")
}

fn at(rfc3339: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(rfc3339).unwrap().to_utc()
}

fn secs(n: i64) -> TimeDelta {
    TimeDelta::seconds(n)
}

fn feed(program: &mut Program, json: &str, hint: TimeHint) -> Vec<Emit> {
    program
        .feed_json_with_time("Login", json.as_bytes(), hint)
        .unwrap()
}

/// The one emit of a pass-through stream: its time, and whether it carries
/// the mark of an event with no usable time.
fn one(emits: &[Emit]) -> (DateTime<Utc>, bool) {
    assert_eq!(emits.len(), 1, "{emits:?}");
    let json = emits[0].to_json();
    assert_eq!(
        json["timestamp"].as_str().map(at),
        Some(emits[0].event.timestamp),
        "the payload's timestamp is the event's time: {json}"
    );
    let marked = match json.get("@time_unreadable") {
        None => false,
        Some(Value::Bool(true)) => true,
        Some(other) => panic!("@time_unreadable: {other}"),
    };
    (emits[0].event.timestamp, marked)
}

#[test]
fn an_override_beats_a_valid_timestamp() {
    let mut program = Program::compile(LOGINS).unwrap();
    let emits = feed(
        &mut program,
        r#"{"@timestamp": "2020-01-01T00:00:01Z", "user": "ana"}"#,
        TimeHint::Override(t0()),
    );
    assert_eq!(one(&emits), (t0(), false));
    assert_eq!(emits[0].to_json()["user"], "ana");
    assert_eq!(program.losses().times_unreadable, 0);
    assert_eq!(program.losses().times_unreadable_replaced, 0);
}

#[test]
fn an_override_with_an_unreadable_field_gives_a_usable_time_and_no_mark() {
    let mut program = Program::compile(LOGINS).unwrap();
    for json in [
        r#"{"timestamp": "yesterday", "user": "ana"}"#,
        r#"{"ts": "late", "UtcTime": "18/10/2020", "user": "ana"}"#,
    ] {
        let emits = feed(&mut program, json, TimeHint::Override(t0()));
        assert_eq!(one(&emits), (t0(), false), "{json}");
    }
    let losses = program.losses();
    assert_eq!(
        losses.times_unreadable, 0,
        "the fields were not read for a time"
    );
    assert_eq!(losses.times_unreadable_replaced, 0);
}

#[test]
fn an_override_drops_the_mark_a_payload_came_in_with() {
    let mut program = Program::compile(LOGINS).unwrap();
    let emits = feed(
        &mut program,
        r#"{"@time_unreadable": true, "ts": 1000, "user": "ana"}"#,
        TimeHint::Override(t0()),
    );
    assert_eq!(one(&emits), (t0(), false));
    assert_eq!(program.losses().times_unreadable, 0);
}

#[test]
fn a_fallback_is_the_time_of_a_payload_with_no_time_field() {
    let mut program = Program::compile(LOGINS).unwrap();
    let emits = feed(&mut program, r#"{"user": "ana"}"#, TimeHint::Fallback(t0()));
    assert_eq!(one(&emits), (t0(), false));
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 0);
    assert_eq!(losses.times_unreadable_replaced, 0, "no field to fix");
}

#[test]
fn a_fallback_stands_in_for_unreadable_fields_unmarked_and_counted() {
    let mut program = Program::compile(LOGINS).unwrap();
    for (i, json) in [
        r#"{"timestamp": "yesterday", "user": "ana"}"#,
        r#"{"@timestamp": "2026-12-01 10:00:00", "user": "ana"}"#,
    ]
    .iter()
    .enumerate()
    {
        let hint = t0() + secs(i as i64);
        let emits = feed(&mut program, json, TimeHint::Fallback(hint));
        assert_eq!(one(&emits), (hint, false), "{json}");
    }
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 0, "each has a usable time");
    assert_eq!(losses.times_unreadable_replaced, 2, "and fields to fix");
    assert!(
        losses
            .iter()
            .any(|(kind, n)| kind == "times_unreadable_replaced" && n == 2),
        "a host that reports each kind by name reports it: {losses:?}"
    );
}

#[test]
fn valid_fields_beat_a_fallback() {
    let mut program = Program::compile(LOGINS).unwrap();
    for (json, want) in [
        (
            r#"{"@timestamp": "2026-12-01T09:00:00Z", "user": "ana"}"#,
            at("2026-12-01T09:00:00Z"),
        ),
        (
            r#"{"ts": 1764579600000, "user": "ana"}"#,
            DateTime::from_timestamp_millis(1_764_579_600_000).unwrap(),
        ),
        // A field that gives no time leaves the next one to give it.
        (
            r#"{"ts": "late", "timestamp": "2026-12-01T09:30:00Z", "user": "ana"}"#,
            at("2026-12-01T09:30:00Z"),
        ),
    ] {
        let emits = feed(&mut program, json, TimeHint::Fallback(t0()));
        assert_eq!(one(&emits), (want, false), "{json}");
    }
    assert_eq!(program.losses().times_unreadable_replaced, 0);
}

#[test]
fn a_marked_payload_stays_marked_under_a_fallback() {
    let mut program = Program::compile(LOGINS).unwrap();
    // A time read of the type, where the engine places an event of it with
    // no usable time.
    let read = at("2026-12-01T09:00:00Z");
    feed(
        &mut program,
        r#"{"@timestamp": "2026-12-01T09:00:00Z", "user": "bob"}"#,
        TimeHint::None,
    );
    let emits = feed(
        &mut program,
        r#"{"@time_unreadable": true, "@timestamp": "2026-12-01T09:59:00Z", "user": "ana"}"#,
        TimeHint::Fallback(t0()),
    );
    assert_eq!(
        one(&emits),
        (read, true),
        "no usable time: placed at the type's latest time, the mark kept"
    );
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 1);
    assert_eq!(losses.times_unreadable_replaced, 0);
}

#[test]
fn no_hint_feeds_as_feed_json_does() {
    let payloads = [
        r#"{"@timestamp": "2026-12-01T09:00:00Z", "user": "ana"}"#,
        r#"{"ts": 1764579660000, "user": "bob"}"#,
        r#"{"timestamp": "yesterday", "user": "eve"}"#,
        r#"{"@time_unreadable": true, "ts": 1764579720000, "user": "joe"}"#,
        r#"{"user": "kim", "@time_unreadable": "no", "ts": 1764579780000}"#,
    ];
    let mut plain = Program::compile(LOGINS).unwrap();
    let mut hinted = Program::compile(LOGINS).unwrap();
    for json in payloads {
        let a: Vec<Value> = plain
            .feed_json("Login", json.as_bytes())
            .unwrap()
            .iter()
            .map(Emit::to_json)
            .collect();
        let b: Vec<Value> = feed(&mut hinted, json, TimeHint::None)
            .iter()
            .map(Emit::to_json)
            .collect();
        assert_eq!(a, b, "{json}");
    }
    assert_eq!(plain.losses(), hinted.losses());
    assert_eq!(plain.losses().times_unreadable, 2);
    // Read with the codec that wrote it: JSON, or MessagePack with
    // `--features varpulis-runtime/binary-codec`.
    let state = |program: &Program| -> Value {
        let checkpoint: EngineCheckpoint =
            codec::deserialize(&program.snapshot().unwrap()).unwrap();
        serde_json::to_value(&checkpoint).unwrap()
    };
    assert_eq!(state(&plain), state(&hinted));
}

#[test]
fn a_hint_outside_the_clocks_range_is_ignored() {
    let mut program = Program::compile(LOGINS).unwrap();
    let emits = feed(
        &mut program,
        r#"{"@timestamp": "2026-12-01T09:00:00Z", "user": "ana"}"#,
        TimeHint::Override(at("2300-01-01T00:00:00Z")),
    );
    assert_eq!(one(&emits), (at("2026-12-01T09:00:00Z"), false));

    let emits = feed(
        &mut program,
        r#"{"timestamp": "yesterday", "user": "ana"}"#,
        TimeHint::Fallback(at("1600-01-01T00:00:00Z")),
    );
    assert_eq!(
        one(&emits),
        (at("2026-12-01T09:00:00Z"), true),
        "as with no hint: no usable time, placed at the type's latest time"
    );
    let losses = program.losses();
    assert_eq!(losses.times_unreadable, 1);
    assert_eq!(losses.times_unreadable_replaced, 0);
}

/// Feed one step of `BURST` and return its matches as `(login_at, fail_at)`
/// in epoch milliseconds, `None` for a step with no usable time.
fn step(
    program: &mut Program,
    ty: &str,
    json: &str,
    hint: TimeHint,
) -> Vec<(Option<i64>, Option<i64>)> {
    program
        .feed_json_with_time(ty, json.as_bytes(), hint)
        .unwrap()
        .iter()
        .map(|emit| {
            let json = emit.to_json();
            (json["login_at"].as_i64(), json["fail_at"].as_i64())
        })
        .collect()
}

fn ms(t: DateTime<Utc>) -> Option<i64> {
    Some(t.timestamp_millis())
}

#[test]
fn an_override_is_the_time_a_sequence_within_judges() {
    let login = r#"{"@timestamp": "2026-12-01T10:00:00Z", "user": "ana"}"#;
    // The payload's own time is two hours after the login.
    let fail = r#"{"@timestamp": "2026-12-01T12:00:00Z", "user": "ana"}"#;

    // Its fields' time: outside the minute, no match, with no hint or a
    // fallback, which comes after the fields.
    for hint in [TimeHint::None, TimeHint::Fallback(t0() + secs(30))] {
        let mut program = Program::compile(BURST).unwrap();
        assert!(step(&mut program, "Login", login, TimeHint::None).is_empty());
        assert!(
            step(&mut program, "Fail", fail, hint).is_empty(),
            "{hint:?}: two hours apart"
        );
    }

    // The override's time: thirty seconds after the login, a match.
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Login", login, TimeHint::None);
    assert_eq!(
        step(
            &mut program,
            "Fail",
            fail,
            TimeHint::Override(t0() + secs(30))
        ),
        [(ms(t0()), ms(t0() + secs(30)))]
    );
}

#[test]
fn a_fallback_is_the_time_a_sequence_within_judges() {
    let login = r#"{"user": "ana"}"#;
    let fail = r#"{"user": "ana"}"#;

    // No time field, no hint: both at their arrival, a match.
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Login", login, TimeHint::None);
    assert_eq!(step(&mut program, "Fail", fail, TimeHint::None).len(), 1);

    // The log's times, two minutes apart: no match, however close they
    // arrive.
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Login", login, TimeHint::Fallback(t0()));
    assert!(step(
        &mut program,
        "Fail",
        fail,
        TimeHint::Fallback(t0() + secs(120))
    )
    .is_empty());

    // Thirty seconds apart: a match, at those times.
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Login", login, TimeHint::Fallback(t0()));
    assert_eq!(
        step(
            &mut program,
            "Fail",
            fail,
            TimeHint::Fallback(t0() + secs(30))
        ),
        [(ms(t0()), ms(t0() + secs(30)))]
    );

    // A login whose time field holds no time in an accepted form, after a
    // failure of another user an hour earlier. With the fallback it is at
    // the log's time and matches the failure thirty seconds on. Without
    // it, it has no usable time and is placed at the latest time read, an
    // hour before: no match.
    let earlier = r#"{"@timestamp": "2026-12-01T09:00:00Z", "user": "bob"}"#;
    let unreadable = r#"{"timestamp": "yesterday", "user": "ana"}"#;
    let fail_at = r#"{"@timestamp": "2026-12-01T10:00:30Z", "user": "ana"}"#;
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Fail", earlier, TimeHint::None);
    step(&mut program, "Login", unreadable, TimeHint::Fallback(t0()));
    assert_eq!(
        step(&mut program, "Fail", fail_at, TimeHint::None),
        [(ms(t0()), ms(t0() + secs(30)))]
    );
    assert_eq!(program.losses().times_unreadable_replaced, 1);
    assert_eq!(program.losses().times_unreadable, 0);
    let mut program = Program::compile(BURST).unwrap();
    step(&mut program, "Fail", earlier, TimeHint::None);
    step(&mut program, "Login", unreadable, TimeHint::None);
    assert!(step(&mut program, "Fail", fail_at, TimeHint::None).is_empty());
    assert_eq!(program.losses().times_unreadable, 1);
    assert_eq!(program.losses().times_unreadable_replaced, 0);
}

#[test]
fn a_snapshot_keeps_the_hinted_times_of_the_sequences_it_holds() {
    let login = r#"{"user": "ana"}"#;
    let fail = r#"{"user": "ana"}"#;
    let mut before = Program::compile(BURST).unwrap();
    assert!(step(&mut before, "Login", login, TimeHint::Fallback(t0())).is_empty());
    let bytes = before.snapshot().unwrap();

    // Restored, the run opened at the log's time closes thirty seconds on.
    let mut after = Program::compile(BURST).unwrap();
    after.restore(&bytes).unwrap();
    assert_eq!(
        step(
            &mut after,
            "Fail",
            fail,
            TimeHint::Fallback(t0() + secs(30))
        )
        .len(),
        1
    );
    // And not two minutes on: its deadline came from the hint's time.
    let mut later = Program::compile(BURST).unwrap();
    later.restore(&bytes).unwrap();
    assert!(step(
        &mut later,
        "Fail",
        fail,
        TimeHint::Fallback(t0() + secs(120))
    )
    .is_empty());

    // Twice through: the restored program's own snapshot holds the run at
    // the same time.
    let mut middle = Program::compile(BURST).unwrap();
    middle.restore(&bytes).unwrap();
    let again = middle.snapshot().unwrap();
    for (offset, matches) in [(30, 1), (120, 0)] {
        let mut last = Program::compile(BURST).unwrap();
        last.restore(&again).unwrap();
        assert_eq!(
            step(
                &mut last,
                "Fail",
                fail,
                TimeHint::Fallback(t0() + secs(offset))
            )
            .len(),
            matches,
            "{offset} s after the login"
        );
    }
}

#[test]
fn the_count_of_replaced_times_is_kept_across_a_restore() {
    let mut program = Program::compile(LOGINS).unwrap();
    let bytes = program.snapshot().unwrap();
    feed(
        &mut program,
        r#"{"timestamp": "yesterday", "user": "ana"}"#,
        TimeHint::Fallback(t0()),
    );
    assert_eq!(program.losses().times_unreadable_replaced, 1);
    program.restore(&bytes).unwrap();
    assert_eq!(
        program.losses().times_unreadable_replaced,
        1,
        "counted since the program was built, across restores"
    );
    let snapshot = program.snapshot().unwrap();
    let mut fresh = Program::compile(LOGINS).unwrap();
    fresh.restore(&snapshot).unwrap();
    assert_eq!(fresh.losses().times_unreadable_replaced, 0);
}

/// Not a test: what a hint costs against `feed_json`, run by hand.
/// `cargo test -p varpulis-engine --release --test time_hint -- --ignored --nocapture hint_cost_probe`
///
/// Each payload is fed through `feed_json` and through
/// `feed_json_with_time` with each hint, and decoded alone through
/// `EventDecoder::decode` and `decode_with_time`; the entry points take
/// turns within each round, and each line is the median of the rounds.
#[test]
#[ignore]
fn hint_cost_probe() {
    use std::hint::black_box;
    use std::time::Instant;

    use varpulis_engine::EventDecoder;

    const N: usize = 50_000;
    const ROUNDS: usize = 11;
    const PROGRAM: &str = r#"
event Login:
    user: str
    host: str
    outcome: str

stream Failed = Login
    .where(outcome == "failure" and user == "nobody")
    .emit(user: user, host: host)
"#;
    const FIELDS: &str = r#""user": "ana", "host": "ws-12", "outcome": "success", "src_ip": "10.0.0.12", "process": "sshd", "pid": 4242, "session": "a1b2c3d4""#;
    let payloads = [
        (
            "@timestamp",
            format!(r#"{{"@timestamp": "2026-12-01T10:00:00.123Z", {FIELDS}}}"#),
        ),
        ("no time field", format!("{{{FIELDS}}}")),
        (
            "unreadable time",
            format!(r#"{{"timestamp": "2026-12-01 10:00:00", {FIELDS}}}"#),
        ),
    ];
    // `None` is `feed_json`, or `decode`.
    type Hint = fn(DateTime<Utc>) -> TimeHint;
    let entries: [(&str, Option<Hint>); 4] = [
        ("feed_json / decode", None),
        ("with_time(None)", Some(|_| TimeHint::None)),
        ("with_time(Fallback)", Some(TimeHint::Fallback)),
        ("with_time(Override)", Some(TimeHint::Override)),
    ];
    let median = |mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    };

    eprintln!("hint_cost_probe: {N} events a round, median of {ROUNDS} rounds, ns an event");
    eprintln!(
        "{:<16} {:<22} {:>8} {:>8}",
        "payload", "entry", "feed", "decode"
    );
    for (name, payload) in &payloads {
        let payload = payload.as_bytes();
        let mut programs: Vec<Program> = entries
            .iter()
            .map(|_| Program::compile(PROGRAM).unwrap())
            .collect();
        let mut decoders: Vec<EventDecoder> = entries.iter().map(|_| EventDecoder::new()).collect();
        let mut feed_ns = vec![Vec::new(); entries.len()];
        let mut decode_ns = vec![Vec::new(); entries.len()];
        for round in 0..=ROUNDS {
            for (e, (_, hint)) in entries.iter().enumerate() {
                let program = &mut programs[e];
                let start = Instant::now();
                for i in 0..N {
                    let at = t0() + TimeDelta::milliseconds((round * N + i) as i64);
                    let emits = match hint {
                        None => program.feed_json("Login", black_box(payload)),
                        Some(hint) => program.feed_json_with_time(
                            "Login",
                            black_box(payload),
                            hint(black_box(at)),
                        ),
                    };
                    black_box(emits.unwrap());
                }
                let feed = start.elapsed().as_nanos() as f64 / N as f64;

                let decoder = &mut decoders[e];
                let start = Instant::now();
                for i in 0..N {
                    let at = t0() + TimeDelta::milliseconds((round * N + i) as i64);
                    match hint {
                        None => {
                            black_box(decoder.decode("Login", black_box(payload)).unwrap());
                        }
                        Some(hint) => {
                            black_box(
                                decoder
                                    .decode_with_time(
                                        "Login",
                                        black_box(payload),
                                        hint(black_box(at)),
                                    )
                                    .unwrap(),
                            );
                        }
                    }
                }
                let decode = start.elapsed().as_nanos() as f64 / N as f64;
                // Round 0 warms the caches and is not counted.
                if round > 0 {
                    feed_ns[e].push(feed);
                    decode_ns[e].push(decode);
                }
            }
        }
        for (e, (entry, _)) in entries.iter().enumerate() {
            eprintln!(
                "{:<16} {:<22} {:>8.0} {:>8.0}",
                name,
                entry,
                median(feed_ns[e].clone()),
                median(decode_ns[e].clone())
            );
        }
    }
}
