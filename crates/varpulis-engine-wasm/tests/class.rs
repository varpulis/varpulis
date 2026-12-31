//! `WasmEngine`, the class a page of its own uses: it holds a
//! `varpulis_engine::Program`, so a page gets what a host gets for the same
//! payloads, and what `varpulis simulate` prints for the same events.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::{loaded, outputs, read, run};
use serde_json::{json, Value};
use varpulis_core::limits;
use varpulis_engine::{CompileOptions, DateTime, LossCounters, Program, TimerClock, Utc};
use varpulis_engine_wasm::{simulate, WasmEngine};

/// A program as the command compiles it.
fn host(vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// The `event` of each output of an answer.
fn events(answer: &str) -> Vec<Value> {
    let outputs = outputs(answer).into_iter();
    outputs.map(|mut output| output["event"].take()).collect()
}

/// `S` gives one result for every two events of `A`.
const PAIRS: &str = "stream S = A\n    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)\n";

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

/// A list, an object, an integer past the signed 64-bit ones and a time are
/// what they are for a host.
#[test]
fn an_event_is_read_as_a_host_reads_it() {
    for (vpl, payloads, want) in [
        (
            "stream S = A\n    .emit(n: len(l), k: m.k, l: l, m: m)\n",
            &[r#"{"event_type": "A", "l": [1, 2], "m": {"k": 7}}"#][..],
            json!([{"n": 2, "k": 7, "l": [1, 2], "m": {"k": 7}}]),
        ),
        (
            "stream S = Login\n    .where(user.name == \"ana\")\n    .emit(ip: ip)\n",
            &[r#"{"event_type": "Login", "user": {"name": "ana"}, "ip": "10.0.0.1"}"#][..],
            json!([{"ip": "10.0.0.1"}]),
        ),
        (
            "stream S = A\n    .emit(id: id)\n",
            &[r#"{"event_type": "A", "id": 18446744073709551615}"#][..],
            json!([{"id": "18446744073709551615"}]),
        ),
        // Two events three hours apart, and one that closes both windows.
        (
            "stream S = A\n    .window(1h)\n    .aggregate(n: count())\n    .emit(n: n)\n",
            &[
                r#"{"event_type": "A", "ts": 1000}"#,
                r#"{"event_type": "A", "ts": 10800000}"#,
                r#"{"event_type": "A", "ts": 36000000}"#,
            ][..],
            json!([{"n": 1}, {"n": 1}]),
        ),
        (
            "stream S = A\n    .where(timestamp > 0)\n    .emit(v: v, t: timestamp)\n",
            &[r#"{"event_type": "A", "v": 1, "timestamp": 5000}"#][..],
            json!([{"v": 1, "t": 5000}]),
        ),
        // Two orders and their payments: 30 seconds later, and five minutes.
        (
            "stream S = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)\n    \
             .emit(id: Order.id, ms: Payment.timestamp - Order.timestamp)\n",
            &[
                r#"{"event_type": "Order", "ts": 1000, "id": 1}"#,
                r#"{"event_type": "Payment", "ts": 31000, "id": 1}"#,
                r#"{"event_type": "Order", "ts": 100000, "id": 2}"#,
                r#"{"event_type": "Payment", "ts": 400000, "id": 2}"#,
            ][..],
            json!([{"id": 1, "ms": 30000}]),
        ),
        // An object under `data` is a field like the others.
        (
            "stream S = A\n    .emit(v: v, d: data.v)\n",
            &[r#"{"event_type": "A", "data": {"v": 1}}"#][..],
            json!([{"d": 1}]),
        ),
    ] {
        let mut engine = loaded(vpl);
        let each: Vec<Value> = (payloads.iter())
            .flat_map(|payload| events(&engine.process_event(payload)))
            .collect();
        assert_eq!(Value::Array(each), want, "{vpl}");
        let all = loaded(vpl).process_batch(&format!("[{}]", payloads.join(",")));
        assert_eq!(Value::Array(events(&all)), want, "{vpl}");
        let mut host = host(vpl);
        let given: Vec<Value> = (payloads.iter())
            .flat_map(|payload| host.feed_json("", payload.as_bytes()).unwrap())
            .map(|emit| serde_json::to_value(&emit.event.data).unwrap())
            .collect();
        assert_eq!(Value::Array(given), want, "{vpl}");
    }
}

/// The whole answer: the fields in the order the program writes them, the
/// time as the engine writes it in every payload.
#[test]
fn an_output_is_written_as_the_engine_writes_it() {
    let mut engine = loaded(
        "connector Bus = nats(url: \"nats://localhost:4222\")\n\n\
         stream S = A\n    .emit(z: z, a: a, event_type: \"T\")\n    .to(Bus, topic: \"t\")\n",
    );
    assert_eq!(
        engine.process_event(
            r#"{"event_type": "A", "timestamp": 1767225600250, "a": [1.5, {"k": null}], "z": 1}"#
        ),
        concat!(
            r#"{"ok":true,"outputs":[{"stream":"S","connector":"Bus","topic":"t","event_type":"S","#,
            r#""event":{"z":1,"a":[1.5,{"k":null}],"event_type":"T"},"#,
            r#""timestamp":"2026-01-01T00:00:00.250Z"}]}"#
        )
    );
}

/// A page has no type to give an event: it is in the payload, where an event
/// file has it too. A payload without one is no event.
#[test]
fn an_event_says_its_type_as_a_line_of_a_file_does() {
    let vpl = "stream P = Login\n    .emit(n: n)\n\
               stream Q = WinEvent4624\n    .emit(n: n)\n\
               stream R = SysmonProcessCreate\n    .emit(n: n)\n";
    let mut engine = loaded(vpl);
    for (payload, stream) in [
        (r#"{"event_type": "Login", "type": "Other", "n": 1}"#, "P"),
        (r#"{"type": "Login", "n": 1}"#, "P"),
        (r#"{"event_type": 7, "type": "Login", "n": 1}"#, "P"),
        (r#"{"EventID": 4624, "Channel": "Security", "n": 1}"#, "Q"),
        (
            r#"{"EventID": "1", "Channel": "Microsoft-Windows-Sysmon/Operational", "n": 1}"#,
            "R",
        ),
    ] {
        let given = outputs(&engine.process_event(payload));
        let streams: Vec<_> = given.iter().map(|o| o["stream"].as_str()).collect();
        assert_eq!(streams, [Some(stream)], "{payload}");
        let file = simulate::run(vpl, payload);
        assert_eq!(file.emits[0]["event_type"], stream, "{payload}");
    }
    // What reads a stream that is called as a log reads that stream alone.
    let called = "stream WindowsSecurity = WinEvent4624\n    .emit(n: n)\n\
                  stream Log = WindowsSecurity\n    .emit(n: n)\n";
    for (id, came) in [(4624, 2), (5145, 0)] {
        let payload = format!(r#"{{"EventID": {id}, "Channel": "Security", "n": 1}}"#);
        assert_eq!(outputs(&loaded(called).process_event(&payload)).len(), came);
        assert_eq!(simulate::run(called, &payload).emits.len(), came, "{id}");
    }
    let no_type = "event: Missing event_type field (or a text under 'type', or an 'EventID')";
    for payload in [
        r#"{"n": 1}"#,
        "{}",
        "[]",
        r#"[{"type": "Login"}]"#,
        "7",
        "null",
    ] {
        let want = json!({"ok": false, "outputs": [], "error": no_type});
        assert_eq!(read(&engine.process_event(payload)), want, "{payload}");
    }
    // What is not JSON is the error a host gets.
    for payload in ["", "{", r#"{"event_type": "Login""#, r#"{"n": 1} {"n": 2}"#] {
        let error = host(vpl).feed_json("", payload.as_bytes()).unwrap_err();
        let want = json!({"ok": false, "outputs": [], "error": error.to_string()});
        assert_eq!(read(&engine.process_event(payload)), want, "{payload}");
    }
}

/// An event that carries no time has the one at which the page gives it.
#[test]
fn an_event_without_a_time_is_dated_when_it_is_given() {
    let mut engine = loaded("stream S = A\n    .emit(v: v)\n");
    let before = Utc::now();
    let given = outputs(&engine.process_event(r#"{"event_type": "A", "v": 1}"#));
    let time = given[0]["timestamp"].as_str().unwrap();
    let time = DateTime::parse_from_rfc3339(time).unwrap();
    assert!(before <= time && time <= Utc::now(), "{before} {time}");
}

// ---------------------------------------------------------------------------
// Batches
// ---------------------------------------------------------------------------

/// A batch gives, to the byte, what its events give one at a time: each
/// element is read as it is written.
#[test]
fn a_batch_gives_what_its_events_give_one_at_a_time() {
    let vpl = "connector Out = console()\n\nstream S = A\n    .to(Out)\n";
    let events = [
        r#"{"event_type": "A", "ts": 1, "z": 1, "a": 2, "z": 3}"#.to_string(),
        r#"{"a": [ 1e2, -0.0, 18446744073709551616 ], "ts": 2, "event_type": "A"}"#.to_string(),
        format!(r#"{{"event_type":"A","ts":3,"long":{}}}"#, "9".repeat(400)),
        r#" {"event_type" : "A", "ts" : 4, "s": "]},{\"", "o": {"b": 1, "a": {}}} "#.to_string(),
    ];
    let bare = |answer: &str| {
        let outputs = answer.strip_prefix(r#"{"ok":true,"outputs":["#);
        let outputs = outputs.and_then(|rest| rest.strip_suffix("]}"));
        outputs.unwrap_or_else(|| panic!("{answer}")).to_string()
    };
    let mut engine = loaded(vpl);
    let each = events.iter().map(|e| bare(&engine.process_event(e)));
    let each: Vec<String> = each.collect();
    assert!(
        each[0].contains(r#""event":{"ts":1,"z":3,"a":2}"#),
        "{each:?}"
    );
    let batch = loaded(vpl).process_batch(&format!("[{}]", events.join("\n,")));
    assert_eq!(bare(&batch), each.join(","));
    assert_eq!(bare(&engine.process_batch("[]")), "");
}

/// An array with an element that is no event gives the program none of them,
/// and the error says which element it is.
#[test]
fn a_batch_with_an_element_that_is_no_event_gives_none_of_them() {
    let mut engine = loaded(PAIRS);
    let a = r#"{"event_type": "A"}"#;
    for (element, error) in [
        (r#"{"v": 1}"#, "Missing event_type field"),
        ("[1]", "Missing event_type field"),
        (r#"{"event_type": "A", "v": 1e400}"#, "number out of range"),
    ] {
        let answer = read(&engine.process_batch(&format!("[{a}, {element}, {a}]")));
        assert_eq!(
            (&answer["ok"], &answer["outputs"]),
            (&json!(false), &json!([]))
        );
        let alone = read(&engine.process_event(element));
        let alone = alone["error"].as_str().unwrap();
        assert!(alone.contains(error), "{alone}");
        assert_eq!(answer["error"], format!("events[1]: {alone}"));
    }
    // What is no array of events has no element to name.
    for text in [
        a.to_string(),
        "7".into(),
        format!("[{a}, {{]"),
        format!("[{a}"),
    ] {
        let answer = read(&engine.process_batch(&text));
        assert_eq!(
            (&answer["ok"], &answer["outputs"]),
            (&json!(false), &json!([]))
        );
        let error = answer["error"].as_str().unwrap();
        assert!(error.starts_with("Invalid JSON array: "), "{text}: {error}");
    }
    // The program holds none of the events of those arrays.
    assert_eq!(events(&engine.process_event(a)), [] as [Value; 0]);
    assert_eq!(events(&engine.process_event(a)), [json!({"n": 2})]);
}

// ---------------------------------------------------------------------------
// Time, the end of the input, losses
// ---------------------------------------------------------------------------

/// A `timer()` loads, and fires when the times of the events reach it.
#[test]
fn a_timer_fires_on_the_times_of_the_events() {
    let mut engine = loaded("stream Beat = timer(10s)\n    .emit(kind: \"beat\")\n");
    let mut at = |ts: i64| {
        let given = outputs(&engine.process_event(&format!(r#"{{"event_type":"A","ts":{ts}}}"#)));
        let times = given
            .iter()
            .map(|o| o["timestamp"].as_str().unwrap().to_string());
        times.collect::<Vec<_>>()
    };
    assert_eq!(at(1_000), [] as [&str; 0]);
    assert_eq!(at(10_999), [] as [&str; 0]);
    assert_eq!(at(11_000), ["1970-01-01T00:00:11Z"]);
    assert_eq!(at(45_000), ["1970-01-01T00:00:41Z"]);
    assert_eq!(read(&engine.losses())["timer_periods_skipped"], 2);
}

/// A time window gives its result when an event comes past its end, and
/// `finish` gives the one that is still open. It gives the absence that a
/// watermark holds back too, when the events have passed its time.
#[test]
fn finish_gives_what_still_waits() {
    let vpl = "stream S = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let mut engine = loaded(vpl);
    let mut at = |ts: i64| {
        let answer = engine.process_event(&format!(r#"{{"event_type": "A", "ts": {ts}}}"#));
        events(&answer)
    };
    assert_eq!(at(0), [] as [Value; 0]);
    assert_eq!(at(59_999), [] as [Value; 0]);
    assert_eq!(at(60_000), [json!({"n": 2})]);
    assert_eq!(events(&engine.finish()), [json!({"n": 1})]);
    assert_eq!(events(&engine.finish()), [] as [Value; 0]);

    let mut engine = loaded(
        "pattern Waits =\n    Order as o\n    -> NOT Pay where id == o.id\n    within 10s\n\n\
         stream Unpaid = Waits\n    .watermark(out_of_order: 30s)\n    .emit(id: o.id)\n",
    );
    let given = engine.process_batch(
        r#"[{"event_type": "Order", "ts": 0, "id": 1},
            {"event_type": "Pay", "ts": 20000, "id": 7},
            {"event_type": "Order", "ts": 25000, "id": 2}]"#,
    );
    assert_eq!(events(&given), [] as [Value; 0]);
    assert_eq!(events(&engine.finish()), [json!({"id": 1})]);
}

/// What the program let go of is counted from the load on.
#[test]
fn losses_count_what_was_left_out() {
    let none = serde_json::to_value(simulate::Losses::default()).unwrap();
    let mut engine = WasmEngine::new();
    assert_eq!(read(&engine.losses()), none, "no program");
    let vpl = "stream S = A\n    .where(v > 0)\n    .emit(v: v)\n";
    engine.load(vpl);
    assert_eq!(read(&engine.losses()), none);

    let list = vec!["1"; limits::MAX_ARRAY_ELEMENTS + 1].join(",");
    let cut = format!(r#"{{"event_type": "A", "ts": 1, "v": 1, "l": [{list}]}}"#);
    let given = [
        cut.as_str(),
        r#"{"event_type": "A", "ts": 2}"#,
        r#"{"event_type": "A", "ts": "yesterday", "v": 1}"#,
    ];
    for payload in given {
        outputs(&engine.process_event(payload));
    }
    outputs(&engine.process_batch(&format!("[{}]", given.join(","))));
    let want = simulate::Losses {
        inputs_cut: 2,
        filters_without_value: 2,
        times_unreadable: 2,
        ..Default::default()
    };
    assert_eq!(read(&engine.losses()), serde_json::to_value(want).unwrap());
    engine.load(vpl);
    assert_eq!(read(&engine.losses()), none, "a new program");
}

/// An array that is refused counts nothing: what a limit cuts from an event,
/// or a name that streams read it by and that it does not take, counts when the
/// program takes the event.
#[test]
fn a_refused_array_counts_no_loss() {
    let vpl = "stream S = A\n    .emit(v: v)\n";
    let list = vec!["1"; limits::MAX_ARRAY_ELEMENTS + 1].join(",");
    let cut = format!(r#"{{"event_type": "A", "v": 1, "l": [{list}]}}"#);
    let refused = format!(r#"[{cut}, {{"v": 2}}]"#);
    let mended = format!(r#"[{cut}, {{"event_type": "A", "v": 2}}]"#);
    let mut engine = loaded(vpl);
    let mut lost = |given: &str, ok: bool| {
        assert_eq!(read(&engine.process_batch(given))["ok"], ok);
        read(&engine.losses())["inputs_cut"].clone()
    };
    assert_eq!(lost(&refused, false), 0);
    assert_eq!(lost(&mended, true), 1);
    assert_eq!(lost(&refused, false), 1);
    assert_eq!(lost(&mended, true), 2);
    engine.load(vpl);
    outputs(&engine.process_event(&cut));
    assert_eq!(read(&engine.losses())["inputs_cut"], 1, "a new program");

    let mut engine = loaded(
        "stream Share = WinEvent5145\n    .emit(id: EventID)\n\
         stream Log = WindowsSecurity\n    .emit(id: EventID)\n",
    );
    let share = r#"{"EventID": 5145, "Channel": "Security"}"#;
    for (given, ok, count) in [
        (format!(r#"[{share}, {share}, {{"v": 2}}]"#), false, 0),
        (format!("[{share}]"), true, 1),
        (format!(r#"[{share}, {{"v": 2}}]"#), false, 1),
    ] {
        assert_eq!(read(&engine.process_batch(&given))["ok"], ok, "{given}");
        let losses = read(&engine.losses());
        assert_eq!(losses["events_by_one_name"], count, "{given}");
    }
}

/// A page reads every counter of the engine under its name, but those that stay
/// at 0 for it: it gives an event no time but the one the event carries, nor
/// when it came, and no stream starts over.
#[test]
fn every_counter_of_the_engine_comes_out_under_its_name() {
    let mut counters = LossCounters::default();
    let each = [
        &mut counters.runs_dropped,
        &mut counters.runs_evicted,
        &mut counters.join_events_evicted,
        &mut counters.and_events_evicted,
        &mut counters.filters_without_value,
        &mut counters.timer_periods_skipped,
        &mut counters.calls_cut,
        &mut counters.values_left_out,
        &mut counters.outputs_without_topic,
        &mut counters.statements_without_value,
        &mut counters.times_unreadable,
        &mut counters.late_events,
        &mut counters.sequence_steps_out_of_order,
        &mut counters.events_read_early,
        &mut counters.inputs_cut,
        &mut counters.closure_events_unasked,
        &mut counters.late_runs_cut,
        &mut counters.events_by_one_name,
    ];
    for (counter, n) in each.into_iter().zip(1..) {
        *counter = n;
    }
    let want: BTreeMap<&str, u64> = (counters.iter())
        .filter(|(name, _)| {
            !["streams_reset", "times_unreadable_replaced", "times_ahead"].contains(name)
        })
        .collect();
    assert!(want.values().all(|n| *n > 0), "one is not set: {want:?}");
    let given = serde_json::to_value(simulate::Losses::from(counters)).unwrap();
    assert_eq!(given, json!(want));
}

// ---------------------------------------------------------------------------
// Programs
// ---------------------------------------------------------------------------

/// A second program takes the place of the first: no stream, no event, no
/// loss and no trace of the first is left.
#[test]
fn a_second_program_takes_the_place_of_the_first() {
    let mut engine = WasmEngine::new();
    engine.set_trace(true);
    let first = "stream One = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n\
                 stream Three = A\n    .where(v > 0)\n    .emit(v: v)\n";
    let answer = read(&engine.load(first));
    assert_eq!(answer, json!({"ok": true, "streams": ["One", "Three"]}));
    outputs(&engine.process_event(r#"{"event_type": "A", "ts": 0}"#));
    assert_eq!(read(&engine.losses())["filters_without_value"], 1);

    let answer = read(&engine.load("stream Two = B\n    .emit(v: v)\n"));
    assert_eq!(answer, json!({"ok": true, "streams": ["Two"]}));
    assert_eq!(engine.get_streams(), r#"["Two"]"#);
    assert_eq!(
        read(&engine.get_topology())["nodes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let none = serde_json::to_value(simulate::Losses::default()).unwrap();
    assert_eq!(read(&engine.losses()), none);
    assert_eq!(engine.drain_trace(), "[]");

    let given = outputs(&engine.process_batch(
        r#"[{"event_type": "A", "ts": 1, "v": 1}, {"event_type": "B", "ts": 120000, "v": 2}]"#,
    ));
    let given: Vec<_> = given.iter().map(|o| (&o["stream"], &o["event"])).collect();
    assert_eq!(given, [(&json!("Two"), &json!({"v": 2}))]);
    assert_eq!(outputs(&engine.finish()), [] as [Value; 0]);
}

/// A program that is refused, whatever refuses it, leaves the one loaded
/// before as it was: its streams, the events it holds and its losses.
#[test]
fn a_program_that_is_refused_changes_nothing() {
    let refused = [
        "stream = = =\n",
        "stream S = A\n    .not(B)\n    .emit(x: x)\n",
        "import \"other.vpl\"\n",
        "let x = get([1], 5)\nstream S = A\n    .emit(x: x)\n",
    ];
    let mut engine = WasmEngine::new();
    for vpl in refused {
        assert_eq!(read(&engine.load(vpl))["ok"], false, "{vpl}");
        assert!(!engine.is_loaded(), "{vpl}");
    }
    let mut engine = loaded(PAIRS);
    let a = r#"{"event_type": "A", "ts": "yesterday"}"#;
    assert_eq!(events(&engine.process_event(a)), [] as [Value; 0]);
    for vpl in refused {
        let answer = read(&engine.load(vpl));
        assert_eq!(
            (&answer["ok"], &answer["streams"]),
            (&json!(false), &json!([]))
        );
        assert!(engine.is_loaded(), "{vpl}");
        assert_eq!(engine.get_streams(), r#"["S"]"#, "{vpl}");
        assert_eq!(read(&engine.losses())["times_unreadable"], 1, "{vpl}");
    }
    assert_eq!(events(&engine.process_event(a)), [json!({"n": 2})]);
}

/// `load` and `validate` give the verdict of `varpulis check`, its errors
/// and its warnings, on every program of the repository and on some it
/// refuses.
#[test]
fn load_and_validate_say_what_check_says() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let mut programs: Vec<String> = files("vpl").iter().map(|path| text(path)).collect();
    programs.extend(
        [
            "stream = = =\n",
            "stream S = A where v > base .log()\n    .emit(v: v)\n",
            "stream S = A\n    .not(B)\n    .emit(x: x)\n",
            "import \"other.vpl\"\nstream S = A\n    .enrich(Db, key: id, fields: [name])\n",
            "stream Beat = timer(0s)\n    .emit(k: 1)\n",
            "let x = get([1], 5)\nstream S = A\n    .emit(x: x)\n",
        ]
        .map(String::from),
    );
    let (mut accepted, mut warned, mut refused) = (0, 0, 0);
    for vpl in &programs {
        let mut want = match Program::check_with(vpl, &options) {
            Ok(warnings) if warnings.is_empty() => {
                accepted += 1;
                json!({"ok": true})
            }
            Ok(warnings) => {
                warned += 1;
                json!({"ok": true, "warnings": warnings})
            }
            Err(e) => {
                refused += 1;
                json!({"ok": false, "error": e.to_string()})
            }
        };
        let mut engine = WasmEngine::new();
        assert_eq!(read(&engine.validate(vpl)), want, "{vpl}");
        assert!(!engine.is_loaded());
        let answer = read(&engine.load(vpl));
        want["streams"] = answer["streams"].clone();
        assert_eq!(answer, want, "{vpl}");
        assert_eq!(read(&engine.get_streams()), answer["streams"], "{vpl}");
    }
    assert!(
        accepted > 50 && warned > 10 && refused >= 6,
        "{accepted} {warned} {refused}"
    );
}

/// Without a program there is nothing an event could go to, and nothing to
/// say of it.
#[test]
fn without_a_program_an_event_is_an_error() {
    let mut engine = WasmEngine::new();
    let want = r#"{"ok":false,"outputs":[],"error":"no program is loaded"}"#;
    assert_eq!(engine.process_event(r#"{"event_type": "A"}"#), want);
    assert_eq!(engine.process_event("{"), want);
    assert_eq!(engine.process_batch(r#"[{"event_type": "A"}]"#), want);
    assert_eq!(engine.finish(), want);
    assert_eq!(engine.get_streams(), "[]");
    assert_eq!(engine.get_topology(), r#"{"nodes":[],"edges":[]}"#);
    assert_eq!(engine.drain_trace(), "[]");
}

/// The streams come in the order the program writes them, and the graph has
/// theirs in that order too.
#[test]
fn the_streams_come_in_the_order_written() {
    let mut engine = WasmEngine::new();
    let vpl = "stream Zeta = A\n    .where(v > 0)\n    .emit(v: v)\n\
               stream Alpha = A\n    .emit(v: v)\n\
               stream Mid = Alpha\n    .emit(v: v)\n";
    let streams = json!(["Zeta", "Alpha", "Mid"]);
    assert_eq!(read(&engine.load(vpl))["streams"], streams);
    assert_eq!(read(&engine.get_streams()), streams);
    let graph = read(&engine.get_topology());
    let sources = graph["nodes"].as_array().unwrap().iter();
    let sources = sources.filter(|node| node["node_type"] == "source");
    let sources: Vec<_> = sources.map(|node| &node["config"]["stream_name"]).collect();
    assert_eq!(json!(sources), streams);
    assert_eq!(graph["edges"].as_array().unwrap().len(), 4);
}

/// A trace can be asked for before a program is loaded, and stands for the
/// ones loaded after it. Each entry is given once.
#[test]
fn a_trace_asked_for_stands_for_the_programs_that_follow() {
    let mut engine = WasmEngine::new();
    let event = r#"{"event_type": "A", "ts": 1, "v": 1}"#;
    engine.set_trace(true);
    for stream in ["One", "Two"] {
        engine.load(&format!(
            "stream {stream} = A\n    .where(v > 0)\n    .emit(v: v)\n"
        ));
        outputs(&engine.process_event(event));
        let trace = read(&engine.drain_trace());
        let entries: Vec<&str> = (trace.as_array().unwrap().iter())
            .map(|entry| entry.as_str().unwrap())
            .collect();
        assert!(entries[0].starts_with("StreamMatched"), "{entries:?}");
        assert!(entries.iter().all(|e| e.contains(stream)), "{entries:?}");
        assert_eq!(engine.drain_trace(), "[]");
    }
    engine.set_trace(false);
    outputs(&engine.process_event(event));
    assert_eq!(engine.drain_trace(), "[]");
}

// ---------------------------------------------------------------------------
// The repository's events
// ---------------------------------------------------------------------------

/// Every program of the repository, over the event files beside it, gives a
/// page what `varpulis simulate` prints: the same outputs in the same order,
/// sent to the same places, and the same losses, its events given one at a
/// time or in one array.
#[test]
fn every_program_gives_a_page_what_simulate_prints() {
    let (mut runs, mut given, mut refused) = (0, 0, 0);
    for program in files("vpl") {
        let vpl = text(&program);
        for file in events_of(&program) {
            let what = format!("{} < {}", program.display(), file.display());
            let input = text(&file);
            let want = simulate::run(&vpl, &input);
            if !want.ok {
                let said = read(&WasmEngine::new().load(&vpl));
                assert_eq!(said["ok"], false, "{what}: {:?}", want.notes);
                refused += 1;
                continue;
            }
            // The lines of a JSON file are payloads as they are.
            let payloads = if file.extension().is_some_and(|e| e == "evt") {
                common::payloads(&input)
            } else {
                input.lines().map(String::from).collect()
            };
            assert_eq!(payloads.len(), want.events_in, "{what}");
            for in_a_batch in [false, true] {
                let page = run(&vpl, &payloads, in_a_batch);
                assert_eq!(page.emits, want.emits, "{what}, in a batch: {in_a_batch}");
                let sent_to = serde_json::to_value(&want.sent_to).unwrap();
                assert_eq!(Value::Array(page.sent_to), sent_to, "{what}");
                let losses = serde_json::to_value(&want.losses).unwrap();
                assert_eq!(page.losses, losses, "{what}, in a batch: {in_a_batch}");
            }
            runs += 1;
            given += want.emits.len();
        }
    }
    assert!(
        runs > 100 && given > 150,
        "{runs} runs, {given} outputs, {refused} refused"
    );
}

/// The files of `examples` and `tests` whose names end with `extension`.
fn files(extension: &str) -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut dirs = vec![root.join("examples"), root.join("tests")];
    let mut files = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == extension) {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

/// The event file of the same name as `program`, or else the JSON ones beside
/// it, in its folder or in the `data` of that folder.
fn events_of(program: &Path) -> Vec<PathBuf> {
    let own = program.with_extension("evt");
    if own.exists() {
        return vec![own];
    }
    let folder = program.parent().unwrap();
    let mut beside = files("jsonl");
    beside.retain(|file| {
        let its_folder = file.parent().unwrap();
        its_folder == folder || its_folder == folder.join("data")
    });
    beside
}

fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}
