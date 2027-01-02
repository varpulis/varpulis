//! What comes in: a JSON line of an event file is the event a host reads in
//! the same payload, and a text in quotes is the one a program reads there.

use serde_json::json;
use varpulis_core::event_time::{TIME_FIELDS, TIME_UNREADABLE_FIELD};
use varpulis_core::{limits, Value};
use varpulis_engine::{
    event_from_json, CompileOptions, DateTime, Emit, Event, Program, TimeHint, TimerClock, Utc,
};
use varpulis_runtime::event_file::{EventFileParser, StreamingEventReader};

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// The events of a file of these lines.
fn file(lines: &[String]) -> Vec<Event> {
    let events = EventFileParser::parse(&lines.join("\n")).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(events.len(), lines.len());
    events.into_iter().map(|timed| timed.event).collect()
}

fn json_of(emits: &[Emit]) -> Vec<serde_json::Value> {
    emits.iter().map(Emit::to_json).collect()
}

/// A small seeded generator (SplitMix64).
struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    const fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

// ---------------------------------------------------------------------------
// JSON lines
// ---------------------------------------------------------------------------

/// The types a line names, each read by a stream of `PASS_ON`.
const TYPES: [&str; 3] = ["A", "Login", "b_2"];

/// Sends on the events of each type a line can have, as they come.
const PASS_ON: &str = "connector Out = console()\n\n\
                       stream P1 = A\n    .to(Out)\n\
                       stream P2 = Login\n    .to(Out)\n\
                       stream P3 = b_2\n    .to(Out)\n\
                       stream P4 = WinEvent4624\n    .to(Out)\n\
                       stream P5 = SysmonProcessCreate\n    .to(Out)\n";

fn long_integer() -> String {
    "9".repeat(400)
}

/// A number as a payload can write it: of any size, an integer or not.
fn number(rng: &mut Rng) -> String {
    let sign = rng.pick(&["", "-"]);
    match rng.below(7) {
        0 => format!("{sign}{}", rng.below(100)),
        1 => (rng.next() as i64).to_string(),
        2 => format!("{sign}{}", rng.next() | (1 << 63)),
        3 => {
            let more = rng.below(1000);
            format!("{sign}{}{more:03}", rng.next() | (1 << 63))
        }
        4 => format!("{sign}{}.{}", rng.below(1000), rng.below(1000)),
        // An integer past the floats.
        5 if rng.below(4) == 0 => format!("{sign}{}", long_integer()),
        _ => rng
            .pick(&[
                "9223372036854775807",
                "9223372036854775808",
                "-9223372036854775808",
                "-9223372036854775809",
                "18446744073709551616",
                "1e19",
                "-2.5E-7",
                "1.0",
                "-0",
                "-0.0",
                "1e-400",
            ])
            .to_string(),
    }
}

/// A text, in the quotes and with the escapes of JSON.
fn text(rng: &mut Rng) -> String {
    // The escape of a character by its number, for one JSON writes that way.
    let numbered = format!("\"caf{}u00e9\"", '\\');
    rng.pick(&[
        r#""""#,
        r#""ana""#,
        // Numbers and words that stay the texts they are.
        r#""007""#,
        r#""1e5""#,
        r#""-12""#,
        r#""9223372036854775808""#,
        r#""true""#,
        r#""null""#,
        r#""1970-01-01T00:00:09Z""#,
        r#""a, b } ] # c""#,
        r#""say \"99999999999999999999\"""#,
        r#""C:\\temp\\new\\""#,
        r#""a\tb\n""#,
        numbered.as_str(),
    ])
    .to_string()
}

/// A value, `depth` levels of lists and objects at most.
fn value(rng: &mut Rng, depth: usize) -> String {
    match rng.below(if depth == 0 { 6 } else { 8 }) {
        0 => rng.pick(&["true", "false", "null"]).to_string(),
        1..=3 => number(rng),
        4 | 5 => text(rng),
        6 => {
            let items: Vec<String> = (0..rng.below(4)).map(|_| value(rng, depth - 1)).collect();
            format!("[{}]", items.join(", "))
        }
        _ => {
            // `data` and the fields that name a type or a time are fields
            // like the others in there.
            let fields: Vec<String> = (0..rng.below(4))
                .map(|_| {
                    let name = rng.pick(&["event_type", "type", "ts", "timestamp", "data", "x"]);
                    format!("\"{name}\": {}", value(rng, depth - 1))
                })
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
    }
}

/// A value for a time field: in each form one is written in, or in none.
fn time(rng: &mut Rng) -> String {
    let second = rng.below(60);
    match rng.below(8) {
        0..=2 => rng.below(100_000_000).to_string(),
        3 => format!("\"2026-11-29T10:00:{second:02}Z\""),
        4 => format!("\"2026-11-29T10:00:{second:02}.123456789+02:00\""),
        5 => format!("\"2020-10-18 07:50:{second:02}.917\""),
        6 => rng
            .pick(&[
                "1795946401000000000",
                "-9223372036855",
                "\"1000\"",
                "1000.0",
            ])
            .to_string(),
        _ => value(rng, 1),
    }
}

/// A JSON line: any fields in any order, one given twice at times. `n` is
/// the number of the line.
fn line(rng: &mut Rng, n: usize) -> String {
    let mut fields = vec![format!("\"n\": {n}")];
    let quoted = |name: &str| format!("\"{name}\"");
    let type_name = quoted(rng.pick(&TYPES));
    match rng.below(8) {
        0..=2 => fields.push(format!("\"event_type\": {type_name}")),
        3 => {
            let other = value(rng, 3);
            fields.push(format!("\"event_type\": {type_name}"));
            fields.push(format!("\"type\": {other}"));
        }
        4 => {
            let not_a_text = number(rng);
            fields.push(format!("\"event_type\": {not_a_text}"));
            fields.push(format!("\"type\": {type_name}"));
        }
        5 => fields.push(format!("\"type\": {type_name}")),
        6 => fields.push(
            rng.pick(&["\"EventID\": 4624", "\"EventID\": \"4624\""])
                .into(),
        ),
        _ => {
            fields.push(rng.pick(&["\"EventID\": 1", "\"EventID\": \"1\""]).into());
            fields.push("\"Channel\": \"Microsoft-Windows-Sysmon/Operational\"".into());
        }
    }
    for name in TIME_FIELDS {
        if rng.below(5) == 0 {
            fields.push(format!("\"{name}\": {}", time(rng)));
        }
    }
    if rng.below(20) == 0 {
        let mark = rng.pick(&["true", "false", "\"yes\""]);
        fields.push(format!("\"{TIME_UNREADABLE_FIELD}\": {mark}"));
    }
    for _ in 0..rng.below(5) {
        let name = rng.pick(&["v", "w", "data", "c-ip", "a.b", ""]);
        fields.push(format!("\"{name}\": {}", value(rng, 3)));
    }
    for i in (1..fields.len()).rev() {
        fields.swap(i, rng.below(i + 1));
    }
    let comma = rng.pick(&[",", ", ", " ,\t"]);
    format!("{{{}}}", fields.join(comma))
}

/// The type a file gives the event of a line, as the CLI reference says.
fn type_of(fields: &serde_json::Value) -> String {
    let text = |name: &str| fields[name].as_str().map(str::to_string);
    text("event_type")
        .or_else(|| text("type"))
        .or_else(|| text("EventID").or_else(|| Some(fields["EventID"].to_string())))
        .map(|named| match named.as_str() {
            "4624" => "WinEvent4624".to_string(),
            "1" => "SysmonProcessCreate".to_string(),
            _ => named,
        })
        .unwrap()
}

/// Any JSON line is the event a host's program reads: the same type, the
/// same fields in the same order, the same time. One whose fields give no
/// time is at the clock of the file, where a host has the time it arrived.
#[test]
fn a_json_line_is_the_event_a_host_reads() {
    let mut rng = Rng(7);
    let lines: Vec<String> = (0..3000).map(|n| line(&mut rng, n)).collect();
    let mut host = compile(PASS_ON);
    let mut replay = compile(PASS_ON);
    let mut clock = DateTime::<Utc>::UNIX_EPOCH;
    let (mut with_a_time, mut unreadable, mut without) = (0, 0, 0);
    for (line, read) in lines.iter().zip(file(&lines)) {
        // `serde_json` holds no integer that long.
        let fields = line.replace(&long_integer(), "9");
        let fields: serde_json::Value = serde_json::from_str(&fields).unwrap();
        // The type of the binding the payload arrived on.
        let own_type = type_of(&fields);
        let has_time = TIME_FIELDS.iter().any(|f| fields.get(f).is_some())
            || fields[TIME_UNREADABLE_FIELD] == json!(true);

        let sent = event_from_json(&own_type, line.as_bytes()).unwrap();
        // The payload says its type: `read_json` is given none.
        let said = host.read_json(line.as_bytes()).unwrap();
        assert_eq!(said.event_type, sent.event_type, "{line}");
        assert_eq!(
            format!("{:?}", said.data),
            format!("{:?}", sent.data),
            "{line}"
        );
        assert_eq!(said.time_unreadable(), sent.time_unreadable(), "{line}");
        if has_time && sent.time_millis().is_some() {
            assert_eq!(said.timestamp, sent.timestamp, "{line}");
        }
        assert_eq!(read.event_type, sent.event_type, "{line}");
        assert_eq!(&*read.event_type, own_type, "{line}");
        assert_eq!(
            format!("{:?}", read.data),
            format!("{:?}", sent.data),
            "{line}"
        );
        if has_time {
            assert_eq!(read.time_millis(), sent.time_millis(), "{line}");
        }
        if has_time && read.time_millis().is_some() {
            assert_eq!(read.timestamp, sent.timestamp, "{line}");
            clock = read.timestamp;
            with_a_time += 1;
        } else {
            assert_eq!(read.timestamp, clock, "{line}");
            assert_eq!(read.time_unreadable(), has_time, "{line}");
            if has_time {
                unreadable += 1;
            } else {
                without += 1;
            }
        }

        // The same through a program, from the payload and from the file.
        let sent = host.feed_json(&own_type, line.as_bytes()).unwrap();
        let read = replay.feed(read).unwrap();
        assert_eq!((sent.len(), read.len()), (1, 1), "{line}");
        let seen = |emit: &Emit| {
            let event = &emit.event;
            let time = has_time.then(|| event.time_millis());
            format!(
                "{} {} {:?} {time:?}",
                emit.stream, event.event_type, event.data
            )
        };
        assert_eq!(seen(&read[0]), seen(&sent[0]), "{line}");
    }
    // The lines hold each case many times.
    assert!(
        with_a_time > 300 && unreadable > 100 && without > 300,
        "{with_a_time} {unreadable} {without}"
    );
}

/// An event past a limit comes in cut the same way, and counted once, from a
/// payload and from a file; a restore neither forgets nor repeats it.
#[test]
fn a_file_and_a_host_cut_the_same_events_and_count_them() {
    let object = |n: usize| {
        let fields: Vec<String> = (0..n).map(|i| format!("\"k{i}\": {i}")).collect();
        fields.join(", ")
    };
    let list = |n: usize| vec!["1"; n].join(", ");
    let deep = limits::MAX_JSON_DEPTH;
    let lines = [
        r#"{"event_type": "A", "v": 1}"#.to_string(),
        format!(
            r#"{{"event_type": "A", {}, "v": 1}}"#,
            object(limits::MAX_FIELDS_PER_EVENT)
        ),
        format!(
            r#"{{"event_type": "A", "v": [{}]}}"#,
            list(limits::MAX_ARRAY_ELEMENTS + 1)
        ),
        format!(
            r#"{{"event_type": "A", "v": "{}", "w": [{}]}}"#,
            "x".repeat(limits::MAX_STRING_VALUE_BYTES + 1),
            list(limits::MAX_ARRAY_ELEMENTS + 1)
        ),
        format!(
            r#"{{"event_type": "A", "v": {}1{}}}"#,
            "[".repeat(deep),
            "]".repeat(deep)
        ),
    ];
    let source = lines.join("\n");
    let mut reader = StreamingEventReader::new(source.as_bytes());
    let read: Vec<Event> = reader.by_ref().map(Result::unwrap).collect();
    assert_eq!(reader.inputs_cut(), 4);

    let mut program = compile("stream S = A\n    .where(v == 1)\n    .emit(v: v)\n");
    for (line, read) in lines.iter().zip(read) {
        let sent = event_from_json("", line.as_bytes()).unwrap();
        assert!(read.data == sent.data, "{line:.80}");
        program.feed_json("", line.as_bytes()).unwrap();
        assert!(program.feed(read).is_ok());
    }
    assert_eq!(program.losses().inputs_cut, 4);
    let hint = TimeHint::Fallback(DateTime::from_timestamp_millis(1000).unwrap());
    let snapshot = program.snapshot().unwrap();
    program
        .feed_json_with_time("", lines[2].as_bytes(), hint)
        .unwrap();
    assert_eq!(program.losses().inputs_cut, 5);
    program.restore(&snapshot).unwrap();
    assert_eq!(program.losses().inputs_cut, 5);
    // What is refused was not cut.
    assert!(program
        .feed_json("", lines[2].trim_end_matches('}').as_bytes())
        .is_err());
    assert_eq!(program.losses().inputs_cut, 5);
    // A payload read apart from its feeding counts when it is read.
    let event = program.read_json(lines[2].as_bytes()).unwrap();
    assert_eq!(program.losses().inputs_cut, 6);
    program.feed(event).unwrap();
    assert_eq!(program.losses().inputs_cut, 6);
}

/// A payload that names no type is read under the name of its Windows log
/// when the program reads that name and not the event's own.
#[test]
fn a_windows_event_is_read_by_the_name_of_its_log() {
    let line = br#"{"EventID": 5145, "Channel": "security"}"#;
    let came = DateTime::from_timestamp_millis(1000).unwrap();
    for (sources, expected) in [
        (&["WindowsSecurity"][..], "WindowsSecurity"),
        (&["WinEvent5145"], "WinEvent5145"),
        (&["WindowsSecurity", "WinEvent5145"], "WinEvent5145"),
        (&["Login"], "WinEvent5145"),
    ] {
        // Two names of one event: it takes one, and is counted.
        let twice = u64::from(sources.len() == 2);
        let vpl = (sources.iter())
            .map(|source| format!("stream Of{source} = {source}\n    .emit(id: EventID)\n"))
            .collect::<Vec<_>>()
            .concat();
        let mut program = compile(&vpl);
        assert_eq!(program.event_types(), sources);
        let event = program.read_json(line).unwrap();
        assert_eq!(&*event.event_type, expected, "{sources:?}");
        let event = program.read_json_at(None, line, came).unwrap();
        assert_eq!(&*event.event_type, expected, "{sources:?}");
        let typed = br#"{"type": "Login", "EventID": 5145, "Channel": "Security"}"#;
        assert_eq!(&*program.read_json(typed).unwrap().event_type, "Login");
        assert_eq!(
            program.losses().events_by_one_name,
            2 * twice,
            "{sources:?}"
        );
    }
    // An event's own name is read from outside, also where the program makes
    // that type.
    let mut program = compile(
        "event Trigger:\n    v: int\n\
         event WinEvent5145:\n    id: int\n\
         event WindowsSecurity:\n    EventID: int\n\
         stream Named = Trigger\n    .emit as WinEvent5145(id: v)\n\
         stream Share = WinEvent5145\n    .emit(id: id)\n\
         stream Log = WindowsSecurity\n    .emit(id: EventID)\n",
    );
    assert_eq!(program.event_types(), ["Trigger", "WindowsSecurity"]);
    let event = program.read_json(line).unwrap();
    assert_eq!(&*event.event_type, "WinEvent5145");
    // The name of its log is not, where the program makes that type: what reads
    // it reads a stream, or what one emits.
    for vpl in [
        "stream WindowsSecurity = WinEvent4624\n    .emit(user: u)\n\
         stream Logons = WindowsSecurity\n    .emit(who: user)\n",
        "event WinEvent4624:\n    u: str\n\
         event WindowsSecurity:\n    user: str\n\
         stream Named = WinEvent4624\n    .emit as WindowsSecurity(user: u)\n\
         stream Logons = WindowsSecurity\n    .emit(who: user)\n",
    ] {
        let mut program = compile(vpl);
        assert_eq!(program.event_types(), ["WinEvent4624"]);
        let event = program.read_json(line).unwrap();
        assert_eq!(&*event.event_type, "WinEvent5145");
        assert_eq!(program.losses().events_by_one_name, 0);
        let logon = br#"{"EventID": 4624, "Channel": "Security", "u": "ana"}"#;
        let event = program.read_json(logon).unwrap();
        let given = program.feed(event).unwrap();
        let who: Vec<_> = (given.iter())
            .filter(|emit| emit.stream == "Logons")
            .map(|emit| emit.to_json()["who"].clone())
            .collect();
        assert_eq!(who, [json!("ana")], "{given:?}");
    }
}

/// The types a program reads from outside, in the order its streams read
/// them: neither those its streams make nor those of its timers.
#[test]
fn the_types_a_program_reads_from_outside() {
    let program = compile_timers(
        "event Login:\n    ok: bool\n\
         event Logout:\n    v: int\n\
         event Transfer:\n    v: int\n\
         event Gone:\n    v: int\n\
         stream Tick = timer(1s)\n    .emit(at: timestamp)\n\
         stream Fails = Login\n    .where(ok == false)\n\
         stream Named = Logout\n    .emit as Gone(v: v)\n\
         stream Then = Fails as f -> Gone as g -> Login as l\n    .emit(v: g.v)\n\
         stream Both = merge(Transfer, Tick)\n    .emit(v: 1)\n",
    );
    assert_eq!(program.event_types(), ["Login", "Logout", "Transfer"]);
}

/// A payload that says no type is no event for `read_json`, which has none
/// to give it, nor for a file; one that is not JSON is the error
/// `feed_json` gives. Neither feeds anything.
#[test]
fn a_payload_that_says_no_type_is_an_error() {
    let mut program = compile(PASS_ON);
    for payload in [
        r#"{"v": 1}"#,
        r#"{"event_type": 7, "type": null, "v": 1}"#,
        r#"{"EventID": "none", "v": 1}"#,
        "{}",
        r#"[{"event_type": "A"}]"#,
        "7",
        "null",
    ] {
        let error = program.read_json(payload.as_bytes()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "event: Missing event_type field (or a text under 'type', or an 'EventID')",
            "{payload}"
        );
        assert!(EventFileParser::parse(payload).is_err(), "{payload}");
    }
    for payload in ["", "{", r#"{"event_type": "A""#, r#"{"event_type": "A"} 1"#] {
        let error = program.read_json(payload.as_bytes()).unwrap_err();
        let fed = program.feed_json("A", payload.as_bytes()).unwrap_err();
        assert_eq!(error.to_string(), fed.to_string(), "{payload}");
    }
}

/// Two ids that no signed 64-bit integer holds are two ids: a sequence that
/// joins on them takes the event of the same id, not of the one next to it.
#[test]
fn two_ids_past_64_bits_stay_two_ids() {
    let vpl = "stream S = A as a\n    -> B where id == a.id as b\n    .within(1m)\n    \
               .emit(id: b.id, n: b.n)\n";
    for (id, next) in [
        ("9223372036854775808", "9223372036854775809"),
        ("18446744073709551615", "18446744073709551614"),
        ("36893488147419103232", "36893488147419103233"),
    ] {
        let lines = [
            format!(r#"{{"event_type": "A", "ts": 1000, "id": {id}}}"#),
            format!(r#"{{"event_type": "B", "ts": 2000, "id": {next}, "n": 1}}"#),
            format!(r#"{{"event_type": "B", "ts": 3000, "id": {id}, "n": 2}}"#),
            // The digits in a string are the same id.
            format!(r#"{{"event_type": "A", "ts": 4000, "id": "{next}"}}"#),
            format!(r#"{{"event_type": "B", "ts": 5000, "id": {next}, "n": 3}}"#),
        ];
        let (mut host, mut replay) = (compile(vpl), compile(vpl));
        let mut sent = Vec::new();
        for line in &lines {
            sent.extend(host.feed_json("", line.as_bytes()).unwrap());
        }
        let read = replay.feed_batch(file(&lines)).unwrap();
        let ids: Vec<_> = json_of(&sent)
            .iter()
            .map(|e| (e["id"].clone(), e["n"].clone()))
            .collect();
        assert_eq!(ids, [(json!(id), json!(2)), (json!(next), json!(3))]);
        assert_eq!(json_of(&read), json_of(&sent));
    }
}

/// An output that carries a `ts` of its own is read back at its time, which
/// it writes under `timestamp`: by a host, and from a file.
#[test]
fn an_output_is_read_back_at_its_time() {
    let mut program = compile("stream S = A\n    .emit(ts: ts, v: v)\n");
    let emits = program
        .feed_json(
            "A",
            br#"{"@timestamp": "2026-11-29T10:00:05.25Z", "ts": 1000, "v": 1}"#,
        )
        .unwrap();
    let output = String::from_utf8(emits[0].to_payload()).unwrap();
    let time = emits[0].event.timestamp;
    assert_eq!(time.timestamp_millis(), 1_795_946_405_250);
    assert!(output.contains("\"ts\":1000"), "{output}");

    let from_file = file(std::slice::from_ref(&output)).remove(0);
    let from_host = event_from_json("", output.as_bytes()).unwrap();
    for event in [from_file, from_host] {
        assert_eq!(event.timestamp, time, "{output}");
        assert_eq!(&*event.event_type, "S");
        assert_eq!(event.get_int("ts"), Some(1000));
    }
}

// ---------------------------------------------------------------------------
// Quoted values
// ---------------------------------------------------------------------------

/// What a program gives for the literal `text`, or `None` when it refuses it.
fn in_a_program(text: &str) -> Option<String> {
    let vpl = format!("stream S = A\n    .emit(v: {text})\n");
    let emits = Program::compile(&vpl).ok()?.feed(Event::new("A")).unwrap();
    let value = emits[0].event.get("v").unwrap();
    Some(value.as_str().unwrap().to_string())
}

/// What an event file gives for a value written `text`.
fn in_a_file(text: &str) -> Option<String> {
    let event = EventFileParser::parse_line(&format!("A {{ v: {text} }}")).ok()??;
    assert_eq!(event.data.len(), 1, "{text}: {event:?}");
    let Some(Value::Str(value)) = event.get("v") else {
        panic!("{text}: {event:?}");
    };
    Some(value.to_string())
}

/// A text in quotes is what a program reads there, or an error in both.
#[test]
fn a_text_in_quotes_is_read_as_a_program_reads_it() {
    for (written, read) in [
        (r#""""#, Some("")),
        ("''", Some("")),
        (r#""007""#, Some("007")),
        (r#""C:\temp\new.exe""#, Some(r"C:\temp\new.exe")),
        (r"'C:\temp\new.exe'", Some(r"C:\temp\new.exe")),
        (r#""a\\b""#, Some(r"a\\b")),
        (r#""say \"hi\"""#, Some(r#"say \"hi\""#)),
        (r#""C:\dir\\""#, Some(r"C:\dir\\")),
        (r"'C:\dir\'", Some(r"C:\dir\")),
        (r#""C:\dir\""#, None),
        ("'it''s'", Some("it's")),
        ("''''", Some("'")),
        (r"'it\'s'", None),
        ("'it's'", None),
        (r#"'say "hi", then go }'"#, Some(r#"say "hi", then go }"#)),
        (r#""it's {a}, [b]""#, Some("it's {a}, [b]")),
        (r#""a" "b""#, None),
        (
            "\"\u{e9}t\u{e9} \u{1f600}\"",
            Some("\u{e9}t\u{e9} \u{1f600}"),
        ),
    ] {
        assert_eq!(in_a_program(written).as_deref(), read, "{written}");
        assert_eq!(in_a_file(written).as_deref(), read, "{written}");
    }

    // Any quotes, backslashes and brackets between two quotes of a kind.
    let mut rng = Rng(11);
    let mut refused = 0;
    for _ in 0..1000 {
        let quote = rng.pick(&["\"", "'"]);
        let inside: String = (0..rng.below(8))
            .map(|_| {
                rng.pick(&[
                    "\"", "'", "\\", "\\", "a", "n", "1", " ", ",", "{", "}", "[", "]", "(", ")",
                    "\u{e9}", "\\\"", "''",
                ])
            })
            .collect();
        let written = format!("{quote}{inside}{quote}");
        let read = in_a_file(&written);
        assert_eq!(read, in_a_program(&written), "{written}");
        refused += usize::from(read.is_none());
    }
    assert!((100..900).contains(&refused), "{refused}");
}

fn compile_timers(vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(TimerClock::Host);
    Program::compile_with(vpl, &options).unwrap()
}
