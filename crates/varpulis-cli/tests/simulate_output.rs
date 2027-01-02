//! What `varpulis simulate` prints: the results on stdout, one JSON object a
//! line, and what is said of them on stderr. And what it leaves behind:
//! nothing.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::{Command, Output};

use serde_json::{json, Value};

/// A directory of a test's own, where its commands run; removed at its end.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Dir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("varpulis-cli-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, text: impl AsRef<[u8]>) {
        std::fs::write(self.0.join(name), text).unwrap();
    }

    /// Run `varpulis` with `args`, the files named from this directory.
    fn varpulis(&self, args: &[&str]) -> Said {
        let output = Command::new(env!("CARGO_BIN_EXE_varpulis"))
            .args(args)
            .current_dir(&self.0)
            .output()
            .unwrap();
        Said::of(&output)
    }

    /// Run `program` over `events`.
    fn simulate(&self, program: &str, events: impl AsRef<[u8]>) -> Said {
        self.write("p.vpl", program);
        self.write("e.evt", events);
        self.varpulis(&["simulate", "--program", "p.vpl", "--events", "e.evt"])
    }
}

/// What a command said, and whether it ended well.
#[derive(Debug, PartialEq, Eq)]
struct Said {
    ok: bool,
    stdout: String,
    stderr: String,
}

impl Said {
    fn of(output: &Output) -> Self {
        Self {
            ok: output.status.success(),
            stdout: String::from_utf8(output.stdout.clone()).unwrap(),
            stderr: String::from_utf8(output.stderr.clone()).unwrap(),
        }
    }

    /// The results: each line of stdout, a JSON object.
    fn results(&self) -> Vec<Value> {
        assert!(self.ok, "{self:?}");
        self.stdout
            .lines()
            .map(|line| {
                let result: Value =
                    serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}"));
                assert!(result.is_object(), "{line}");
                result
            })
            .collect()
    }

    /// The lines of stderr that give a loss counter: its name and its count.
    fn losses(&self) -> Vec<(&str, u64)> {
        assert!(self.ok, "{self:?}");
        self.stderr
            .lines()
            .filter_map(|line| {
                let (counter, rest) = line.split_once(": ")?;
                if counter.contains(|c: char| !c.is_ascii_lowercase() && c != '_') {
                    return None;
                }
                let (n, words) = rest.split_once(" (")?;
                assert!(words.len() > 5 && words.ends_with(')'), "{line}");
                Some((counter, n.parse().ok()?))
            })
            .collect()
    }
}

/// `.print()`, `.log()` and `.alert()` write on stderr, at any level, and
/// stdout holds the results alone. A second run says the same, byte for byte.
#[test]
fn what_a_program_prints_is_not_among_its_results() {
    let dir = Dir::new("print");
    let program = r#"
event Reading:
    id: int
    v: float

connector Out = console()

stream Seen = Reading
    .print()
    .print("reading", id, v)
    .log(level: "debug", message: "a debug line")
    .log(level: "info", message: "an info line", data: id)
    .log(level: "error", message: "an error line")
    .alert(message: "reading {id} at {v}")
    .emit(id: id, v: v)
    .to(Out)
"#;
    let events = "@1s Reading { id: 1, v: 2.5 }\n{\"type\": \"Reading\", \"id\": 2, \"v\": 3.5}\n";
    let said = dir.simulate(program, events);
    let results = said.results();
    let ids: Vec<&Value> = results.iter().map(|r| &r["id"]).collect();
    assert_eq!(ids, [&json!(1), &json!(2)], "{said:?}");
    for line in [
        "[PRINT] [Seen] Reading: ",
        "[PRINT] \"reading\" 1 2.5",
        "[PRINT] \"reading\" 2 3.5",
        "DEBUG a debug line stream=Seen data=",
        " INFO an info line stream=Seen data=1",
        "ERROR an error line stream=Seen data=",
        " INFO Alert: reading 1 at 2.5 stream=Seen",
        "2 events in, 2 emitted",
    ] {
        let lines = said.stderr.lines().filter(|l| l.starts_with(line));
        assert!(lines.count() > 0, "{line}\n{}", said.stderr);
    }
    assert!(said.losses().is_empty(), "{said:?}");
    assert_eq!(dir.simulate(program, events), said);
}

/// A `.print()` with no argument writes a duration and a date that the event holds, in a
/// list too, as the milliseconds that they are in a result.
#[test]
fn a_print_of_an_event_writes_its_times_in_milliseconds() {
    let program = "stream Timed = Tick\n    \
         .select(ring: 1500us, at: @2026-01-01, both: [5s, @1970-01-01T00:00:02Z])\n    \
         .print()\n    .emit(both: both)\n";
    let said = Dir::new("print-times").simulate(program, "@0s Tick { n: 1 }\n");
    let print = said.stderr.lines().find(|l| l.starts_with("[PRINT] "));
    let numbers: Vec<&str> = print
        .unwrap_or_default()
        .split(|c: char| !c.is_ascii_digit() && c != '.')
        .filter(|number| !number.is_empty())
        .collect();
    assert_eq!(
        numbers,
        ["1.5", "1767225600000", "5000", "2000"],
        "{said:?}"
    );
    assert_eq!(said.results()[0]["both"], json!([5000, 2000]));
}

/// A stream below a join writes a match as its fields: `.print()` and
/// `.log()` of the whole event leave out the times of the sources' events,
/// which the match carries for what reads `Order.timestamp`.
#[test]
fn a_match_below_a_join_is_written_as_its_fields() {
    let dir = Dir::new("match");
    let program = r#"
connector Out = console()

stream Paid = join(Order, Payment)
    .on(Order.id == Payment.id)
    .window(1m)

stream Seen = Paid
    .print()
    .log(message: "logged")
    .alert(message: "paid {Order.id}")
    .print("after", Payment.timestamp - Order.timestamp)
    .to(Out)
"#;
    let said = dir.simulate(program, "@1s Order { id: 7 }\n@3s Payment { id: 7 }\n");
    assert_eq!(
        said.stderr,
        r#"[PRINT] [Seen] Paid: {"Order.id": Int(7), "id": Int(7), "Payment.id": Int(7)}
 INFO logged stream=Seen data={"Order.id": Int(7), "id": Int(7), "Payment.id": Int(7)}
 INFO Alert: paid 7 stream=Seen
[PRINT] "after" 2000
2 events in, 1 emitted
"#
    );
    assert_eq!(
        said.results(),
        [json!({
            "event_type": "Seen",
            "timestamp": "1970-01-01T00:00:03Z",
            "Order.id": 7,
            "Payment.id": 7,
            "id": 7,
        })]
    );
}

/// What a program writes of an event is one line, whatever text the event
/// holds: no event can write a line of its own, one that gives a loss among
/// them.
#[test]
fn an_event_is_printed_on_one_line() {
    let dir = Dir::new("one-line");
    let program = r#"
connector Out = console()

stream S = A
    .print()
    .print(s)
    .print(l)
    .log()
    .log(data: s)
    .log(data: l)
    .alert(message: "{s}")
    .emit(s: s)
    .to(Out)
"#;
    let text = "x\nlate_events: 9 (events dropped for coming too late)\n\r\u{1b}[2K\t\u{85}";
    let written = r"x\nlate_events: 9 (events dropped for coming too late)\n\r\u{1b}[2K\t\u{85}";
    let event = json!({"event_type": "A", "s": text, "l": [text], "ts": 0});
    let said = dir.simulate(program, format!("{event}\n"));
    assert_eq!(said.results()[0]["s"], text);
    assert!(said.losses().is_empty(), "{said:?}");
    let lines: Vec<&str> = said.stderr.lines().collect();
    assert_eq!(lines.len(), 8, "{lines:#?}");
    for line in &lines[..7] {
        assert!(line.contains(written), "{line}");
    }
    let breaks = |c: char| c.is_control() && c != '\n';
    assert!(!said.stderr.contains(breaks), "{:?}", said.stderr);
}

/// A duration and a date are printed as they go out, in milliseconds, and in a text
/// that the program makes as it writes them.
#[test]
fn a_time_is_printed_in_milliseconds() {
    let dir = Dir::new("times");
    let program = r#"
stream S = A
    .print("printed", 90s, @1970-01-02, 1500us, [90s, {"at": @1970-01-02}], to_string(90s))
    .log(data: 90s)
    .emit(d: 90s, held: [@1970-01-02])
"#;
    let event = json!({"event_type": "A"});
    let said = dir.simulate(program, format!("{event}\n"));
    let result = &said.results()[0];
    assert_eq!(result["d"], 90_000);
    assert_eq!(result["held"], json!([86_400_000]));
    let printed = r#""printed" 90000 86400000 1.5 [90000, {at: 86400000}] "90s""#;
    assert!(said.stderr.contains(printed), "{}", said.stderr);
    let logged = said.stderr.lines().any(|line| line.ends_with("90000"));
    assert!(logged, "{}", said.stderr);
}

/// The warning of an event cut to the limits of an input names its type,
/// whatever gives it, on one line.
#[test]
fn the_warning_of_a_cut_names_the_type() {
    let dir = Dir::new("cut");
    let long = vec![1; 10_001];
    let channel = "Microsoft-Windows-Sysmon/Operational";
    for (event, event_type) in [
        (json!({"event_type": "A", "l": long}), r#""A""#),
        (json!({"type": "A", "l": long}), r#""A""#),
        (json!({"type": "A\nB", "l": long}), r#""A\nB""#),
        (
            json!({"EventID": 1, "Channel": channel, "l": long}),
            r#""SysmonProcessCreate""#,
        ),
    ] {
        let said = dir.simulate("stream S = A\n    .emit(n: 1)\n", format!("{event}\n"));
        assert_eq!(said.losses(), [("inputs_cut", 1)], "{}", said.stderr);
        let warning = said.stderr.lines().find(|l| l.contains(" was cut "));
        let warning = warning.unwrap_or_else(|| panic!("{}", said.stderr));
        assert!(warning.contains("a list of more than 10000"), "{warning}");
        let named = format!("event_type={event_type} ");
        assert!(warning.contains(&named), "{warning}");
    }
}

/// Events with no time field are said once, on stderr, and change nothing
/// else. A file whose events have a time gets no such line.
#[test]
fn events_without_a_time_are_said() {
    let dir = Dir::new("no-time");
    let program = "stream S = A\n    .emit(v: v)\n";
    let file = |field: &str| {
        (1..=3).fold(String::new(), |mut file, v| {
            let event = json!({"type": "A", "v": v, field: 0});
            writeln!(file, "{event}").unwrap();
            file
        })
    };
    let said = |said: &Said| {
        let lines = said.stderr.lines();
        lines.filter(|l| l.contains("without a time")).count()
    };
    let without = dir.simulate(program, file("time"));
    assert_eq!(said(&without), 1, "{}", without.stderr);
    let line = "events without a time: 3 of 3 (none of the fields read for one: \
                @timestamp, timestamp, ts, UtcTime, TimeCreated)";
    assert!(without.stderr.contains(line), "{}", without.stderr);
    let with = dir.simulate(program, file("ts"));
    assert_eq!(said(&with), 0, "{}", with.stderr);
    assert_eq!(without.results().len(), 3);
    assert_eq!(without.stdout, with.stdout);
}

/// Each kind of loss a replay can have, on a program that has that one: a
/// line on stderr names its counter, says how many and what it counts. A run
/// that lost nothing says nothing of it.
#[test]
fn what_a_run_lost_is_said() {
    let dir = Dir::new("losses");
    let step = |ms: usize, event: &str| format!("@{ms}ms {event}\n");
    let long_list = vec!["1"; 10_001].join(",");
    let sequence = "stream S = A as a\n    -> B as b\n    .within(1h)\n    .emit(v: b.v)\n";
    // Two runs past the 10,000 a pattern holds. Each waits for a key of its
    // own, so that an event visits none of the others.
    let keyed = sequence.replace("B as b", "B where k == a.k as b");
    let keys: String = (0..10_002)
        .map(|k| step(k, &format!("A {{ k: {k} }}")))
        .collect();
    for (program, events, loss) in [
        ("stream S = A\n    .emit(v: v)\n", "A { v: 1 }\n", None),
        (
            "stream S = A\n    .emit(v: v, w: w)\n",
            "A { v: 1 }\nA { v: 2, w: 3 }\nA { v: 4 }\n",
            Some(("values_left_out", 2)),
        ),
        (
            "connector Bus = nats(url: \"nats://127.0.0.1:9\")\n\n\
             stream S = A\n    .to(Bus, topic: \"alerts.\" + zone)\n",
            "A { v: 1 }\nA { v: 2, zone: \"eu\" }\nA { v: 3 }\n",
            Some(("outputs_without_topic", 2)),
        ),
        (
            "stream S = A\n    .where(w > 1)\n    .emit(v: v)\n",
            "A { v: 1 }\n",
            Some(("filters_without_value", 1)),
        ),
        (
            "fn f(x: int) -> int:\n    if x > 0:\n        return 1\n    return 0\n\n\
             stream S = A\n    .emit(v: f(w))\n",
            "A { v: 1 }\n",
            Some(("statements_without_value", 1)),
        ),
        (
            "fn f(x: int) -> int:\n    return f(x)\n\nstream S = A\n    .emit(v: f(v))\n",
            "A { v: 1 }\n",
            Some(("calls_cut", 1)),
        ),
        (
            "stream S = A\n    .emit(v: v)\n",
            "A { v: 1, ts: soon }\n{\"type\": \"A\", \"v\": 1, \"ts\": 1.5}\n",
            Some(("times_unreadable", 2)),
        ),
        (
            "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
            "@1s A { v: 1 }\n@20s A { v: 1 }\n@2s A { v: 1 }\n",
            Some(("late_events", 1)),
        ),
        (
            sequence,
            "@10s A { v: 1 }\n@5s B { v: 1 }\n",
            Some(("sequence_steps_out_of_order", 1)),
        ),
        (&keyed, &keys, Some(("runs_dropped", 2))),
        // Two events of a key past the 1,000 a join holds of a source.
        (
            "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n    .emit(k: A.k)\n",
            &step(0, "A { k: 1 }").repeat(1_002),
            Some(("join_events_evicted", 2)),
        ),
        // A run holds the B and nineteen Cs that wait for an A.
        (
            "pattern P = A as a and B where k == a.k as b and C where v == a.v as c\n    \
             within 1h\n\nstream S = P\n    .emit(k: a.k)\n",
            &format!("B {{ k: 1 }}\n{}", "C { v: 1 }\n".repeat(21)),
            Some(("and_events_evicted", 2)),
        ),
        (
            "stream Beat = timer(1s)\n    .emit(at: timestamp)\n",
            "@1s A { v: 1 }\n@5s A { v: 1 }\n",
            Some(("timer_periods_skipped", 3)),
        ),
        (
            "stream S = A\n    .emit(v: v)\n",
            &format!("{{\"type\": \"A\", \"v\": 1, \"l\": [{long_list}]}}\nA {{ v: 1 }}\n"),
            Some(("inputs_cut", 1)),
        ),
    ] {
        let said = dir.simulate(program, events);
        let losses: Vec<_> = loss.into_iter().collect();
        assert_eq!(said.losses(), losses, "{program}{}", said.stderr);
        let count = said.stderr.lines().last().unwrap();
        assert!(count.contains(" events in, "), "{}", said.stderr);
    }
}

/// `check` and `simulate` create no file and connect to nothing, whatever the
/// program's connectors are, so one that names a credentials profile gets the
/// verdict of the program without it.
#[test]
fn a_command_leaves_no_file_and_asks_for_no_credentials() {
    let dir = Dir::new("files");
    let program = "connector Alerts = file(path: \"alerts.jsonl\")\n\
                   connector Bus = nats(url: \"nats://127.0.0.1:9\", profile: \"production\")\n\n\
                   stream S = A\n    .emit(v: v)\n    .to(Alerts)\n    .to(Bus, topic: \"s\")\n";
    let said = dir.simulate(program, "A { v: 1 }\n");
    // A line for each `.to()` that takes the result.
    assert_eq!(said.results().len(), 2, "{said:?}");
    let check = dir.varpulis(&["check", "p.vpl"]);
    assert_eq!((check.ok, &*check.stdout), (true, "ok\n"), "{check:?}");
    let mut left: Vec<_> = std::fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort_unstable();
    assert_eq!(left, ["e.evt", "p.vpl"]);
}

/// A line that cannot be read stops the run before its first result, and the
/// error names the file and the line.
#[test]
fn a_line_that_cannot_be_read_is_named() {
    let dir = Dir::new("lines");
    let mut good = String::new();
    for v in 0..5 {
        writeln!(good, "A {{ v: {v} }}").unwrap();
    }
    for line in [
        &b"A { v: 1"[..],
        b"A(1, 2)",
        b"BATCH later",
        b"{\"v\": 1}",
        b"A { v: \xff }",
    ] {
        let events = [good.as_bytes(), line, b"\n"].concat();
        let said = dir.simulate("stream S = A\n    .emit(v: v)\n", events);
        assert_eq!((said.ok, &*said.stdout), (false, ""), "{said:?}");
        assert!(
            said.stderr.starts_with("error: e.evt: Error at line 6: "),
            "{said:?}"
        );
    }
}

/// A file is read as it goes, whatever its size: the program has run over the
/// events before a line that cannot be read. None of its results is printed.
#[test]
fn a_file_is_read_as_the_program_runs() {
    let dir = Dir::new("as-it-goes");
    dir.write("p.vpl", "stream S = A\n    .emit(v: v)\n");
    dir.write("e.evt", "A { v: 1 }\nA { v: 2 }\nA { v: 3\n");
    let said = dir.varpulis(&["simulate", "-p", "p.vpl", "-e", "e.evt", "--verbose"]);
    assert_eq!((said.ok, &*said.stdout), (false, ""), "{said:?}");
    let mut lines = said.stderr.lines().rev();
    let error = lines.next().unwrap();
    assert!(
        error.starts_with("error: e.evt: Error at line 3: "),
        "{said:?}"
    );
    let fed = lines.filter(|line| line.starts_with("-> ")).count();
    assert_eq!(fed, 2, "{said:?}");
}

/// Many results wait for the end of the file in a temporary one, and leave
/// nothing there. Where none can be made the run says so; a run of few results
/// needs none.
#[test]
fn many_results_wait_in_a_temporary_file() {
    let dir = Dir::new("many");
    dir.write("p.vpl", "stream S = A\n    .emit(n: n, text: text)\n");
    let text = "x".repeat(200_000);
    let events = |count: u32| {
        let line = |n| json!({ "type": "A", "timestamp": n, "n": n, "text": text }).to_string();
        (0..count).map(line).collect::<Vec<_>>().join("\n")
    };
    dir.write("few.jsonl", events(2));
    dir.write("many.jsonl", events(100));
    let place = dir.0.join("place");
    std::fs::create_dir(&place).unwrap();
    let run = |events: &str, place: PathBuf| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_varpulis"));
        command.args(["simulate", "-p", "p.vpl", "-e", events]);
        for name in ["TMPDIR", "TMP", "TEMP"] {
            command.env(name, &place);
        }
        Said::of(&command.current_dir(&dir.0).output().unwrap())
    };
    let given = run("many.jsonl", place.clone()).results();
    let whole = given.iter().filter(|r| r["text"] == json!(text)).count();
    let order: Vec<_> = given.iter().filter_map(|r| r["n"].as_u64()).collect();
    assert_eq!((whole, order), (100, (0..100).collect()));
    assert_eq!(std::fs::read_dir(&place).unwrap().count(), 0);
    let nowhere = place.join("none");
    assert_eq!(run("few.jsonl", nowhere.clone()).results().len(), 2);
    let said = run("many.jsonl", nowhere);
    assert_eq!((said.ok, &*said.stdout), (false, ""));
    let error = "error: the results cannot wait in a temporary file: ";
    assert!(said.stderr.contains(error), "{}", said.stderr);
}

/// An event whose time fields hold no time in an accepted form prints with
/// `@time_unreadable: true`, and only such an event. An event that comes in
/// with that field set to `true` has no usable time either.
#[test]
fn the_output_field_marks_only_an_unreadable_time() {
    let dir = Dir::new("mark");
    let said = dir.simulate(
        "connector Out = console()\n\nevent T:\n    x: int\n\n\
         stream S = T .where(x > 10) .to(Out)\n\nstream R = S .emit(x: x, t: timestamp)\n",
        "@1s T { x: 43 }\n{\"type\": \"T\", \"x\": 42, \"timestamp\": \"yesterday\"}\n\
         {\"type\": \"T\", \"x\": 44, \"timestamp\": 2000, \"@time_unreadable\": true}\n",
    );
    let results = said.results();
    // The pass-through's event and R's, for each input.
    let of = |x: i64| -> Vec<&Value> { results.iter().filter(|r| r["x"] == json!(x)).collect() };
    let (mut unreadable, readable) = (of(42), of(43));
    unreadable.extend(of(44));
    assert_eq!((unreadable.len(), readable.len()), (4, 2), "{said:?}");
    for result in unreadable {
        assert_eq!(result["@time_unreadable"], json!(true), "{said:?}");
        assert!(result.get("t").is_none(), "{said:?}");
    }
    assert!(readable.iter().all(|r| r.get("@time_unreadable").is_none()));
    assert!(readable.iter().any(|r| r["t"] == json!(1000)), "{said:?}");
}

/// What `check` warns about, `simulate` says too, on its error stream
/// before the count, once; and `check` gives a refused program's warnings
/// with its errors.
#[test]
fn the_run_and_a_refusal_print_the_warnings() {
    let dir = Dir::new("warn");
    let run = dir.simulate(
        "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n",
        "@1s A { x: 1 }\n",
    );
    assert!(run.ok, "{run:?}");
    assert!(run.stderr.starts_with("1:1: warning[W004]"), "{run:?}");
    let times = run.stderr.matches("has no `.emit()`").count();
    assert_eq!(times, 1, "{run:?}");
    dir.write(
        "r.vpl",
        "stream S = A as a\n    -> all B where k == a.k as b\n    -> C as c\n    \
         .within(10s)\n    .emit(n: nosuchfn(a.k))\n",
    );
    let check = dir.varpulis(&["check", "r.vpl"]);
    assert!(!check.ok, "{check:?}");
    assert!(check.stderr.contains("warning[W003]"), "{check:?}");
    assert!(check.stderr.contains("error[E050]"), "{check:?}");
}

/// `check` and `simulate` refuse a `.forecast()` at its line, in the same
/// words, and nothing runs.
#[test]
fn check_and_simulate_refuse_a_forecast_at_its_line() {
    let dir = Dir::new("forecast");
    let run = dir.simulate(
        "stream S = A as a\n    -> B as b\n    .within(5m)\n    .forecast(confidence: 0.8)\n    \
         .emit(p: forecast_probability)\n",
        "@0s A { x: 1 }\n@1s B { x: 2 }\n",
    );
    let check = dir.varpulis(&["check", "p.vpl"]);
    for (said, before) in [(run, "error: "), (check, "")] {
        assert!(!said.ok && said.stdout.is_empty(), "{said:?}");
        let refused = format!("{before}4:5: error[E090] .forecast() is not available: ");
        assert!(said.stderr.starts_with(&refused), "{said:?}");
        assert_eq!(said.stderr.matches("error[").count(), 1, "{said:?}");
    }
}

/// At the end of the input each stream reads its inputs in time order: a
/// pattern below reads an alert before a batch dated after it, whether the
/// pattern above waits on a filter of the batches or on a window over
/// them. The batch of `east`, inside the 10 seconds after the alert,
/// cancels the wait below: no stale alert comes.
#[test]
fn the_end_of_the_input_reads_each_stream_in_time_order() {
    let types = "event Sale:\n    u: str\n    g: str\n    v: int\n\n\
                 event Ship:\n    u: str\n    g: str\n    v: int\n\n";
    let batch = "stream Batch = Sale\n    .partition_by(g)\n    .window(20s)\n    \
                 .aggregate(g: last(g), n: count())\n    .emit(g: g, n: n)\n\n";
    let below = "pattern Unanswered =\n    Alert as a\n    -> NOT Batch where g == a.g\n    \
                 within 10s\n\nstream Stale = Unanswered\n    .emit(g: a.g)\n";
    let big = "stream Big = Batch\n    .where(n > 0)\n    .emit(g: g, n: n)\n\n";
    let daily = "stream Daily = Batch\n    .partition_by(g)\n    .window(40s)\n    \
                 .aggregate(g: last(g), n: count())\n    .emit(g: g, n: n)\n\n";
    let event =
        |at: u32, ty: &str, g: &str| format!("@{at}s {ty} {{ u: \"u\", g: \"{g}\", v: 0 }}\n");
    let between: String = [
        (0, "Sale", "north"),
        (10, "Ship", "east"),
        (18, "Sale", "east"),
        (27, "Sale", "west"),
    ]
    .iter()
    .map(|(at, ty, g)| event(*at, ty, g))
    .collect();
    let over: String = [
        (0, "Sale", "north"),
        (25, "Sale", "north"),
        (62, "Sale", "x"),
        (70, "Ship", "east"),
        (80, "Sale", "east"),
        (90, "Sale", "west"),
    ]
    .iter()
    .map(|(at, ty, g)| event(*at, ty, g))
    .collect();
    let dir = std::env::temp_dir().join(format!("varpulis-cli-order-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, read, above, events) in [
        ("between", big, "Big", between),
        ("over", daily, "Daily", over),
    ] {
        let alert = format!(
            "pattern Unbatched =\n    Ship as s\n    -> NOT {above} where g == s.g\n    \
             within 25s\n\nstream Alert = Unbatched\n    .emit(g: s.g)\n\n"
        );
        let program = dir.join(format!("{name}.vpl"));
        let input = dir.join(format!("{name}.evt"));
        std::fs::write(&program, format!("{types}{batch}{read}{alert}{below}")).unwrap();
        std::fs::write(&input, events).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_varpulis"))
            .arg("simulate")
            .arg("--program")
            .arg(&program)
            .arg("--events")
            .arg(&input)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let of = |ty: &str| -> Vec<&str> {
            stdout
                .lines()
                .filter(|l| l.contains(&format!("\"event_type\":\"{ty}\"")))
                .collect()
        };
        let alerts = of("Alert");
        assert_eq!(alerts.len(), 1, "{name}\n{stdout}");
        assert!(alerts[0].contains("\"g\":\"east\""), "{name}\n{stdout}");
        assert!(of("Stale").is_empty(), "{name}\n{stdout}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A Windows event that names no type is read under the name of its log when
/// the program reads that name and not the event's own.
#[test]
fn a_windows_event_is_read_by_the_name_of_its_log() {
    let dir = Dir::new("logs");
    let lines = concat!(
        r#"{"ts": 1, "EventID": 5145, "Channel": "security"}"#,
        "\n",
        r#"{"ts": 2, "EventID": "5145", "Channel": "Security"}"#,
        "\n",
        r#"{"ts": 3, "EventID": 5145}"#,
        "\n",
        r#"{"ts": 4, "type": "Other", "EventID": 5145, "Channel": "Security"}"#,
        "\n",
    );
    let read_by = |sources: &[&str]| {
        let program = (sources.iter())
            .map(|source| format!("stream Of{source} = {source}\n    .emit(at: ts)\n"))
            .collect::<Vec<_>>()
            .concat();
        let said = dir.simulate(&program, lines);
        (said.results().iter())
            .map(|r| format!("{}{}", r["event_type"].as_str().unwrap(), r["at"]))
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert_eq!(
        read_by(&["WindowsSecurity"]),
        "OfWindowsSecurity1 OfWindowsSecurity2"
    );
    let all = "OfWinEvent51451 OfWinEvent51452 OfWinEvent51453";
    assert_eq!(read_by(&["WinEvent5145"]), all);
    assert_eq!(read_by(&["WinEvent5145", "WindowsSecurity"]), all);

    // An event takes one name. The two that a stream reads by the other count.
    let both = "stream Share = WinEvent5145\n    .emit(at: ts)\n\
                stream Log = WindowsSecurity\n    .emit(at: ts)\n";
    let said = dir.simulate(both, lines);
    assert_eq!(said.losses(), [("events_by_one_name", 2)], "{said:?}");
    // It is the name that a stream reads, also when one of the program has it.
    let named = "stream WinEvent5145 = Trigger\n    .emit(ts: ts)\n";
    let said = dir.simulate(&format!("{named}{both}"), lines);
    let given: Vec<_> = said
        .results()
        .iter()
        .map(|r| r["event_type"].clone())
        .collect();
    assert_eq!(given, ["Share"; 3], "{said:?}");
    assert_eq!(said.losses(), [("events_by_one_name", 2)], "{said:?}");
    // What reads a stream that is called as a log reads that stream alone.
    let called = "stream WindowsSecurity = WinEvent4624\n    .emit(at: ts)\n\
                  stream Log = WindowsSecurity\n    .emit(at: at)\n";
    let said = dir.simulate(called, lines);
    assert!(said.results().is_empty(), "{said:?}");
    assert!(said.losses().is_empty(), "{said:?}");
}

/// The types a program reads and no event had are said once, at the end, with
/// the types of the file that the program does not read.
#[test]
fn the_types_that_never_came_are_said() {
    let dir = Dir::new("never");
    let sentence = |said: &Said| {
        assert!(said.ok, "{said:?}");
        let lines = said.stderr.lines();
        let found: Vec<_> = lines.filter(|l| l.starts_with("event types")).collect();
        assert!(found.len() < 2, "{said:?}");
        found.concat()
    };
    // A stream that reads another and a timer are no types to be fed.
    let program = "stream Fails = Login\n    .where(ok == false)\n\
                   stream Then = Fails as f -> Logout as o\n    .emit(at: o.ts)\n\
                   stream Tick = timer(1s)\n    .emit(at: timestamp)\n";
    let came = "@1s Login { ok: false }\n@2s Logout { ts: 2 }\n@3s Extra { v: 1 }\n";
    assert_eq!(sentence(&dir.simulate(program, came)), "");
    let without = "@1s Login { ok: false }\n@2s Extra { v: 1 }\n";
    assert_eq!(
        sentence(&dir.simulate(program, without)),
        "event types without an event: Logout (the program reads 2). \
         In the file and not read: Extra (1)"
    );
    // A stream with the name of a type does not make that type one to be fed.
    let derived = "stream Alert = Login\n    .emit(v: 1)\n\
                   stream Next = Alert\n    .emit(v: v)\n";
    assert_eq!(
        sentence(&dir.simulate(derived, "")),
        "event types without an event: Login (the program reads 1)"
    );
    // Nor does a type that a stream makes, or a timer, wherever it is read.
    let made = "event Raw:\n    u: str\n\
                event Login:\n    user: str\n\
                stream Normal = Raw\n    .emit as Login(user: u)\n\
                stream Seen = Login\n    .emit(user: user)\n";
    let raw = "@5s Raw { u: \"ana\" }\n";
    assert_eq!(sentence(&dir.simulate(made, raw)), "");
    let timer = "stream Tick = timer(1s)\n    .emit(k: 1)\n\
                 stream Then = Timer_Tick\n    .emit(k: 2)\n\
                 stream Seen = Login\n    .emit(user: user)\n";
    let login = "@5s Login { user: \"ana\" }\n";
    assert_eq!(sentence(&dir.simulate(timer, login)), "");
    // Past five names, the others are counted; the most frequent comes first.
    let program = (1..=7)
        .map(|i| format!("stream S{i} = R{i}\n    .emit(v: v)\n"))
        .collect::<Vec<_>>()
        .concat();
    let events: String = (1..=6)
        .flat_map(|i| std::iter::repeat_n(format!("U{i} {{ v: 1 }}\n"), i))
        .collect();
    assert_eq!(
        sentence(&dir.simulate(&program, events)),
        "event types without an event: R1, R2, R3, R4, R5 and 2 others (the program reads 7). \
         In the file and not read: U6 (6), U5 (5), U4 (4), U3 (3), U2 (2) and 1 other"
    );
    // Whatever a file writes as a name stays on the line, cut at 200 bytes.
    let long = "é".repeat(150);
    let written = format!(
        "{{\"type\": \"{long}\"}}\n{{\"type\": \"\"}}\n{{\"type\": \"a\\nb\"}}\n{{\"type\": \"{long}!\"}}\n\
         {{\"type\": \"c:\\\\it's cafe\u{301}\"}}\n"
    );
    assert_eq!(
        sentence(&dir.simulate("stream S = R\n    .emit(v: v)\n", written)),
        format!(
            "event types without an event: R (the program reads 1). \
             In the file and not read: {}… (2), \"\" (1), a\\nb (1), c:\\it's cafe\u{301} (1)",
            "é".repeat(100)
        )
    );
}
