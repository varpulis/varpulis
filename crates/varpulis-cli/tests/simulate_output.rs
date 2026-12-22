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

/// Each kind of loss a replay can have, on a program that has that one: a
/// line on stderr names its counter, says how many and what it counts. A run
/// that lost nothing says nothing of it.
#[test]
fn what_a_run_lost_is_said() {
    let dir = Dir::new("losses");
    let step = |ms: usize, event: &str| format!("@{ms}ms {event}\n");
    let long_list = vec!["1"; 10_001].join(",");
    let many: String = (0..10_002).map(|ms| step(ms, "A { v: 1 }")).collect();
    let sequence = "stream S = A as a\n    -> B as b\n    .within(1h)\n    .emit(v: b.v)\n";
    for (program, events, loss) in [
        ("stream S = A\n    .emit(v: v)\n", "A { v: 1 }\n", None),
        (
            "stream S = A\n    .emit(v: v, w: w)\n",
            "A { v: 1 }\nA { v: 2, w: 3 }\nA { v: 4 }\n",
            Some(("values_left_out", 2)),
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
        (sequence, many.as_str(), Some(("runs_dropped", 2))),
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
    assert_eq!(said.results().len(), 1, "{said:?}");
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
