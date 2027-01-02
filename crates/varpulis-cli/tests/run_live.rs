//! `varpulis run`: what comes on the standard input gives its alerts as it
//! comes, and what is open when the command stops goes on in the next run.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

/// How long a test waits for what must come: long, for a loaded machine.
const SOON: Duration = Duration::from_mins(1);

/// A sequence over two types, by a field.
const LATERAL: &str = "\
stream Lateral = SmbConnect as c -> ServiceStart where host == c.target as s
    .within(2h)
    .emit(host: s.host, from: c.host)
";
const CONNECT: &str = r#"{"event_type": "SmbConnect", "host": "ws-1", "target": "srv-9"}"#;
const START: &str = r#"{"event_type": "ServiceStart", "host": "srv-9"}"#;

/// What the program emits in `alert`, which has a type and a time as well.
fn emitted(alert: &Value) -> Value {
    let mut fields = alert.as_object().unwrap().clone();
    assert!(fields.remove("event_type").is_some(), "{alert}");
    assert!(fields.remove("timestamp").is_some(), "{alert}");
    fields.into()
}

/// A directory of a test's own, removed at its end.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Dir {
    /// One that holds `program` as `p.vpl`.
    fn new(name: &str, program: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("varpulis-run-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dir = Self(dir);
        dir.write("p.vpl", program);
        dir
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.0.join(name), text).unwrap();
    }

    fn read(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.0.join(name)).unwrap()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_varpulis"));
        command.args(args).current_dir(&self.0);
        command
    }

    /// `varpulis run -p p.vpl` with `args` after it, its input open.
    fn run(&self, args: &[&str]) -> Live {
        let mut child = self
            .command(&["run", "-p", "p.vpl"])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (sender, alerts) = channel();
        let out = BufReader::new(child.stdout.take().unwrap());
        std::thread::spawn(move || {
            for line in out.lines() {
                let _ = sender.send(serde_json::from_str(&line.unwrap()).unwrap());
            }
        });
        let mut said = child.stderr.take().unwrap();
        let said = std::thread::spawn(move || {
            let mut text = String::new();
            said.read_to_string(&mut text).unwrap();
            text
        });
        Live {
            input: child.stdin.take(),
            child,
            alerts,
            said: Some(said),
        }
    }
}

/// A command at work.
struct Live {
    child: Child,
    input: Option<ChildStdin>,
    alerts: Receiver<Value>,
    said: Option<JoinHandle<String>>,
}

impl Drop for Live {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Live {
    fn send(&mut self, line: &str) {
        let input = self.input.as_mut().unwrap();
        input.write_all(line.as_bytes()).unwrap();
        input.write_all(b"\n").unwrap();
        input.flush().unwrap();
    }

    /// The next alert, while the input is open.
    fn alert(&self) -> Value {
        self.alerts.recv_timeout(SOON).unwrap()
    }

    /// The input ends: the alerts not read yet, and what is said on stderr of
    /// a command that ends well.
    fn end(mut self) -> (Vec<Value>, String) {
        drop(self.input.take());
        self.ended()
    }

    fn ended(mut self) -> (Vec<Value>, String) {
        let (ok, alerts, said) = self.outcome();
        assert!(ok, "{said}");
        (alerts, said)
    }

    fn outcome(&mut self) -> (bool, Vec<Value>, String) {
        let status = self.child.wait().unwrap();
        let said = self.said.take().unwrap().join().unwrap();
        (status.success(), self.alerts.iter().collect(), said)
    }

    #[cfg(unix)]
    fn signal(&self, sent: &str) {
        signal(&self.child, sent);
    }
}

#[cfg(unix)]
fn signal(child: &Child, signal: &str) {
    let pid = child.id().to_string();
    let sent = Command::new("kill").args([signal, &pid]).status().unwrap();
    assert!(sent.success());
}

/// Wait until `done`, which must come.
#[cfg(unix)]
fn until(done: impl Fn() -> bool) {
    let began = Instant::now();
    while !done() {
        assert!(began.elapsed() < SOON, "it does not come");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn an_alert_comes_while_the_input_goes_on() {
    let dir = Dir::new("alert", LATERAL);
    let mut live = dir.run(&[]);
    live.send(CONNECT);
    live.send(START);
    let alert = live.alert();
    assert_eq!(emitted(&alert), json!({"host": "srv-9", "from": "ws-1"}));
    live.send(CONNECT);
    live.send(START);
    assert_eq!(live.alert()["host"], "srv-9");
    let (rest, said) = live.end();
    assert_eq!(rest, [Value::Null; 0]);
    assert!(said.contains("4 events in, 2 emitted"), "{said}");
}

/// Nobody sends anything after the order: its payment is late all the same.
#[test]
fn an_absence_is_raised_while_nothing_comes() {
    let dir = Dir::new(
        "absence",
        "pattern Unpaid = Order as o -> NOT Payment where order == o.id within 1s\n\
         stream Late = Unpaid\n    .emit(id: o.id)\n",
    );
    let mut live = dir.run(&["--idle", "1"]);
    let began = Instant::now();
    live.send(r#"{"event_type": "Order", "id": 7}"#);
    assert_eq!(emitted(&live.alert()), json!({"id": 7}));
    assert!(
        began.elapsed() >= Duration::from_secs(2),
        "its second and the grace"
    );
    live.end();
}

#[test]
fn a_timer_goes_by_the_clock_of_the_machine() {
    let dir = Dir::new(
        "timer",
        "stream Beat = timer(300ms)\n    .emit(alive: true)\n",
    );
    let live = dir.run(&[]);
    let began = Instant::now();
    for _ in 0..3 {
        assert_eq!(emitted(&live.alert()), json!({"alive": true}));
    }
    assert!(began.elapsed() >= Duration::from_millis(500));
    live.end();
}

#[test]
fn what_is_open_goes_on_in_the_next_run() {
    let dir = Dir::new("state", LATERAL);
    let run = |line: &str| {
        let mut live = dir.run(&["--state", "s"]);
        live.send(line);
        live.end().0.iter().map(emitted).collect::<Vec<_>>()
    };
    assert_eq!(run(CONNECT), [Value::Null; 0]);
    assert_eq!(run(START), [json!({"host": "srv-9", "from": "ws-1"})]);
    assert_eq!(run(START), [Value::Null; 0], "it is given once");
}

/// Asked to stop with its input open, the command writes its state and ends
/// well. Killed, it goes on from the state it wrote last.
#[cfg(unix)]
#[test]
fn a_command_that_is_stopped_or_killed_goes_on() {
    use std::os::unix::fs::PermissionsExt;

    for signal in ["-TERM", "-INT", "-KILL"] {
        let dir = Dir::new(&format!("stop{signal}"), LATERAL);
        let mut live = dir.run(&["--state", "s", "--save-every", "0"]);
        until(|| dir.0.join("s").exists());
        let empty = dir.read("s");
        live.send(CONNECT);
        until(|| dir.read("s") != empty);
        let mode = std::fs::metadata(dir.0.join("s"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "a state holds events");
        live.signal(signal);
        let (ok, alerts, said) = live.outcome();
        assert_eq!(ok, signal != "-KILL", "{signal}: {said}");
        assert_eq!(alerts, [Value::Null; 0], "{signal}");

        let mut live = dir.run(&["--state", "s"]);
        live.send(START);
        assert_eq!(live.alert()["from"], "ws-1", "{signal}");
        live.end();
    }
}

/// The state is written on a stop, however long it may go unwritten.
#[cfg(unix)]
#[test]
fn a_stop_writes_what_has_not_been_written() {
    let dir = Dir::new("last", LATERAL);
    let mut live = dir.run(&["--state", "s", "--save-every", "100000"]);
    live.send(CONNECT);
    live.send(r#"{"event_type": "SmbConnect", "host": "ws-2", "target": "srv-1"}"#);
    live.send(r#"{"event_type": "ServiceStart", "host": "srv-1"}"#);
    assert_eq!(live.alert()["from"], "ws-2", "all three are read");
    live.signal("-TERM");
    live.ended();
    let mut live = dir.run(&["--state", "s"]);
    live.send(START);
    assert_eq!(live.alert()["from"], "ws-1");
    live.end();
}

#[test]
fn a_state_that_does_not_fit_is_refused_and_kept() {
    let dir = Dir::new("refused", LATERAL);
    let mut live = dir.run(&["--state", "s"]);
    live.send(CONNECT);
    live.end();
    let state = dir.read("s");
    let refused = |what: &str| {
        let output = dir
            .command(&["run", "-p", "p.vpl", "--state", "s"])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let said = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success(), "{what}: {said}");
        assert!(said.contains("error: s: "), "{what}: {said}");
        said
    };
    // Another first step: the sequence that is open has no place.
    dir.write("p.vpl", &LATERAL.replace("SmbConnect", "RdpConnect"));
    let said = refused("another program");
    assert!(
        said.contains("Without the file it starts from nothing"),
        "{said}"
    );
    assert_eq!(dir.read("s"), state);
    // A file that is no state.
    dir.write("p.vpl", LATERAL);
    dir.write("s", "a file of somebody's");
    refused("no state");
    assert_eq!(dir.read("s"), b"a file of somebody's");
}

#[test]
fn two_commands_do_not_keep_one_state() {
    let dir = Dir::new("two", LATERAL);
    let mut first = dir.run(&["--state", "s"]);
    first.send(CONNECT);
    first.send(START);
    first.alert();
    let mut second = dir.run(&["--state", "s"]);
    let (ok, _, said) = second.outcome();
    assert!(!ok && said.contains("another `varpulis run`"), "{said}");
    first.end();
    dir.run(&["--state", "s"]).end();
}

/// A line that holds no event is left out and said, with its number. The next
/// one is read.
#[test]
fn a_line_that_holds_no_event_is_left_out() {
    let dir = Dir::new("lines", LATERAL);
    let mut live = dir.run(&[]);
    live.send(&format!("\u{feff}{CONNECT}"));
    live.send("");
    live.send("not an event");
    live.send(r#"{"host": "srv-9"}"#);
    live.send(&format!("{{\"event_type\": \"{}\"}}", "x".repeat(9 << 20)));
    live.send(START);
    assert_eq!(live.alert()["from"], "ws-1");
    let (_, said) = live.end();
    assert!(said.contains("line 3 is left out: "), "{said}");
    assert!(
        said.contains("line 4 is left out: Missing event_type"),
        "{said}"
    );
    assert!(said.contains("lines_left_out: 3 ("), "{said}");
    assert!(said.contains("2 events in, 1 emitted"), "{said}");
}

#[test]
fn a_line_that_names_no_type_takes_the_one_given() {
    let dir = Dir::new("type", LATERAL);
    let mut live = dir.run(&["--event-type", "ServiceStart"]);
    live.send(CONNECT);
    live.send(r#"{"host": "srv-9"}"#);
    assert_eq!(live.alert()["from"], "ws-1");
    live.end();
}

/// A Windows event is read by the name of its log, and at the end the types
/// that no event of the run had are said.
#[test]
fn a_windows_event_and_a_type_that_never_came() {
    let dir = Dir::new(
        "logs",
        "stream Share = WindowsSecurity\n    .emit(id: EventID)\n\
         stream Boot = WindowsSystem\n    .emit(id: EventID)\n",
    );
    let mut live = dir.run(&[]);
    live.send(r#"{"EventID": 5145, "Channel": "security"}"#);
    live.send(r#"{"EventID": 1, "Channel": "Application"}"#);
    assert_eq!(live.alert()["id"], 5145);
    let (_, said) = live.end();
    let line = "event types without an event: WindowsSystem (the program reads 2). \
                In the input and not read: WinEvent1 (1)";
    assert!(said.contains(line), "{said}");
}

/// Without a file for the state, the end of the input is that of the program:
/// the run gives what `simulate` gives over the same events.
#[test]
fn an_input_that_ends_gives_what_a_file_gives() {
    use std::fmt::Write as _;

    let dir = Dir::new(
        "file",
        "stream PerHost = Login\n    .partition_by(host)\n    .window(1m)\n    \
         .aggregate(host: last(host), n: count())\n    .emit(host: host, n: n)\n",
    );
    let mut events = String::new();
    for i in 0..200 {
        let at = 1_764_583_200_000i64 + i * 7_000;
        writeln!(
            events,
            r#"{{"event_type": "Login", "timestamp": {at}, "host": "h{}"}}"#,
            i % 3
        )
        .unwrap();
    }
    // The last line ends without a line end.
    let events = events.trim_end();
    dir.write("e.jsonl", events);
    let output = dir
        .command(&["simulate", "-p", "p.vpl", "-e", "e.jsonl"])
        .output()
        .unwrap();
    let expected: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(expected.len() > 60, "{}", expected.len());
    let mut live = dir.run(&[]);
    live.input
        .as_mut()
        .unwrap()
        .write_all(events.as_bytes())
        .unwrap();
    let (alerts, said) = live.end();
    assert_eq!(alerts, expected);
    assert!(said.contains("200 events in"), "{said}");
}

/// The command with `args`, its three streams in the hands of the test, and
/// killed at the end of it.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Running {
    fn start(dir: &Dir, args: &[&str], input: Stdio) -> Self {
        let child = dir
            .command(&["run", "-p", "p.vpl"])
            .args(args)
            .stdin(input)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self(child)
    }

    /// Wait for the command to end, for no longer than `limit`.
    fn ends_within(&mut self, limit: Duration) -> std::process::ExitStatus {
        let began = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(began.elapsed() < limit, "it goes on");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn said(&mut self) -> String {
        let mut said = String::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut said)
            .unwrap();
        said
    }
}

/// The alerts that come from the run that goes on from the state `s`, for
/// these lines.
fn next_run(dir: &Dir, lines: &[&str]) -> Vec<Value> {
    let mut live = dir.run(&["--state", "s"]);
    for line in lines {
        live.send(line);
    }
    live.end().0.iter().map(emitted).collect()
}

/// A `ServiceStart` on `host`, and an `SmbConnect` from `from` to `target`.
fn start_on(host: &str) -> String {
    format!(r#"{{"event_type": "ServiceStart", "host": "{host}"}}"#)
}

fn connect(from: &str, target: &str) -> String {
    format!(r#"{{"event_type": "SmbConnect", "host": "{from}", "target": "{target}"}}"#)
}

/// Whoever reads the alerts is gone: the command says so and stops. Its state
/// is written: what was open goes on.
#[test]
fn a_command_whose_reader_leaves_keeps_what_is_open() {
    let dir = Dir::new("gone", LATERAL);
    let mut command = Running::start(
        &dir,
        &["--state", "s", "--save-every", "100000"],
        Stdio::piped(),
    );
    let mut input = command.0.stdin.take().unwrap();
    writeln!(input, "{CONNECT}").unwrap();
    writeln!(input, "{}", connect("ws-2", "srv-1")).unwrap();
    writeln!(input, "{}", start_on("srv-1")).unwrap();
    let mut out = BufReader::new(command.0.stdout.take().unwrap());
    let mut first = String::new();
    out.read_line(&mut first).unwrap();
    assert!(first.contains("ws-2"), "{first}");
    drop(out);
    writeln!(input, "{}", connect("ws-3", "srv-2")).unwrap();
    writeln!(input, "{}", start_on("srv-2")).unwrap();
    // The source goes on: the command ends all the same.
    let source = std::thread::spawn(move || {
        let began = Instant::now();
        while began.elapsed() < SOON && writeln!(input, "{}", start_on("srv-0")).is_ok() {
            std::thread::sleep(Duration::from_millis(50));
        }
    });
    let status = command.ends_within(Duration::from_secs(20));
    source.join().unwrap();
    let said = command.said();
    assert!(
        !status.success() && said.contains("standard output"),
        "{said}"
    );
    assert_eq!(
        next_run(&dir, &[START]),
        [json!({"host": "srv-9", "from": "ws-1"})]
    );
}

/// A signal that comes while the command stops by itself, its reader gone, does
/// not end it before its state is written.
#[cfg(unix)]
#[test]
fn a_signal_once_the_reader_has_gone_loses_no_state() {
    for after in [50, 100, 150, 200, 250, 300, 350] {
        let dir = Dir::new(&format!("late-{after}"), LATERAL);
        let mut command = Running::start(
            &dir,
            &["--state", "s", "--save-every", "100000"],
            Stdio::piped(),
        );
        let mut input = command.0.stdin.take().unwrap();
        writeln!(input, "{}", connect("ws-2", "srv-1")).unwrap();
        writeln!(input, "{}", start_on("srv-1")).unwrap();
        let mut out = BufReader::new(command.0.stdout.take().unwrap());
        out.read_line(&mut String::new()).unwrap();
        drop(out);
        writeln!(input, "{CONNECT}").unwrap();
        writeln!(input, "{}", connect("ws-3", "srv-2")).unwrap();
        writeln!(input, "{}", start_on("srv-2")).unwrap();
        std::thread::sleep(Duration::from_millis(after));
        signal(&command.0, "-TERM");
        let status = command.ends_within(Duration::from_secs(20));
        assert_eq!(status.code(), Some(1), "after {after} ms");
        assert_eq!(
            next_run(&dir, &[START]),
            [json!({"host": "srv-9", "from": "ws-1"})],
            "after {after} ms"
        );
    }
}

/// A reader that takes nothing does not hold a stop: the command ends, says
/// that the last results were not read, and writes its state.
#[cfg(unix)]
#[test]
fn a_reader_that_takes_nothing_does_not_hold_a_stop() {
    let dir = Dir::new(
        "full",
        &format!("{LATERAL}\nstream Echo = Noise\n    .emit(text: text)\n"),
    );
    let mut command = Running::start(
        &dir,
        &["--state", "s", "--save-every", "100000"],
        Stdio::piped(),
    );
    let mut input = command.0.stdin.take().unwrap();
    // More results than a pipe holds.
    let writer = std::thread::spawn(move || {
        writeln!(input, "{CONNECT}").unwrap();
        let text = "x".repeat(1000);
        for _ in 0..200 {
            writeln!(input, r#"{{"event_type": "Noise", "text": "{text}"}}"#).unwrap();
        }
        input
    });
    until(|| dir.0.join("s").exists());
    std::thread::sleep(Duration::from_secs(1));
    signal(&command.0, "-TERM");
    let status = command.ends_within(Duration::from_secs(8));
    let said = command.said();
    assert_eq!(status.code(), Some(1), "{said}");
    assert!(
        said.contains("standard output: nobody read the last results"),
        "{said}"
    );
    drop(writer.join().unwrap());
    assert_eq!(
        next_run(&dir, &[START]),
        [json!({"host": "srv-9", "from": "ws-1"})]
    );
}

/// A result still to be printed is in no state: the command that is killed
/// while its reader takes nothing gives it again.
#[test]
fn a_state_forgets_no_result_still_to_be_printed() {
    let dir = Dir::new(
        "pending",
        &format!("{LATERAL}\nstream Echo = Noise\n    .emit(a: text, b: text, c: text)\n"),
    );
    let mut live = dir.run(&["--state", "s"]);
    live.send(CONNECT);
    live.end();
    // One block of the input, whose results are more than a pipe holds.
    let text = "x".repeat(1000);
    let noise = format!("{{\"event_type\": \"Noise\", \"text\": \"{text}\"}}\n");
    dir.write("e.jsonl", &format!("{}{START}\n", noise.repeat(50)));
    let file = std::fs::File::open(dir.0.join("e.jsonl")).unwrap();
    let command = Running::start(&dir, &["--state", "s", "--save-every", "0"], file.into());
    std::thread::sleep(Duration::from_secs(2));
    drop(command);
    assert_eq!(
        next_run(&dir, &[START]),
        [json!({"host": "srv-9", "from": "ws-1"})]
    );
}

/// A stop takes what was read of the input: the events said to be in are the
/// lines before the place the command read to.
#[cfg(unix)]
#[test]
fn a_stop_takes_what_was_read() {
    use std::fmt::Write as _;
    use std::io::Seek as _;

    let dir = Dir::new("taken", "stream Seen = Tick\n    .emit(n: n)\n");
    let mut events = String::new();
    for n in 0.. {
        let pad = "x".repeat(60);
        writeln!(
            events,
            r#"{{"event_type": "Tick", "n": {n}, "pad": "{pad}"}}"#
        )
        .unwrap();
        if events.len() > 5 << 20 {
            break;
        }
    }
    dir.write("e.jsonl", &events);
    let mut file = std::fs::File::open(dir.0.join("e.jsonl")).unwrap();
    // The command and the test have one place in the file.
    let mut command = Running::start(&dir, &[], Stdio::from(file.try_clone().unwrap()));
    // Nobody reads its results yet: it reads ahead of the program, then waits.
    let began = Instant::now();
    let (mut at, mut still) = (0, 0);
    while still < 25 {
        assert!(began.elapsed() < SOON, "it does not wait");
        std::thread::sleep(Duration::from_millis(20));
        let now = file.stream_position().unwrap();
        still = if now == at && now > 0 { still + 1 } else { 0 };
        at = now;
    }
    let sent = Command::new("kill")
        .args(["-TERM", &command.0.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let mut out = command.0.stdout.take().unwrap();
    let out = std::thread::spawn(move || {
        let mut text = String::new();
        out.read_to_string(&mut text).unwrap();
        text
    });
    let said = command.said();
    assert!(command.ends_within(SOON).success(), "{said}");
    let at = usize::try_from(file.stream_position().unwrap()).unwrap();
    assert!(at < events.len(), "it stops midway: {at}");
    let whole = events[..at].matches('\n').count();
    assert!(
        said.contains(&format!("{whole} events in")),
        "{whole}: {said}"
    );
    assert_eq!(out.join().unwrap().lines().count(), whole);
}

/// Lines that hold no event, however often they come, tell no time: an absence
/// is raised while they do.
#[test]
fn lines_that_hold_no_event_do_not_hold_the_time() {
    let dir = Dir::new(
        "blank",
        "pattern Unpaid = Order as o -> NOT Payment where order == o.id within 1s\n\
         stream Late = Unpaid\n    .emit(id: o.id)\n",
    );
    let mut live = dir.run(&["--idle", "1"]);
    let began = Instant::now();
    live.send(r#"{"event_type": "Order", "id": 7}"#);
    let alert = loop {
        live.send("");
        live.send("not an event");
        if let Ok(alert) = live.alerts.recv_timeout(Duration::from_millis(50)) {
            break alert;
        }
        assert!(
            began.elapsed() < Duration::from_secs(15),
            "it does not come"
        );
    };
    assert_eq!(emitted(&alert), json!({"id": 7}));
    live.end();
}

/// Stderr that is closed stops nothing: the command reads on and writes its
/// state.
#[test]
fn a_stderr_that_is_closed_stops_nothing() {
    let dir = Dir::new(
        "stderr",
        &format!("{LATERAL}\nstream Said = SmbConnect\n    .emit(host: host, none: absent)\n    .print()\n"),
    );
    let mut command = Running::start(&dir, &["--state", "s"], Stdio::piped());
    drop(command.0.stderr.take());
    let mut input = command.0.stdin.take().unwrap();
    writeln!(input, "not an event").unwrap();
    writeln!(input, "{CONNECT}").unwrap();
    drop(input);
    assert!(command.ends_within(SOON).success());
    assert_eq!(
        next_run(&dir, &[START]),
        [json!({"host": "srv-9", "from": "ws-1"})]
    );
}

/// A state named through a link is that of the file: the link stays one, and a
/// second command through the file is refused.
#[cfg(unix)]
#[test]
fn a_state_named_through_a_link_is_that_of_the_file() {
    let dir = Dir::new("link", LATERAL);
    std::fs::create_dir(dir.0.join("kept")).unwrap();
    let mut live = dir.run(&["--state", "kept/s"]);
    live.send(CONNECT);
    live.end();
    std::os::unix::fs::symlink("kept/s", dir.0.join("s")).unwrap();

    let mut first = dir.run(&["--state", "s"]);
    first.send(&connect("ws-2", "srv-1"));
    first.send(&start_on("srv-1"));
    first.alert();
    let mut second = dir.run(&["--state", "kept/s"]);
    drop(second.input.take());
    let (ok, _, said) = second.outcome();
    assert!(!ok && said.contains("another `varpulis run`"), "{said}");
    first.end();
    let link = std::fs::symlink_metadata(dir.0.join("s")).unwrap();
    assert!(link.file_type().is_symlink());
    let mut live = dir.run(&["--state", "kept/s"]);
    live.send(START);
    assert_eq!(live.alert()["from"], "ws-1");
    live.end();

    // So is one to a file that is not there yet.
    std::os::unix::fs::symlink("kept/later", dir.0.join("later")).unwrap();
    std::os::unix::fs::symlink("later", dir.0.join("to-later")).unwrap();
    let mut live = dir.run(&["--state", "to-later"]);
    live.send(CONNECT);
    live.end();
    for link in ["later", "to-later"] {
        let link = std::fs::symlink_metadata(dir.0.join(link)).unwrap();
        assert!(link.file_type().is_symlink());
    }
    let mut live = dir.run(&["--state", "kept/later"]);
    live.send(START);
    assert_eq!(live.alert()["from"], "ws-1");
    live.end();
}

/// A line of 8 MiB is read; one of a byte more is left out.
#[test]
fn a_line_of_more_than_8_mib_is_left_out() {
    let dir = Dir::new("long", LATERAL);
    let line = |target: &str, length: usize| {
        let head = format!(
            r#"{{"event_type": "SmbConnect", "host": "ws-{target}", "target": "{target}", "pad": ""#
        );
        let pad = "x".repeat(length - head.len() - 2);
        format!("{head}{pad}\"}}")
    };
    let mut live = dir.run(&[]);
    for (target, length) in [("a", 8 << 20), ("b", (8 << 20) + 1)] {
        let line = line(target, length);
        assert_eq!(line.len(), length);
        live.send(&line);
    }
    live.send(&start_on("b"));
    live.send(&start_on("a"));
    assert_eq!(live.alert()["from"], "ws-a");
    let (rest, said) = live.end();
    assert_eq!(rest, [Value::Null; 0]);
    assert!(
        said.contains("line 2 is left out: it is longer than 8 MiB"),
        "{said}"
    );
    assert!(said.contains("lines_left_out: 1 ("), "{said}");
}
