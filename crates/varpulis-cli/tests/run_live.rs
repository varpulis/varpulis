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
    fn signal(&self, signal: &str) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status().unwrap();
        assert!(sent.success());
    }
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

/// Whoever reads the alerts is gone: the command says so and stops, and its
/// state is that of before the alert that nobody read.
#[test]
fn a_command_that_nobody_reads_stops() {
    let dir = Dir::new("gone", LATERAL);
    let mut first = dir.run(&["--state", "s"]);
    first.send(CONNECT);
    first.end();
    let mut child = dir
        .command(&["run", "-p", "p.vpl", "--state", "s"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let mut input = child.stdin.take().unwrap();
    writeln!(input, "{START}").unwrap();
    let output = child.wait_with_output().unwrap();
    drop(input);
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(
        !output.status.success() && said.contains("standard output"),
        "{said}"
    );
    let mut again = dir.run(&["--state", "s"]);
    again.send(START);
    assert_eq!(again.alert()["from"], "ws-1", "it is given to who reads");
    again.end();
}
