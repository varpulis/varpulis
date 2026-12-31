//! What the tables of `calls_without_value.rs` and `names_without_value.rs`
//! check of a program: refused, with its message, or the value it gives.
#![allow(dead_code)]

pub mod steps;

use serde_json::Value;
use varpulis_engine::{Emit, LossCounters, Program};

/// Events of a second each, `(type, fields)`.
pub type Events<'a> = &'a [(&'a str, &'a str)];

/// One event of each type a sequence of the tables takes, two of `B`.
pub const EVENTS: Events<'_> = &[
    (
        "A",
        r#""k": "a", "v": 5.0, "w": 2.0, "xs": [1, 2, 3], "s": "abc""#,
    ),
    ("B", r#""k": "a", "v": 7.0, "xs": [4, 5]"#),
    ("B", r#""k": "a", "v": 9.0, "xs": [6]"#),
    ("C", r#""k": "a", "v": 1.0, "ys": [1, 1]"#),
    ("D", r#""k": "a", "v": 1.0"#),
];

/// The error of a program that does not load, as `line:column: error[code]
/// message` and `hint: ...`.
pub fn refused(program: &str) -> String {
    match Program::compile(program) {
        Ok(_) => panic!("loaded:\n{program}"),
        Err(e) => e.to_string(),
    }
}

/// What `program` gives for `events`, then at the end of the input, and what
/// it lost.
pub fn emitted(program: &str, events: Events<'_>) -> (Vec<Emit>, LossCounters) {
    let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let mut emits = Vec::new();
    for (second, (event_type, fields)) in events.iter().enumerate() {
        let json = format!(r#"{{"@timestamp": "2026-12-22T10:00:0{second}Z", {fields}}}"#);
        emits.extend(loaded.feed_json(event_type, json.as_bytes()).unwrap());
    }
    emits.extend(loaded.end_of_input().unwrap());
    (emits, loaded.losses())
}

/// What the stream `S` of `program` gives for `events`, then at the end of
/// the input, and what the program lost.
pub fn given(program: &str, events: Events<'_>) -> (Vec<Emit>, LossCounters) {
    let (mut emits, losses) = emitted(program, events);
    emits.retain(|emit| emit.stream == "S");
    (emits, losses)
}

/// The fields of each result the stream `S` of `program` gives for `events`,
/// then at the end of the input.
pub fn results(program: &str, events: Events<'_>) -> Vec<Value> {
    let fields = |emit: &Emit| {
        let mut json = emit.to_json();
        let map = json.as_object_mut().unwrap();
        map.remove("event_type");
        map.remove("timestamp");
        json
    };
    given(program, events).0.iter().map(fields).collect()
}

/// `program` is refused with `code` at `place`, and its message and hint say
/// each of `says`.
pub fn check_refused(program: &str, place: &str, code: &str, says: &[&str]) {
    let error = refused(program);
    let at = format!("{place}: error[{code}] ");
    assert!(error.contains(&at), "{at}\n{program}\n{error}");
    for text in says {
        assert!(error.contains(text), "{text}\n{program}\n{error}");
    }
    // One mistake, said once.
    let line = error
        .lines()
        .find(|line| line.contains(&at))
        .unwrap()
        .to_string();
    let times = error.lines().filter(|l| *l == line).count();
    assert_eq!(times, 1, "{program}\n{error}");
}

/// The warnings of a program that loads.
pub fn warnings(program: &str) -> Vec<String> {
    Program::check_with_warnings(program).unwrap_or_else(|e| panic!("{program}\n{e}"))
}

/// `program` loads with one warning, `code` at `place`, which says each of
/// `says`.
pub fn check_warned(program: &str, place: &str, code: &str, says: &[&str]) {
    let warned = warnings(program).join("\n");
    let at = format!("{place}: warning[{code}] ");
    assert_eq!(warned.matches("warning[").count(), 1, "{program}\n{warned}");
    assert!(warned.contains(&at), "{at}\n{program}\n{warned}");
    for text in says {
        assert!(warned.contains(text), "{text}\n{program}\n{warned}");
    }
}

/// What `check` says of a program, refused or not.
pub fn said_of(program: &str) -> String {
    match Program::check_with_warnings(program) {
        Ok(said) => said.join("\n"),
        Err(e) => e.to_string(),
    }
}

/// `program`, which is refused, with what its hint says to write in place
/// of `call`.
pub fn followed(program: &str, call: &str) -> String {
    let error = refused(program);
    // A warning said before it has a hint of its own.
    let of_the_error = error.split_once("error[").map_or("", |(_, rest)| rest);
    let hint = of_the_error.split("hint: ").nth(1).unwrap_or_default();
    let code = hint.split_once("write `").map_or_else(
        || hint.split('`').nth(1),
        |(_, written)| written.split('`').next(),
    );
    let code = code.unwrap_or_else(|| panic!("nothing to write:\n{program}\n{error}"));
    assert_eq!(program.matches(call).count(), 1, "{call}\n{program}");
    program.replace(call, code)
}

/// The value `x` of the last result of `program`.
pub fn check_gives(program: &str, value: &Value) {
    let out = results(program, EVENTS);
    let last = out.last().unwrap_or_else(|| panic!("nothing:\n{program}"));
    assert_eq!(&last["x"], value, "{program}\n{out:?}");
}

/// The declarations of the four types. A program that declares one declares
/// each it reads.
pub const DECLARED: &str = "\
event A:
    v: float
    xs: [int]
event B:
    v: float
    xs: [int]
event C:
    v: float
    ys: [int]
event D:
    v: float
";

pub const TWICE: &str = "fn twice(x: float) -> float:\n    return x * 2\n";

/// The fastest of `rounds` runs of each of `works`, interleaved.
pub fn fastest<const N: usize>(rounds: usize, works: [&dyn Fn(); N]) -> [std::time::Duration; N] {
    let mut best = [std::time::Duration::MAX; N];
    for _ in 0..rounds {
        for (work, best) in works.iter().zip(&mut best) {
            let started = std::time::Instant::now();
            work();
            *best = (*best).min(started.elapsed());
        }
    }
    best
}

/// Runs `work(n)` for `small` and for `4 * small`, interleaved, `rounds`
/// times each, and asserts that the fastest run of the larger size takes less
/// than 8 times the fastest run of the smaller one: linear work gives about 4,
/// quadratic about 16. Comparing two sizes measured together holds whatever
/// the load of the machine, which a bound in seconds does not.
pub fn assert_linear(what: &str, small: usize, rounds: usize, work: impl Fn(usize)) {
    let large = 4 * small;
    let [best_small, best_large] = fastest(rounds, [&|| work(small), &|| work(large)]);
    let ratio = best_large.as_secs_f64() / best_small.as_secs_f64();
    eprintln!(
        "{what}: {small} lines {best_small:?}, {large} lines {best_large:?}, ratio {ratio:.2}"
    );
    assert!(
        ratio < 8.0,
        "{what}: {small} lines {best_small:?}, {large} lines {best_large:?}, ratio {ratio:.2}"
    );
}
