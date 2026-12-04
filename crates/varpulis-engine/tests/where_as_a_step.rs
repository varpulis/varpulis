//! A condition decides the same way in a `.where()` and in a sequence step.
//!
//! For every condition `F` below and every event of the corpus, three
//! programs must agree on which events pass and on what they count as lost:
//!
//! - `stream S = T.where(F)`, on its own;
//! - the same `S` named by a step, `S as first -> Beat`, where the step is
//!   compiled onto `T` with `F` as its condition;
//! - `F` written in the step itself, `T where F as first -> Beat`, for the
//!   conditions a step's `where` can spell (no list literal there);
//! - `S` named by a later step, `Beat as m -> S where k == m.k`, with
//!   three times `INDEX_ON_RUNS` runs waiting at it, so that the predicate
//!   index files them. The first step is aliased `m`, the name of a map the
//!   conditions read: the index must leave `S`'s `.where()` whole.
//!
//! The step that names `S` does not count `S`'s losses again: `S` runs in
//! the same program, on the same events, and counts them itself.

use varpulis_engine::{LossCounters, Program};
use varpulis_runtime::sase::INDEX_ON_RUNS;

const HEAD: &str = r#"
event T:
    k: str

event Beat:
    k: str

fn g(n: int) -> int:
    return n

fn h(s: str) -> bool:
    return s == "alpha"

fn deep(n: int) -> int:
    return if n <= 0 then 0 else 1 + deep(n - 1)
"#;

/// The corpus: one `T` per entry, each with its own `k`.
const EVENTS: &[&str] = &[
    r#""n": 5, "f": 2.5, "s": "alpha", "b": true, "tags": ["x", "y"], "m": {"country": "FR"}, "other": 5, "country": "FR""#,
    r#""n": -3, "f": 0.0, "s": "Beta", "b": false, "tags": [], "m": {"country": "DE"}, "other": 9, "country": "FR""#,
    r#""n": 5.0, "f": 5, "s": "alphabet", "b": true, "tags": ["z"], "m": {}, "other": 5.0"#,
    r#""other": 1"#,
    r#""n": null, "f": null, "s": null, "b": null, "tags": null, "m": null"#,
    r#""n": "5", "f": "2.5", "s": 7, "b": "true", "tags": "x", "m": "FR""#,
    r#""n": 9223372036854775807, "f": -0.5, "s": "", "b": false, "tags": ["alpha"], "m": {"country": "IT"}"#,
    r#""n": 100000, "s": "ALPHA", "b": true"#,
];

/// Conditions a step's own `where` can spell too.
const INLINE_TOO: &[&str] = &[
    "n > 3",
    "n >= 5",
    "n < 0",
    "n <= 5",
    "n == 5",
    "n != 5",
    "f > 1",
    "n == f",
    "n > f",
    "n > other",
    "n == other",
    "f < n",
    r#"s == "alpha""#,
    r#"s != "alpha""#,
    r#"s < "b""#,
    r#"s >= "beta""#,
    "s == k",
    "b == true",
    "b != false",
    "b",
    "not b",
    "not n",
    "not (n > 3)",
    r#"not (s == "alpha")"#,
    "n > 3 and b",
    r#"n > 3 or s == "Beta""#,
    r#"(n > 3 or f < 1) and not (s == "x")"#,
    r#"not (n > 3 and s == "alpha")"#,
    "n > 3 or missing > 1",
    "missing > 1 or n > 3",
    "missing > 1 and n > 3",
    "missing > 1",
    "missing == 1",
    "missing != 1",
    "not (missing == 1)",
    "n is null",
    "n is not null",
    "missing is null",
    "is_null(n)",
    "is_null(missing)",
    r#"n > "a""#,
    "s > 1",
    "b > 1",
    "n + 1 > 5",
    "n * 2 > 7",
    "n / 0 > 1",
    "n % 2 == 1",
    "-n < 0",
    "abs(n) > 2",
    r#"s in "alphabet""#,
    r#"s not in "alphabet""#,
    r#""x" in tags"#,
    r#""country" in m"#,
    r#"m.country == "FR""#,
    "country == m.country",
    "country >= m.country",
    r#"contains(s, "ph")"#,
    r#"starts_with(s, "al")"#,
    r#"ends_with(s, "ha")"#,
    r#"lower(s) == "alpha""#,
    r#"upper(s) == "ALPHA""#,
    "len(s) > 3",
    r#"regex_match(s, "^[ab]")"#,
    "g(n) > 0",
    "h(s)",
    "g(missing) > 0",
    "deep(n) > 3",
];

/// Conditions only a `.where()` can spell.
const WHERE_ONLY: &[&str] = &[
    r#"s in ["alpha", "gamma"]"#,
    r#"s not in ["alpha"]"#,
    "n in [1, 5, 7]",
    "n not in [1, 5, 7]",
    r#"not (s in ["alpha", "Beta"])"#,
    r#"n > 3 and s in ["alpha"]"#,
    r#"n > 3 or s in ["Beta"]"#,
    r#"n > 3 and (s in ["alpha"] or b)"#,
    r#"m.country in ["FR", "IT"]"#,
    "if b then n > 3 else n < 0",
    "coalesce(missing, 0) > -1",
    "n in [5.0]",
    r#"s.contains("ph")"#,
    r#"s.starts_with("al")"#,
];

fn at(second: u32) -> String {
    format!("2026-11-29T10:{:02}:{:02}Z", second / 60, second % 60)
}

/// The `k` of every `T` the program let through, and its losses.
fn run(vpl: &str, stream: &str) -> (Vec<String>, LossCounters) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut passed = Vec::new();
    let mut second = 0;
    for (i, body) in EVENTS.iter().enumerate() {
        for (event_type, json) in [
            (
                "T",
                format!(r#"{{"@timestamp": "{}", "k": "{i}", {body}}}"#, at(second)),
            ),
            (
                "Beat",
                format!(r#"{{"@timestamp": "{}", "k": "{i}"}}"#, at(second + 1)),
            ),
        ] {
            for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
                if emit.stream == stream {
                    let k = emit.event.data.get("k").expect("k").to_string();
                    passed.push(k);
                }
            }
        }
        second += 2;
    }
    (passed, program.losses())
}

/// The `k` of every `T` that `S` let through to a run waiting at the step
/// that names it, and the program's losses. Three times `INDEX_ON_RUNS`
/// `Beat`s open as many runs first, one per `k`, so the index files them.
/// Their `country` is no `T`'s: a plan that read `m.country` in `S`'s
/// `.where()` as the captured `Beat`'s would look in the wrong bucket.
fn run_indexed(vpl: &str) -> (Vec<String>, LossCounters) {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let runs = 3 * INDEX_ON_RUNS;
    let mut passed = Vec::new();
    let beats = (0..runs).map(|i| {
        (
            "Beat",
            format!(
                r#"{{"@timestamp": "{}", "k": "{i}", "country": "IT"}}"#,
                at(i as u32)
            ),
        )
    });
    let ts = EVENTS.iter().enumerate().map(|(i, body)| {
        (
            "T",
            format!(
                r#"{{"@timestamp": "{}", "k": "{i}", {body}}}"#,
                at((runs + i) as u32)
            ),
        )
    });
    for (event_type, json) in beats.chain(ts) {
        for emit in program.feed_json(event_type, json.as_bytes()).unwrap() {
            if emit.stream == "R" {
                passed.push(emit.event.data.get("k").expect("k").to_string());
            }
        }
    }
    (passed, program.losses())
}

fn check(condition: &str, inline: bool) -> Vec<String> {
    let mut divergences = Vec::new();
    let alone = run(
        &format!("{HEAD}\nstream S = T\n    .where({condition})\n    .emit(k: k)\n"),
        "S",
    );
    let step = run(
        &format!(
            "{HEAD}\nstream S = T\n    .where({condition})\n\n\
             stream R = S as first\n    -> Beat where k == first.k as b\n    .within(1h)\n    .emit(k: first.k)\n"
        ),
        "R",
    );
    if step != alone {
        divergences.push(format!(
            "{condition}\n    .where():          {alone:?}\n    step names S:      {step:?}"
        ));
    }
    let indexed = run_indexed(&format!(
        "{HEAD}\nstream S = T\n    .where({condition})\n\n\
         stream R = Beat as m\n    -> S where k == m.k as s\n    .within(1h)\n    .emit(k: s.k)\n"
    ));
    if indexed != alone {
        divergences.push(format!(
            "{condition}\n    .where():          {alone:?}\n    indexed step:      {indexed:?}"
        ));
    }
    if inline {
        let own = run(
            &format!(
                "{HEAD}\nstream R = T where {condition} as first\n    -> Beat where k == first.k as b\n    .within(1h)\n    .emit(k: first.k)\n"
            ),
            "R",
        );
        if own != alone {
            divergences.push(format!(
                "{condition}\n    .where():          {alone:?}\n    step's own where:  {own:?}"
            ));
        }
    }
    divergences
}

#[test]
fn a_condition_decides_and_counts_the_same_in_a_where_and_in_a_step() {
    // Deep recursion runs on a grown stack; give the test room as a worker
    // thread would have.
    std::thread::Builder::new()
        .stack_size(8 << 20)
        .spawn(|| {
            let mut divergences = Vec::new();
            for condition in INLINE_TOO {
                divergences.extend(check(condition, true));
            }
            for condition in WHERE_ONLY {
                divergences.extend(check(condition, false));
            }
            assert!(
                divergences.is_empty(),
                "{} divergences:\n{}",
                divergences.len(),
                divergences.join("\n")
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn the_corpus_exercises_every_kind_of_verdict() {
    // A differential test over conditions that all pass, or all fail, proves
    // nothing: check the corpus makes each kind of verdict happen.
    let verdicts = |condition: &str| {
        run(
            &format!("{HEAD}\nstream S = T\n    .where({condition})\n    .emit(k: k)\n"),
            "S",
        )
    };
    let (passed, losses) = verdicts("n > 3");
    assert_eq!(passed.len(), 4, "{passed:?}");
    assert!(losses.filters_without_value > 0, "{losses:?}");
    let (_, losses) = verdicts("deep(n) > 3");
    assert!(losses.calls_cut > 0, "{losses:?}");
}
