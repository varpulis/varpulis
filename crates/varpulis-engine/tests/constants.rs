//! A top-level `let` or `const`, read by the expressions a stream evaluates.
//!
//! `.where(x > threshold)` read a field named `threshold` from the event: the
//! program's own constant was not in scope, and `const` was not even loaded.
//! A rule with a named threshold compared against nothing, or against
//! whatever an event carried under that name.

mod common;

use common::assert_linear;
use serde_json::json;
use varpulis_engine::{CompileOptions, EvalBudget, Program};

fn fires(src: &str, json: &str) -> bool {
    let mut program = Program::compile(src).unwrap_or_else(|e| panic!("{src}\n{e}"));
    !program.feed_json("T", json.as_bytes()).unwrap().is_empty()
}

#[test]
fn a_let_is_the_programs_value_not_the_events_field() {
    let src = "let threshold = 100\n\nstream R = T\n    .where(x > threshold)\n    .emit(x: x)\n";
    assert!(fires(src, r#"{"type": "T", "x": 150}"#), "150 > 100");
    assert!(!fires(src, r#"{"type": "T", "x": 50}"#), "50 < 100");
    // An event carrying its own `threshold` does not move the rule's.
    assert!(fires(src, r#"{"type": "T", "x": 150, "threshold": 999}"#));
}

#[test]
fn a_const_declared_below_the_stream_is_seen() {
    let src = "stream R = T\n    .where(lower(Image) == BAD)\n    .emit(i: Image)\n\nconst BAD = 'mimikatz.exe'\n";
    assert!(fires(src, r#"{"type": "T", "Image": "MIMIKATZ.EXE"}"#));
}

#[test]
fn a_constant_may_use_an_earlier_one() {
    let src = "let base = 10\nlet limit = base * 2\n\nstream R = T\n    .where(x >= limit)\n    .emit(x: x)\n";
    assert!(fires(src, r#"{"type": "T", "x": 20}"#));
    assert!(!fires(src, r#"{"type": "T", "x": 19}"#));
}

#[test]
fn a_sequence_step_reads_it_and_an_alias_of_the_same_name_wins() {
    let src = "const LIMIT = 3\nlet a = 'not the alias'\n\nstream R = T as a\n    -> T where k == a.k and n > LIMIT as b\n    .within(1m)\n    .emit(k: a.k, n: b.n)\n";
    let mut program = Program::compile(src).unwrap();
    program
        .feed_json(
            "T",
            br#"{"type": "T", "@timestamp": "2026-09-22T10:00:00Z", "k": "x", "n": 0}"#,
        )
        .unwrap();
    let emits = program
        .feed_json(
            "T",
            br#"{"type": "T", "@timestamp": "2026-09-22T10:00:01Z", "k": "x", "n": 5}"#,
        )
        .unwrap();
    assert_eq!(emits.len(), 1, "5 > 3 and the alias a is the first event");
    assert_eq!(emits[0].to_json()["k"], "x");
}

#[test]
fn a_function_or_a_lambda_parameter_of_the_same_name_is_left_alone() {
    let src = "let lower = 1\nlet v = 99\n\nstream R = T\n    .where(lower(Image) == 'x' and len([1, 2, 3].filter(v => v > lower)) == 2)\n    .emit(i: Image)\n";
    assert!(fires(src, r#"{"type": "T", "Image": "X"}"#));
}

/// On a tokio worker's stack, 2 MB; a debug build, whose frames are several
/// times larger, gets 8 MB.
fn on_worker_stack(run: impl FnOnce() + Send + 'static) {
    let stack = if cfg!(debug_assertions) { 8 } else { 2 } << 20;
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

/// `const k0 = 1`, then `n` more, each wrapping the one before with `wrap`.
fn chain(n: usize, wrap: &str) -> String {
    let mut src = "const k0 = 1\n".to_string();
    for i in 1..=n {
        let previous = format!("k{}", i - 1);
        src.push_str(&format!("const k{i} = {}\n", wrap.replace('K', &previous)));
    }
    src
}

#[test]
fn a_constant_nested_past_the_limit_is_refused_where_it_is_declared() {
    on_worker_stack(|| {
        let refused = |n: usize| {
            let src = format!("{}\nstream R = T\n    .emit(v: k{n})\n", chain(n, "[K]"));
            let error = Program::check(&src).expect_err("too deep");
            let message = error.to_string();
            // `k64`, line 65, is the last that nests no deeper than a value.
            assert!(message.contains("Line 66"), "{message}");
            let says = "The constant `k65` nests lists or maps deeper than 64 levels";
            assert!(message.contains(says), "{message}");
            src
        };
        for n in [65, 4000, 20_000] {
            let src = refused(n);
            assert!(Program::compile(&src).is_err());
        }
        // The check takes time linear in the program.
        assert_linear("nested constants", 1250, 3, |n| {
            refused(n);
        });
    });
}

#[test]
fn a_constant_nests_as_deep_as_a_value() {
    on_worker_stack(|| {
        for wrap in ["[K]", "{a: K}", "{a: [K]}"] {
            let n = if wrap.len() > 6 { 32 } else { 64 };
            let gives = |value: String| {
                let consts = chain(n, wrap);
                let src = format!("{consts}\nstream R = T\n    .emit(v: {value})\n");
                let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}"));
                let emits = program.feed_json("T", br#"{"x": 1}"#).unwrap();
                (emits.len(), program.losses().calls_cut)
            };
            assert_eq!(gives(format!("k{n}")), (1, 0), "{wrap}");
            // One level more is no value: the evaluation that makes it is cut.
            assert_eq!(gives(format!("[k{n}]")), (0, 1), "{wrap}");
        }
    });
}

#[test]
fn constants_that_double_at_each_line_are_refused() {
    let src = format!("{}\nstream R = T\n    .emit(v: k40)\n", chain(40, "[K, K]"));
    let started = std::time::Instant::now();
    let error = Program::check(&src).expect_err("2^40 nodes");
    let elapsed = started.elapsed();
    let message = error.to_string();
    assert!(message.contains("hold more than"), "{message}");
    // At the declaration that crosses the budget, `k18` (line 19), not at
    // the stream that uses `k40`.
    assert!(message.contains("Line 19,"), "{message}");
    // Only a guard against a hang: where the budget acts is the line above.
    assert!(elapsed < std::time::Duration::from_mins(1), "{elapsed:?}");
}

#[test]
fn many_constants_are_gathered_in_linear_time() {
    // A chain of 20,000 constants resolves on a test thread's stack.
    let src = format!(
        "{}\nstream R = T\n    .where(x == k20000)\n    .emit(x: x)\n",
        chain(20_000, "K + 1")
    );
    assert!(fires(&src, r#"{"type": "T", "x": 20001}"#));
    // A constant is measured once, when it is gathered, not at every use.
    assert_linear("chained constants", 1250, 3, |n| {
        let src = format!(
            "{}\nstream R = T\n    .where(x == k{n})\n    .emit(x: x)\n",
            chain(n, "K + 1")
        );
        assert!(fires(&src, &format!(r#"{{"type": "T", "x": {}}}"#, n + 1)));
    });
}

#[test]
fn a_large_constant_read_by_many_streams_is_not_refused() {
    let iocs: Vec<String> = (0..10_000).map(|i| format!("'ioc{i}'")).collect();
    let mut src = format!(
        "const IOC = [{}]\nconst BY_KIND = {{ip: IOC}}\n\n",
        iocs.join(", ")
    );
    // The name of another constant alone, and the path to an entry, are the same list.
    for s in 0..100 {
        src.push_str(&format!(
            "const IOC{s} = IOC\nconst IP{s} = BY_KIND.ip\nstream S{s} = T\n    \
             .where(n in IOC and n in IOC{s} and n in IP{s})\n    .emit(n: n)\n\n"
        ));
    }
    let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}"));
    let emits = program.feed_json("T", br#"{"n": "ioc42"}"#).unwrap();
    assert_eq!(emits.len(), 100);
}

/// The program holds a constant, and no evaluation builds it: one that reads it
/// pays for what it looks at.
#[test]
fn a_constant_costs_an_evaluation_what_it_looks_at() {
    let joined = |write: fn(u32) -> String| (0..10_000).map(write).collect::<Vec<_>>().join(", ");
    let declared = format!(
        "const HOSTS = [{}]\nconst PORTS = {{all: {{{}}}}}\n\
         fn at(hosts: [str], i: int) -> str:\n    return hosts[i]\n\n",
        joined(|i| format!("'host{i}'")),
        joined(|i| format!("port{i}: {i}")),
    );
    for (read, gives, steps) in [
        ("n in HOSTS", json!(true), 60),
        ("len(HOSTS)", json!(10_000), 20),
        ("HOSTS[i]", json!("host9999"), 20),
        ("at(HOSTS, i)", json!("host9999"), 20),
        ("PORTS.all.port42", json!(42), 20),
        ("PORTS.all[p]", json!(9999), 20),
    ] {
        let src = format!("{declared}stream R = T\n    .emit(v: {read})\n");
        let options = CompileOptions::new().eval_budget(EvalBudget::new(steps, 1_000));
        let mut program = Program::compile_with(&src, &options).unwrap_or_else(|e| panic!("{e}"));
        let event = br#"{"n": "host42", "i": 9999, "p": "port9999"}"#;
        let emits = program.feed_json("T", event).unwrap();
        assert_eq!(program.losses(), Default::default(), "{read}");
        assert_eq!(emits[0].to_json()["v"], gives, "{read}");
    }
}

/// A list written as a range is made where it is read. An entry of a constant is
/// read alone: no range beside it is made, whoever reads the entry, by a key that is
/// written there or by one that the event gives.
#[test]
fn an_entry_is_read_without_the_ranges_beside_it() {
    let declared = "const NEAR = {a: 1..10, b: 1..5000000, n: 7}\n\
                    const LISTS = [1..10, 1..5000000, [7, 8]]\n\
                    const DEEP = {eu: {a: 1..10, b: 1..5000000}, us: 1..5000000}\n";
    let from_two = json!([2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let reads = [
        ("len(NEAR.a)", json!(9)),
        ("NEAR.a[2]", json!(3)),
        ("NEAR?.a.map(i => i + 1)", from_two.clone()),
        ("n in NEAR.b", json!(true)),
        ("n in NEAR[k]", json!(true)),
        ("NEAR[k][2]", json!(3)),
        ("NEAR.n + 1", json!(8)),
        ("NEAR[\"none\"] ?? NEAR.none ?? 5", json!(5)),
        ("len(LISTS[0])", json!(9)),
        ("LISTS[i - 3].map(i => i + 1)", from_two.clone()),
        ("LISTS[-1][i - 2]", json!(8)),
        ("DEEP.eu.a.map(i => i + 1)", from_two),
        ("DEEP.eu[k][-1]", json!(9)),
        ("DEEP[\"e\" + \"u\"].a[2]", json!(3)),
    ];
    let of_a_function = "fn read(n: int, k: str, i: int) -> any:\n    return @\n\
                         stream R = T\n    .emit(v: read(n, k, i))\n";
    let of_a_step =
        "stream R = T as a -> T where ((@) == a.w) as b\n    .within(1m)\n    .emit(v: b.w)\n";
    let options = CompileOptions::new().eval_budget(EvalBudget::new(100, 10_000));
    let check = |program: &str, gives: &serde_json::Value| {
        let program = format!("{declared}{program}");
        let mut loaded =
            Program::compile_with(&program, &options).unwrap_or_else(|e| panic!("{program}\n{e}"));
        let event = json!({"n": 5, "k": "a", "i": 3, "w": gives}).to_string();
        let mut emits = loaded.feed_json("T", event.as_bytes()).unwrap();
        emits.extend(loaded.feed_json("T", event.as_bytes()).unwrap());
        assert_eq!(loaded.losses(), Default::default(), "{program}");
        assert_eq!(&emits[0].to_json()["v"], gives, "{program}");
    };
    for (read, gives) in &reads {
        check(&format!("stream R = T\n    .emit(v: {read})\n"), gives);
        check(&of_a_function.replace('@', read), gives);
        check(&of_a_step.replace('@', read), gives);
    }
    let sum =
        "fn sum_of(k: str) -> int:\n    var sum = 0\n    for i in @:\n        sum := sum + i\n    \
               return sum\nstream R = T\n    .emit(v: sum_of(k))\n";
    for read in ["NEAR.a", "NEAR[k]", "LISTS[0]", "DEEP.eu.a"] {
        check(&sum.replace('@', read), &json!(45));
    }
}

/// An entry of a constant is found once for each place that reads it, whatever
/// else the constant holds.
#[test]
fn entries_of_a_constant_are_read_in_linear_time() {
    assert_linear("entries of a constant", 250, 3, |n| {
        let joined = |write: &dyn Fn(usize) -> String| {
            let all: Vec<String> = (0..n).map(write).collect();
            all.join(", ")
        };
        let entries = joined(&|i| format!("k{i}: {i}"));
        let reads = joined(&|i| format!("x{i}: BIG.k{i}"));
        let src = format!("const BIG = {{{entries}}}\nstream R = T\n    .emit({reads})\n");
        assert!(fires(&src, "{}"));
    });
}
