//! A top-level `let` or `const`, read by the expressions a stream evaluates.
//!
//! `.where(x > threshold)` read a field named `threshold` from the event: the
//! program's own constant was not in scope, and `const` was not even loaded.
//! A rule with a named threshold compared against nothing, or against
//! whatever an event carried under that name.

use varpulis_engine::Program;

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

/// Runs `work(n)` for `small` and for `4 * small`, interleaved, `rounds`
/// times each, and asserts that the fastest run of the larger size takes less
/// than 8 times the fastest run of the smaller one: linear work gives about 4,
/// quadratic about 16. Comparing two sizes measured together holds whatever
/// the load of the machine, which a bound in seconds does not.
fn assert_linear(what: &str, small: usize, rounds: usize, work: impl Fn(usize)) {
    let large = 4 * small;
    let (mut best_small, mut best_large) = (std::time::Duration::MAX, std::time::Duration::MAX);
    for _ in 0..rounds {
        for (n, best) in [(small, &mut best_small), (large, &mut best_large)] {
            let started = std::time::Instant::now();
            work(n);
            *best = (*best).min(started.elapsed());
        }
    }
    let ratio = best_large.as_secs_f64() / best_small.as_secs_f64();
    eprintln!(
        "{what}: {small} lines {best_small:?}, {large} lines {best_large:?}, ratio {ratio:.2}"
    );
    assert!(
        ratio < 8.0,
        "{what}: {small} lines {best_small:?}, {large} lines {best_large:?}, ratio {ratio:.2}"
    );
}

#[test]
fn a_constant_nested_past_the_limit_is_refused_where_it_is_declared() {
    on_worker_stack(|| {
        let refused = |n: usize| {
            let src = format!("{}\nstream R = T\n    .emit(v: k{n})\n", chain(n, "[K]"));
            let error = Program::check(&src).expect_err("too deep");
            let message = error.to_string();
            assert!(message.contains("nesting exceeds"), "{message}");
            // `k0` is one level, so `k256`, line 257, is the first past 256.
            assert!(message.contains("Line 257"), "{message}");
            assert!(message.contains("`k255`"), "{message}");
            src
        };
        // Each `[k]` nests one level more: 4000 overflowed the stack.
        for n in [300, 4000, 20_000] {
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
fn a_constant_that_makes_a_stream_too_deep_is_refused_there() {
    on_worker_stack(|| {
        // A map nested 60 levels is a value, and is emitted.
        let src = format!("{}\nstream R = T\n    .emit(v: k60)\n", chain(60, "{a: K}"));
        let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}"));
        let emits = program.feed_json("T", br#"{"x": 1}"#).unwrap();
        assert_eq!(emits.len(), 1);
        let consts = chain(250, "{a: K}");
        // 250 fits, alone and in a shallow expression, as an expression: the
        // map it builds nests past the 64 levels a value may, so its
        // evaluation is cut and counted.
        let src = format!("{consts}\nstream R = T\n    .emit(v: k250)\n");
        let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}"));
        let emits = program.feed_json("T", br#"{"x": 1}"#).unwrap();
        assert!(emits.is_empty());
        assert_eq!(program.losses().calls_cut, 1);
        // Ten levels further down, it does not.
        let deep = format!("{}k250", "1 ** ".repeat(10));
        let src = format!("{consts}\nstream R = T\n    .emit(v: {deep})\n");
        let error = Program::compile(&src).expect_err("too deep once substituted");
        let message = error.to_string();
        assert!(message.contains("nesting exceeds"), "{message}");
        assert!(message.contains("`k250`"), "{message}");
        assert!(Program::check(&src).is_err());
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
    let mut src = format!("const IOC = [{}]\n\n", iocs.join(", "));
    for s in 0..100 {
        src.push_str(&format!(
            "stream S{s} = T\n    .where(n in IOC)\n    .emit(n: n)\n\n"
        ));
    }
    let mut program = Program::compile(&src).unwrap_or_else(|e| panic!("{e}"));
    let emits = program.feed_json("T", br#"{"n": "ioc42"}"#).unwrap();
    assert_eq!(emits.len(), 100);
}
