//! Calls to user functions nest only as deep as the stack allows.
//!
//! Each call nests the evaluator once more on the caller's stack, so a deep
//! recursion overflowed it and aborted the process: `f(1000)` on a recursive
//! `f`, `return f(n)` on any event, a chain of 2000 functions each calling
//! the one before. A call past the limit now has no value, as a failed call
//! has: the `.emit()` leaves the field out, the `.where()` drops the event
//! and counts it as a loss. Everything runs on a 2 MB thread, a tokio
//! worker's stack.

use varpulis_engine::{Program, Value};

const HEAD: &str = "event T:\n    n: int\n\n";

/// A recursive `f`: `f(n)` is `n`, `n + 1` calls deep.
const COUNT_DOWN: &str = "fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\n";

fn on_stack(megabytes: usize, run: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(megabytes << 20)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

fn compile(source: &str) -> Program {
    Program::check(source).unwrap_or_else(|e| panic!("{e}"));
    Program::compile(source).unwrap_or_else(|e| panic!("{e}"))
}

/// The `v` the program emits for an event `T` with this `n`.
fn emitted(program: &mut Program, n: i64) -> Option<Value> {
    let json = format!(r#"{{"n": {n}}}"#);
    let emits = program.feed_json("T", json.as_bytes()).unwrap();
    assert_eq!(emits.len(), 1, "n = {n}");
    emits[0].event.data.get("v").cloned()
}

#[test]
fn a_recursion_within_the_limit_runs() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}{COUNT_DOWN}stream S = T\n    .emit(v: f(n))\n"
        ));
        assert_eq!(emitted(&mut program, 15), Some(Value::Int(15)));
        // Debug frames are ten times larger: the stack budget cuts there
        // first.
        if !cfg!(debug_assertions) {
            assert_eq!(emitted(&mut program, 200), Some(Value::Int(200)));
        }
    });
}

#[test]
fn a_recursion_past_the_limit_has_no_value() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}{COUNT_DOWN}stream S = T\n    .emit(v: f(n))\n"
        ));
        assert_eq!(emitted(&mut program, 1000), None);
        assert_eq!(emitted(&mut program, 1_000_000), None);
        // The levels of a cut recursion are freed: the next event runs.
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(10)));

        let source = format!(
            "{HEAD}fn g(n: int) -> int:\n    return g(n)\n\nstream S = T\n    .emit(v: g(n))\n"
        );
        let mut program = compile(&source);
        assert_eq!(emitted(&mut program, 1), None);
    });
}

#[test]
fn a_filter_on_a_call_past_the_limit_counts_a_loss() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}{COUNT_DOWN}stream S = T\n    .where(f(n) >= 0)\n    .emit(v: n)\n"
        ));
        assert_eq!(program.feed_json("T", br#"{"n": 5}"#).unwrap().len(), 1);
        assert_eq!(program.losses().filters_without_value, 0);
        assert!(program
            .feed_json("T", br#"{"n": 5000}"#)
            .unwrap()
            .is_empty());
        assert_eq!(program.losses().filters_without_value, 1);
    });
}

#[test]
fn a_long_chain_of_functions_is_cut_too() {
    on_stack(2, || {
        let mut source = format!("{HEAD}fn f0(n: int) -> int:\n    return n\n\n");
        for k in 1..=2000 {
            source.push_str(&format!(
                "fn f{k}(n: int) -> int:\n    return 1 + f{}(n)\n\n",
                k - 1
            ));
        }
        let mut deep = compile(&format!("{source}stream S = T\n    .emit(v: f2000(n))\n"));
        assert_eq!(emitted(&mut deep, 0), None);
        let mut shallow = compile(&format!("{source}stream S = T\n    .emit(v: f15(n))\n"));
        assert_eq!(emitted(&mut shallow, 0), Some(Value::Int(15)));
    });
}

/// A body that holds its recursive call 200 operators deep: each level of
/// the recursion holds the frames of the whole expression, 170 KB in a
/// release build. A debug build needs 8 MB for one such expression even
/// without a call (see `depth_guard.rs`).
#[test]
fn a_recursion_through_a_deep_body_stays_on_the_stack() {
    let megabytes = if cfg!(debug_assertions) { 8 } else { 2 };
    on_stack(megabytes, || {
        let body = format!("{}f(n - 1)", "1 ** ".repeat(200));
        let source = format!(
            "{HEAD}fn f(n: int) -> int:\n    return if n <= 0 then 0 else {body}\n\nstream S = T\n    .emit(v: f(n))\n"
        );
        let mut program = compile(&source);
        // In a debug build the one expression takes more than the budget.
        if !cfg!(debug_assertions) {
            assert!(emitted(&mut program, 2).is_some());
        }
        assert_eq!(emitted(&mut program, 100_000), None);
    });
}
