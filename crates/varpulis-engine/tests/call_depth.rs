//! Calls to user functions nest at most 256 deep, in every build.
//!
//! Each call nests the evaluator once more on the caller's stack, so a deep
//! recursion overflowed it and aborted the process: `f(1000)` on a recursive
//! `f`, `return f(n)` on any event, a chain of 2000 functions each calling
//! the one before. Now the calls run on a stack grown on demand, and a call
//! past 256 is cut. A cut is an error of the whole evaluation: nothing in
//! the expression turns it into a value, the `.where()` drops its event,
//! the `.emit()` emits nothing, and `calls_cut` counts it. Everything runs on
//! a 2 MB thread, a tokio worker's stack, debug builds included.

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

fn feed(program: &mut Program, n: i64) -> Vec<varpulis_engine::Emit> {
    let json = format!(r#"{{"n": {n}}}"#);
    program.feed_json("T", json.as_bytes()).unwrap()
}

/// The `v` the program emits for an event `T` with this `n`, or `None`
/// when it emits nothing.
fn emitted(program: &mut Program, n: i64) -> Option<Value> {
    let emits = feed(program, n);
    assert!(emits.len() <= 1, "n = {n}");
    emits
        .first()
        .map(|e| e.event.data.get("v").cloned().expect("v"))
}

#[test]
fn a_recursion_up_to_the_limit_runs_in_every_build() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}{COUNT_DOWN}stream S = T\n    .emit(v: f(n))\n"
        ));
        assert_eq!(emitted(&mut program, 15), Some(Value::Int(15)));
        // 256 calls: f(255) down to f(0).
        assert_eq!(emitted(&mut program, 255), Some(Value::Int(255)));
        assert_eq!(program.losses().calls_cut, 0);
    });
}

#[test]
fn a_recursion_past_the_limit_emits_nothing_and_counts() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}{COUNT_DOWN}stream S = T\n    .emit(v: f(n), m: n)\n"
        ));
        assert!(feed(&mut program, 256).is_empty());
        assert!(feed(&mut program, 1_000_000).is_empty());
        assert_eq!(program.losses().calls_cut, 2);
        // The levels of a cut recursion are freed: the next event runs.
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(10)));

        let source = format!(
            "{HEAD}fn g(n: int) -> int:\n    return g(n)\n\nstream S = T\n    .emit(v: g(n))\n"
        );
        let mut program = compile(&source);
        assert!(feed(&mut program, 1).is_empty());
        assert_eq!(program.losses().calls_cut, 1);
    });
}

/// A cut is not a `null`: no function or operator of the expression sees it.
#[test]
fn nothing_turns_a_cut_into_a_value() {
    on_stack(2, || {
        for emit in [
            "coalesce(f(n), -1)",
            "is_null(f(n))",
            "to_string(f(n))",
            "f(n) > 0 or true",
        ] {
            let mut program = compile(&format!(
                "{HEAD}{COUNT_DOWN}stream S = T\n    .emit(v: {emit})\n"
            ));
            assert!(emitted(&mut program, 3).is_some(), "{emit} at 3");
            assert!(feed(&mut program, 300).is_empty(), "{emit} at 300");
            assert_eq!(program.losses().calls_cut, 1, "{emit}");
        }
    });
}

#[test]
fn an_assignment_from_a_cut_call_does_not_keep_the_old_value() {
    on_stack(2, || {
        let source = format!(
            "{HEAD}{COUNT_DOWN}fn g(n: int) -> int:\n    var acc = 7\n    acc := f(n)\n    return acc\n\nstream S = T\n    .emit(v: g(n))\n"
        );
        let mut program = compile(&source);
        assert_eq!(emitted(&mut program, 4), Some(Value::Int(4)));
        assert!(feed(&mut program, 300).is_empty(), "7 was emitted");
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_filter_on_a_cut_call_drops_the_event_and_counts() {
    on_stack(2, || {
        for filter in ["f(n) >= 0", "is_null(f(n))", "not is_null(f(n))"] {
            let mut program = compile(&format!(
                "{HEAD}{COUNT_DOWN}stream S = T\n    .where({filter})\n    .emit(v: n)\n"
            ));
            let at_300 = feed(&mut program, 300);
            assert!(at_300.is_empty(), "{filter} passed at 300");
            let losses = program.losses();
            assert_eq!(losses.calls_cut, 1, "{filter}");
            assert_eq!(losses.filters_without_value, 0, "{filter}");
        }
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
        assert!(feed(&mut deep, 0).is_empty());
        assert_eq!(deep.losses().calls_cut, 1);
        let mut shallow = compile(&format!("{source}stream S = T\n    .emit(v: f255(n))\n"));
        assert_eq!(emitted(&mut shallow, 0), Some(Value::Int(255)));
    });
}

/// A body that holds its recursive call 200 operators deep: each level of
/// the recursion holds the frames of the whole expression, 170 KB in a
/// release build. A debug build needs 8 MB to compile such an expression
/// even without a call (see `depth_guard.rs`).
#[test]
fn a_recursion_through_a_deep_body_runs_to_the_limit() {
    let megabytes = if cfg!(debug_assertions) { 8 } else { 2 };
    on_stack(megabytes, || {
        let body = format!("{}f(n - 1)", "1 ** ".repeat(200));
        let source = format!(
            "{HEAD}fn f(n: int) -> int:\n    return if n <= 0 then 0 else {body}\n\nstream S = T\n    .emit(v: f(n))\n"
        );
        let mut program = compile(&source);
        assert!(emitted(&mut program, 255).is_some());
        assert!(feed(&mut program, 100_000).is_empty());
    });
}
