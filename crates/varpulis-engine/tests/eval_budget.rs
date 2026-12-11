//! Each evaluation of VPL runs under a budget of steps and bytes, and builds
//! no list or map nested past 64 levels (ADR-009). An evaluation that goes
//! past either is cut, as one whose calls nest past their limit is: nothing
//! in the expression turns it into a value, the `.where()` drops its event,
//! the `.emit()` emits nothing, and `calls_cut` counts it. A top-level
//! variable whose initial value is cut refuses the program. Everything runs
//! on a 2 MB thread, a tokio worker's stack, debug builds included.

use std::time::{Duration, Instant};

use varpulis_engine::{CompileOptions, EvalBudget, Program, Value};

const HEAD: &str = "event T:\n    n: int\n\n";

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

fn compile_with(source: &str, budget: EvalBudget) -> Program {
    Program::compile_with(source, &CompileOptions::new().eval_budget(budget))
        .unwrap_or_else(|e| panic!("{e}"))
}

/// The `v` the program emits for an event `T` carrying `json`'s fields, or
/// `None` when it emits nothing.
fn emitted_for(program: &mut Program, json: &str) -> Option<Value> {
    let emits = program.feed_json("T", json.as_bytes()).unwrap();
    assert!(emits.len() <= 1, "{json}");
    emits
        .first()
        .map(|e| e.event.data.get("v").cloned().expect("v"))
}

/// The `v` the program emits for an event `T` with this `n`.
fn emitted(program: &mut Program, n: i64) -> Option<Value> {
    emitted_for(program, &format!(r#"{{"n": {n}}}"#))
}

/// A program that emits `v: f(n)`, `f` being `body` under `fn f(n: int)`.
fn emitting(body: &str) -> String {
    format!("{HEAD}fn f(n: int) -> any:\n{body}\nstream S = T\n    .emit(v: f(n))\n")
}

/// `f(n)` counts its loop's passes: `n` of them.
const FOR_LOOP: &str = "    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n";

/// The levels a list or map nests: a list of numbers is one level.
fn depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => 1 + items.iter().map(depth).max().unwrap_or(0),
        Value::Map(entries) => 1 + entries.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

#[test]
fn a_list_or_a_map_nests_64_levels_at_most() {
    on_stack(2, || {
        // `x` starts as a list, one level; each pass wraps it once more.
        let lists =
            emitting("    var x = []\n    for i in 0..n:\n        x := [x]\n    return x\n");
        let mut program = compile(&lists);
        let deepest = emitted(&mut program, 63).expect("64 levels");
        assert_eq!(depth(&deepest), 64);
        assert_eq!(program.losses().calls_cut, 0);
        assert_eq!(emitted(&mut program, 64), None);
        assert_eq!(emitted(&mut program, 20_000), None);
        assert_eq!(program.losses().calls_cut, 2);

        let maps =
            emitting("    var x = {}\n    for i in 0..n:\n        x := {a: x}\n    return 1\n");
        let mut program = compile(&maps);
        assert_eq!(emitted(&mut program, 63), Some(Value::Int(1)));
        assert_eq!(emitted(&mut program, 20_000), None);
        assert_eq!(program.losses().calls_cut, 1);

        // `push` and `set` hold what they are given one level down.
        let pushed = emitting(
            "    var x = []\n    for i in 0..n:\n        x := push([], x)\n    return 1\n",
        );
        let mut program = compile(&pushed);
        assert_eq!(emitted(&mut program, 63), Some(Value::Int(1)));
        assert_eq!(emitted(&mut program, 20_000), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_loop_past_the_step_budget_is_cut_and_counted() {
    on_stack(2, || {
        let mut program = compile(&emitting(FOR_LOOP));
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        let started = Instant::now();
        assert_eq!(emitted(&mut program, 1_000_000_000_000), None);
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(program.losses().calls_cut, 1);
        // The next event's evaluation has its whole budget.
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn calls_that_double_at_each_level_are_cut_on_steps() {
    on_stack(2, || {
        let mut program = compile(&emitting(
            "    if n <= 0:\n        return 1\n    return f(n - 1) + f(n - 1)\n",
        ));
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(1024)));
        let started = Instant::now();
        assert_eq!(emitted(&mut program, 40), None);
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_while_loop_runs_on_to_the_step_budget() {
    on_stack(2, || {
        let mut program = compile(&emitting(
            "    var i = 0\n    while i < n:\n        i := i + 1\n    return i\n",
        ));
        assert_eq!(emitted(&mut program, 20_000), Some(Value::Int(20_000)));
        assert_eq!(program.losses().calls_cut, 0);
        assert_eq!(emitted(&mut program, 1_000_000_000), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_range_past_the_budget_is_cut_and_counted() {
    on_stack(2, || {
        let mut program = compile(&emitting("    return len(range(0, n))\n"));
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(emitted(&mut program, 10_000_000_000), None);
        assert_eq!(program.losses().calls_cut, 1);

        let mut program = compile(&emitting("    var xs = 0..n\n    return len(xs)\n"));
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(emitted(&mut program, 10_000_000_000), None);
        assert_eq!(program.losses().calls_cut, 1);

        // In a `.where()`, the event is dropped.
        let mut program = compile(&format!(
            "{HEAD}stream S = T\n    .where(len(range(0, n)) > 0)\n    .emit(v: n)\n"
        ));
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(10)));
        assert_eq!(emitted(&mut program, 10_000_000_000), None);
        let losses = program.losses();
        assert_eq!(losses.calls_cut, 1);
        assert_eq!(losses.filters_without_value, 0);
    });
}

#[test]
fn a_loop_counts_through_a_range_without_building_it() {
    on_stack(2, || {
        // 1 KiB of values: a list of 100 000 numbers does not fit, a loop
        // through as many does.
        let budget = EvalBudget::new(EvalBudget::DEFAULT.steps(), 1 << 10);
        let through_range =
            "    var c = 0\n    for i in range(0, n):\n        c := c + 1\n    return c\n";
        for body in [FOR_LOOP, through_range] {
            let mut program = compile_with(&emitting(body), budget);
            assert_eq!(emitted(&mut program, 100_000), Some(Value::Int(100_000)));
        }
        let mut program = compile_with(&emitting("    return len(range(0, n))\n"), budget);
        assert_eq!(emitted(&mut program, 100_000), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_top_level_variable_whose_value_is_cut_refuses_the_program() {
    on_stack(2, || {
        let source = format!(
            "{HEAD}var big = len(range(0, 10000000000))\n\nstream S = T\n    .emit(v: big)\n"
        );
        for refused in [
            Program::compile(&source).err(),
            Program::check(&source).err(),
        ] {
            let message = refused.expect("refused").to_string();
            assert!(message.contains("'big'"), "{message}");
            assert!(message.contains("cut"), "{message}");
        }
        // Under a budget it fits in, the same variable loads.
        let fits =
            format!("{HEAD}var big = len(range(0, 1000))\n\nstream S = T\n    .emit(v: n)\n");
        let mut program = compile(&fits);
        assert_eq!(emitted(&mut program, 1), Some(Value::Int(1)));
        let tight = EvalBudget::new(100, 1 << 20);
        let refused = Program::compile_with(&fits, &CompileOptions::new().eval_budget(tight))
            .expect_err("refused")
            .to_string();
        assert!(refused.contains("steps"), "{refused}");
    });
}

#[test]
fn a_string_doubled_past_the_byte_budget_is_cut() {
    on_stack(2, || {
        let mut program = compile(&emitting(
            "    var s = \"ab\"\n    for i in 0..n:\n        s := s + s\n    return len(s)\n",
        ));
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(2048)));
        let started = Instant::now();
        assert_eq!(emitted(&mut program, 40), None);
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn replace_is_cut_before_it_builds_a_string_past_the_byte_budget() {
    on_stack(2, || {
        let mut program = compile(
            "event T:\n    s: str\n    t: str\n\nstream S = T\n    .emit(v: len(replace(s, \"a\", t)))\n",
        );
        let json = |s: usize, t: usize| {
            format!(r#"{{"s": "{}", "t": "{}"}}"#, "a".repeat(s), "b".repeat(t))
        };
        assert_eq!(
            emitted_for(&mut program, &json(100, 3)),
            Some(Value::Int(300))
        );
        let started = Instant::now();
        assert_eq!(emitted_for(&mut program, &json(250_000, 250_000)), None);
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_process_function_that_emits_past_the_budget_is_cut_and_emits_nothing() {
    on_stack(2, || {
        let mut program = compile(&format!(
            "{HEAD}event Out:\n    i: int\n\nfn burst(n: int):\n    for i in 0..n:\n        emit Out(i: i)\n\nstream P = T\n    .process(burst(n))\n"
        ));
        assert_eq!(program.feed_json("T", br#"{"n": 3}"#).unwrap().len(), 3);
        let started = Instant::now();
        let emits = program.feed_json("T", br#"{"n": 1000000000000}"#).unwrap();
        assert!(emits.is_empty(), "{}", emits.len());
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn an_alert_message_reads_each_placeholder_of_its_template_once() {
    on_stack(2, || {
        let mut program = compile(
            "event T:\n    a: str\n    b: str\n\nstream S = T\n    .alert(message: \"seen {a}\")\n    .emit(v: 1)\n",
        );
        // `a`'s text, put in the message, holds `{b}` 80 000 times: it is
        // not read again.
        let json = format!(
            r#"{{"a": "{}", "b": "{}"}}"#,
            "{b}".repeat(80_000),
            "x".repeat(260_000)
        );
        let started = Instant::now();
        assert_eq!(emitted_for(&mut program, &json), Some(Value::Int(1)));
        assert!(started.elapsed() < Duration::from_secs(30));
    });
}

#[test]
fn filter_and_map_copy_what_their_lambda_reads_once_per_list() {
    on_stack(2, || {
        let items = vec!["\"y\""; 10_000].join(",");
        let json = format!(r#"{{"n": 1, "items": [{items}]}}"#);
        // Each lambda reads the list it goes through.
        for call in [
            "xs.filter(x => len(x) == len(xs[0]))",
            "xs.map(x => len(xs) - len(x))",
        ] {
            let source = format!(
                "{HEAD}fn f(xs: [any]) -> int:\n    return len({call})\n\nstream S = T\n    .emit(v: f(items))\n"
            );
            // The list, 250 KB, is copied once for the call: 2 MiB holds
            // that copy, and would not hold one for each element.
            let budget = EvalBudget::new(EvalBudget::DEFAULT.steps(), 2 << 20);
            let mut program = compile_with(&source, budget);
            let started = Instant::now();
            assert_eq!(emitted_for(&mut program, &json), Some(Value::Int(10_000)));
            assert!(started.elapsed() < Duration::from_secs(2), "{call}");
            assert_eq!(program.losses().calls_cut, 0);
        }
    });
}

#[test]
fn each_program_evaluates_under_its_own_budget() {
    on_stack(2, || {
        let source = emitting(FOR_LOOP);
        assert_eq!(compile(&source).eval_budget(), EvalBudget::DEFAULT);
        let small = EvalBudget::new(1000, 1 << 20);
        let mut tight = compile_with(&source, small);
        assert_eq!(tight.eval_budget(), small);
        let mut roomy = compile(&source);
        // Fed in turn on one thread, each takes its own budget.
        for _ in 0..2 {
            assert_eq!(emitted(&mut tight, 100), Some(Value::Int(100)));
            assert_eq!(emitted(&mut tight, 1000), None);
            assert_eq!(emitted(&mut roomy, 1000), Some(Value::Int(1000)));
        }
        assert_eq!(tight.losses().calls_cut, 2);
        assert_eq!(roomy.losses().calls_cut, 0);
        tight.set_eval_budget(EvalBudget::DEFAULT);
        assert_eq!(emitted(&mut tight, 1000), Some(Value::Int(1000)));
    });
}
