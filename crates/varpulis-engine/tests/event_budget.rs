//! One input event may spend so much across all the evaluations it causes,
//! in every stream and every run of a pattern it reaches: the steps of
//! those evaluations, and the bytes of the events they emit, the values in
//! their fields included (ADR-009). An evaluation starts with the lesser of
//! its own budget and what the input event has left; one that goes past
//! what the input event has left is cut and counted in `calls_cut`. Each
//! event fed is an input event, as is each window time closes. The tests
//! set small budgets, so that what they feed stays small. Everything runs
//! on a 2 MB thread, a tokio worker's stack, debug builds included.

use varpulis_engine::{CompileOptions, EvalBudget, Program, Value};

fn on_stack(megabytes: usize, run: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(megabytes << 20)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}

fn compile_with(source: &str, options: &CompileOptions) -> Program {
    Program::check(source).unwrap_or_else(|e| panic!("{e}"));
    Program::compile_with(source, options).unwrap_or_else(|e| panic!("{e}"))
}

/// Each input event under `budget`, each evaluation under the default.
fn per_event(budget: EvalBudget) -> CompileOptions {
    CompileOptions::new().event_budget(budget)
}

/// The values of field `name` in what `program` emits for `json`, an event
/// of type `event_type`.
fn fed(program: &mut Program, event_type: &str, json: &str, name: &str) -> Vec<Value> {
    program
        .feed_json(event_type, json.as_bytes())
        .unwrap()
        .iter()
        .filter_map(|e| e.event.data.get(name).cloned())
        .collect()
}

/// `spin(n)` counts its loop's passes: `n` of them, three steps each.
const SPIN: &str = "fn spin(n: int) -> int:\n    var c = 0\n    for i in 0..n:\n        c := c + 1\n    return c\n";

/// Stage `S` emits `n` events for each `T`, and stage `R` ten for each of
/// those, each with its `i`.
const FAN_OUT: &str = "event T:\n    n: int\n\nevent E:\n    i: int\n\nfn many(n: int):\n    for i in 0..n:\n        emit E(i: i)\n\nstream S = T\n    .process(many(n))\n\nstream R = S\n    .process(many(10))\n";

#[test]
fn chained_process_stages_past_the_input_events_budget_are_cut() {
    on_stack(2, || {
        // Past its steps, then past the bytes of the events it emits.
        for budget in [
            EvalBudget::new(2_000, EvalBudget::EVENT_DEFAULT.bytes()),
            EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 128 << 10),
        ] {
            let mut program = compile_with(FAN_OUT, &per_event(budget));
            assert_eq!(program.event_budget(), budget);
            // Ten events from S, a hundred from R.
            assert_eq!(fed(&mut program, "T", r#"{"n": 10}"#, "i").len(), 110);
            assert_eq!(program.losses().calls_cut, 0);
            // A hundred from S, then R's calls until the input event's
            // budget runs out: those past it are cut, and emit nothing.
            let emitted = fed(&mut program, "T", r#"{"n": 100}"#, "i").len();
            assert!((100..1100).contains(&emitted), "{budget:?}: {emitted}");
            let cut = program.losses().calls_cut;
            assert!(cut > 0, "{budget:?}");
            assert_eq!(emitted, 1100 - 10 * cut as usize, "{budget:?}");
            // The next input event has its whole budget.
            assert_eq!(fed(&mut program, "T", r#"{"n": 10}"#, "i").len(), 110);
            assert_eq!(program.losses().calls_cut, cut, "{budget:?}");
        }
    });
}

/// Stage `S` emits `n` events for each `T`, each with a copy of the `T`'s
/// `s`, and stage `R` one for each of those, with a value of the same size
/// in `r`, as `op` gives it.
fn held_values(op: &str) -> String {
    format!(
        "event T:\n    n: int\n    s: str\n\nevent E:\n    i: int\n    s: str\n\nevent F:\n    r: str\n\nfn many(n: int, s: str):\n    for i in 0..n:\n        emit E(i: i, s: s)\n\nfn one(s: str):\n    emit F(r: s)\n\nstream S = T\n    .process(many(n, s))\n\nstream R = S\n    {op}\n"
    )
}

#[test]
fn the_values_of_the_events_emitted_count_against_the_input_events_bytes() {
    on_stack(2, || {
        let t = |n: usize| format!(r#"{{"n": {n}, "s": "{}"}}"#, "x".repeat(1000));
        for op in [
            // An `.emit()` that computes its field, one that copies it, and
            // an `emit` statement.
            ".emit(r: upper(s))",
            ".emit(r: s)",
            ".process(one(s))",
        ] {
            let source = held_values(op);
            let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
            let mut program = compile_with(&source, &per_event(budget));
            // Each event emitted holds a value of 1 000 bytes, beside the
            // event, its table and its names, which take less: the twenty
            // events of ten fit in the input event's 64 KiB.
            assert_eq!(fed(&mut program, "T", &t(10), "r").len(), 10, "{op}");
            assert_eq!(program.losses().calls_cut, 0, "{op}");
            // Thirty from `S` fit, with their values. Those of `R` after
            // them go past the input event's bytes: they are cut, and emit
            // nothing.
            let emitted = fed(&mut program, "T", &t(30), "r").len();
            assert!((1..30).contains(&emitted), "{op}: {emitted}");
            let cut = program.losses().calls_cut;
            assert_eq!(emitted + cut as usize, 30, "{op}");
            // The next input event has its whole budget.
            assert_eq!(fed(&mut program, "T", &t(10), "r").len(), 10, "{op}");
            assert_eq!(program.losses().calls_cut, cut, "{op}");
        }
    });
}

#[test]
fn open_runs_whose_condition_loops_are_cut_past_the_input_events_budget() {
    on_stack(2, || {
        // The match emits a literal: an `.emit()` that computes nothing,
        // whose event the input event's bytes pay for.
        let source = format!(
            "event A:\n    k: int\n\nevent B:\n    n: int\n\n{SPIN}\nstream P = A as a\n    -> B where spin(n) > a.k as b\n    .within(1h)\n    .emit(matched: 1)\n"
        );
        let mut program = compile_with(&source, &per_event(EvalBudget::new(2_000, 1 << 20)));
        let a = |k: i64| format!(r#"{{"@timestamp": "2026-12-12T10:00:00Z", "k": {k}}}"#);
        let b = |n: i64| format!(r#"{{"@timestamp": "2026-12-12T10:01:00Z", "n": {n}}}"#);
        for k in 0..10 {
            assert!(fed(&mut program, "A", &a(k), "matched").is_empty());
        }
        // Each of the ten runs evaluates `spin(100)`, about 300 steps: the
        // conditions past the input event's 2 000 steps are cut, the event
        // counted once.
        let matched = fed(&mut program, "B", &b(100), "matched");
        assert!((1..10).contains(&matched.len()), "{matched:?}");
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn an_emit_or_a_select_whose_fields_together_pass_the_evaluation_budget_is_cut() {
    on_stack(2, || {
        for op in [
            ".emit(a: spin(n), b: spin(n))",
            ".select(a: spin(n), b: spin(n))\n    .emit(a: a, b: b)",
        ] {
            let source = format!("event T:\n    n: int\n\n{SPIN}\nstream S = T\n    {op}\n");
            let options = CompileOptions::new().eval_budget(EvalBudget::new(1_000, 1 << 20));
            let mut program = compile_with(&source, &options);
            // Each field takes about 300 steps: both fit in 1 000.
            assert_eq!(
                fed(&mut program, "T", r#"{"n": 100}"#, "a"),
                vec![Value::Int(100)]
            );
            // About 600 each: either alone fits, the two together do not.
            assert!(
                fed(&mut program, "T", r#"{"n": 200}"#, "a").is_empty(),
                "{op}"
            );
            assert_eq!(program.losses().calls_cut, 1, "{op}");
        }
    });
}

#[test]
fn a_print_whose_text_passes_the_byte_budget_is_cut_and_counted() {
    on_stack(2, || {
        // Each float writes 309 digits; its slot in the list takes 24 bytes.
        let source = "event T:\n    n: int\n    x: float\n\nstream S = T\n    .print(range(0, n).map(i => x))\n    .emit(v: n)\n";
        let options = CompileOptions::new().eval_budget(EvalBudget::new(1_000_000, 256 << 10));
        let mut program = compile_with(source, &options);
        let json = |n: usize| format!(r#"{{"n": {n}, "x": 1e308}}"#);
        // A text of 31 KB, paid with each allocation it grows into.
        assert_eq!(
            fed(&mut program, "T", &json(100), "v"),
            vec![Value::Int(100)]
        );
        assert_eq!(program.losses().calls_cut, 0);
        // 1 000 floats: the lists take about 50 KB, the text 311 KB. The
        // event goes on down the stream.
        assert_eq!(
            fed(&mut program, "T", &json(1000), "v"),
            vec![Value::Int(1000)]
        );
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn an_evaluation_cut_on_its_own_budget_leaves_the_rest_to_the_other_streams() {
    on_stack(2, || {
        let source = format!(
            "event T:\n    n: int\n\n{SPIN}\nstream First = T\n    .where(spin(n) > 0)\n    .emit(v: 1)\n\nstream Second = T\n    .where(spin(100) > 0)\n    .emit(v: 2)\n"
        );
        // `First` is cut on its own 1 000 steps, which the input event
        // pays; `Second` needs about 300 of the 500 left.
        let options = CompileOptions::new()
            .eval_budget(EvalBudget::new(1_000, 1 << 20))
            .event_budget(EvalBudget::new(1_500, 1 << 20));
        let mut program = compile_with(&source, &options);
        assert_eq!(
            fed(&mut program, "T", r#"{"n": 1000}"#, "v"),
            vec![Value::Int(2)]
        );
        assert_eq!(program.losses().calls_cut, 1);
        assert_eq!(
            fed(&mut program, "T", r#"{"n": 10}"#, "v"),
            vec![Value::Int(1), Value::Int(2)]
        );
    });
}

#[test]
fn each_window_time_closes_is_an_input_event_of_its_own() {
    on_stack(2, || {
        let source = format!(
            "event T:\n    k: str\n    n: int\n\n{SPIN}\nstream W = T\n    .partition_by(k)\n    .window(1m)\n    .aggregate(k: last(k), n: last(n))\n    .where(spin(n) > 0)\n    .emit(k: k)\n"
        );
        // Each window's `.where()` takes about 300 steps of 500.
        let mut program = compile_with(&source, &per_event(EvalBudget::new(500, 1 << 20)));
        let t = |time: &str, k: &str| {
            format!(r#"{{"@timestamp": "2026-12-12T{time}Z", "k": "{k}", "n": 100}}"#)
        };
        for k in ["a", "b", "c", "d"] {
            assert!(fed(&mut program, "T", &t("10:00:00", k), "k").is_empty());
        }
        // One event moves the clock past the four windows, which close at once.
        let closed = fed(&mut program, "T", &t("10:02:00", "e"), "k");
        assert_eq!(closed.len(), 4, "{closed:?}");
        assert_eq!(program.losses().calls_cut, 0);
    });
}

#[test]
fn each_program_handles_its_input_events_under_its_own_budget() {
    on_stack(2, || {
        let program = Program::compile(FAN_OUT).unwrap();
        assert_eq!(program.event_budget(), EvalBudget::EVENT_DEFAULT);
        assert_eq!(
            CompileOptions::new().event_budget,
            EvalBudget::EVENT_DEFAULT
        );
        let small = EvalBudget::new(2_000, 1 << 20);
        let mut tight = compile_with(FAN_OUT, &per_event(small));
        let mut roomy = Program::compile(FAN_OUT).unwrap();
        // Fed in turn on one thread, each takes its own budget.
        for _ in 0..2 {
            assert!(fed(&mut tight, "T", r#"{"n": 100}"#, "i").len() < 1100);
            assert_eq!(fed(&mut roomy, "T", r#"{"n": 100}"#, "i").len(), 1100);
        }
        assert_eq!(roomy.losses().calls_cut, 0);
        tight.set_event_budget(EvalBudget::EVENT_DEFAULT);
        assert_eq!(fed(&mut tight, "T", r#"{"n": 100}"#, "i").len(), 1100);
    });
}
