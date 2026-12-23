//! Each evaluation of VPL runs under a budget of steps and bytes, and builds
//! no list or map nested past 64 levels (ADR-009). An evaluation that goes
//! past either is cut, as one whose calls nest past their limit is: nothing
//! in the expression turns it into a value, the `.where()` and the
//! `.select()` drop their event, the `.emit()` emits nothing, and
//! `calls_cut` counts it. A top-level variable whose initial value is cut
//! refuses the program. The tests set small budgets, so that what they
//! feed stays small. Everything runs on a 2 MB thread, a tokio worker's
//! stack, debug builds included.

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

/// A budget of `steps` steps, and the default bytes.
fn steps(steps: u64) -> EvalBudget {
    EvalBudget::new(steps, EvalBudget::DEFAULT.bytes())
}

/// A budget of `bytes` bytes, and the default steps.
fn bytes(bytes: u64) -> EvalBudget {
    EvalBudget::new(EvalBudget::DEFAULT.steps(), bytes)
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

/// `f(n)` counts its loop's passes: `n` of them, three steps each.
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
        assert_eq!(emitted(&mut program, 100), None);
        assert_eq!(program.losses().calls_cut, 2);

        let maps =
            emitting("    var x = {}\n    for i in 0..n:\n        x := {a: x}\n    return 1\n");
        let mut program = compile(&maps);
        assert_eq!(emitted(&mut program, 63), Some(Value::Int(1)));
        assert_eq!(emitted(&mut program, 100), None);
        assert_eq!(program.losses().calls_cut, 1);

        // `push`, `set` and `map` hold what they are given one level down.
        for wrapped in ["push([], x)", "set([0], 0, x)", "[0].map(j => x)"] {
            let body = format!(
                "    var x: any = []\n    for i in 0..n:\n        x := {wrapped}\n    return 1\n"
            );
            let mut program = compile(&emitting(&body));
            assert_eq!(emitted(&mut program, 63), Some(Value::Int(1)), "{wrapped}");
            assert_eq!(emitted(&mut program, 100), None, "{wrapped}");
            assert_eq!(program.losses().calls_cut, 1, "{wrapped}");
        }
    });
}

/// What a function builds is paid for, and what it shares is not. A row is an
/// expression, what an evaluation of it may spend, and what it gives then,
/// `None` when it is cut. By default, each gives something.
#[test]
fn a_function_pays_for_what_it_builds_and_not_for_what_it_shares() {
    on_stack(2, || {
        let text = "t".repeat(100_000);
        let list: Vec<usize> = (0..5_000).rev().collect();
        let json = format!(
            r#"{{"n": 1, "s": "{text}", "xs": {list:?}, "a": {{"{text}": 1}}, "b": {{"{text}": 1}}}}"#
        );
        for (expression, budget, wanted) in [
            // The whole of a text is that text.
            ("len(substring(s, 0, 100000))", bytes(50_000), Some(100_000)),
            ("len(to_string(s))", bytes(50_000), Some(100_000)),
            ("len(substring(s, 0, 90000))", bytes(50_000), None),
            // 5 000 slots take 120 000 bytes.
            ("len(xs.filter(x => x >= 0))", bytes(100_000), None),
            ("len(xs.map(x => 1))", bytes(100_000), None),
            ("len(pop(xs))", bytes(100_000), None),
            ("len(sort(xs))", bytes(130_000), None),
            ("len(flatten([xs, xs]))", bytes(200_000), None),
            ("len(sliding_pairs(xs))", bytes(300_000), None),
            // The name in each map is read, and each number emitted.
            ("a == b", steps(300), None),
            ("xs", steps(1_000), None),
        ] {
            let source = format!("stream S = T\n    .emit(v: {expression}, w: n + 1)\n");
            let given = |budget| {
                let mut program = compile_with(&source, budget);
                let given = emitted_for(&mut program, &json);
                let cut = u64::from(given.is_none());
                assert_eq!(program.losses().calls_cut, cut, "{expression}");
                given
            };
            assert!(given(EvalBudget::DEFAULT).is_some(), "{expression}");
            assert_eq!(given(budget), wanted.map(Value::Int), "{expression}");
        }
    });
}

#[test]
fn a_built_list_pays_for_its_elements_each_time_a_list_takes_it() {
    on_stack(2, || {
        // Each of ten passes builds a list of `n` numbers, then puts it in
        // a list and takes it out again, `k` times: each list that takes it
        // walks it, a step for each element.
        let wrapping = |k: usize| {
            emitting(&format!(
                "    var c = 0\n    for i in 0..10:\n        c := c + len({}range(0, n){})\n    return c\n",
                "[".repeat(k),
                "].first()".repeat(k)
            ))
        };
        let mut program = compile_with(&wrapping(8), steps(3_000));
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(100)));
        assert_eq!(program.losses().calls_cut, 0);
        // Ten times the elements is past the budget, and so are twice the
        // lists.
        assert_eq!(emitted(&mut program, 100), None);
        assert_eq!(program.losses().calls_cut, 1);
        let mut program = compile_with(&wrapping(4), steps(3_000));
        assert_eq!(emitted(&mut program, 40), Some(Value::Int(400)));
        let mut program = compile_with(&wrapping(8), steps(3_000));
        assert_eq!(emitted(&mut program, 40), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_loop_past_the_step_budget_is_cut_and_counted() {
    on_stack(2, || {
        let mut program = compile_with(&emitting(FOR_LOOP), steps(10_000));
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(emitted(&mut program, 5000), None);
        assert_eq!(program.losses().calls_cut, 1);
        // The next event's evaluation has its whole budget.
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn calls_that_double_at_each_level_are_cut_on_steps() {
    on_stack(2, || {
        let mut program = compile_with(
            &emitting("    if n <= 0:\n        return 1\n    return f(n - 1) + f(n - 1)\n"),
            steps(10_000),
        );
        assert_eq!(emitted(&mut program, 5), Some(Value::Int(32)));
        // 8 191 calls.
        assert_eq!(emitted(&mut program, 12), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_while_loop_runs_on_to_the_step_budget() {
    on_stack(2, || {
        let mut program = compile_with(
            &emitting("    var i = 0\n    while i < n:\n        i := i + 1\n    return i\n"),
            steps(10_000),
        );
        assert_eq!(emitted(&mut program, 1000), Some(Value::Int(1000)));
        assert_eq!(program.losses().calls_cut, 0);
        assert_eq!(emitted(&mut program, 5000), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn every_node_of_an_expression_is_a_step() {
    on_stack(2, || {
        // A call of a thousand arguments takes as many steps.
        let ones = vec!["1"; 1000].join(", ");
        let mut program = compile_with(
            &emitting(&format!(
                "    var c = 0\n    for i in 0..n:\n        c := coalesce(c, {ones})\n    return c\n"
            )),
            steps(10_000),
        );
        assert_eq!(emitted(&mut program, 5), Some(Value::Int(0)));
        assert_eq!(emitted(&mut program, 20), None);
        assert_eq!(program.losses().calls_cut, 1);

        // A key of 10 KB, hashed and copied, takes a step per 256 bytes.
        let key = "k".repeat(10_240);
        let mut program = compile_with(
            &emitting(&format!(
                "    var c = 0\n    for i in 0..n:\n        c := len({{\"{key}\": i}})\n    return c\n"
            )),
            steps(1000),
        );
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(1)));
        assert_eq!(emitted(&mut program, 100), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_range_past_the_budget_is_cut_and_counted() {
    on_stack(2, || {
        let budget = bytes(16 << 10);
        let mut program = compile_with(&emitting("    return len(range(0, n))\n"), budget);
        assert_eq!(emitted(&mut program, 100), Some(Value::Int(100)));
        assert_eq!(emitted(&mut program, 1000), None);
        assert_eq!(program.losses().calls_cut, 1);

        let mut program =
            compile_with(&emitting("    var xs = 0..n\n    return len(xs)\n"), budget);
        assert_eq!(emitted(&mut program, 100), Some(Value::Int(100)));
        assert_eq!(emitted(&mut program, 1000), None);
        assert_eq!(program.losses().calls_cut, 1);

        // In a `.where()`, the event is dropped.
        let mut program = compile_with(
            &format!("{HEAD}stream S = T\n    .where(len(range(0, n)) > 0)\n    .emit(v: n)\n"),
            budget,
        );
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(10)));
        assert_eq!(emitted(&mut program, 1000), None);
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
        let budget = bytes(1 << 10);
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
        let source =
            format!("{HEAD}var big = len(range(0, 1000))\n\nstream S = T\n    .emit(v: n)\n");
        // Under the default budget, it loads.
        let mut program = compile(&source);
        assert_eq!(emitted(&mut program, 1), Some(Value::Int(1)));
        // A list takes a step for each of its numbers once, those that it
        // took to build.
        compile(&source.replace("len(range(0, 1000))", "range(0, 600000)"));
        // Past the bytes or the steps of a smaller one, it is refused.
        for (budget, why) in [(bytes(1 << 10), "bytes"), (steps(100), "steps")] {
            let options = CompileOptions::new().eval_budget(budget);
            for refused in [
                Program::compile_with(&source, &options).err(),
                Program::check_with(&source, &options).err(),
            ] {
                let message = refused.expect("refused").to_string();
                assert!(message.contains("'big'"), "{message}");
                assert!(message.contains("cut"), "{message}");
                assert!(message.contains(why), "{message}");
            }
        }
    });
}

/// A variable or an aggregate holds a list for the bytes it was built with,
/// and goes whole into a snapshot or an output: written out in full, it is no
/// larger than the bytes of an evaluation.
#[test]
fn a_value_an_evaluation_gives_is_no_larger_than_its_bytes_written_out_in_full() {
    on_stack(2, || {
        let text = "x".repeat(1000);
        let options = CompileOptions::new().eval_budget(bytes(1 << 20));
        // A string of 1 000 bytes, and a map whose one name takes them: `most`
        // places of it fit.
        for (first, item, most) in [
            (format!("\"{text}\""), "s", 1000),
            (format!("set({{}}, \"{text}\", 1)"), "set({}, s, 1)", 800),
        ] {
            // Each variable is a list of the one before, twice.
            let variables = |turns: usize| {
                let twice = |k| format!("var v{k} = [v{}, v{}]\n", k - 1, k - 1);
                let twice: String = (1..=turns).map(twice).collect();
                format!("{HEAD}var v0 = {first}\n{twice}\nstream S = T\n    .emit(v: n)\n")
            };
            // 512 places of it, then 1 024.
            assert!(Program::compile_with(&variables(9), &options).is_ok());
            let refused = Program::compile_with(&variables(10), &options).err();
            let message = refused.expect("refused").to_string();
            assert!(message.contains("'v10'"), "{message}");
            assert!(message.contains("bytes"), "{message}");

            // A list of it, for a window of one event.
            let source = format!("event T:\n    n: int\n    s: str\n\nstream S = T\n    .window(1)\n    .aggregate(v: last(range(0, n).map(i => {item})))\n    .emit(v: len(v))\n");
            let mut program = compile_with(&source, bytes(1 << 20));
            let t = |n: usize| format!(r#"{{"n": {n}, "s": "{text}"}}"#);
            let fits = Some(Value::Int(most as i64));
            assert_eq!(emitted_for(&mut program, &t(most)), fits);
            assert_eq!(program.losses().calls_cut, 0);
            program.feed_json("T", t(most + 100).as_bytes()).unwrap();
            assert_eq!(program.losses().calls_cut, 1);
            assert_eq!(emitted_for(&mut program, &t(most)), fits);
            assert_eq!(program.losses().calls_cut, 1);
        }
    });
}

/// The events of one evaluation share a string that each of them holds, and
/// take at most the bytes of an evaluation all together, each written out in
/// full: about 1 700 bytes for one of these.
#[test]
fn an_evaluation_emits_at_most_its_bytes_written_out_in_full() {
    on_stack(2, || {
        let source = "event T:\n    n: int\n    s: str\n\nevent E:\n    i: int\n    s: str\n\nfn each(n: int, s: str):\n    for i in 0..n:\n        emit E(i: i, s: s)\n\nstream S = T\n    .process(each(n, s))\n";
        let mut program = compile_with(source, bytes(1 << 20));
        let mut given = |n: usize| {
            let json = format!(r#"{{"n": {n}, "s": "{}"}}"#, "x".repeat(1000));
            let events = program.feed_json("T", json.as_bytes()).unwrap().len();
            (events, program.losses().calls_cut)
        };
        assert_eq!(given(600), (600, 0));
        assert_eq!(given(700), (0, 1));
        assert_eq!(given(600), (600, 1));
    });
}

#[test]
fn a_string_doubled_past_the_byte_budget_is_cut() {
    on_stack(2, || {
        let mut program = compile_with(
            &emitting(
                "    var s = \"ab\"\n    for i in 0..n:\n        s := s + s\n    return len(s)\n",
            ),
            bytes(64 << 10),
        );
        assert_eq!(emitted(&mut program, 10), Some(Value::Int(2048)));
        // 2 MB.
        assert_eq!(emitted(&mut program, 20), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn replace_is_cut_before_it_builds_a_string_past_the_byte_budget() {
    on_stack(2, || {
        let mut program = compile_with(
            "event T:\n    s: str\n    t: str\n\nstream S = T\n    .emit(v: len(replace(s, \"a\", t)))\n",
            bytes(64 << 10),
        );
        let json = |s: usize, t: usize| {
            format!(r#"{{"s": "{}", "t": "{}"}}"#, "a".repeat(s), "b".repeat(t))
        };
        assert_eq!(
            emitted_for(&mut program, &json(100, 3)),
            Some(Value::Int(300))
        );
        // 100 KB.
        assert_eq!(emitted_for(&mut program, &json(1000, 100)), None);
        assert_eq!(program.losses().calls_cut, 1);
    });
}

#[test]
fn a_process_function_that_emits_past_the_budget_is_cut_and_emits_nothing() {
    on_stack(2, || {
        let source = format!(
            "{HEAD}event Out:\n    i: int\n\nfn burst(n: int):\n    for i in 0..n:\n        emit Out(i: i)\n\nstream P = T\n    .process(burst(n))\n"
        );
        // Past its steps, then past its bytes: each emitted event is paid
        // for at the size it takes once emitted.
        for budget in [steps(1000), bytes(64 << 10)] {
            let mut program = compile_with(&source, budget);
            assert_eq!(program.feed_json("T", br#"{"n": 3}"#).unwrap().len(), 3);
            let emits = program.feed_json("T", br#"{"n": 2000}"#).unwrap();
            assert!(emits.is_empty(), "{}", emits.len());
            assert_eq!(program.losses().calls_cut, 1);
        }
    });
}

#[test]
fn a_select_whose_field_is_cut_drops_its_event() {
    on_stack(2, || {
        let source = format!(
            "{HEAD}fn spin(n: int) -> int:\n{FOR_LOOP}\nfn nest(n: int) -> int:\n    var x = []\n    for i in 0..n:\n        x := [x]\n    return n\n\nstream S = T\n    .select(a: FIELD, b: 7)\n    .where(a is null)\n    .emit(v: b)\n\nstream R = T\n    .select(a: FIELD, b: n)\n    .emit(v: b)\n"
        );
        // Cut on steps, then on a list nested past 64 levels.
        for (field, n) in [("spin(n)", 5000), ("nest(n)", 70)] {
            let mut program = compile_with(&source.replace("FIELD", field), steps(10_000));
            let emits = program
                .feed_json("T", format!(r#"{{"n": {n}}}"#).as_bytes())
                .unwrap();
            assert!(emits.is_empty(), "{field}: {emits:?}");
            assert_eq!(program.losses().calls_cut, 2, "{field}");
            // A field that has a value passes the event on.
            let emits = program.feed_json("T", br#"{"n": 3}"#).unwrap();
            assert_eq!(emits.len(), 1, "{field}: {emits:?}");
            assert_eq!(emits[0].event.data.get("v"), Some(&Value::Int(3)));
            assert_eq!(program.losses().calls_cut, 2, "{field}");
        }
    });
}

#[test]
fn an_alert_message_past_the_budget_is_cut_and_counted() {
    on_stack(2, || {
        let source = "event T:\n    a: str\n\nstream S = T\n    .alert(message: \"{a} {a} {a} {a}\")\n    .emit(v: 1)\n";
        let mut program = compile_with(source, bytes(1 << 10));
        let json = |len: usize| format!(r#"{{"a": "{}"}}"#, "x".repeat(len));
        // The event goes on, with its message or without.
        assert_eq!(emitted_for(&mut program, &json(100)), Some(Value::Int(1)));
        assert_eq!(program.losses().calls_cut, 0);
        // Four times 300 bytes do not fit in 1 KiB.
        assert_eq!(emitted_for(&mut program, &json(300)), Some(Value::Int(1)));
        assert_eq!(program.losses().calls_cut, 1);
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
