//! One input event may spend so much across all the evaluations it causes,
//! in every stream and every run of a pattern it reaches: the steps of
//! those evaluations, and the bytes of the events they emit, the values in
//! their fields included, of the matches of patterns and joins, and of the
//! copies of events the engine holds until it is done (ADR-009). An
//! evaluation starts with the lesser of its own budget and what the input
//! event has left; one that goes past what the input event has left is cut
//! and counted in `calls_cut`, as is a match or a copy past its bytes. Each
//! event fed is an input event, as is each window time closes, and the
//! matches it completes at one deadline. The tests set small budgets, so that
//! what they feed stays small. Everything runs on a 2 MB thread, a tokio
//! worker's stack, debug builds included.

use std::time::{Duration, Instant};

use varpulis_engine::{CompileOptions, Emit, EvalBudget, Event, Program, Value};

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

/// Stage `S` emits `n` events of type `E` for each `T`, and stage `R`,
/// which reads `E`, ten of type `G` for each of those, each with its `i`.
const FAN_OUT: &str = "event T:\n    n: int\n\nevent E:\n    i: int\n\nevent G:\n    i: int\n\nfn many(n: int):\n    for i in 0..n:\n        emit E(i: i)\n\nfn more(n: int):\n    for i in 0..n:\n        emit G(i: i)\n\nstream S = T\n    .process(many(n))\n\nstream R = E\n    .process(more(10))\n";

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

/// Stage `S` emits `n` events of type `E` for each `T`, each with a copy
/// of the `T`'s `s`, and stage `R`, which reads `E`, one for each of those,
/// with a value of the same size in `r`, as `op` gives it.
fn held_values(op: &str) -> String {
    format!(
        "event T:\n    n: int\n    s: str\n\nevent E:\n    i: int\n    s: str\n\nevent F:\n    r: str\n\nfn many(n: int, s: str):\n    for i in 0..n:\n        emit E(i: i, s: s)\n\nfn one(s: str):\n    emit F(r: s)\n\nstream S = T\n    .process(many(n, s))\n\nstream R = E\n    {op}\n"
    )
}

/// `R`'s `op` holds a value of 1 000 bytes in each event it emits: what
/// one input event's 65 KiB holds of them.
fn values_count_against_the_input_events_bytes(op: &'static str) {
    on_stack(2, move || {
        let t = |n: usize| format!(r#"{{"n": {n}, "s": "{}"}}"#, "x".repeat(1000));
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 65 << 10);
        let mut program = compile_with(&held_values(op), &per_event(budget));
        // Each event emitted holds a value of 1 000 bytes, beside the event,
        // its table and its names, which take less: the twenty events of
        // ten fit in the input event's 65 KiB.
        assert_eq!(fed(&mut program, "T", &t(10), "r").len(), 10, "{op}");
        assert_eq!(program.losses().calls_cut, 0, "{op}");
        // Thirty from `S` fit, with their values, about 52 KB. Eight of
        // `R`'s fit the rest; the 22 after them go past the input event's
        // bytes: they are cut, and emit nothing.
        let emitted = fed(&mut program, "T", &t(30), "r").len();
        assert_eq!((emitted, program.losses().calls_cut), (8, 22), "{op}");
        // The next input event has its whole budget.
        assert_eq!(fed(&mut program, "T", &t(10), "r").len(), 10, "{op}");
        assert_eq!(program.losses().calls_cut, 22, "{op}");
    });
}

/// The events `R` emits, with `op`, for one `T` whose `s` takes 1 000 bytes
/// and whose `n` is 30, under 64 KiB for the input event.
fn r_emits(op: &str) -> usize {
    let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
    let mut program = compile_with(&held_values(op), &per_event(budget));
    let json = format!(r#"{{"n": 30, "s": "{}"}}"#, "x".repeat(1000));
    let out = program.feed_json("T", json.as_bytes()).unwrap();
    out.iter()
        .filter(|e| matches!(&*e.event.event_type, "R" | "F"))
        .count()
}

#[test]
fn fewer_events_holding_a_string_fit_the_input_events_bytes_than_holding_a_number() {
    on_stack(2, || {
        // Each of `R`'s events holds its value against the input event's
        // bytes, whether an `.emit()` computes it or copies it, or an `emit`
        // statement builds it: fewer than half as many fit when it is a
        // string of 1 000 bytes as when it is a number.
        let number = r_emits(".emit(r: i)");
        for op in [".emit(r: upper(s))", ".emit(r: s)", ".process(one(s))"] {
            let string = r_emits(op);
            assert!(
                2 * string < number,
                "{op}: {string} events, against {number} for a number"
            );
        }
    });
}

#[test]
fn the_values_an_emit_computes_count_against_the_input_events_bytes() {
    values_count_against_the_input_events_bytes(".emit(r: upper(s))");
}

#[test]
fn the_values_an_emit_copies_count_against_the_input_events_bytes() {
    values_count_against_the_input_events_bytes(".emit(r: s)");
}

#[test]
fn the_values_an_emit_statement_emits_count_against_the_input_events_bytes() {
    values_count_against_the_input_events_bytes(".process(one(s))");
}

/// Stage `S` emits `n` events for each `T`, each with a copy of the `T`'s
/// `s`.
const EMITS: &str = "connector Out = console()\n\nevent T:\n    n: int\n    s: str\n\nevent E:\n    i: int\n    s: str\n\nfn many(n: int, s: str):\n    for i in 0..n:\n        emit E(i: i, s: s)\n\nstream S = T\n    .process(many(n, s))\n";

/// What `program` returns for one `T` whose `s` takes 1 000 bytes: the
/// events, and the bytes of the strings in their field `s`, each a buffer
/// of its own.
fn held_strings(program: &mut Program, n: usize) -> (usize, usize) {
    let json = format!(r#"{{"n": {n}, "s": "{}"}}"#, "x".repeat(1000));
    let out = program.feed_json("T", json.as_bytes()).unwrap();
    let bytes = out
        .iter()
        .filter_map(|e| match e.event.data.get("s") {
            Some(Value::Str(s)) => Some(s.len()),
            _ => None,
        })
        .sum();
    (out.len(), bytes)
}

#[test]
fn the_copies_that_feed_returns_come_off_the_input_events_bytes() {
    on_stack(2, || {
        // Three streams read `S`'s events, of type `E`, and pass them on to
        // a sink: what `feed` returns holds `S`'s event and a copy for
        // three of the four streams that send it.
        let mut source = EMITS.to_string();
        for k in 1..=3 {
            source.push_str(&format!(
                "\nstream P{k} = E\n    .where(i >= 0)\n    .to(Out)\n"
            ));
        }
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
        let mut program = compile_with(&source, &per_event(budget));
        // Five events of `S` and their fifteen copies, each about 1.7 KB,
        // fit in 64 KiB.
        assert_eq!(held_strings(&mut program, 5), (20, 20_000));
        assert_eq!(program.losses().calls_cut, 0);
        // Thirty events of `S` fit, with their values, and some of their
        // ninety copies: those past the input event's bytes are not made,
        // and each counts in `calls_cut`.
        let (events, bytes) = held_strings(&mut program, 30);
        let cut = program.losses().calls_cut;
        assert!(cut > 0, "{events} events, {bytes} bytes");
        assert!(
            bytes as u64 <= budget.bytes(),
            "{events} events, {bytes} bytes"
        );
        assert_eq!(events + cut as usize, 120);
    });
}

/// Streams `A1`, `B1` read `S`'s events, of type `E`; at each layer below,
/// `A{l}` and `B{l}` each merge both streams of the layer above. Every
/// stream passes its events on to a sink, unchanged: the events each `S`
/// event becomes double at each layer.
fn lattice(depth: usize) -> String {
    let mut source = EMITS.to_string();
    source.push_str("\nstream A1 = E\n    .where(i >= 0)\n    .to(Out)\n\nstream B1 = E\n    .where(i >= 0)\n    .to(Out)\n");
    for l in 2..=depth {
        let p = l - 1;
        for name in ["A", "B"] {
            source.push_str(&format!(
                "\nstream {name}{l} = merge(\n    stream {name}{l}x = A{p} .where(i >= 0),\n    stream {name}{l}y = B{p} .where(i >= 0)\n)\n    .to(Out)\n"
            ));
        }
    }
    source
}

#[test]
fn the_copies_passed_down_each_path_of_a_program_come_off_the_input_events_bytes() {
    on_stack(2, || {
        // One event of `S`, whose string takes 1 000 bytes, about 1.7 KB of
        // the input event's 64 KiB with the rest of it, and a copy of it for
        // each stream that passes it on under its own name: one per path
        // down the lattice, 2^(depth + 1) - 2 of them.
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
        for (depth, fits) in [(4, true), (6, false), (8, false)] {
            let mut program = compile_with(&lattice(depth), &per_event(budget));
            let (events, bytes) = held_strings(&mut program, 1);
            let cut = program.losses().calls_cut;
            assert!(
                bytes as u64 <= budget.bytes(),
                "depth {depth}: {events} events, {bytes} bytes"
            );
            if fits {
                assert_eq!((events, cut), ((1 << (depth + 1)) - 1, 0), "depth {depth}");
            } else {
                // Past the input event's bytes, a copy is not made, the event
                // goes no further down its path, and it counts in `calls_cut`.
                assert!(cut > 0, "depth {depth}: {events} events");
            }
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

/// An evaluation cut on its own steps takes no more of the input event's
/// than they are: the input event's other evaluations go on with the rest,
/// and the next input event has its whole budget.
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
fn an_evaluation_cut_takes_from_the_input_event_only_the_steps_it_took() {
    on_stack(2, || {
        let source = format!(
            "event T:\n    n: int\n\n{SPIN}\nstream First = T\n    .where(len(range(0, n)) > 0)\n    .emit(v: 1)\n\nstream Second = T\n    .where(spin(300) > 0)\n    .emit(v: 2)\n"
        );
        // `First` pays for its list of 100 000 numbers at once: it is cut on
        // its own 1 000 steps, with nearly all of them left, and takes from
        // the input event's 1 500 only the few it took. `Second` needs about
        // 900 steps, more than the 500 that taking the whole 1 000 would
        // have left.
        let options = CompileOptions::new()
            .eval_budget(EvalBudget::new(1_000, 1 << 20))
            .event_budget(EvalBudget::new(1_500, 1 << 20));
        let mut program = compile_with(&source, &options);
        assert_eq!(
            fed(&mut program, "T", r#"{"n": 100000}"#, "v"),
            vec![Value::Int(2)]
        );
        assert_eq!(program.losses().calls_cut, 1);
    });
}

/// A window for each key, whose `.where()` takes about 300 steps of the 500
/// an input event may spend.
fn a_window_by_key() -> Program {
    let source = format!(
        "event T:\n    k: str\n    n: int\n\n{SPIN}\nstream W = T\n    .partition_by(k)\n    .window(1m)\n    .aggregate(k: last(k), n: last(n))\n    .where(spin(n) > 0)\n    .emit(k: k)\n"
    );
    compile_with(&source, &per_event(EvalBudget::new(500, 1 << 20)))
}

#[test]
fn each_window_time_closes_is_an_input_event_of_its_own() {
    on_stack(2, || {
        let mut program = a_window_by_key();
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
fn each_window_the_end_of_the_input_closes_is_an_input_event_of_its_own() {
    on_stack(2, || {
        let mut program = a_window_by_key();
        for k in ["a", "b", "c", "d"] {
            let json = format!(r#"{{"@timestamp": "2026-12-12T10:00:00Z", "k": "{k}", "n": 100}}"#);
            assert!(fed(&mut program, "T", &json, "k").is_empty());
        }
        // The input ends with the four windows open.
        let closed = program.end_of_input().unwrap();
        let mut keys: Vec<_> = closed.iter().map(|e| e.event.data.get("k")).collect();
        keys.sort_by_key(|k| format!("{k:?}"));
        let wanted = ["a", "b", "c", "d"].map(Value::str);
        assert_eq!(keys, wanted.iter().map(Some).collect::<Vec<_>>());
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

/// `EMITS` without its stream `S`, for streams of their own.
fn emits_without_s() -> String {
    EMITS.replace("stream S = T\n    .process(many(n, s))\n", "")
}

#[test]
fn the_bytes_of_the_events_a_cut_evaluation_drops_go_back_to_the_other_streams() {
    on_stack(2, || {
        // `A` emits twenty events, then is cut on its own 50 000 steps: it
        // emits nothing, and the bytes its events took go back to the input
        // event. `B` emits its twenty, about 1.7 KB each, which the input
        // event's 64 KiB hold beside nothing of `A`'s.
        let source = format!(
            "{}\nevent F:\n    i: int\n    s: str\n\nfn first(n: int, s: str):\n    for i in 0..n:\n        emit F(i: i, s: s)\n    var c = 0\n    for j in 0..100000:\n        c := c + 1\n\nstream A = T\n    .process(first(n, s))\n\nstream B = T\n    .process(many(n, s))\n",
            emits_without_s()
        );
        let options = CompileOptions::new()
            .eval_budget(EvalBudget::new(50_000, 1 << 20))
            .event_budget(EvalBudget::new(1_000_000, 64 << 10));
        let mut program = compile_with(&source, &options);
        let json = format!(r#"{{"n": 20, "s": "{}"}}"#, "x".repeat(1000));
        let out = program.feed_json("T", json.as_bytes()).unwrap();
        let of_type = |t: &str| out.iter().filter(|e| &*e.event.event_type == t).count();
        assert_eq!(
            (of_type("F"), of_type("E"), program.losses().calls_cut),
            (0, 20, 1)
        );
    });
}

#[test]
fn a_stream_alone_emits_its_twenty_events_within_the_input_events_bytes() {
    on_stack(2, || {
        let source = format!(
            "{}\nstream B = T\n    .process(many(n, s))\n",
            emits_without_s()
        );
        let options = CompileOptions::new()
            .eval_budget(EvalBudget::new(50_000, 1 << 20))
            .event_budget(EvalBudget::new(1_000_000, 64 << 10));
        let mut program = compile_with(&source, &options);
        let json = format!(r#"{{"n": 20, "s": "{}"}}"#, "x".repeat(1000));
        let out = program.feed_json("T", json.as_bytes()).unwrap();
        assert_eq!(
            out.iter().filter(|e| &*e.event.event_type == "E").count(),
            20
        );
        assert_eq!(program.losses().calls_cut, 0);
    });
}

#[test]
fn an_emit_or_a_select_cut_after_paying_for_its_event_gives_its_bytes_back() {
    on_stack(2, || {
        // `A`'s event has 61 fields, about 7 KB as an emitted event, paid
        // before its last field, `spin(n)`, is cut on its own 1 000 steps:
        // the bytes go back to the input event. `B` copies a string of 3 000
        // bytes into its event, about 3.6 KB, which the input event's 8 KiB
        // hold beside nothing of `A`'s.
        let fields = (0..60)
            .map(|i| format!("f{i}: 0"))
            .collect::<Vec<_>>()
            .join(", ");
        for op in [
            format!(".emit({fields}, z: spin(n))"),
            format!(".select({fields}, z: spin(n))\n    .emit(z: z)"),
        ] {
            let source = format!(
                "event T:\n    n: int\n    s: str\n\n{SPIN}\nstream A = T\n    {op}\n\nstream B = T\n    .emit(s: s)\n"
            );
            let options = CompileOptions::new()
                .eval_budget(EvalBudget::new(1_000, 1 << 20))
                .event_budget(EvalBudget::new(1_000_000, 8 << 10));
            let mut program = compile_with(&source, &options);
            let json = format!(r#"{{"n": 1000, "s": "{}"}}"#, "x".repeat(3000));
            let out = program.feed_json("T", json.as_bytes()).unwrap();
            let types: Vec<&str> = out.iter().map(|e| &*e.event.event_type).collect();
            assert_eq!(types, vec!["B"], "{op}");
            assert_eq!(program.losses().calls_cut, 1, "{op}");
        }
    });
}

#[test]
fn each_window_time_closes_holds_the_copies_of_its_events_within_its_own_bytes() {
    on_stack(2, || {
        // `W` emits an event for each window it closes, with a string of
        // 1 000 bytes, about 1.7 KB; three streams pass it on to a sink, and
        // the output takes a copy for three of the four that send it. Each
        // window closed is an input event, whose 4 KiB hold its event and one
        // copy: the two copies past them are not made, each counted.
        let mut source = String::from(
            "connector Out = console()\n\nevent T:\n    k: str\n    s: str\n\nstream W = T\n    .partition_by(k)\n    .window(1m)\n    .aggregate(k: last(k), s: last(s))\n    .emit(k: k, s: s)\n",
        );
        for p in 1..=3 {
            source.push_str(&format!("\nstream P{p} = W\n    .to(Out)\n"));
        }
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 4 << 10);
        let mut program = compile_with(&source, &per_event(budget));
        let t = |time: &str, k: &str| {
            format!(
                r#"{{"@timestamp": "2026-12-12T{time}Z", "k": "{k}", "s": "{}"}}"#,
                "x".repeat(1000)
            )
        };
        for k in ["a", "b", "c", "d"] {
            assert!(fed(&mut program, "T", &t("10:00:00", k), "k").is_empty());
        }
        // One event moves the clock past the four windows, which close at once.
        let closed = fed(&mut program, "T", &t("10:02:00", "e"), "k");
        for k in ["a", "b", "c", "d"] {
            let of_k = closed.iter().filter(|v| **v == Value::str(k)).count();
            assert_eq!(of_k, 2, "{closed:?}");
        }
        assert_eq!(closed.len(), 8);
        assert_eq!(program.losses().calls_cut, 8);
    });
}

#[test]
fn each_event_of_a_fed_batch_has_its_own_budget() {
    on_stack(2, || {
        let source = format!(
            "event T:\n    n: int\n\n{SPIN}\nstream S = T\n    .where(spin(n) > 0)\n    .emit(v: n)\n"
        );
        // About 600 steps an event, of each input event's 1 000.
        let mut program = compile_with(&source, &per_event(EvalBudget::new(1_000, 1 << 20)));
        let t = || varpulis_engine::event_from_json("T", br#"{"n": 200}"#).unwrap();
        let out = program.feed_batch(vec![t(), t()]).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(program.losses().calls_cut, 0);
    });
}

/// `n` streams, the first of which pairs the events of type `A`, each with the
/// next, and each other one the matches of the stream above it. A match has
/// the fields of the two that it takes, so it is larger than they are. `Out`
/// says when the last stream gives one: at each event from the `n + 1`th on.
fn pairs(n: usize) -> String {
    chain("S", n, |name, above| {
        format!("stream {name} = {above} as x\n    -> {above} as y\n    .within(1h)\n")
    })
}

/// `n` joins, the first of `A` with `B`, and each other one of the join above
/// it with `B`. A match has the fields of the one that it takes, under their
/// names and under that of its join, so it is larger than that one. `Out` says
/// when the last join gives one: at a `B` after an `A`.
fn joins(n: usize) -> String {
    chain("J", n, |name, above| {
        format!("stream {name} = join({above}, B)\n    .on({above}.k == B.k)\n    .window(1m)\n")
    })
}

fn chain(name: &str, n: usize, stream: impl Fn(&str, &str) -> String) -> String {
    let mut above = "A".to_string();
    let mut source = String::new();
    for level in 1..=n {
        let name = format!("{name}{level}");
        source += &format!("{}\n", stream(&name, &above));
        above = name;
    }
    source + &format!("stream Out = {above}\n    .emit(level: {n})\n")
}

/// An event of type `ty`, `second` seconds into a minute, with `fields`.
fn at(second: usize, ty: &str, fields: &str) -> Event {
    let json = format!(r#"{{"@timestamp": "2026-12-23T10:00:{second:02}Z", {fields}}}"#);
    varpulis_engine::event_from_json(ty, json.as_bytes()).unwrap()
}

/// How a host gives its events: one by one, one by one with a restore from a
/// snapshot before each, or all of them in one batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fed {
    Alone,
    Restored,
    AtOnce,
}

/// What `source` gives, and what it cuts, for each of `events` fed one by one,
/// or for all of them at once, each under `budget`.
fn given_and_cut(
    source: &str,
    events: &[Event],
    budget: EvalBudget,
    fed: Fed,
) -> Vec<(usize, u64)> {
    let options = per_event(budget);
    let mut program = compile_with(source, &options);
    let calls = events.chunks(if fed == Fed::AtOnce { events.len() } else { 1 });
    let count = |events: &[Event]| {
        if fed == Fed::Restored {
            let mut next = compile_with(source, &options);
            next.restore(&program.snapshot().unwrap()).unwrap();
            program = next;
        }
        let cut = program.losses().calls_cut;
        let given = program.feed_batch(events.to_vec()).unwrap().len();
        (given, program.losses().calls_cut - cut)
    };
    calls.map(count).collect()
}

/// Under 64 KiB, the matches of the first streams of a chain fit, one of each,
/// and the first that does not is cut, once each time it would be given: none
/// comes to the streams below it. It is so however the events are fed.
#[test]
fn a_chain_of_matches_is_cut_where_their_fields_pass_the_input_events_bytes() {
    on_stack(2, || {
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
        let of_a: Vec<Event> = (0..12)
            .map(|i| at(i, "A", &format!(r#""v": {i}"#)))
            .collect();
        let both = vec![
            at(0, "A", r#""k": 1, "v": 1"#),
            at(1, "B", r#""k": 1, "v": 2"#),
        ];
        // The programs of a shape, their events, how many streams' matches
        // fit, and whether an event gives a match of the stream `level`.
        type Shape<'e> = (
            fn(usize) -> String,
            &'e [Event],
            usize,
            fn(usize, usize) -> bool,
        );
        let shapes: [Shape<'_>; 2] = [
            (pairs, &of_a, 4, |level, event| event >= level),
            (joins, &both, 5, |_, event| event == 1),
        ];
        for (source, events, fit, gives) in shapes {
            for level in 1..=9 {
                let given_or_cut = |event| {
                    if level <= fit {
                        (usize::from(gives(level, event)), 0)
                    } else {
                        (0, u64::from(gives(fit + 1, event)))
                    }
                };
                let wanted: Vec<_> = (0..events.len()).map(given_or_cut).collect();
                let source = source(level);
                for fed in [Fed::Alone, Fed::Restored] {
                    let given = given_and_cut(&source, events, budget, fed);
                    assert_eq!(given, wanted, "{fed:?}\n{source}");
                }
                let all = wanted
                    .iter()
                    .fold((0, 0), |all, one| (all.0 + one.0, all.1 + one.1));
                let given = given_and_cut(&source, events, budget, Fed::AtOnce);
                assert_eq!(given, [all], "{source}");
            }
        }
    });
}

/// Each run that an event completes gives a match, which holds a string of
/// 1 000 bytes: those of the event's 64 KiB, and no more, each other one
/// counted. The next event has its whole budget.
#[test]
fn the_matches_that_one_event_completes_are_held_within_its_bytes() {
    on_stack(2, || {
        let source = "stream S = A as a\n    -> B as b\n    .within(1h)\n    .to(Out)\n";
        let source = format!("connector Out = console()\n\n{source}");
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
        let mut program = compile_with(&source, &per_event(budget));
        let text = format!(r#""s": "{}""#, "x".repeat(1000));
        for (runs, fit) in [(20, 20), (100, 21), (20, 20)] {
            for _ in 0..runs {
                assert!(program.feed(at(0, "A", &text)).unwrap().is_empty());
            }
            let before = program.losses().calls_cut;
            let given = program.feed(at(1, "B", r#""v": 1"#)).unwrap();
            let cut = program.losses().calls_cut - before;
            assert_eq!((given.len(), cut), (fit, (runs - fit) as u64));
            let text = |given: &Emit| given.event.get("a_s").and_then(Value::as_str).map(str::len);
            assert!(given.iter().all(|given| text(given) == Some(1000)));
        }
    });
}

/// A match past the bytes left is lost, and nothing else: the events after the
/// one that completed it give what they give where it was given.
#[test]
fn a_match_cut_changes_nothing_of_what_the_next_events_give() {
    let sources = [
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n    .subsets()",
        "pattern Alone = A as a -> NOT B within 2s\n\nstream S = Alone",
        "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        "stream S = left_join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        "stream S = join(A, B, C)\n    .on(A.k == B.k and B.k == C.k)\n    .window(1m)",
    ];
    let types = [
        "A", "B", "A", "B", "B", "C", "A", "A", "C", "B", "A", "C", "C", "B",
    ];
    let events = types.iter().enumerate();
    let events: Vec<Event> = events
        .map(|(i, ty)| at(i, ty, &format!(r#""k": 1, "v": {i}"#)))
        .collect();
    let none = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 0);
    // What each event gives, that at `short`, when there is one, having no
    // bytes; and how many matches are cut.
    let given = |source: &str, short: Option<usize>| {
        let mut program = compile_with(source, &CompileOptions::new());
        let mut given = Vec::new();
        for (i, event) in events.iter().enumerate() {
            let budget = if short == Some(i) {
                none
            } else {
                EvalBudget::EVENT_DEFAULT
            };
            program.set_event_budget(budget);
            let outputs = program.feed(event.clone()).unwrap();
            given.push(
                outputs
                    .iter()
                    .map(|emit| emit.to_json())
                    .collect::<Vec<_>>(),
            );
        }
        (given, program.losses().calls_cut)
    };
    for source in sources {
        let source = format!("connector Out = console()\n\n{source}\n    .to(Out)\n");
        let (whole, cut) = given(&source, None);
        assert_eq!(cut, 0, "{source}");
        assert!(
            whole.iter().filter(|given| !given.is_empty()).count() > 1,
            "{source}{whole:?}"
        );
        for short in 0..events.len() {
            let mut wanted = whole.clone();
            let lost = std::mem::take(&mut wanted[short]).len() as u64;
            assert_eq!(
                given(&source, Some(short)),
                (wanted, lost),
                "{short}: {source}"
            );
        }
    }
}

/// The matches that time completes at one deadline are one input event, and
/// those of the next deadline another, whatever passes them: an event of the
/// type that could cancel them, alone or with those before it in a batch, the
/// host's clock or the end of the input, after a restore too.
#[test]
fn the_matches_of_each_deadline_are_held_within_their_own_bytes() {
    on_stack(2, || {
        let source = "pattern Alone = A as a -> NOT B within 10s\n\n\
                      stream S = Alone\n    .emit(id: a.id)\n";
        // A match holds a string of 10 000 bytes: 25 KiB hold two.
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 25 << 10);
        let options = per_event(budget);
        let a = |second: usize, id: usize| {
            let text = "x".repeat(10_000);
            at(second, "A", &format!(r#""id": {id}, "s": "{text}""#))
        };
        let b = || at(55, "B", r#""v": 1"#);
        // Three deadlines: 10, 15 and 60 seconds.
        let mut opened: Vec<Event> = [(0, 1), (0, 2), (0, 3), (5, 4), (5, 5), (50, 6)]
            .map(|(second, id)| a(second, id))
            .into();
        let start = || {
            let mut program = compile_with(source, &options);
            program.set_idle_grace(Some(Duration::from_mins(1)));
            program
        };
        let ids = |given: Vec<Emit>| -> Vec<i64> {
            let id = |given: &Emit| given.event.get("id").and_then(Value::as_int).unwrap();
            given.iter().map(id).collect()
        };
        type Close = fn(&mut Program, Event) -> Vec<Emit>;
        let closes: [(&str, Close, &[i64]); 3] = [
            (
                "an event",
                |program, b| program.feed(b).unwrap(),
                &[1, 2, 4, 5],
            ),
            (
                "the end of the input",
                |program, _| program.end_of_input().unwrap(),
                &[1, 2, 4, 5],
            ),
            (
                "the host's clock",
                |program, _| {
                    let two_minutes_and_a_half = Duration::from_secs(150);
                    program
                        .tick_at(Instant::now() + two_minutes_and_a_half)
                        .unwrap()
                },
                &[1, 2, 4, 5, 6],
            ),
        ];
        for (what, close, wanted) in closes {
            for restored in [false, true] {
                let mut program = start();
                assert!(program.feed_batch(opened.clone()).unwrap().is_empty());
                if restored {
                    let mut next = start();
                    next.restore(&program.snapshot().unwrap()).unwrap();
                    program = next;
                }
                let given = ids(close(&mut program, b()));
                assert_eq!(given, wanted, "{what}, restored: {restored}");
                assert_eq!(
                    program.losses().calls_cut,
                    1,
                    "{what}, restored: {restored}"
                );
            }
        }
        opened.push(b());
        let mut program = start();
        assert_eq!(ids(program.feed_batch(opened).unwrap()), [1, 2, 4, 5]);
        assert_eq!(program.losses().calls_cut, 1);
    });
}
