//! One input event may spend so much across all the evaluations it causes,
//! in every stream and every run of a pattern it reaches: the steps of
//! those evaluations, and the bytes of the events they emit, the values in
//! their fields included, and of the copies of events the engine holds
//! until it is done (ADR-009). An evaluation starts with the lesser of its
//! own budget and what the input event has left; one that goes past what
//! the input event has left is cut and counted in `calls_cut`, as is a copy
//! past its bytes. Each event fed is an input event, as is each window time
//! closes. The tests set small budgets, so that what they feed stays small.
//! Everything runs on a 2 MB thread, a tokio worker's stack, debug builds
//! included.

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
        // Thirty from `S` fit, with their values, about 51 KB. Nine of
        // `R`'s fit the rest; the 21 after them go past the input event's
        // bytes: they are cut, and emit nothing.
        let emitted = fed(&mut program, "T", &t(30), "r").len();
        assert_eq!((emitted, program.losses().calls_cut), (9, 21), "{op}");
        // The next input event has its whole budget.
        assert_eq!(fed(&mut program, "T", &t(10), "r").len(), 10, "{op}");
        assert_eq!(program.losses().calls_cut, 21, "{op}");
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
        // whose event the input event's bytes pay for. The match itself takes
        // steps.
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
        // counted once. The six before them held, and no step is left for the
        // matches of their runs, each of which counts.
        let matched = fed(&mut program, "B", &b(100), "matched");
        assert!(matched.is_empty(), "{matched:?}");
        assert_eq!(program.losses().calls_cut, 1 + 6);
        // With the steps for all of it, each run gives its match.
        let mut program = compile_with(&source, &per_event(EvalBudget::new(4_000, 1 << 20)));
        for k in 0..10 {
            assert!(fed(&mut program, "A", &a(k), "matched").is_empty());
        }
        assert_eq!(fed(&mut program, "B", &b(100), "matched").len(), 10);
        assert_eq!(program.losses().calls_cut, 0);
    });
}

/// An event whose condition is cut is one that the condition does not hold
/// for, and is counted: a `.where()` drops it, a step does not take it, and an
/// absence holds, whose match comes out.
#[test]
fn a_condition_that_is_cut_does_not_hold_in_a_where_a_step_and_an_absence() {
    on_stack(2, || {
        let declared = format!("event A:\n    k: int\n\nevent B:\n    n: int\n\n{SPIN}\n");
        let sources = [
            ("stream P = B\n    .where(spin(n) > 0)\n    .emit(n: 1)\n", 0),
            ("pattern Q = A as a -> B where spin(n) > a.k\n    within 1m\nstream P = Q\n    .emit(n: 1)\n", 0),
            ("pattern Q = A as a -> NOT B where spin(n) > a.k\n    within 1m\nstream P = Q\n    .emit(n: 1)\n", 1),
        ];
        for (source, matches) in sources {
            let budget = per_event(EvalBudget::new(2_000, 1 << 20));
            let mut program = compile_with(&format!("{declared}{source}"), &budget);
            let a = r#"{"@timestamp": "2026-12-12T10:00:00Z", "k": 0}"#;
            let mut out = fed(&mut program, "A", a, "n");
            // The first goes past the budget; the second is past the `within`.
            for (minute, n) in [(0, 100_000), (5, 0)] {
                let b = format!(r#"{{"@timestamp": "2026-12-12T10:0{minute}:30Z", "n": {n}}}"#);
                out.extend(fed(&mut program, "B", &b, "n"));
            }
            assert_eq!(
                (out.len(), program.losses().calls_cut),
                (matches, 1),
                "{source}"
            );
        }
    });
}

/// A step that names a stream which only filters evaluates the stream's
/// condition, and the stream does too: whichever of the two goes past what
/// the input event has left is cut and counted, once.
#[test]
fn a_step_that_reads_through_a_stream_counts_what_the_input_event_cuts_there() {
    on_stack(2, || {
        let big = "stream Big = B\n    .where(spin(n) > 0)\n";
        let rule = "stream P = A as a\n    -> Big as b\n    .within(1h)\n    .emit(n: b.n)\n";
        let printed = format!("{big}    .print(n)\n");
        for (source, matched) in [
            (format!("{SPIN}\n{big}\n{rule}"), 0),
            (format!("{SPIN}\n{printed}\n{rule}"), 0),
            (format!("{SPIN}\n{rule}\n{big}"), 1),
        ] {
            let json = r#"{"@timestamp": "2026-12-23T10:00:00Z", "n": 300}"#;
            // About 900 steps each: the first of the two evaluations fits.
            for (steps, matched, cut) in [(1_500, matched, 1), (3_000, 1, 0)] {
                let options = per_event(EvalBudget::new(steps, 1 << 20));
                let mut program = compile_with(&source, &options);
                assert!(fed(&mut program, "A", json, "n").is_empty());
                let given = fed(&mut program, "B", json, "n");
                assert_eq!(given.len(), matched, "{steps} steps:\n{source}");
                assert_eq!(program.losses().calls_cut, cut, "{steps} steps:\n{source}");
            }
        }
    });
}

/// `json` at the second `at` of an hour, with the fields `rest`.
fn at(at: i64, rest: &str) -> String {
    let (minute, second) = (at / 60, at % 60);
    format!(r#"{{"@timestamp": "2026-12-25T10:{minute:02}:{second:02}Z", {rest}}}"#)
}

/// What rules have read ahead of a late event, and ask about once it comes, is
/// at the price of no event: the late one has its budget whole for its own
/// conditions, in each rule.
#[test]
fn a_late_event_pays_for_none_of_those_read_before_it() {
    on_stack(2, || {
        // Twenty rules search the login, some 400 steps each, and the text of
        // each of the sixty scripts read before it, some 2,000.
        let rule = |i: i64| {
            format!("stream S{i} = Login where regex_match(host, '(?i)^srv\\w+$') as l\n    -> Script where regex_match(text, '(?i)\\w+-item \\w+$') and user == l.user as s\n    .within(1h)\n    .emit(k: {i})\n")
        };
        let rules: String = (0..20).map(rule).collect();
        let budget = per_event(EvalBudget::new(20_000, 1 << 20));
        let mut program = compile_with(&rules, &budget);
        let text = "get-item ".repeat(5);
        for script in 1..=60 {
            let json = at(script, &format!(r#""text": "{text}x", "user": 1"#));
            assert!(fed(&mut program, "Script", &json, "k").is_empty());
        }
        let login = at(0, r#""host": "srvone", "user": 1"#);
        let mut given = fed(&mut program, "Login", &login, "k");
        given.sort_by_key(|k| k.as_int());
        assert_eq!(given, (0..20).map(Value::Int).collect::<Vec<_>>());
        assert_eq!(program.losses().calls_cut, 0);
    });
}

/// Nor do the runs that a late event moves pay from its budget for those that
/// they read on: each run that waits for it takes it.
#[test]
fn the_runs_that_take_a_late_event_read_on_at_the_price_of_none() {
    on_stack(2, || {
        // Ten runs ask some 300 steps each of the `B` that they take, and of each
        // of the ten `C`s that they read on, of which they take the last.
        let source = format!("{SPIN}\nstream P = A as a\n    -> B where spin(n) > a.k as b\n    -> C where spin(n) > b.n as c\n    .within(1h)\n    .emit(k: a.k)\n");
        let budget = per_event(EvalBudget::new(10_000, 1 << 20));
        let mut program = compile_with(&source, &budget);
        for k in 0..10 {
            let json = at(k, &format!(r#""k": {k}"#));
            assert!(fed(&mut program, "A", &json, "k").is_empty());
        }
        for c in 1..=10 {
            let json = at(100 + c, &format!(r#""n": {}"#, 91 + c));
            assert!(fed(&mut program, "C", &json, "k").is_empty());
        }
        let mut given = fed(&mut program, "B", &at(50, r#""n": 100"#), "k");
        given.sort_by_key(|k| k.as_int());
        assert_eq!(given, (0..10).map(Value::Int).collect::<Vec<_>>());
        assert_eq!(program.losses().calls_cut, 0);
    });
}

/// What a rule has read ahead is for a step or not whatever the event at hand
/// has left as the rule asks: one that spends its budget in another rule changes
/// nothing for the others, nor does a snapshot put back before it.
#[test]
fn an_event_that_spends_its_budget_changes_nothing_for_those_read_before_it() {
    on_stack(2, || {
        let source = format!("{SPIN}\nstream First = A\n    .where(spin(n) < 0)\n    .emit(b: 0)\n\nstream Second = B\n    .where(spin(n) < 0)\n    .emit(b: 0)\n\nstream P = A as a\n    -> B where lower(kind) == 'x' as b\n    .within(1h)\n    .emit(b: b.id)\n");
        let options = per_event(EvalBudget::new(2_000, 1 << 20));
        // The `B`s come first, then the `A`s: which of either spends it all.
        let given = |costly: Option<(&str, i64)>, restored_before: Option<(&str, i64)>| {
            let mut program = compile_with(&source, &options);
            let mut given = Vec::new();
            let events = (0..300).map(|b| ("B", b, b + 1));
            for (ty, id, second) in events.chain((0..5).map(|a| ("A", a, 70 * a))) {
                if restored_before == Some((ty, id)) {
                    let snapshot = program.snapshot().unwrap();
                    program = compile_with(&source, &options);
                    program.restore(&snapshot).unwrap();
                }
                let n = if costly == Some((ty, id)) { 1_000 } else { 1 };
                let rest = format!(r#""kind": "X", "id": {id}, "n": {n}"#);
                given.push(fed(&mut program, ty, &at(second, &rest), "b"));
            }
            given.split_off(300)
        };
        let found = |b: i64| vec![Value::Int(b)];
        let of_each = [0, 70, 140, 210, 280].map(found);
        assert_eq!(given(None, None), of_each);
        // The rule asks what they are for at the 256th of them, or at the first
        // `A`. That one has no step left for its own match.
        for b in 250..260 {
            assert_eq!(given(Some(("B", b)), None), of_each, "B {b}");
        }
        let first = Some(("A", 0));
        let costly = given(first, None);
        assert_eq!(costly[1..], of_each[1..]);
        assert_eq!(given(first, first), costly);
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

/// A window for each key, whose `.where()` takes about 5 400 of the 5 500
/// steps the close of a window of one event may spend: 500, and 5 000 for its
/// event. The four of them take more than 500 and four times 5 000.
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
            format!(r#"{{"@timestamp": "2026-12-12T{time}Z", "k": "{k}", "n": 1800}}"#)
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
            let json =
                format!(r#"{{"@timestamp": "2026-12-12T10:00:00Z", "k": "{k}", "n": 1800}}"#);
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

/// As the window of each key, so each event that an outer join gives alone,
/// those of one instant too: the `.where()` of the join takes about 5 400 steps
/// for each of the four.
#[test]
fn each_event_an_outer_join_gives_alone_is_an_input_event_of_its_own() {
    on_stack(2, || {
        let source = format!(
            "event T:\n    k: str\n    n: int\n\nevent U:\n    k: str\n\n{SPIN}\nstream J = left_join(T, U)\n    .on(T.k == U.k)\n    .window(1m)\n    .where(spin(T.n) > 0)\n    .emit(k: T.k)\n"
        );
        for ends in [false, true] {
            let mut program = compile_with(&source, &per_event(EvalBudget::new(500, 1 << 20)));
            let at = |time: &str, k: &str| {
                format!(r#"{{"@timestamp": "2026-12-12T{time}Z", "k": "{k}", "n": 1800}}"#)
            };
            for k in ["a", "b", "c", "d"] {
                assert!(fed(&mut program, "T", &at("10:00:00", k), "k").is_empty());
            }
            // The four come out at once, by one `U` or as the input ends.
            let alone = if ends {
                let given = program.end_of_input().unwrap();
                let keys = given.iter().filter_map(|e| e.event.data.get("k"));
                keys.cloned().collect()
            } else {
                fed(&mut program, "U", &at("10:02:00", "e"), "k")
            };
            assert_eq!(
                alone,
                ["a", "b", "c", "d"].map(Value::str),
                "at the end: {ends}"
            );
            assert_eq!(program.losses().calls_cut, 0);
        }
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
        // window closed is an input event, whose 2 KiB, and the 2 KiB that its
        // one event brings, hold what it emits and one copy: the two copies
        // past them are not made, each counted.
        let mut source = String::from(
            "connector Out = console()\n\nevent T:\n    k: str\n    s: str\n\nstream W = T\n    .partition_by(k)\n    .window(1m)\n    .aggregate(k: last(k), s: last(s))\n    .emit(k: k, s: s)\n",
        );
        for p in 1..=3 {
            source.push_str(&format!("\nstream P{p} = W\n    .to(Out)\n"));
        }
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 2 << 10);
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

/// The steps an input event has beside its budget for each event of a window
/// it closes or fills, but for those that it put there itself.
const WINDOW_EVENT: i64 = 5_000;

/// The steps of the budget of an input event in the tests of windows below.
const OWN: i64 = 1_000;

/// The same for a window that an event fills, which comes out with the others:
/// it has as many steps as if it brought its own.
const FILLS: i64 = OWN + WINDOW_EVENT;

/// `rest` on the windows of `T`, a stream with `spin`.
fn windowed(window: &str, rest: &str) -> String {
    format!("event T:\n    k: str\n    n: int\n\n{SPIN}\nstream W = T\n    {window}\n    {rest}\n")
}

/// Ten events of key `a` and ten of key `b` within a minute, each with `n`,
/// then one of key `c` four minutes later, whose `n` is 0: the time windows
/// of the others close on it.
fn twenty_then_one(n: i64) -> Vec<String> {
    let mut events: Vec<String> = (0..20)
        .map(|i| {
            let k = if i % 2 == 0 { "a" } else { "b" };
            format!(r#"{{"@timestamp": "2026-12-12T10:00:{i:02}Z", "k": "{k}", "n": {n}}}"#)
        })
        .collect();
    events.push(r#"{"@timestamp": "2026-12-12T10:05:00Z", "k": "c", "n": 0}"#.to_string());
    events
}

/// The payloads of what `program` gives for `events`, fed one at a time or
/// as one batch.
fn given(program: &mut Program, events: &[String], batch: bool) -> Vec<serde_json::Value> {
    let emits = if batch {
        let of = |json: &String| varpulis_engine::event_from_json("T", json.as_bytes()).unwrap();
        program.feed_batch(events.iter().map(of).collect()).unwrap()
    } else {
        let feed = |json: &String| program.feed_json("T", json.as_bytes()).unwrap();
        events.iter().flat_map(feed).collect()
    };
    emits.iter().map(|e| e.to_json()).collect()
}

/// How many of the twenty events of [`twenty_then_one`] a window holds, and
/// whether it holds the last one too.
type Holds = (i64, bool);

/// The windows of each form, as [`twenty_then_one`] closes them, and the steps
/// of the budget of an input event.
const WINDOWS: [(&str, i64, &[Holds]); 11] = [
    (".window(1m)", OWN, &[(20, false)]),
    (
        ".window(20s, sliding: 10s)",
        OWN,
        &[(20, false), (10, false)],
    ),
    (".window(session: 1m)", OWN, &[(20, false)]),
    (".window(20)", FILLS, &[(20, false)]),
    (".window(20, sliding: 1)", FILLS, &[(20, false), (19, true)]),
    (
        ".partition_by(k)\n    .window(1m)",
        OWN,
        &[(10, false), (10, false)],
    ),
    (
        ".partition_by(k)\n    .window(20s, sliding: 10s)",
        OWN,
        &[(10, false), (10, false), (5, false), (5, false)],
    ),
    (
        ".partition_by(k)\n    .window(session: 1m)",
        OWN,
        &[(10, false), (10, false)],
    ),
    (
        ".partition_by(k)\n    .window(10)",
        FILLS,
        &[(10, false), (10, false)],
    ),
    (
        ".partition_by(k)\n    .window(10, sliding: 1)",
        FILLS,
        &[(10, false), (10, false)],
    ),
    (
        ".partition_by(k)\n    .window(8, sliding: 2)",
        FILLS,
        &[(8, false), (8, false), (8, false), (8, false)],
    ),
];

/// The close of a window has 5 000 steps for each event the window gives,
/// beside its own budget, and no more: an aggregate whose argument takes as
/// many on each of them has the value of all of them. A few more on each,
/// past the budget on the last, and it has none: never that of the others.
#[test]
fn the_close_of_a_window_has_steps_for_each_event_the_window_gives() {
    on_stack(2, || {
        for (window, own, windows) in WINDOWS {
            let options = per_event(EvalBudget::new(own as u64, 1 << 20));
            let source = windowed(
                window,
                ".aggregate(c: count(), s: sum(spin(n)))\n    .emit(c: c, s: s)",
            );
            // The argument takes 3 * n + 7 steps on an event.
            for (n, batch) in [(1650, false), (1650, true), (1740, false), (1740, true)] {
                let mut program = compile_with(&source, &options);
                let got = given(&mut program, &twenty_then_one(n), batch);
                let mut cut = 0;
                let wanted: Vec<_> = windows
                    .iter()
                    .map(|&(of_n, last)| {
                        let held = of_n + i64::from(last);
                        let steps = of_n * (3 * n + 7) + i64::from(last) * 7;
                        let fits = steps <= OWN + held * WINDOW_EVENT;
                        cut += u64::from(!fits);
                        (Some(held), fits.then_some((of_n * n) as f64))
                    })
                    .collect();
                let got: Vec<_> = got
                    .iter()
                    .map(|e| (e["c"].as_i64(), e["s"].as_f64()))
                    .collect();
                assert_eq!(got, wanted, "{window}, n {n}, batch {batch}");
                let losses = program.losses();
                // The aggregate, then the field of the `.emit()` that reads it.
                assert_eq!(
                    (losses.calls_cut, losses.values_left_out),
                    (cut, 2 * cut),
                    "{window}, n {n}, batch {batch}"
                );
            }
        }
    });
}

/// A window gives a result for each of its keys, and each of its events may have
/// one of its own: they bring the bytes of as many results, whichever of the
/// window and of `.partition_by()` comes first. What the aggregate makes for a
/// key is let go of as the `.emit()` makes its event of it.
#[test]
fn a_window_whose_events_each_have_a_key_gives_a_result_for_each() {
    on_stack(2, || {
        // The budget alone holds little more than half of the results of three
        // fields. With what the events bring, it holds those of twelve, but not
        // what the aggregate makes for all the keys beside them.
        let keys = 6_000;
        let sums = |fields: std::ops::Range<usize>, of: fn(usize) -> String| {
            fields.map(of).collect::<Vec<_>>().join(", ")
        };
        let budget = EvalBudget::new(
            EvalBudget::EVENT_DEFAULT.steps(),
            EvalBudget::EVENT_DEFAULT.bytes() / 100,
        );
        for (window, fields) in [
            (".window(1h)\n    .partition_by(k)", 3),
            (".window(1h)\n    .partition_by(k)", 12),
            (".partition_by(k)\n    .window(1h)", 3),
            (".window(session: 1h)\n    .partition_by(k)", 3),
            (".window(6000)\n    .partition_by(k)", 3),
            (".window(6000, sliding: 1)\n    .partition_by(k)", 12),
        ] {
            let computed = sums(1..fields, |i| format!("s{i}: sum(n)"));
            let given = sums(1..fields, |i| format!("s{i}: s{i}"));
            let rest = format!(".aggregate(k: last(k), {computed})\n    .emit(k: k, {given})");
            let mut program = compile_with(&windowed(window, &rest), &per_event(budget));
            let event = |i: usize| {
                let json = format!(
                    r#"{{"@timestamp": "2026-12-12T10:00:{:02}Z", "k": "{i}", "n": 1}}"#,
                    i / 100
                );
                varpulis_engine::event_from_json("T", json.as_bytes()).unwrap()
            };
            let mut given = program.feed_batch((0..keys).map(event).collect()).unwrap();
            given.extend(program.end_of_input().unwrap());
            let had = (given.len(), program.losses().calls_cut);
            assert_eq!(had, (keys, 0), "{fields} fields, {window}");
        }
    });
}

/// Whatever reads the events of a window spends the steps they add: the
/// operators between the window and its aggregate, the aggregate, the
/// matcher of a `.pattern()`, which reads all of them in one evaluation, the
/// streams below. Where they run out before the last event, an aggregate of
/// the others would be a number of some of them: it has no value, and counts
/// as left out, as the field that reads it does.
#[test]
fn whatever_reads_the_events_of_a_window_has_steps_for_each_of_them() {
    on_stack(2, || {
        let counted = |ops: &str| format!("{ops}\n    .aggregate(c: count())\n    .emit(c: c)");
        let of_two = ".aggregate(c: sum(if spin(n) > 0 then 20 else 0) / count())\n    .emit(c: c)";
        let by_three = ".where(spin(n - 1100) > 0)\n    .select(n: n, v: spin(n - 1100))\n    \
             .aggregate(c: sum(if spin(n - 1100) > 0 then 1 else 0))\n    .emit(c: c)";
        let matcher = ".pattern(every: events => events.filter(e => spin(e.n) > 0).len() == 20)";
        let below = "\nstream Below = W\n    .where(spin(n) > 0)\n    .emit(c: 1)";
        // What each gives for the twenty events when all are read, then when
        // the steps run out on the last, and how many events that cuts.
        let readers = [
            (
                counted(".where(spin(n) > 0)"),
                vec![Some(20.0)],
                vec![None],
                1,
            ),
            (
                counted(".select(v: spin(n))"),
                vec![Some(20.0)],
                vec![None],
                1,
            ),
            (
                counted(".partition_by(k)\n    .where(spin(n) > 0)"),
                vec![Some(10.0); 2],
                vec![None; 2],
                1,
            ),
            (of_two.to_string(), vec![Some(20.0)], vec![None], 1),
            (by_three.to_string(), vec![Some(20.0)], vec![None], 1),
            (counted(matcher), vec![Some(20.0)], vec![], 20),
            (
                below.to_string(),
                vec![Some(1.0); 20],
                vec![Some(1.0); 19],
                1,
            ),
        ];
        // The matcher's own budget has the steps too, those of all the events.
        let own = |steps: i64| EvalBudget::new(steps as u64, 64 << 20);
        for (reader, all, some) in readers
            .iter()
            .map(|(r, all, some, cut)| (r, (all, 0), (some, *cut)))
        {
            for (window, steps) in [(".window(1m)", OWN), (".window(20)", FILLS)] {
                let options = if reader.contains(".pattern") {
                    CompileOptions::new().eval_budget(own(OWN))
                } else {
                    per_event(own(steps))
                };
                let source = windowed(window, reader);
                for (n, (wanted, cut)) in [(1650, all), (1710, some)] {
                    let mut program = compile_with(&source, &options);
                    let got = given(&mut program, &twenty_then_one(n), false);
                    let got: Vec<_> = got.iter().map(|e| e["c"].as_f64()).collect();
                    let none = wanted.iter().filter(|c| c.is_none()).count() as u64;
                    let losses = program.losses();
                    assert_eq!(
                        (&got, losses.calls_cut, losses.values_left_out),
                        (wanted, cut, 2 * none),
                        "n {n}\n{source}"
                    );
                }
            }
        }
    });
}

/// A `.pattern()` with no window before it judges one event as it comes,
/// under the budget of any evaluation.
#[test]
fn a_matcher_without_a_window_has_its_own_budget_alone() {
    on_stack(2, || {
        let source = windowed(
            ".pattern(dear: events => spin(events[0].n) > 0)",
            ".emit(n: n)",
        );
        let own = EvalBudget::new(OWN as u64, 1 << 20);
        let mut program = compile_with(&source, &CompileOptions::new().eval_budget(own));
        assert_eq!(
            fed(&mut program, "T", r#"{"n": 300}"#, "n"),
            vec![Value::Int(300)]
        );
        assert_eq!(program.losses().calls_cut, 0);
        assert!(fed(&mut program, "T", r#"{"n": 400}"#, "n").is_empty());
        assert_eq!(program.losses().calls_cut, 1);
    });
}

/// An event past the budget of its own evaluation is no reason to give up
/// the others: it is skipped, counted, and the aggregate is that of the rest.
#[test]
fn an_event_past_its_own_budget_is_left_out_of_its_window_alone() {
    on_stack(2, || {
        let source = windowed(
            ".window(20)",
            ".aggregate(c: count(), s: sum(spin(n)))\n    .emit(c: c, s: s)",
        );
        let options = CompileOptions::new().eval_budget(EvalBudget::new(OWN as u64, 1 << 20));
        let mut program = compile_with(&source, &options);
        let mut events = twenty_then_one(100);
        events[7] = events[7].replace("100", "1000");
        let got = given(&mut program, &events, false);
        let got: Vec<_> = got
            .iter()
            .map(|e| (e["c"].as_i64(), e["s"].as_f64()))
            .collect();
        assert_eq!(got, [(Some(20), Some(1900.0))]);
        let losses = program.losses();
        assert_eq!((losses.calls_cut, losses.values_left_out), (1, 0));
    });
}

/// A cut before a count window gives its events takes none from it: the
/// aggregate has the value of all of them.
#[test]
fn what_is_cut_before_a_window_gives_its_events_leaves_its_aggregate_whole() {
    on_stack(2, || {
        let source = windowed(
            ".print(spin(n))\n    .window(20)",
            ".aggregate(c: count(), s: sum(n + 1))\n    .emit(c: c, s: s)",
        );
        let options = per_event(EvalBudget::new(OWN as u64, 1 << 20));
        let mut program = compile_with(&source, &options);
        let got = given(&mut program, &twenty_then_one(400), false);
        let got: Vec<_> = got
            .iter()
            .map(|e| (e["c"].as_i64(), e["s"].as_f64()))
            .collect();
        assert_eq!(got, [(Some(20), Some(8020.0))]);
        let losses = program.losses();
        assert_eq!((losses.calls_cut, losses.values_left_out), (20, 0));
    });
}

/// The size of `value` written out in full, as an event that holds it takes
/// it off the input event's bytes, or `None` past `most`.
fn full_size(value: &Value, most: u64) -> Option<u64> {
    let mut size = match value {
        Value::Str(s) => 16 + s.len() as u64,
        Value::Array(items) => 56 + 24 * items.len() as u64,
        Value::Map(map) => 120 + 72 * map.len() as u64,
        _ => 0,
    };
    let mut add = |item: &Value| {
        size += full_size(item, most.checked_sub(size)?)?;
        Some(())
    };
    match value {
        Value::Array(items) => items.iter().try_for_each(&mut add)?,
        Value::Map(map) => map.values().try_for_each(&mut add)?,
        _ => {}
    }
    (size <= most).then_some(size)
}

/// Forty streams, one after another, each of which applies `op` to the `x` of
/// the one before.
fn forty_streams(op: &str) -> String {
    let streams = (1..=40).map(|k| {
        let from = match k {
            1 => "T".to_string(),
            _ => format!("S{}", k - 1),
        };
        let op = op.replace("{k}", &k.to_string());
        format!("\nstream S{k} = {from}\n    {op}\n")
    });
    streams.collect()
}

/// `x`, forty times over a list of two of what it was, emitted: in each way a
/// program has to hold a value twice, which shares it.
#[test]
fn a_value_doubled_forty_times_over_ends_at_the_budgets() {
    let looped = |twice: &str, from: &str, x: &str| {
        format!("fn twice(x: any) -> any:\n    var v = x\n    for i in 0..40:\n        v := {twice}\n    return v\n\nstream S = {from}\n    .emit(x: twice({x}))\n")
    };
    let steps = "T as a\n    -> all T as b\n    -> End as c\n    .within(1h)";
    let ways = [
        ("emit", forty_streams(".emit(x: [x, x])")),
        (
            "select",
            forty_streams(".select(x: [x, x])\n    .emit(x: x)"),
        ),
        (
            "aggregate",
            forty_streams(".window(1)\n    .aggregate(x: last([x, x]))\n    .emit(x: x)"),
        ),
        ("map", forty_streams(".emit(x: [0, 1].map(i => x))")),
        ("loop", looped("[v, v]", "T", "x")),
        ("loop of maps", looped("{a: v, b: v}", "T", "x")),
        ("loop of map", looped("[0, 1].map(i => v)", "T", "x")),
        ("loop of collect", looped("[v, v]", steps, "collect(b.x)")),
    ];
    for (way, source) in ways {
        // A number, then a string of 64 KiB.
        for x in ["1".to_string(), format!("\"{}\"", "x".repeat(64 << 10))] {
            let source = format!("event T:\n    x: any\n\nevent End:\n    n: int\n\n{source}");
            on_stack(2, move || {
                let mut program = compile_with(&source, &CompileOptions::new());
                let most = program.event_budget().bytes();
                let of_an_evaluation = program.eval_budget().bytes();
                let t = format!(r#"{{"x": {x}}}"#);
                for (ty, json) in [("T", &*t), ("T", &*t), ("End", r#"{"n": 1}"#)] {
                    let begun = std::time::Instant::now();
                    let given = program.feed_json(ty, json.as_bytes()).unwrap();
                    // Forty lists of two would take days to go through.
                    let took = begun.elapsed();
                    assert!(took < std::time::Duration::from_secs(20), "{way}: {took:?}");
                    let values = given.iter().filter_map(|e| e.event.data.get("x"));
                    let size = values
                        .map(|x| full_size(x, of_an_evaluation))
                        .sum::<Option<u64>>();
                    assert!(size.is_some_and(|size| size <= most), "{way}: {size:?}");
                }
                assert!(program.losses().calls_cut > 0, "{way}");
            });
        }
    }
}

/// A list of one string, or of a map with a long name, takes a slot for each
/// place it has there, and an event that holds the list takes its size written
/// out in full off the input event's bytes: the string, or the name, once for
/// each place.
#[test]
fn an_event_takes_the_size_of_its_values_written_out_in_full() {
    // 1 000 places of a string of 1 000 bytes fit in 1 MiB, and 800 of a map
    // whose one name takes them.
    for (item, fits) in [("s", 1000), ("set({}, s, 1)", 800)] {
        let build = format!("range(0, n).map(i => {item})");
        // The last keeps the event in a window: a snapshot has it whole.
        let ways = [
            (format!(".emit(v: {build})"), 1),
            (format!(".select(v: {build})\n    .emit(n: 1)"), 1),
            (".process(one(n, s))".to_string(), 1),
            (
                format!(".select(v: {build})\n    .window(9)\n    .aggregate(n: count())"),
                0,
            ),
        ];
        for (op, given) in ways {
            let source = format!("event T:\n    n: int\n    s: str\n\nevent E:\n    v: any\n\nfn one(n: int, s: str):\n    emit E(v: {build})\n\nstream S = T\n    {op}\n");
            on_stack(2, move || {
                let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 1 << 20);
                let mut program = compile_with(&source, &per_event(budget));
                let mut fed = |n: usize| {
                    let json = format!(r#"{{"n": {n}, "s": "{}"}}"#, "x".repeat(1000));
                    program.feed_json("T", json.as_bytes()).unwrap().len()
                };
                assert_eq!((fed(fits), fed(fits + 100)), (given, 0), "{op}");
                assert_eq!(program.losses().calls_cut, 1, "{op}");
                let held = program.snapshot().unwrap().len() as u64;
                assert!(held < budget.bytes(), "{op}: {held}");
            });
        }
    }
}

/// The name of an event's own field counts as that of a map's entry does, in
/// each copy that an output takes of the event.
#[test]
fn an_event_passed_on_takes_the_bytes_of_its_names() {
    on_stack(2, || {
        let to = "    .to(Out)\n".repeat(100);
        let source = format!("connector Out = console()\n\nstream S = T\n{to}");
        let budget = EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), 64 << 10);
        let mut program = compile_with(&source, &per_event(budget));
        let mut given = |name: &str| {
            let json = format!(r#"{{"{name}": 1}}"#);
            program.feed_json("T", json.as_bytes()).unwrap().len()
        };
        assert_eq!(given("n"), 100);
        // About 1 600 bytes each.
        let given = given(&"n".repeat(1000));
        assert!((40..=42).contains(&given), "{given}");
        assert_eq!(program.losses().calls_cut, 100 - given as u64);
    });
}
