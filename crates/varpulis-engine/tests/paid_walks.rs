//! A comparison of two values, or the hash of one, walks through a list, a
//! map or a long text to its end. Wherever the engine makes such a walk, in
//! an expression or not, it takes a step for each element and for each 256
//! bytes of text, off the budget of an evaluation and of the input event
//! (ADR-009). Here an evaluation has 300 steps, and the values take more: what
//! needs their walk has no value, and counts in `calls_cut`. Under the
//! default budget, each program gives its result.

use varpulis_engine::{CompileOptions, EvalBudget, LossCounters, Program};

/// How many results `source` gives for `events`, each a type and the JSON of
/// its fields, in `budget` steps an evaluation, and what it lost.
fn run(source: &str, steps: u64, events: &[(&str, String)]) -> (usize, LossCounters) {
    let budget = EvalBudget::new(steps, EvalBudget::DEFAULT.bytes());
    let options = CompileOptions::new().eval_budget(budget);
    let mut program =
        Program::compile_with(source, &options).unwrap_or_else(|e| panic!("{e}\n{source}"));
    let mut given = 0;
    for (event_type, fields) in events {
        let json = format!("{{{fields}}}");
        given += program
            .feed_json(event_type, json.as_bytes())
            .unwrap()
            .len();
    }
    (given, program.losses())
}

/// The steps of the default budget, and too few for a value of [`wide`].
const ENOUGH: u64 = 1_000_000;
const TOO_FEW: u64 = 300;

/// A list, a map and a text that a walk takes at least 390 steps for, each
/// as JSON; `last` is the last thing it walks through.
fn wide(last: usize) -> [String; 3] {
    let list: Vec<_> = (0..500).chain([last]).map(|i| i.to_string()).collect();
    let map: Vec<_> = list
        .iter()
        .enumerate()
        .map(|(i, n)| format!("\"k{i}\": {n}"))
        .collect();
    [
        format!("[{}]", list.join(", ")),
        format!("{{{}}}", map.join(", ")),
        format!("\"{}{last}\"", "x".repeat(100_000)),
    ]
}

/// A step's condition on two wide values, equal or not in their last element,
/// and the matches it gives under the default budget. Cut, it takes no event,
/// under a `not` either, unless the other operand of an `or` takes it.
#[test]
fn a_comparison_that_a_step_makes_is_paid_for() {
    let rows = [
        ("x == a.x", true, 1, 0),
        ("x != a.x", false, 1, 0),
        ("not (x == a.x)", false, 1, 0),
        ("not (x == a.x)", true, 0, 0),
        ("not (x != a.x)", true, 1, 0),
        ("not (x != a.x and k > 0)", true, 1, 0),
        ("not (x == a.x or k > 5)", false, 1, 0),
        ("not (k > 5 or x == a.x)", false, 1, 0),
        ("x == a.x and k == 2", true, 1, 0),
        ("x == a.x or k == 2", true, 1, 1),
    ];
    for (condition, same, enough, too_few) in rows {
        let source = format!("stream M = A as a\n    -> B where {condition} as b\n    .within(1h)\n    .emit(k: b.k)\n");
        for (x, y) in wide(1).iter().zip(wide(if same { 1 } else { 2 })) {
            let events = [
                ("A", format!("\"x\": {x}")),
                ("B", format!("\"k\": 2, \"x\": {y}")),
            ];
            let (given, losses) = run(&source, ENOUGH, &events);
            assert_eq!((given, losses.calls_cut), (enough, 0), "{condition}");
            let (given, losses) = run(&source, TOO_FEW, &events);
            assert_eq!(
                (given, losses.calls_cut),
                (too_few, 1),
                "{condition}: {}",
                &x[..9]
            );
            assert_eq!(losses.filters_without_value, 0, "{condition}");
        }
    }
}

/// Two long texts in order, a text beside the one a program writes, and a
/// stream's `.where()` that a step takes, which the stream counts and the
/// step does not.
#[test]
fn a_step_pays_for_two_texts_in_order_and_for_a_programs_own() {
    let own = "x".repeat(100_000);
    let own_of_a_stream =
        format!("stream P = B\n    .where(x == \"{own}\")\n\nstream M = A as a\n    -> P as b\n");
    let rows = [
        (
            "stream M = A as a\n    -> B where x > a.x as b\n".to_string(),
            "xz",
        ),
        (
            "stream M = A as a\n    -> B where not (x < a.x) as b\n".to_string(),
            "xz",
        ),
        (
            format!("stream M = A as a\n    -> B where x == \"{own}\" as b\n"),
            "x",
        ),
        (
            format!("stream M = A as a\n    -> B where not (x != \"{own}\") as b\n"),
            "x",
        ),
        (own_of_a_stream, "x"),
    ];
    for (i, (source, last)) in rows.into_iter().enumerate() {
        let source = format!("{source}    .within(1h)\n    .emit(k: b.k)\n");
        let y = format!("{}{last}", "x".repeat(100_000 - 1));
        let events = [
            ("A", format!("\"x\": \"{}\"", "x".repeat(100_000))),
            ("B", format!("\"k\": 2, \"x\": \"{y}\"")),
        ];
        for (steps, wanted) in [(ENOUGH, (1, 0)), (TOO_FEW, (0, 1))] {
            let (given, losses) = run(&source, steps, &events);
            assert_eq!((given, losses.calls_cut), wanted, "row {i}, {steps} steps");
        }
    }
}

/// The key of a window, of an aggregate, of a sequence and of a join is
/// hashed for each event. An event whose key is cut has none, and goes where
/// an event without one goes.
#[test]
fn a_key_is_paid_for() {
    let rows = [
        "stream S = A\n    .partition_by(x)\n    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "stream S = A\n    .partition_by(x)\n    .window(2, sliding: 1)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "stream S = A\n    .partition_by(x)\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "stream S = A\n    .window(2)\n    .partition_by(x)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "stream S = A where k == 0 as a\n    -> A as b\n    .within(1h)\n    .partition_by(x)\n    .emit(n: b.k)\n",
        "stream S = A where k == 0 as a\n    -> A as b\n    .within(1h)\n    .partition_by(x)\n    .not(B where k == 9)\n    .emit(n: b.k)\n",
        "stream L = A\n    .where(k == 0)\n\nstream R = A\n    .where(k == 1)\n\nstream S = join(L, R)\n    .on(L.x == R.x)\n    .window(1h)\n    .emit(n: R.k)\n",
    ];
    let events = |x: &str| {
        [0, 1].map(|k| {
            let time = format!("2026-01-01T00:00:0{}Z", 3 * k);
            (
                "A",
                format!("\"k\": {k}, \"timestamp\": \"{time}\", \"x\": {x}"),
            )
        })
    };
    for source in rows {
        // The longest text that is hashed at once asks for nothing.
        let short = events(&format!("\"{}\"", "x".repeat(256)));
        assert_eq!(run(source, 40, &short).0, 1, "{source}");
        for x in wide(1) {
            assert_eq!(run(source, ENOUGH, &events(&x)).0, 1, "{source}");
            let (given, losses) = run(source, TOO_FEW, &events(&x));
            assert_eq!((given, losses.calls_cut), (0, 2), "{source}");
            assert_eq!(losses.filters_without_value, 2, "{source}");
        }
    }
}

/// `count_distinct` hashes each value of a window, or of a step, whole: cut,
/// it gives no value, and neither does what computes with it. The count over a
/// window has 5 000 steps more for each event of the window.
#[test]
fn a_distinct_count_is_paid_for() {
    let window = |aggregate: &str| {
        format!("stream V = A\n    .select(x: range(0, 30).map(i => x))\n\nstream S = V\n    .window(20)\n    .aggregate({aggregate})\n    .having(n == 2)\n    .emit(n: n)\n")
    };
    let rows = [
        (window("n: count_distinct(x)"), 100_000),
        (window("n: count(distinct(x)) * 2 - 2"), 100_000),
        ("stream S = A where k == 0 as a\n    -> all A where k == 1 as b\n    -> A where k == 2 as c\n    .within(1h)\n    .longest()\n    .where(count_distinct(b.x) == 2)\n    .emit(k: c.k)\n".to_string(), TOO_FEW),
    ];
    for (source, too_few) in &rows {
        for (x, y) in wide(1).iter().zip(wide(2)) {
            let event = |k: usize, x: &str| ("A", format!("\"k\": {k}, \"x\": {x}"));
            let mut events = vec![event(0, x), event(1, &y)];
            events.extend((0..18).map(|_| event(1, x)));
            events.push(event(2, x));
            let (given, losses) = run(source, ENOUGH, &events);
            assert_eq!((given, losses.calls_cut), (1, 0), "{source}");
            let (given, losses) = run(source, *too_few, &events);
            assert_eq!((given, losses.calls_cut), (0, 1), "{source}");
        }
    }
}

/// The walks of an input event, however many runs, streams or keys make
/// them, come off its steps. Here 40 runs compare a list of 501 numbers. In
/// 10 000 steps, 19 do, and nothing is left for what their matches emit.
#[test]
fn the_walks_of_an_input_event_come_off_its_steps() {
    let [x, ..] = wide(1);
    let source =
        "stream M = A as a\n    -> B where x == a.x as b\n    .within(1h)\n    .emit(k: a.k)\n";
    for (steps, wanted) in [(100_000, (40, 0)), (10_000, (0, 1 + 19))] {
        let options = CompileOptions::new().event_budget(EvalBudget::new(steps, 1 << 26));
        let mut program = Program::compile_with(source, &options).unwrap();
        let mut feed = |event_type: &str, k: usize| {
            let json = format!("{{\"k\": {k}, \"x\": {x}}}");
            program
                .feed_json(event_type, json.as_bytes())
                .unwrap()
                .len()
        };
        assert_eq!((0..40).map(|k| feed("A", k)).sum::<usize>(), 0);
        let given = feed("B", 0);
        assert_eq!((given, program.losses().calls_cut), wanted, "{steps} steps");
    }
}

/// A closure that compares its events with each other reads its condition in
/// two ways, on its first event and on the next, and tells whether an event it
/// does not take is of its group: each comparison takes its walk.
#[test]
fn a_closure_that_follows_a_trend_pays_for_its_comparisons() {
    let [x, ..] = wide(1);
    let [y, ..] = wide(2);
    let event = |event_type, v: usize, x: &str| (event_type, format!("\"v\": {v}, \"x\": {x}"));
    let rows = [
        // The first event of the closure, when no event before it has a `v`.
        ("not (x == a.x or v > b.v)", [&y, &x], (1, 0), (0, 2)),
        ("not (x != a.x or v > b.v)", [&x, &x], (1, 0), (0, 2)),
        // The second one does not follow the trend, and ends its group.
        ("x == a.x and v < b.v", [&x, &x], (1, 0), (0, 2)),
    ];
    for (condition, [first, second], enough, too_few) in rows {
        let source = format!("stream M = A as a\n    -> all B where {condition} as b\n    -> C as c\n    .within(1h)\n    .longest()\n    .emit(n: count(b))\n");
        let a = ("A", format!("\"x\": {x}"));
        let c = ("C", String::new());
        let events = [a, event("B", 1, first), event("B", 2, second), c];
        for (steps, wanted) in [(ENOUGH, enough), (TOO_FEW, too_few)] {
            let (given, losses) = run(&source, steps, &events);
            assert_eq!(
                (given, losses.calls_cut),
                wanted,
                "{condition}, {steps} steps"
            );
        }
    }
    // An event that the closure does not take is compared once in its
    // condition, and once to tell its group.
    let source = "stream M = A as a\n    -> all B where x == a.x and v > b.v as b\n    -> C as c\n    .within(1h)\n    .emit(n: count(b))\n";
    for (steps, cut) in [(2_000, 0), (900, 1)] {
        let options = CompileOptions::new().event_budget(EvalBudget::new(steps, 1 << 26));
        let mut program = Program::compile_with(source, &options).unwrap();
        for (event_type, fields) in [event("A", 0, &x), event("B", 2, &x), event("B", 1, &x)] {
            let json = format!("{{{fields}}}");
            program.feed_json(event_type, json.as_bytes()).unwrap();
        }
        assert_eq!(program.losses().calls_cut, cut, "{steps} steps");
    }
}

/// A `.pattern()` is given each event as a map of its fields, and takes a
/// step for each.
#[test]
fn the_events_a_pattern_reads_are_paid_for() {
    let fields: Vec<_> = (0..500).map(|i| format!("\"f{i}\": {i}")).collect();
    let events = [("A", fields.join(", "))];
    let source = "stream S = A\n    .pattern(p: events => true)\n    .emit(n: f1)\n";
    for (steps, wanted) in [(ENOUGH, (1, 0)), (TOO_FEW, (0, 1))] {
        let (given, losses) = run(source, steps, &events);
        assert_eq!((given, losses.calls_cut), wanted, "{steps} steps");
    }
}

/// An aggregate of a window's events by key gives no number when the input
/// event's steps run out before every key is read: it would be that of some
/// of the events.
#[test]
fn a_group_short_of_an_event_gives_no_number() {
    let source = "stream S = A\n    .window(20)\n    .partition_by(x)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let list: Vec<_> = (0..10_000).map(|i| i.to_string()).collect();
    let json = format!("{{\"x\": [{}]}}", list.join(", "));
    // The window gives the event that fills it 100 000 steps more.
    for (steps, wanted) in [(200_000, Some(20)), (50_000, None)] {
        let options = CompileOptions::new().event_budget(EvalBudget::new(steps, 1 << 26));
        let mut program = Program::compile_with(source, &options).unwrap();
        let mut given = Vec::new();
        for _ in 0..20 {
            given.extend(program.feed_json("A", json.as_bytes()).unwrap());
        }
        let counts: Vec<_> = given.iter().map(|e| e.event.get_int("n")).collect();
        assert_eq!(
            counts.iter().flatten().copied().next(),
            wanted,
            "{counts:?}"
        );
        assert_eq!(program.losses().calls_cut > 0, wanted.is_none());
    }
}

/// Windows that end together come by key: those of short lists as the lists
/// are ordered, then those of lists of more than 256 elements, in an order that
/// the events do not change, nor a snapshot in the middle.
#[test]
fn windows_of_long_keys_that_end_together_come_in_one_order() {
    let source = "stream S = A\n    .partition_by(x)\n    .window(1m)\n    .aggregate(n: count(), k: last(k))\n    .emit(k: k, n: n)\n";
    let event = |k: i64, minute: u32| {
        let len = if k < 10 { 3 } else { 300 };
        let list = vec![k.to_string(); len].join(", ");
        format!(r#"{{"k": {k}, "timestamp": "2026-01-01T00:0{minute}:00Z", "x": [{list}]}}"#)
    };
    let keys: Vec<i64> = (1..5).chain(11..19).collect();
    let given = |keys: &[i64], restored: bool| {
        let mut program = Program::compile(source).unwrap();
        for k in keys {
            program.feed_json("A", event(*k, 0).as_bytes()).unwrap();
        }
        if restored {
            let snapshot = program.snapshot().unwrap();
            program = Program::compile(source).unwrap();
            program.restore(&snapshot).unwrap();
        }
        for k in keys {
            program.feed_json("A", event(*k, 0).as_bytes()).unwrap();
        }
        let closed = program.feed_json("A", event(9, 5).as_bytes()).unwrap();
        let fields = closed
            .iter()
            .map(|e| (e.event.get_int("k").unwrap(), e.event.get_int("n").unwrap()));
        fields.collect::<Vec<_>>()
    };
    let first = given(&keys, false);
    assert_eq!(first[..4], [(1, 2), (2, 2), (3, 2), (4, 2)]);
    let mut long = first[4..].to_vec();
    long.sort_unstable();
    assert_eq!(long, (11..19).map(|k| (k, 2)).collect::<Vec<_>>());
    let backwards: Vec<i64> = keys.iter().rev().copied().collect();
    assert_eq!(given(&backwards, false), first);
    assert_eq!(given(&backwards, true), first);
}
