//! What `==` holds equal is one value for whatever compares, one key for
//! whatever groups, and one element for whatever counts the distinct, at
//! every level of a list or a map (`docs/language/operators.md`, Equality).
//!
//! [`rows`] is the rule, written by hand: a row is one value in each form it
//! comes in. Every pair of forms goes through every place of the language that
//! compares two values, groups events or counts what is distinct.

use std::collections::BTreeSet;
use std::sync::Arc;

use varpulis_core::value::FxIndexMap;
use varpulis_engine::{DateTime, Emit, Event, Program, Utc, Value};

/// The first integer whose successor no float holds: 2^53.
const PAST: i64 = 1 << 53;

fn text(s: &str) -> Value {
    Value::str(s)
}

fn list(items: &[Value]) -> Value {
    Value::array(items.to_vec())
}

fn map(entries: &[(&str, Value)]) -> Value {
    let entries = entries.iter().map(|(k, v)| (Arc::from(*k), v.clone()));
    Value::map(entries.collect::<FxIndexMap<_, _>>())
}

/// The numbers in their order, each in the forms it comes in.
fn numbers() -> Vec<Vec<Value>> {
    let (int, float) = (Value::Int, Value::Float);
    let both = |n: i64| vec![int(n), float(n as f64)];
    vec![
        vec![float(f64::NEG_INFINITY)],
        both(i64::MIN),
        vec![int(i64::MIN + 1)],
        vec![int(-PAST - 1)],
        both(-PAST),
        vec![int(0), float(0.0), float(-0.0)],
        vec![float(0.3)],
        vec![float(0.1 + 0.2)],
        both(7),
        vec![float(7.5)],
        both(PAST - 1),
        both(PAST),
        vec![int(PAST + 1)],
        both(PAST + 2),
        // The float nearest to the largest integer is one more.
        vec![int(i64::MAX)],
        vec![float(9_223_372_036_854_775_808.0)],
        vec![float(f64::INFINITY)],
    ]
}

/// Values that hold no other, each in the forms it comes in.
fn scalars() -> Vec<Vec<Value>> {
    let long = |last: &str| text(&format!("{}{last}", "x".repeat(300)));
    let mut rows = numbers();
    rows.extend([
        vec![Value::Float(f64::NAN), Value::Float(-f64::NAN)],
        vec![text("7")],
        vec![text("7.0")],
        vec![text("")],
        vec![text("true")],
        // Longer than what is compared at once.
        vec![long("y"), long("y")],
        vec![long("z")],
        vec![long("yy")],
        vec![Value::Bool(true)],
        vec![Value::Bool(false)],
        vec![Value::Timestamp(7)],
        vec![Value::Duration(7)],
        vec![Value::Null],
    ]);
    rows
}

/// Every value, one inside another: a scalar, the same in a list, in a map,
/// in a list in a map, and so on, then the lists and the maps of several.
fn rows() -> Vec<Vec<Value>> {
    let scalars = scalars();
    let inside = |of: &dyn Fn(Value) -> Value| -> Vec<Vec<Value>> {
        let row = |forms: &Vec<Value>| forms.iter().cloned().map(of).collect();
        scalars.iter().map(row).collect()
    };
    let mut rows = scalars.clone();
    rows.extend(inside(&|v| list(&[v])));
    rows.extend(inside(&|v| map(&[("a", v)])));
    rows.extend(inside(&|v| list(&[map(&[("a", list(&[v]))])])));
    let (int, float) = (Value::Int, Value::Float);
    let long = |of: fn(i64) -> Value, last: i64| {
        let items = (0..400).chain([last]).map(of);
        Value::array(items.collect())
    };
    let as_float = |n: i64| Value::Float(n as f64);
    rows.extend([
        vec![list(&[])],
        vec![map(&[])],
        vec![list(&[int(7), int(8)]), list(&[float(7.0), int(8)])],
        vec![list(&[int(8), int(7)]), list(&[int(8), float(7.0)])],
        vec![list(&[int(7), int(7)])],
        vec![
            map(&[("a", int(7)), ("b", int(8))]),
            map(&[("b", float(8.0)), ("a", int(7))]),
        ],
        vec![map(&[("a", int(8)), ("b", int(7))])],
        vec![map(&[("b", int(7))]), map(&[("b", float(7.0))])],
        // Longer than a key that is hashed each time.
        vec![long(int, 400), long(as_float, 400)],
        vec![long(int, 401), long(as_float, 401)],
    ]);
    rows
}

/// The forms of `rows` one after the other, and the row of each.
fn forms(rows: Vec<Vec<Value>>) -> (Vec<Value>, Vec<usize>) {
    let each = rows.into_iter().enumerate();
    each.flat_map(|(row, forms)| forms.into_iter().map(move |form| (form, row)))
        .unzip()
}

fn at(second: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_790_000_000 + second, 0).unwrap()
}

/// An event of `event_type` at `second`, with `x` and its number `i`.
fn event(event_type: &str, second: i64, i: usize, x: &Value) -> Event {
    Event::new(event_type)
        .with_timestamp(at(second))
        .with_field("i", Value::Int(i as i64))
        .with_field("x", x.clone())
}

fn program(source: &str) -> Program {
    Program::compile(source).unwrap_or_else(|e| panic!("{e}\n{source}"))
}

fn feed(program: &mut Program, events: impl IntoIterator<Item = Event>) -> Vec<Emit> {
    let mut out = Vec::new();
    for event in events {
        out.extend(program.feed(event).unwrap());
    }
    out
}

fn int(emit: &Emit, field: &str) -> usize {
    let n = emit.event.get_int(field);
    n.unwrap_or_else(|| panic!("no {field} in {:?}", emit.event)) as usize
}

/// `found` is what the rule says, for the forms by their number.
#[track_caller]
fn check<T: Ord + std::fmt::Debug>(place: &str, found: &BTreeSet<T>, wanted: &BTreeSet<T>) {
    let more: Vec<_> = found.difference(wanted).take(8).collect();
    let less: Vec<_> = wanted.difference(found).take(8).collect();
    assert!(
        more.is_empty() && less.is_empty(),
        "{place}\n  held one, and are not: {more:?}\n  are one, and not held: {less:?}"
    );
}

/// Every pair of forms of one row.
fn pairs(row: &[usize]) -> BTreeSet<(usize, usize)> {
    let all = 0..row.len();
    let pairs = all.clone().flat_map(|i| all.clone().map(move |j| (i, j)));
    pairs.filter(|&(i, j)| row[i] == row[j]).collect()
}

/// What an expression compares.
#[test]
fn one_value_in_an_expression() {
    let (forms, row) = forms(rows());
    let holds = [
        "x == y",
        "not (x != y)",
        "x in [1, y, 2]",
        "not (x not in [y])",
        "contains([y], x)",
        "len(unique([x, y])) == 1",
        "[x] == [y]",
        "{\"a\": x} == {\"a\": y}",
        "same(x, y)",
        "if x == y then true else false",
    ];
    let emitted = holds.iter().enumerate();
    let emitted: Vec<_> = emitted.map(|(n, e)| format!("h{n}: {e}")).collect();
    let mut program = program(&format!(
        "fn same(a: any, b: any) -> bool:\n    return a == b\n\n\
         stream S = P\n    .emit(i: i, j: j, {})\n\n\
         stream W = P\n    .where(x == y)\n    .emit(i: i, j: j)\n",
        emitted.join(", ")
    ));
    let mut found = vec![BTreeSet::new(); holds.len() + 1];
    for (i, x) in forms.iter().enumerate() {
        for (j, y) in forms.iter().enumerate() {
            let pair = event("P", 0, i, x)
                .with_field("j", Value::Int(j as i64))
                .with_field("y", y.clone());
            for emit in feed(&mut program, [pair]) {
                if emit.stream == "W" {
                    found[holds.len()].insert((int(&emit, "i"), int(&emit, "j")));
                    continue;
                }
                for n in 0..holds.len() {
                    match emit.event.get(&format!("h{n}")) {
                        Some(Value::Bool(true)) => _ = found[n].insert((i, j)),
                        Some(Value::Bool(false)) => {}
                        other => panic!("{}: {other:?} for {x:?} and {y:?}", holds[n]),
                    }
                }
            }
        }
    }
    let wanted = pairs(&row);
    for (place, found) in holds.iter().chain([&".where(x == y)"]).zip(&found) {
        check(place, found, &wanted);
    }
}

/// What the steps of a sequence compare, whether the runs are found by an
/// index or read one by one, and what a pattern and a join take for one key.
#[test]
fn one_value_in_a_step_and_one_key_in_a_pattern_and_a_join() {
    let (forms, row) = forms(rows());
    let gives = "    .emit(i: a.i, j: b.i)\n";
    let step = |condition: &str| {
        format!("stream S = A as a\n    -> B where {condition} as b\n    .within(1h)\n{gives}")
    };
    // Each form that came first meets each that comes next.
    let every = [
        step("x == a.x"),
        step("not (x != a.x)"),
        step("[x] == [a.x]"),
        step("x in [0, a.x]"),
        format!("stream S = A as a\n    -> all B where x == a.x as b\n    -> C as c\n    .within(1h)\n{gives}"),
        format!("stream S = A as a\n    -> B as b\n    .within(1h)\n    .partition_by(x)\n{gives}"),
        format!("pattern P = A as a -> B as b\n    within 1h\n    partition by x\n\nstream S = P\n{gives}"),
    ];
    // One of them does.
    let one = [
        format!(
            "pattern P = A as a and B where x == a.x as b\n    within 1h\n\nstream S = P\n{gives}"
        ),
        "stream S = join(A, B)\n    .on(A.x == B.x)\n    .window(1h)\n    .emit(i: A.i, j: B.i)\n"
            .into(),
    ];
    let wanted = pairs(&row);
    let first = |j: usize| row.iter().position(|r| *r == row[j]).unwrap();
    for (n, source) in every.iter().chain(&one).enumerate() {
        let mut found = BTreeSet::new();
        for (j, y) in forms.iter().enumerate() {
            let mut program = program(source);
            let opens = forms.iter().enumerate().map(|(i, x)| event("A", 0, i, x));
            feed(&mut program, opens);
            let ends = event("C", 2, 0, &Value::Null);
            for emit in feed(&mut program, [event("B", 1, j, y), ends]) {
                found.insert((int(&emit, "i"), int(&emit, "j")));
            }
        }
        if n < every.len() {
            check(source, &found, &wanted);
        } else {
            let found = found.iter().map(|&(i, j)| (first(i), j)).collect();
            let wanted = (0..forms.len()).map(|j| (first(j), j)).collect();
            check(source, &found, &wanted);
        }
    }
}

/// What a window and an aggregate take for one key: the events of each group,
/// as their number, the first and the last.
#[test]
fn one_key_in_a_window_and_in_an_aggregate() {
    let (forms, row) = forms(rows());
    // The events of each key.
    let keys = 0..=*row.last().unwrap();
    let of_a_key = |key: usize| (0..forms.len()).filter(|&i| row[i] == key).collect();
    let keys: Vec<Vec<usize>> = keys.map(of_a_key).collect();
    let group = |of: &[usize]| (of.len(), of[0], of[of.len() - 1]);
    let whole: BTreeSet<_> = keys.iter().map(|of| group(of)).collect();
    // `size` at a time, a new group each `slide`.
    let counted = |size: usize, slide: usize| -> BTreeSet<_> {
        let groups =
            |of: &Vec<usize>| -> Vec<_> { of.windows(size).step_by(slide).map(group).collect() };
        keys.iter().flat_map(groups).collect()
    };
    let gives = "    .aggregate(n: count(), first: first(i), last: last(i))\n    .emit(n: n, first: first, last: last)\n";
    let by_key = |window: &str| {
        format!("stream S = A\n    .partition_by(x)\n    .window({window})\n{gives}")
    };
    let late = format!(
        "stream S = A\n    .window({})\n    .partition_by(x)\n{gives}",
        forms.len()
    );
    let rows = [
        (by_key("10s"), whole.clone()),
        (by_key("10s, sliding: 10s"), whole.clone()),
        (by_key("session: 10s"), whole.clone()),
        (by_key("2"), counted(2, 2)),
        (by_key("2, sliding: 1"), counted(2, 1)),
        (late, whole),
    ];
    for (source, wanted) in rows {
        let mut program = program(&source);
        let events = forms.iter().enumerate().map(|(i, x)| event("A", 0, i, x));
        let mut out = feed(&mut program, events);
        // Far enough for the clock to close every window of time.
        out.extend(feed(&mut program, [event("A", 3600, 0, &text("end"))]));
        let found = out
            .iter()
            .map(|e| (int(e, "n"), int(e, "first"), int(e, "last")));
        check(&source, &found.collect(), &wanted);
    }
}

/// What counts the distinct, over a window and over a step, two values at a
/// time and all at once: a null is no element, and nothing counts for 0.
#[test]
fn one_element_in_a_distinct_count() {
    let (forms, row) = forms(rows());
    let null = row[forms.iter().position(|form| *form == Value::Null).unwrap()];
    let counts = |a: usize, b: usize| {
        let distinct = BTreeSet::from([row[a], row[b]]);
        distinct.iter().filter(|of| **of != null).count()
    };
    let window = "stream S = A\n    .window(2)\n    .aggregate(n: count_distinct(x), m: count(distinct(x)), a: first(i), b: last(i))\n    .emit(n: n, m: m, a: a, b: b)\n";
    let mut of_two = program(window);
    let all: BTreeSet<_> = (0..forms.len()).collect();
    for &a in &all {
        for &b in &all {
            let two = [a, b].map(|i| event("A", 0, i, &forms[i]));
            let out = feed(&mut of_two, two);
            let found = [int(&out[0], "n"), int(&out[0], "m")];
            assert_eq!(
                found,
                [counts(a, b); 2],
                "{:?} and {:?}",
                forms[a],
                forms[b]
            );
        }
    }

    let step = "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n    .longest()\n    .emit(n: count_distinct(b.x), m: distinct_count(b.x), none: count_distinct(b.nope), no: distinct_count(b.nope))\n";
    let over_a_step = |of: &[usize]| {
        let mut program = program(step);
        let mut events = vec![event("A", 0, 0, &Value::Null)];
        events.extend(of.iter().map(|&i| event("B", 1, i, &forms[i])));
        events.push(event("C", 2, 0, &Value::Null));
        let out = feed(&mut program, events);
        ["n", "m", "none", "no"].map(|field| int(&out[0], field))
    };
    let rows = row.last().unwrap() + 1;
    let each: Vec<usize> = all.iter().copied().collect();
    assert_eq!(over_a_step(&each), [rows - 1, rows - 1, 0, 0]);
    let scalars = scalars().iter().flatten().count();
    for a in 0..scalars {
        for b in 0..scalars {
            let n = counts(a, b);
            assert_eq!(
                over_a_step(&[a, b]),
                [n, n, 0, 0],
                "{:?} and {:?}",
                forms[a],
                forms[b]
            );
        }
    }

    // A list keeps the first of each value, a null among them.
    let mut unique = program("stream S = A\n    .emit(first: unique(x))\n");
    let out = feed(
        &mut unique,
        [event("A", 0, 0, &Value::array(forms.clone()))],
    );
    let firsts = (0..rows).map(|r| row.iter().position(|of| *of == r).unwrap());
    let firsts = Value::array(firsts.map(|i| forms[i].clone()).collect());
    assert_eq!(out[0].event.get("first"), Some(&firsts));
}

/// The order agrees with the equality: of two numbers one is `<`, or they are
/// `==`, and `<=` holds for both. A NaN is in no order.
#[test]
fn one_order_with_the_equality() {
    let (forms, row) = forms(numbers());
    let ops = ["<", "<=", "==", ">=", ">", "!="];
    let holds = |op: &str, a: usize, b: usize| match op {
        "<" => a < b,
        "<=" => a <= b,
        "==" => a == b,
        ">=" => a >= b,
        ">" => a > b,
        _ => a != b,
    };
    for op in ops {
        let all = 0..forms.len();
        let pairs = all.clone().flat_map(|i| all.clone().map(move |j| (i, j)));
        let wanted: BTreeSet<_> = pairs.filter(|&(i, j)| holds(op, row[i], row[j])).collect();
        let mut of_a_filter = program(&format!(
            "stream S = P\n    .where(x {op} y)\n    .emit(i: i, j: j)\n"
        ));
        let of_a_step = format!(
            "stream S = A as a\n    -> B where a.x {op} x as b\n    .within(1h)\n    .emit(i: a.i, j: b.i)\n"
        );
        let (mut filtered, mut stepped) = (BTreeSet::new(), BTreeSet::new());
        for (j, y) in forms.iter().enumerate() {
            let pairs = forms.iter().enumerate().map(|(i, x)| {
                event("P", 0, i, x)
                    .with_field("j", Value::Int(j as i64))
                    .with_field("y", y.clone())
            });
            let out = feed(&mut of_a_filter, pairs);
            filtered.extend(out.iter().map(|e| (int(e, "i"), int(e, "j"))));

            let mut steps = program(&of_a_step);
            feed(
                &mut steps,
                forms.iter().enumerate().map(|(i, x)| event("A", 0, i, x)),
            );
            let out = feed(&mut steps, [event("B", 1, j, y)]);
            stepped.extend(out.iter().map(|e| (int(e, "i"), int(e, "j"))));
        }
        check(&format!(".where(x {op} y)"), &filtered, &wanted);
        check(&of_a_step, &stepped, &wanted);
    }
    // Sorted, equal numbers stay in the order they came in.
    let mut sort = program("stream S = A\n    .emit(sorted: sort(reverse(x)))\n");
    let mut wanted = numbers();
    for forms in &mut wanted {
        forms.reverse();
    }
    let wanted = Value::array(wanted.concat());
    let out = feed(&mut sort, [event("A", 0, 0, &Value::array(forms))]);
    assert_eq!(out[0].event.get("sorted"), Some(&wanted));
}

/// The windows of two keys that a snapshot told apart, `[7]` and `[7.0]`, are
/// brought together when it is restored: each event counts once, in order of
/// time, and none is left out.
#[test]
fn two_keys_of_a_snapshot_that_are_one_are_brought_together() {
    // `x` is the key, `k` the second.
    let event = |k: i64, x: Value| event("A", k, 0, &x).with_field("k", Value::Int(k));
    let (int_key, float_key) = (list(&[Value::Int(7)]), |f: f64| list(&[Value::Float(f)]));
    let gives = "    .aggregate(n: count(), ks: sum(k), first: first(k), last: last(k))\n    .emit(n: n, ks: ks, first: first, last: last)\n";
    let rows = [
        // Both windows are open: one, over the five events.
        ("1m", vec![(5, 15, 1, 5)]),
        ("1m, sliding: 30s", vec![(5, 15, 1, 5)]),
        ("session: 30s", vec![(5, 15, 1, 5)]),
        // Four events hold more than one window: the first three come out with
        // the next event, which starts another with the one left.
        ("3", vec![(3, 6, 1, 3)]),
        // The last three events, the next one among them.
        ("3, sliding: 2", vec![(3, 12, 3, 5)]),
    ];
    for (window, wanted) in rows {
        let source = format!("stream S = A\n    .partition_by(x)\n    .window({window})\n{gives}");
        let mut before = program(&source);
        // A key apart, written as `[7.0]` was once the snapshot is taken.
        let events = [
            event(1, int_key.clone()),
            event(2, float_key(7.5)),
            event(3, float_key(7.5)),
            event(4, int_key.clone()),
        ];
        assert_eq!(feed(&mut before, events).len(), 0, "{window}");
        let snapshot = String::from_utf8(before.snapshot().unwrap()).unwrap();
        let two_keys = snapshot.replace("7.5", "7.0");
        assert_ne!(snapshot, two_keys);

        let mut after = program(&source);
        after.restore(two_keys.as_bytes()).unwrap();
        // The program takes its own snapshot of what it holds then.
        let again = after.snapshot().unwrap();
        let mut after = program(&source);
        after.restore(&again).unwrap();
        let out = feed(
            &mut after,
            [event(5, int_key.clone()), event(3600, text("end"))],
        );
        let found = |e: &Emit| (int(e, "n"), int(e, "ks"), int(e, "first"), int(e, "last"));
        assert_eq!(
            out.iter().map(found).collect::<Vec<_>>(),
            wanted,
            "{window}"
        );
    }
}
