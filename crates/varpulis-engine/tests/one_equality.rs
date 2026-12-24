//! What `==` holds equal is one value for whatever compares, one key for
//! whatever groups, and one element for whatever counts the distinct, at
//! every level of a list or a map (`docs/language/operators.md`, "What is equal
//! is one value").
//!
//! [`rows`] is the rule, written by hand: a row is one value in each form it
//! comes in. Every pair of forms goes through every place of the language that
//! compares two values, groups events or counts what is distinct.
//!
//! Beside a duration or a date, `==` reads a text as the one that it writes, and
//! has no value on one that writes none ([`unread`]). The numbers that `==` reads
//! there as milliseconds are those of `times_beside.rs`.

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

/// The pairs of a duration or a date and of a text: none of these writes one.
fn unread(forms: &[Value]) -> BTreeSet<(usize, usize)> {
    let is_time = |v: &Value| matches!(v, Value::Duration(_) | Value::Timestamp(_));
    let is_text = |v: &Value| matches!(v, Value::Str(_));
    let of = |is: &dyn Fn(&Value) -> bool| -> Vec<usize> {
        (0..forms.len()).filter(|&i| is(&forms[i])).collect()
    };
    let (times, texts) = (of(&is_time), of(&is_text));
    let pairs = times
        .iter()
        .flat_map(|&i| texts.iter().map(move |&j| (i, j)));
    pairs.flat_map(|(i, j)| [(i, j), (j, i)]).collect()
}

/// The forms, one of each row at a time: the first of every row, then the
/// second of those that have one, and so on.
fn rounds(row: &[usize]) -> Vec<Vec<usize>> {
    let place = |j: usize| row[..j].iter().filter(|r| **r == row[j]).count();
    let last = (0..row.len()).map(place).max().unwrap();
    let round = |n| (0..row.len()).filter(|&j| place(j) == n).collect();
    (0..=last).map(round).collect()
}

/// What an expression compares, each form with every other.
#[test]
fn one_value_in_an_expression() {
    let (forms, row) = forms(rows());
    let wanted = pairs(&row);
    let unread = unread(&forms);
    // What each gives of two values that `==` has no value on: none, or whether it
    // holds. A `not` holds of what has none.
    let holds = [
        ("x == y", None),
        ("not (x != y)", Some(true)),
        ("x in [1, y, 2]", Some(false)),
        ("not (x not in [y])", Some(false)),
        ("contains([y], x)", Some(false)),
        ("len(unique([x, y])) == 1", Some(false)),
        ("[x] == [y]", Some(false)),
        ("{\"a\": x} == {\"a\": y}", Some(false)),
        ("same(x, y)", None),
        ("if x == y then true else false", Some(false)),
    ];
    let ys = Value::array(forms.clone());
    for (expression, of_unread) in holds {
        let mut program = program(&format!(
            "fn same(a: any, b: any) -> bool:\n    return a == b\n\n\
             stream S = P\n    .emit(holds: ys.map(y => coalesce({expression}, \"none\")))\n"
        ));
        let (mut found, mut without) = (BTreeSet::new(), BTreeSet::new());
        for (i, x) in forms.iter().enumerate() {
            let out = feed(
                &mut program,
                [event("P", 0, i, x).with_field("ys", ys.clone())],
            );
            let holds = out[0].event.get("holds");
            let Some(Value::Array(holds)) = holds.filter(|_| out.len() == 1) else {
                panic!("{expression}: {holds:?} for {x:?}");
            };
            assert_eq!(holds.len(), forms.len(), "{expression}");
            for (j, holds) in holds.iter().enumerate() {
                match holds {
                    Value::Bool(true) => found.insert((i, j)),
                    Value::Bool(false) => continue,
                    _ => without.insert((i, j)),
                };
            }
        }
        let is = |given| of_unread == given;
        let more = if is(Some(true)) {
            unread.clone()
        } else {
            BTreeSet::new()
        };
        check(expression, &found, &wanted.union(&more).copied().collect());
        let none = if is(None) {
            unread.clone()
        } else {
            BTreeSet::new()
        };
        check(&format!("{expression} without a value"), &without, &none);
    }

    let mut program = program("stream S = P\n    .where(x == y)\n    .emit(i: i, j: j)\n");
    let mut found = BTreeSet::new();
    let scalars = scalars().iter().flatten().count();
    for (i, x) in forms[..scalars].iter().enumerate() {
        let each = forms[..scalars].iter().enumerate().map(|(j, y)| {
            let j = Value::Int(j as i64);
            let pair = event("P", 0, i, x).with_field("j", j);
            pair.with_field("y", y.clone())
        });
        let out = feed(&mut program, each);
        found.extend(out.iter().map(|emit| (int(emit, "i"), int(emit, "j"))));
    }
    check(".where(x == y)", &found, &pairs(&row[..scalars]));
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
        step("x in [\"none\", a.x]"),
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
    // A `not` holds of the values that `!=` has no value on: a run takes the first
    // event that it meets.
    let of_a_not: BTreeSet<_> = wanted.union(&unread(&forms)).copied().collect();
    let of_a_not = rounds(&row).into_iter().flat_map(|round| {
        let met = |i: usize| round.iter().find(|&&j| of_a_not.contains(&(i, j))).copied();
        (0..forms.len())
            .filter_map(|i| Some((i, met(i)?)))
            .collect::<Vec<_>>()
    });
    let of_a_not: BTreeSet<_> = of_a_not.collect();
    let first = |j: usize| row.iter().position(|r| *r == row[j]).unwrap();
    for (n, source) in every.iter().chain(&one).enumerate() {
        let mut program = program(source);
        let mut found = BTreeSet::new();
        for (at, round) in (0..).step_by(7200).zip(rounds(&row)) {
            let opens = forms.iter().enumerate().map(|(i, x)| event("A", at, i, x));
            let meets = round.iter().map(|&j| event("B", at + 1, j, &forms[j]));
            let ends = event("C", at + 2, 0, &Value::Null);
            let out = feed(&mut program, opens.chain(meets).chain([ends]));
            found.extend(out.iter().map(|emit| (int(emit, "i"), int(emit, "j"))));
        }
        if n < every.len() {
            let is_a_not = source.contains("not (");
            check(source, &found, if is_a_not { &of_a_not } else { &wanted });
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

/// What counts the distinct, over a window and over a step: a null is no
/// element, and the count of nothing is 0.
#[test]
fn one_element_in_a_distinct_count() {
    let (forms, row) = forms(rows());
    let null = row[forms.iter().position(|form| *form == Value::Null).unwrap()];
    let counts = |of: &Vec<usize>| {
        let distinct: BTreeSet<_> = of.iter().map(|&i| row[i]).collect();
        distinct.iter().filter(|of| **of != null).count()
    };
    // Each form with those of its row, and with the next one, then twenty at a
    // time, which is what a closure holds.
    let all: Vec<_> = (0..forms.len()).collect();
    let mut groups: Vec<_> = pairs(&row).iter().map(|&(a, b)| vec![a, b]).collect();
    groups.extend(all.windows(2).chain(all.chunks(20)).map(<[_]>::to_vec));

    let mut over_a_step = program(
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(30s)\n    .longest()\n    \
         .emit(n: count_distinct(b.x), m: distinct_count(b.x), none: count_distinct(b.nope), \
         no: distinct_count(b.nope))\n",
    );
    for (at, of) in (0..).step_by(60).zip(&groups) {
        let taken = of.iter().map(|&i| event("B", at + 1, i, &forms[i]));
        let [opens, ends] = [("A", at), ("C", at + 2)].map(|(t, at)| event(t, at, 0, &Value::Null));
        let out = feed(
            &mut over_a_step,
            std::iter::once(opens).chain(taken).chain([ends]),
        );
        let found = ["n", "m", "none", "no"].map(|field| int(&out[0], field));
        assert_eq!(found, [counts(of), counts(of), 0, 0], "{of:?}");
    }

    groups.push(all);
    let mut over_a_window = program(
        "stream S = A\n    .window(1m)\n    .aggregate(n: count_distinct(x), \
         m: count(distinct(x)), none: count_distinct(nope))\n    .emit(n: n, m: m, none: none)\n",
    );
    let each = (0..).step_by(60).zip(&groups);
    let events = each.flat_map(|(at, of)| of.iter().map(move |&i| (at, i)));
    let events: Vec<_> = events.map(|(at, i)| event("A", at, i, &forms[i])).collect();
    let mut out = feed(&mut over_a_window, events);
    out.extend(over_a_window.end_of_input().unwrap());
    let found = out
        .iter()
        .map(|e| ["n", "m", "none"].map(|field| int(e, field)));
    let wanted = groups.iter().map(|of| [counts(of), counts(of), 0]);
    assert_eq!(found.collect::<Vec<_>>(), wanted.collect::<Vec<_>>());

    // A list keeps the first of each value, a null among them.
    let mut unique = program("stream S = A\n    .emit(first: unique(x))\n");
    let out = feed(
        &mut unique,
        [event("A", 0, 0, &Value::array(forms.clone()))],
    );
    let firsts = rounds(&row)[0].iter().map(|&i| forms[i].clone()).collect();
    assert_eq!(out[0].event.get("first"), Some(&Value::array(firsts)));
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
        // The field of the event at hand on either side.
        let of_a_step = [
            (format!("a.x {op} x"), "i: a.i, j: b.i"),
            (format!("x {op} a.x"), "i: b.i, j: a.i"),
        ];
        let mut of_a_step = of_a_step.map(|(condition, ij)| {
            let step = program(&format!(
                "stream S = A as a\n    -> B where {condition} as b\n    .within(1h)\n    .emit({ij})\n"
            ));
            (condition, step, BTreeSet::new())
        });
        let mut filtered = BTreeSet::new();
        for (at, (j, y)) in (0..).step_by(7200).zip(forms.iter().enumerate()) {
            let each = |event_type| {
                let forms = forms.iter().enumerate();
                forms.map(move |(i, x)| event(event_type, at, i, x))
            };
            let pairs = each("P").map(|pair| {
                let j = Value::Int(j as i64);
                pair.with_field("j", j).with_field("y", y.clone())
            });
            let ij = |e: &Emit| (int(e, "i"), int(e, "j"));
            filtered.extend(feed(&mut of_a_filter, pairs).iter().map(ij));
            for (_, step, stepped) in &mut of_a_step {
                let meets = each("A").chain([event("B", at + 1, j, y)]);
                stepped.extend(feed(step, meets).iter().map(ij));
            }
        }
        check(&format!(".where(x {op} y)"), &filtered, &wanted);
        for (condition, _, stepped) in &of_a_step {
            check(&format!("-> B where {condition}"), stepped, &wanted);
        }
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

/// A NaN, which a host alone gives, makes `<` false, and `>=`: it has no order
/// with another number, and a list that holds one has no sorted copy.
#[test]
fn a_nan_is_in_no_order() {
    let mut program = program(
        "stream S = A\n    .emit(orders: [x < 1, x <= 1, x > 1, x >= 1, 1 < x, 1 >= x, x <= x], \
         sorted: sort([1, x]) is null)\n",
    );
    let out = feed(&mut program, [event("A", 0, 0, &Value::Float(f64::NAN))]);
    let none = Value::array(vec![Value::Bool(false); 7]);
    assert_eq!(out[0].event.get("orders"), Some(&none));
    assert_eq!(out[0].event.get("sorted"), Some(&Value::Bool(true)));
}

/// A number is in a range when `==` holds with one of its integers, past 2^53
/// too.
#[test]
fn one_value_in_a_range() {
    let mut program = program(&format!(
        "stream S = A\n    .emit(given: x.map(n => n in {}..{}))\n",
        PAST + 1,
        PAST + 3
    ));
    let (int, float) = (Value::Int, |n: i64| Value::Float(n as f64));
    let (numbers, wanted): (Vec<_>, Vec<_>) = [
        (int(PAST), false),
        (float(PAST), false),
        (int(PAST + 1), true),
        (int(PAST + 2), true),
        (float(PAST + 2), true),
        (int(PAST + 3), false),
        (float(PAST + 4), false),
    ]
    .map(|(number, is_in)| (number, Value::Bool(is_in)))
    .into_iter()
    .unzip();
    let out = feed(&mut program, [event("A", 0, 0, &Value::array(numbers))]);
    assert_eq!(out[0].event.get("given"), Some(&Value::array(wanted)));
}

/// The snapshot of a program that read `events`, those of the key `[7.5]` under
/// `[7.0]`: a key apart from `[7]`, as the two were.
fn with_two_keys(program: &mut Program, events: impl IntoIterator<Item = Event>) -> String {
    feed(program, events);
    let snapshot = String::from_utf8(program.snapshot().unwrap()).unwrap();
    let two_keys = snapshot.replace("7.5", "7.0");
    assert_ne!(snapshot, two_keys);
    two_keys
}

/// An event of `event_type` at the second `k`, of the key `[of]`.
fn keyed(event_type: &str, k: i64, of: Value) -> Event {
    event(event_type, k, 0, &list(&[of])).with_field("k", Value::Int(k))
}

/// The windows of two keys that a snapshot told apart, `[7]` and `[7.0]`, are
/// brought together when it is restored: each event counts once, in order of
/// time, and none is left out, but by a sliding count window that cannot hold
/// them all with the next one.
#[test]
fn two_keys_of_a_snapshot_that_are_one_are_brought_together() {
    let gives = "    .aggregate(n: count(), ks: sum(k), first: first(k), last: last(k))\n    .emit(n: n, ks: ks, first: first, last: last)\n";
    // The window, the events before the snapshot, each with one of the two keys,
    // the next event, and the results.
    let four: &[(i64, usize)] = &[(1, 0), (2, 1), (3, 1), (4, 0)];
    let rows = [
        // Both windows are open: one, over the five events.
        ("1m", four, 5, vec![(5, 15, 1, 5)]),
        ("1m, sliding: 30s", four, 5, vec![(5, 15, 1, 5)]),
        ("session: 30s", four, 5, vec![(5, 15, 1, 5)]),
        // Four events hold more than one window: the first three come out with
        // the next event, which starts another with the one left.
        ("3", four, 5, vec![(3, 6, 1, 3)]),
        // The last three events, the next one among them.
        ("3, sliding: 2", four, 5, vec![(3, 12, 3, 5)]),
        // Each of the two had taken two events since its last result.
        ("5, sliding: 5", four, 5, vec![(5, 15, 1, 5)]),
        // The event at 12 closed the window of its key at 11: the next is late.
        ("10s", &[(1, 0), (5, 1), (12, 0)], 10, vec![(2, 17, 5, 12)]),
        // One was to open its next window at 6: the first event held is at 4.
        (
            "10s, sliding: 5s",
            &[(1, 1), (4, 0), (13, 0)],
            14,
            vec![(2, 17, 4, 13), (2, 27, 13, 14), (1, 14, 14, 14)],
        ),
    ];
    let keys = [Value::Int(7), Value::Float(7.5)];
    for (window, before, next, wanted) in rows {
        let source = format!("stream S = A\n    .partition_by(x)\n    .window({window})\n{gives}");
        // Whichever of the two the snapshot names first.
        for first in [0, 1] {
            let before = before.iter();
            let before = before.map(|&(k, key)| keyed("A", k, keys[key ^ first].clone()));
            let two_keys = with_two_keys(&mut program(&source), before);

            let mut after = program(&source);
            after.restore(two_keys.as_bytes()).unwrap();
            // The program takes its own snapshot of what it holds then.
            let again = after.snapshot().unwrap();
            let mut after = program(&source);
            after.restore(&again).unwrap();
            let out = feed(
                &mut after,
                [
                    keyed("A", next, Value::Int(7)),
                    keyed("A", 3600, text("end")),
                ],
            );
            let found = |e: &Emit| (int(e, "n"), int(e, "ks"), int(e, "first"), int(e, "last"));
            let found: Vec<_> = out.iter().map(found).collect();
            assert_eq!(found, wanted, "{window}, {first}");
        }
    }
}

/// The runs that a snapshot holds under two keys which are one go on in the
/// order that they began in, as those of a program that read every event, each
/// time that it is restored.
#[test]
fn the_runs_of_two_keys_of_a_snapshot_go_on_in_their_order() {
    let (one, two) = (Value::Int(7), Value::Float(7.5));
    for steps in [
        "A as a -> D as d",
        "A as a -> (C as c and D as d)",
        "A as a -> ((C as c -> D as d) or E as e)",
    ] {
        let source = format!(
            "pattern P = {steps}\n    within 1h\n    partition by x\n\n\
             stream S = P\n    .emit(k: a.k)\n"
        );
        let opens = [&one, &two, &two, &one, &two];
        let opens = (1..).zip(opens).map(|(k, x)| keyed("A", k, x.clone()));
        let goes_on = [&one, &two].map(|x| keyed("C", 6, x.clone()));
        let two_keys = with_two_keys(&mut program(&source), opens.chain(goes_on));
        for _ in 0..20 {
            let mut after = program(&source);
            after.restore(two_keys.as_bytes()).unwrap();
            let out = feed(&mut after, [keyed("D", 7, one.clone())]);
            let ks: Vec<_> = out.iter().map(|e| int(e, "k")).collect();
            assert_eq!(ks, [1, 2, 3, 4, 5], "{steps}");
        }
    }
}
