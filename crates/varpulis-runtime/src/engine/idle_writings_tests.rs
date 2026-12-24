//! What the checker says does nothing does nothing on the engine.
//!
//! The checker reads from the text of an expression what it can be, and
//! refuses a condition that never holds (E060), an operation that has a value
//! on no event and a comparison that says the same of every one (E062). Here
//! the engine answers, for each operator between two operands of a list, on
//! events whose two fields hold a value of each kind, or none. What the
//! checker refuses is loaded without it, and does on each of them what the
//! message says; what it accepts has a value on some. The calls of the
//! built-ins are asked the same.
//!
//! The steps of a sequence are judged by another part of the engine, on the
//! event of the step and the one before: the same answers are asked of it.
//!
//! A statement of a function that the checker refuses (E019) gives way to one
//! that does nothing: the results are the same. A `for` that it refuses runs
//! no pass, and an `emit` that it refuses gives no event.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::{DateTime, Utc};
use varpulis_core::ast::Program;
use varpulis_core::validate::builtins::{Signature, BUILTIN_FUNCTIONS, SIGNATURES};
use varpulis_core::validate::{validate, Severity};
use varpulis_core::value::FxIndexMap;
use varpulis_core::Value;

use super::Engine;
use crate::event::Event;

/// A value of each kind, a text that writes a duration and one that writes a
/// date, and none.
fn values() -> Vec<Option<Value>> {
    let mut map = FxIndexMap::default();
    map.insert("a".into(), Value::Int(1));
    vec![
        None,
        Some(Value::Null),
        Some(Value::Bool(true)),
        Some(Value::Bool(false)),
        Some(Value::Int(5)),
        Some(Value::Float(2.5)),
        Some(Value::Str("a".into())),
        Some(Value::Str("5".into())),
        Some(Value::Str("5s".into())),
        Some(Value::Str("2026-01-01T00:00:00Z".into())),
        Some(Value::array(vec![Value::Int(5), Value::Str("a".into())])),
        Some(Value::map(map)),
        Some(Value::Duration(5_000_000_000)),
        Some(Value::Timestamp(1_767_225_600_000_000_000)),
    ]
}

pub(super) fn at(second: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600 + second, 0).expect("a time")
}

fn with(event: Event, name: &str, value: Option<&Value>) -> Event {
    match value {
        Some(value) => event.with_field(name, value.clone()),
        None => event,
    }
}

/// An event `L` for each pair of values, `x` and `y`, under its number.
fn pairs() -> Vec<Event> {
    let values = values();
    let pairs = values
        .iter()
        .flat_map(|x| values.iter().map(move |y| (x, y)));
    let event = |(i, (x, y)): (usize, (&Option<Value>, &Option<Value>))| {
        let event = Event::new_at("L", at(i as i64)).with_field("id", i as i64);
        with(with(event, "x", x.as_ref()), "y", y.as_ref())
    };
    pairs.enumerate().map(event).collect()
}

/// For each pair, an `F` with `x`, then an `L` with `y`, out of reach of the
/// pair before.
fn steps() -> Vec<Event> {
    let values = values();
    let pairs = values
        .iter()
        .flat_map(|x| values.iter().map(move |y| (x, y)));
    let events = |(i, (x, y)): (usize, (&Option<Value>, &Option<Value>))| {
        let start = i as i64 * 600;
        let first = Event::new_at("F", at(start)).with_field("id", i as i64);
        let second = Event::new_at("L", at(start + 1));
        [with(first, "x", x.as_ref()), with(second, "y", y.as_ref())]
    };
    pairs.enumerate().flat_map(events).collect()
}

/// The outputs of `program`, loaded without the checker.
pub(super) fn outputs(vpl: &str, program: &Program, events: &[Event]) -> Vec<Event> {
    let mut engine = Engine::new_sync();
    if let Err(e) = engine.load_unchecked(program) {
        panic!("{vpl}\n{e}");
    }
    let mut outputs = engine.process_batch_sync_collect(events.to_vec()).unwrap();
    engine.flush_end_of_input_sync().unwrap();
    outputs.extend(engine.take_collected_outputs());
    outputs
}

/// Runs `judge` on each of `items`, on threads: the parser waits for its own
/// in steps of a few milliseconds.
pub(super) fn on_threads<'t, T: Sync, R: Send>(
    items: &'t [T],
    judge: impl Fn(&'t T) -> R + Sync,
) -> Vec<R> {
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..16)
            .map(|_| {
                scope.spawn(|| {
                    let mut judged = Vec::new();
                    while let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
                        judged.push(judge(item));
                    }
                    judged
                })
            })
            .collect();
        let all = workers.into_iter().flat_map(|w| w.join().unwrap());
        all.collect()
    })
}

/// What the checker says of the expression of a program.
#[derive(Debug, Default)]
struct Said {
    /// "has no value".
    idle: bool,
    /// "is true on no event".
    never_true: bool,
    /// "is true on every event".
    always_true: bool,
    /// An operand "reads ... as false".
    operand: bool,
    /// The condition "never holds".
    never_holds: bool,
    /// The `for` "runs no pass".
    no_pass: bool,
}

/// What the checker says of `program`, and nothing else is wrong with it.
fn said(vpl: &str, program: &Program) -> Said {
    let mut said = Said::default();
    for d in validate(vpl, program).diagnostics {
        if d.severity != Severity::Error {
            continue;
        }
        let of_a_kind = [
            (&mut said.idle, "has no value"),
            (&mut said.never_true, "is true on no event"),
            (&mut said.always_true, "is true on every event"),
            (&mut said.operand, "reads it as false"),
            (&mut said.never_holds, "never holds"),
            (&mut said.no_pass, "runs no pass"),
        ];
        let mut known = false;
        for (of, text) in of_a_kind {
            let says = d.message.contains(text);
            *of |= says;
            known |= says;
        }
        assert!(known, "{vpl}\n{d:?}");
    }
    said
}

/// What an expression gives over the events, the same for each value.
#[derive(Debug, Default, PartialEq, Eq)]
struct Gives {
    /// A value on some event.
    something: bool,
    is_true: bool,
    is_false: bool,
}

impl Gives {
    fn over<'v>(values: impl Iterator<Item = Option<&'v Value>>) -> Self {
        let mut gives = Self::default();
        for value in values.flatten().filter(|v| !matches!(v, Value::Null)) {
            gives.something = true;
            gives.is_true |= matches!(value, Value::Bool(true));
            gives.is_false |= matches!(value, Value::Bool(false));
        }
        gives
    }

    fn a_truth(&self) -> bool {
        self.is_true || self.is_false
    }
}

/// The operands on the left, which read `x`; those on the right are the same
/// of `y`, so that each value of one meets each of the other. What a literal
/// is needs no event.
const OPERANDS: [&str; 19] = [
    "$",
    "$ > 1",
    "$ + 1",
    "-$",
    "~$",
    "len($)",
    "lower($)",
    "split($, \"a\")",
    "coalesce($, 5s)",
    "timestamp",
    "5",
    "2.5",
    "\"a\"",
    "true",
    "[5, \"a\"]",
    "{a: 1}",
    "5s",
    "@2026-01-01",
    "not $",
];

const OPERATORS: [&str; 21] = [
    "+", "-", "*", "/", "%", "**", "&", "|", "^", "<<", ">>", "==", "!=", "<", "<=", ">", ">=",
    "in", "not in", "and", "or",
];

/// `V` gives the value of `@` on each event, and `W` the events on which it
/// holds.
const VALUE_AND_FILTER: &str = "\
stream V = L
    .emit(id: id, value: @)
stream W = L
    .where(@)
    .emit(id: id)
";

fn number_of(event: &Event) -> i64 {
    match event.get("id") {
        Some(Value::Int(id)) => *id,
        other => panic!("{other:?}"),
    }
}

/// The values of `e` over `events`, with what the checker says of it. A
/// `.where()` keeps the events on which it is true, and no other.
fn judged(e: &str, events: &[Event]) -> (Said, Gives) {
    let vpl = VALUE_AND_FILTER.replace('@', e);
    let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    let outputs = outputs(&vpl, &program, events);
    let of = |stream: &'static str| {
        let of_it = move |event: &&Event| &*event.event_type == stream;
        outputs.iter().filter(of_it)
    };
    let holds = |event: &&Event| matches!(event.get("value"), Some(Value::Bool(true)));
    let held: Vec<i64> = of("V").filter(holds).map(number_of).collect();
    let kept: Vec<i64> = of("W").map(number_of).collect();
    assert_eq!(held, kept, "{vpl}");
    assert_eq!(of("V").count(), events.len(), "{vpl}");
    let gives = Gives::over(of("V").map(|event| event.get("value")));
    (said(&vpl, &program), gives)
}

/// How many programs of each kind a test judged, for its output.
fn count(kinds: impl Iterator<Item = &'static str>) -> BTreeMap<&'static str, usize> {
    let mut all = BTreeMap::new();
    for kind in kinds {
        *all.entry(kind).or_default() += 1;
    }
    eprintln!("{all:?}");
    all
}

fn none_against(against: Vec<String>) {
    let first: Vec<&str> = against.iter().take(20).map(String::as_str).collect();
    assert!(
        against.is_empty(),
        "{} expressions:\n{}",
        against.len(),
        first.join("\n")
    );
}

/// An operation is refused exactly when it has a value on no event, a
/// condition when it is true or false on none, and an operand of `and` and
/// `or` likewise. A comparison is refused when it is the same on every event.
///
/// Two literals are left alone whatever they give, since a constant of the
/// program may stand for each, and so is an `or` with `true`, which decides
/// it. A number and a duration or a date, both written out, are refused in a sum
/// and in a difference, although the engine gives one.
#[test]
fn an_expression_is_refused_exactly_when_it_does_nothing_on_every_event() {
    let events = pairs();
    let alone: BTreeMap<String, Gives> = ["x", "y"]
        .iter()
        .flat_map(|field| OPERANDS.map(|operand| operand.replace('$', field)))
        .chain(["null".to_string()])
        .map(|operand| {
            let gives = judged(&format!("({operand})"), &events).1;
            (operand, gives)
        })
        .collect();
    let mut family = Vec::new();
    for left in OPERANDS {
        for op in OPERATORS {
            for right in OPERANDS {
                family.push((left.replace('$', "x"), op, right.replace('$', "y")));
            }
        }
        let (left, null) = (left.replace('$', "x"), "null".to_string());
        // A list of one kind.
        for list in ["[5]", "[\"a\"]", "[\"a\", null]"] {
            family.extend(["in", "not in"].map(|op| (left.clone(), op, list.to_string())));
        }
        // Of the operators, `and` and `or` alone take `null`.
        for op in ["and", "or"] {
            family.push((left.clone(), op, null.clone()));
            family.push((null.clone(), op, left.clone()));
        }
    }
    let judge = |(left, op, right): &(String, &'static str, String)| {
        let e = format!("({left}) {op} ({right})");
        let (said, gives) = judged(&e, &events);
        let reads = |operand: &str| operand.contains(['x', 'y']) || operand == "timestamp";
        let left_alone =
            !(reads(left) || reads(right)) || (*op == "or" && (left == "true" || right == "true"));
        let idle_operand =
            matches!(*op, "and" | "or") && !(alone[left].a_truth() && alone[right].a_truth());
        let (number, time) = (["5", "2.5"], ["5s", "@2026-01-01"]);
        let written =
            |number: &[&str], time: &[&str]| number.contains(&&**left) && time.contains(&&**right);
        let of_two_kinds =
            matches!(*op, "+" | "-") && (written(&number, &time) || written(&time, &number));
        let (kind, agrees) = if said.never_true || said.always_true {
            let says = (said.always_true, said.never_true);
            let agrees = (gives.is_true, gives.is_false) == says;
            ("a comparison of two kinds", agrees)
        } else if said.idle {
            let agrees = !gives.something || of_two_kinds;
            ("an operation without a value", agrees)
        } else if said.operand {
            ("an operand that is no condition", idle_operand)
        } else if said.never_holds {
            ("a condition that never holds", !gives.a_truth())
        } else if left_alone {
            ("left alone", true)
        } else {
            let has_an_effect = gives.a_truth() && !idle_operand;
            ("accepted", has_an_effect)
        };
        let text = format!("{e}: {kind}, {said:?}, {gives:?}");
        (kind, (!agrees).then_some(text))
    };
    let judged = on_threads(&family, judge);
    let kinds = count(judged.iter().map(|(kind, _)| *kind));
    none_against(
        judged
            .into_iter()
            .filter_map(|(_, against)| against)
            .collect(),
    );
    assert_eq!(kinds.len(), 6, "{kinds:?}");
    assert!(kinds.values().all(|n| *n > 50), "{kinds:?}");
}

/// What the checker says that a built-in gives is what it gives: an operation
/// on a value of another kind is refused, and has a value on no event.
#[test]
fn a_built_in_gives_what_the_checker_says() {
    // A condition, then operations that take one kind of value, or two.
    const ON_A_KIND: [&str; 7] = [
        "$",
        "$ - 1",
        "$ + \"a\"",
        "5 in $",
        "\"a\" in $",
        "$ - 5s",
        "$ < @2026-01-01",
    ];
    let mut family = Vec::new();
    // These two read the events of a step and nothing else.
    let of_a_step = |name: &str| matches!(name, "collect" | "distinct_count");
    let called = |s: &&Signature| BUILTIN_FUNCTIONS.contains(&s.name) && !of_a_step(s.name);
    for signature in SIGNATURES.iter().filter(called) {
        let mut given = vec![vec!["x"]];
        for more in 1..=signature.most.unwrap_or(2) {
            for args in given.iter().filter(|_| more >= signature.least.max(1)) {
                let call = format!("{}({})", signature.name, args.join(", "));
                family.extend(ON_A_KIND.map(|on| on.replace('$', &call)));
            }
            let and = |args: &Vec<&'static str>, arg| args.iter().copied().chain([arg]).collect();
            let with = |args| ["y", "0", "\"a\""].map(|arg| and(args, arg));
            given = given.iter().flat_map(with).collect();
        }
    }
    let events = pairs();
    let judge = |e: &String| {
        let (said, gives) = judged(e, &events);
        let kind = match (said.idle, said.never_holds) {
            (true, _) if gives.something => "refused, and has a value",
            (false, true) if gives.a_truth() => "refused, and holds or not",
            (true, _) | (_, true) => "refused, and does nothing",
            _ if gives.something => "accepted, and has a value",
            _ => "accepted, and has none here",
        };
        let against = kind.starts_with("refused") && kind != "refused, and does nothing";
        (kind, against.then(|| format!("{e}: {kind}")))
    };
    let judged = on_threads(&family, judge);
    let kinds = count(judged.iter().map(|(kind, _)| *kind));
    none_against(judged.into_iter().filter_map(|(_, e)| e).collect());
    assert!(kinds["refused, and does nothing"] > 500, "{kinds:?}");
    assert!(kinds["accepted, and has a value"] > 80, "{kinds:?}");
}

/// The same operands in the condition of a step, which compares the event of
/// the step with the one before it. What is refused there completes no match.
#[test]
fn a_step_whose_condition_is_refused_takes_no_event() {
    const SEQUENCE: &str = "\
stream R = F as f -> L where @ as l
    .within(1m)
    .emit(id: f.id)
";
    // The grammar reads no list, no map and no bit operator there.
    let read = |operand: &&str| !operand.contains(['[', '{']);
    let operands: Vec<&str> = OPERANDS.iter().copied().filter(read).collect();
    let mut family = Vec::new();
    for left in &operands {
        for op in &OPERATORS[11..] {
            for right in &operands {
                let (left, right) = (left.replace('$', "f.x"), right.replace('$', "y"));
                family.push(format!("({left}) {op} ({right})"));
            }
        }
    }
    let events = steps();
    let judge = |e: &String| {
        let vpl = SEQUENCE.replace('@', e);
        let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let said = said(&vpl, &program);
        let matches = outputs(&vpl, &program, &events).len();
        let never = said.never_holds || said.idle || said.never_true;
        let kind = match (never, matches) {
            (true, 0) => "refused, and never holds",
            (true, _) => "refused, and holds",
            (false, 0) => "accepted, and never holds",
            (false, _) => "accepted, and holds",
        };
        (
            kind,
            (kind == "refused, and holds").then(|| format!("{e}: {matches}")),
        )
    };
    let judged = on_threads(&family, judge);
    let kinds = count(judged.iter().map(|(kind, _)| *kind));
    none_against(
        judged
            .into_iter()
            .filter_map(|(_, against)| against)
            .collect(),
    );
    assert!(kinds["refused, and never holds"] > 200, "{kinds:?}");
    assert!(kinds["accepted, and holds"] > 200, "{kinds:?}");
}

/// A statement of a body, and a body with a place for it before its end.
const STATEMENTS: [&str; 16] = [
    "out.push(v)",
    "push(out, v)",
    "out := push(out, v)",
    "t + v",
    "t == v",
    "t := v",
    "double(v)",
    "note(v)",
    "abs(note(v))",
    "double(note(v))",
    "few.map(a => note(a))",
    "few.map(a => double(a))",
    "if v > 1 then 1 else 2",
    "not (v > 1)",
    "v",
    "\"a text\"",
];
const BODIES: [&str; 9] = [
    "@\n    return [t, out]",
    "for a in [v, 7]:\n        @\n    return [t, out]",
    "if v > 1:\n        @\n    return [t, out]",
    "if v > 100:\n        t := 1\n    else:\n        @\n    return [t, out]",
    "var i = 0\n    while i < 2:\n        i := i + 1\n        @\n    return [t, out]",
    "for a in [v, 7]:\n        @",
    // The place is one that nothing reaches.
    "return [t, out]\n    @",
    "for a in [v, 7]:\n        continue\n        @\n    return [t, out]",
    "for a in [v, 7]:\n        if a > 1:\n            break\n            @\n    return [t, out]",
];

/// A statement that is refused gives way to `pass`, which does nothing, and
/// each result stays. One that loads and gives way changes some, a name, a
/// text and an assignment that nothing reads apart. What stands after a
/// `return`, a `break` or a `continue` is refused, whatever it is.
#[test]
fn a_statement_is_refused_exactly_when_its_results_stay_without_it() {
    let program = |body: &str, statement: &str| {
        format!(
            "fn double(v: int) -> int:\n    return v * 2\n\
             fn note(v: int) -> int:\n    emit Note(v: v)\n    return v\n\
             fn f(v: int) -> any:\n    var t = 0\n    var out = []\n    let few = [v]\n    {}\n\
             fn run(v: int):\n    let given = f(v)\n    emit Gives(f: given)\n\
             stream S = L\n    .process(run(v))\n",
            body.replace('@', statement)
        )
    };
    let events: Vec<Event> = (0..3)
        .map(|i| Event::new_at("L", at(i)).with_field("v", i * 4))
        .collect();
    let given = |vpl: &str| -> Vec<String> {
        let program = varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let all = outputs(vpl, &program, &events);
        let text = |event: &Event| format!("{} {:?}", event.event_type, event.data);
        all.iter().map(text).collect()
    };
    let mut refused = 0;
    for body in BODIES {
        let without = given(&program(body, "pass"));
        assert_eq!(without.len(), events.len(), "{body}");
        for statement in STATEMENTS {
            let vpl = program(body, statement);
            let parsed = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
            let errors: Vec<_> = validate(&vpl, &parsed)
                .diagnostics
                .into_iter()
                .filter(|d| d.severity == Severity::Error)
                .collect();
            let of_it = errors.iter().all(|d| d.code == Some("E019"));
            assert!(of_it && errors.len() < 2, "{vpl}\n{errors:?}");
            let same = given(&vpl) == without;
            let reached = !["return [t, out]\n", "continue", "break"]
                .iter()
                .any(|before| body.contains(before));
            let alone = reached
                && (matches!(statement, "v" | "\"a text\"")
                    || (statement.contains(":=") && !body.contains("return")));
            assert_eq!(!errors.is_empty(), same && !alone, "{vpl}\n{errors:?}");
            refused += errors.len();
        }
    }
    assert!(refused > 80, "{refused}");
}

/// A `for` that is refused runs no pass on any event. One over the time of an
/// event would run as many as it has milliseconds.
#[test]
fn a_for_that_is_refused_runs_no_pass() {
    let events = pairs();
    let (mut refused, mut passes) = (0, 0);
    for operand in OPERANDS.iter().filter(|operand| **operand != "timestamp") {
        let vpl = format!(
            "fn f(x: any) -> int:\n    var n = 0\n    for e in {}:\n        n := n + 1\n    \
             return n\nstream S = L\n    .emit(id: id, n: f(x))\n",
            operand.replace('$', "x")
        );
        let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let outputs = outputs(&vpl, &program, &events);
        assert_eq!(outputs.len(), events.len(), "{vpl}");
        let none = |event: &Event| matches!(event.get("n"), Some(Value::Int(0)));
        if said(&vpl, &program).no_pass {
            assert!(outputs.iter().all(none), "{vpl}");
            refused += 1;
        } else if !outputs.iter().all(none) {
            passes += 1;
        }
    }
    assert!(refused > 5 && passes > 5, "{refused} {passes}");
}

/// A call whose `emit` is refused, wherever it stands, gives no event of it,
/// and in a `.process()` it does.
#[test]
fn an_emit_is_given_by_a_process_alone() {
    let given = |stream: &str| {
        let vpl = format!(
            "fn note(v: any) -> int:\n    emit Note(v: v)\n    return 1\n\
             fn outer(v: any) -> int:\n    return note(v)\n{stream}\n"
        );
        let program = varpulis_parser::parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let says = |d: &varpulis_core::validate::Diagnostic| {
            d.code == Some("E019") && d.message.contains("the `emit` of `note`")
        };
        let refused = validate(&vpl, &program).diagnostics.iter().any(says);
        let outputs = outputs(&vpl, &program, &pairs());
        let notes = outputs.iter().filter(|event| &*event.event_type == "Note");
        (refused, notes.count())
    };
    for call in ["note(x)", "outer(x)"] {
        for stream in [
            "stream S = L\n    .emit(v: @)",
            "stream S = L\n    .select(v: @)",
            "stream S = L\n    .where(@ > 0)\n    .emit(v: 1)",
            "stream S = L\n    .print(@)",
            "stream S = L\n    .log(message: \"m\", data: @)",
            "stream S = L where @ > 0 as l\n    .emit(v: 1)",
            "stream S = L\n    .window(1)\n    .aggregate(v: sum(@))\n    .emit(v: v)",
            "stream S = L\n    .window(1)\n    .aggregate(x: last(id))\n    .having(@ > 0)\n    \
             .emit(v: 1)",
            "stream S = L as a -> L where @ > 0 as b\n    .within(1h)\n    .emit(v: 1)",
            "stream S = L as a -> L as b\n    .within(1h)\n    .where(@ > 0)\n    .emit(v: 1)",
            "stream S = L as a -> L as b\n    .not(L where @ > 0)\n    .within(1h)\n    .emit(v: 1)",
            "pattern P = L as a -> L where @ > 0 as b within 1h\nstream S = P\n    .emit(v: 1)",
            "stream S = merge(stream M = L.where(@ > 0), stream N = L.where(id > 9))\n    \
             .emit(v: 1)",
            "let y = @\nstream S = L\n    .emit(v: y)",
        ] {
            assert_eq!(given(&stream.replace('@', call)), (true, 0), "{stream}");
        }
        let process = format!("stream S = L\n    .process({call})");
        assert_eq!(given(&process), (false, pairs().len()), "{call}");
    }
}
