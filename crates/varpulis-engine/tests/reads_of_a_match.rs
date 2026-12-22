//! What an expression reads of the events of a match, those of the steps of a
//! sequence or of the sources of a join, is one value, wherever the expression
//! is written: in each operator of the match's own stream, in the body of a
//! function, in a lambda, and in every stream that gets the match as it is. A
//! name that the program binds, a parameter or a variable, comes before the
//! step of that name; a field of the event is a field, whatever its name.
//!
//! The events come with their time beside their fields, and have no field
//! `timestamp`: a read that finds the field and not the time fails here.

use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::DateTime;
use serde_json::{json, Value};
use varpulis_engine::{event_from_json, Emit, Event, LossCounters, Program};

fn event(ty: &str, second: i64) -> Event {
    let at = DateTime::from_timestamp(second, 0).expect("a time");
    Event::new_at(ty, at).with_field("k", "x")
}

/// The events of one match of [`MATCH`], then a `D` that a stream below reads.
fn events() -> Vec<Event> {
    let b = |second, v: i64, tag: &str| {
        let of_b = event("B", second);
        of_b.with_field("v", v).with_field("tag", tag)
    };
    vec![
        event("A", 1).with_field("v", 7i64).with_field("one", 1i64),
        b(2, 2, "s"),
        b(3, 4, "t"),
        b(5, 3, "s"),
        event("C", 6).with_field("v", 9i64),
        event("D", 7),
    ]
}

const MATCH: &str =
    "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    .partition_by(k)";

/// Each form that reads a step, and what it gives.
fn reads() -> Vec<(&'static str, Value)> {
    let whole = |second: i64, v: i64, tag: &str| json!({ "k": "x", "v": v, "tag": tag, "timestamp": second * 1000, "event_type": "B" });
    let (first, second, last) = (whole(2, 2, "s"), whole(3, 4, "t"), whole(5, 3, "s"));
    vec![
        // A step that takes one event.
        ("a.v", json!(7)),
        ("a.timestamp", json!(1000)),
        ("a.event_type", json!("A")),
        ("a.LEN", json!(1)),
        ("count(a)", json!(1)),
        ("first(a).v + last(a).v", json!(14)),
        ("last(a).timestamp", json!(1000)),
        ("a.tag is null", json!(true)),
        // The last event of a closure, and how many it took.
        ("b.v", json!(3)),
        ("b?.v", json!(3)),
        ("b.timestamp", json!(5000)),
        ("b.event_type", json!("B")),
        ("b.one is null", json!(true)),
        ("b.timestamp - a.timestamp", json!(4000)),
        ("b.LEN", json!(3)),
        ("count(b)", json!(3)),
        // The last step, whose event a `.where()` may judge before the match.
        ("c.v", json!(9)),
        ("c.LEN", json!(1)),
        ("c.v >= b.LEN", json!(true)),
        ("c.v > count(b)", json!(true)),
        ("c.timestamp - b.timestamp", json!(1000)),
        ("c.event_type", json!("C")),
        // One of its events.
        ("first(b)", first.clone()),
        ("last(b)", last.clone()),
        ("b[1]", second.clone()),
        ("first(b).v", json!(2)),
        ("first(b).timestamp", json!(2000)),
        ("first(b).event_type", json!("B")),
        ("last(b).tag", json!("s")),
        ("last(b).timestamp", json!(5000)),
        ("b[0].v", json!(2)),
        ("b[1].timestamp", json!(3000)),
        ("b[2].event_type", json!("B")),
        ("b[b.LEN - 1].v", json!(3)),
        ("b[-1].v", json!(3)),
        ("b[3] is null", json!(true)),
        ("b[0][\"timestamp\"]", json!(2000)),
        ("get(first(b), \"event\" + \"_type\")", json!("B")),
        ("len(first(b))", json!(5)),
        // All of them.
        ("collect(b)", json!([first, second, last])),
        ("collect(b.v)", json!([2, 4, 3])),
        ("collect(b.timestamp)", json!([2000, 3000, 5000])),
        ("collect(b.event_type)", json!(["B", "B", "B"])),
        ("collect(b).map(e => e.v)", json!([2, 4, 3])),
        (
            "collect(b).map(e => e.timestamp)",
            json!([2000, 3000, 5000]),
        ),
        ("collect(b).filter(e => e.v > 2).len()", json!(2)),
        // A parameter comes before the step of its name.
        ("collect(b).map(a => a.v)", json!([2, 4, 3])),
        ("collect(b).map(a => a.event_type)", json!(["B", "B", "B"])),
        (
            "collect(b).map(a => a.one is null)",
            json!([true, true, true]),
        ),
        ("[first(b), last(b)].map(b => b.v)", json!([2, 3])),
        // The aggregates over them.
        ("sum(b.v)", json!(9.0)),
        ("avg(b.v)", json!(3.0)),
        ("min(b.v)", json!(2.0)),
        ("max(b.v)", json!(4.0)),
        ("min(b.timestamp)", json!(2000.0)),
        ("max(b.timestamp) - min(b.timestamp)", json!(3000.0)),
        ("distinct_count(b.tag)", json!(2)),
        ("count_distinct(b.tag)", json!(2)),
        ("stddev(b.v)", json!(1.0)),
        ("median(b.v)", json!(3.0)),
        ("p50(b.v)", json!(3.0)),
        ("percentile(b.v, 0.5)", json!(3.0)),
        ("ema(b.v, 3)", json!(3.0)),
        ("median(b.timestamp)", json!(3000.0)),
        ("max(sum(b.v), 10.0)", json!(10.0)),
        ("sum(a.v)", json!(7.0)),
        // The fields of the match.
        ("b_v", json!(3)),
        ("a_timestamp", json!(1000)),
        ("b_event_type", json!("B")),
        ("match_count", json!(5)),
        ("k", json!("x")),
    ]
}

/// A name for each read of a program, and the read.
type Named<'a> = [(String, &'a str, &'a Value)];

/// `name: read` for each, the read written by `each`.
fn fields(reads: &Named<'_>, each: impl Fn(&str) -> String) -> String {
    let fields = reads
        .iter()
        .map(|(name, read, _)| format!("{name}: {}", each(read)));
    fields.collect::<Vec<_>>().join(", ")
}

/// The stream that reads `@` by windows, `window`, and gives the last value
/// each read has there.
fn aggregated(window: &str, reads: &Named<'_>) -> String {
    let last = fields(reads, |read| format!("last({read})"));
    let named = reads.iter().map(|(name, ..)| format!("{name}: {name}"));
    let named = named.collect::<Vec<_>>().join(", ");
    format!("stream S = @\n    .window({window})\n    .aggregate({last})\n    .emit({named})\n")
}

/// Whether each read gives what it is to give, as one condition.
fn holds(reads: &Named<'_>) -> String {
    let each = reads
        .iter()
        .map(|(_, read, value)| format!("({read}) == {value}"));
    each.collect::<Vec<_>>().join(" and ")
}

/// What a place gives: the value of each read, or whether they all hold.
enum Gives {
    Values,
    Holds,
}

/// A program that has the reads in one place, and gives them by its stream
/// `S`.
type Place = (&'static str, Gives, Writes);

/// What writes the program with the reads in a place.
type Writes = fn(&Named<'_>) -> String;

/// The operators that a stream may read a match with.
const OPERATORS: [Place; 8] = [
    ("an `.emit()`", Gives::Values, |reads| {
        format!(
            "stream S = @\n    .emit({})\n",
            fields(reads, str::to_string)
        )
    }),
    ("a `.select()`", Gives::Values, |reads| {
        let selected = fields(reads, str::to_string);
        format!("stream S = @\n    .select({selected})\n    .emit()\n")
    }),
    ("a `.where()`", Gives::Holds, |reads| {
        format!(
            "stream S = @\n    .where({})\n    .emit(holds: true)\n",
            holds(reads)
        )
    }),
    ("an `.aggregate()`", Gives::Values, |reads| {
        aggregated("1", reads)
    }),
    ("a window of time", Gives::Values, |reads| {
        aggregated("10s", reads)
    }),
    ("the body of a function", Gives::Values, |reads| {
        let mut functions = String::new();
        for (name, read, _) in reads {
            functions.push_str(&format!(
                "fn of_{name}() -> any:\n    let read = {read}\n    return read\n\n\
                 fn {name}() -> any:\n    return of_{name}()\n\n"
            ));
        }
        let called = reads.iter().map(|(name, ..)| format!("{name}: {name}()"));
        let called = called.collect::<Vec<_>>().join(", ");
        format!("{functions}stream S = @\n    .emit({called})\n")
    }),
    ("a lambda", Gives::Values, |reads| {
        let inside = fields(reads, |read| format!("[0].map(z => {read})[0]"));
        format!("stream S = @\n    .emit({inside})\n")
    }),
    ("a `.process()`", Gives::Values, |reads| {
        let named: Vec<&str> = reads.iter().map(|(name, ..)| &**name).collect();
        let parameters = named.join(": any, ");
        let emitted = named.iter().map(|name| format!("{name}: {name}"));
        let emitted = emitted.collect::<Vec<_>>().join(", ");
        let given: Vec<&str> = reads.iter().map(|(_, read, _)| *read).collect();
        format!(
            "fn show({parameters}: any):\n    emit Shown({emitted})\n\n\
             stream S = @\n    .process(show({}))\n",
            given.join(", ")
        )
    }),
];

/// What the operators of [`OPERATORS`] read the match from: its name, the
/// streams above, and the stream, `@` standing for the match.
type From = (&'static str, &'static str, &'static str);

const OF_A_SEQUENCE: [From; 11] = [
    ("its own stream", "", MATCH),
    (
        "its own stream, past operators that give it out and read it",
        "connector Out = console()\n\n",
        "@\n    .to(Out)\n    .alert(message: \"{a_timestamp}\")\n    \
         .where(c.timestamp > 0 and b_event_type == \"B\")",
    ),
    (
        "that of a named pattern",
        "pattern P = A as a -> all B as b -> C as c within 1m partition by k\n\n",
        "P\n    .longest()",
    ),
    ("a stream below", "stream M = @\n\n", "M"),
    (
        "one below a filter and an `.emit()` without a field",
        "stream M = @\n    .where(match_count > 0)\n    .emit()\n\nstream N = M\n\n",
        "N",
    ),
    ("a merge", "stream M = @\n\n", "merge(M, Other)"),
    (
        "the branch of a merge",
        "stream M = @\n\n",
        "merge(stream Big = M .where(match_count > 0), stream Rest = Other)",
    ),
    (
        "a merge of streams that pass it on",
        "stream M = @\n\nstream N = M\n    .where(b.v > 0)\n\n",
        "merge(N, Other)",
    ),
    // A join gives the match of a source by the names it has.
    (
        "a join that takes it",
        "stream M = @\n\n",
        "join(M, D)\n    .on(M.k == D.k)\n    .window(1m)",
    ),
    (
        "a stream below a join that takes it",
        "stream M = @\n\nstream J = join(D, M)\n    .on(M.k == D.k)\n    .window(1m)\n\n",
        "J",
    ),
    (
        "a join of a join that takes it",
        "stream M = @\n\nstream J = join(M, D)\n    .on(M.k == D.k)\n    .window(1m)\n\n",
        "join(J, D)\n    .on(J.k == D.k)\n    .window(1m)",
    ),
];

/// A join of two sources, one of them a stream that has two names.
const JOIN: &str = "join(Order, Payments)\n    .on(Order.k == Payments.k)\n    .window(1m)";
const PAYMENTS: &str = "stream Payments = Payment\n    .where(v > 0)\n\n";

fn events_of_a_join() -> Vec<Event> {
    vec![
        event("Order", 1)
            .with_field("v", 7i64)
            .with_field("one", 1i64)
            .with_field("LEN", 40i64),
        event("Payment", 3)
            .with_field("v", 9i64)
            .with_field("tag", "t"),
        event("D", 7),
    ]
}

/// Each form that reads a source, and what it gives.
fn reads_of_a_join() -> Vec<(&'static str, Value)> {
    vec![
        ("Order.v", json!(7)),
        ("Order?.v", json!(7)),
        ("Order.timestamp", json!(1000)),
        ("Order.event_type", json!("Order")),
        ("Order.LEN", json!(40)),
        ("Order.tag is null", json!(true)),
        // Both names of the source.
        ("Payments.v", json!(9)),
        ("Payment.v", json!(9)),
        ("Payments.tag + Payment.tag", json!("tt")),
        ("Payments.timestamp", json!(3000)),
        ("Payment.timestamp", json!(3000)),
        ("Payments.event_type", json!("Payments")),
        ("Payment.event_type", json!("Payments")),
        ("Payment.LEN is null", json!(true)),
        ("Payment.timestamp - Order.timestamp", json!(2000)),
        (
            "[Order.v, Payment.v].map(v => v + Order.v)",
            json!([14, 16]),
        ),
        // A parameter comes before the source of its name.
        ("[{ \"v\": 70 }].map(Order => Order.v)[0]", json!(70)),
        (
            "[{ \"v\": 70 }].map(Order => Order.one is null)[0]",
            json!(true),
        ),
        (
            "[{ \"v\": 70 }].map(Order => Order.timestamp is null)[0]",
            json!(true),
        ),
        // The bare names, of the first source that has them.
        ("v", json!(7)),
        ("tag", json!("t")),
        ("k", json!("x")),
    ]
}

const OF_A_JOIN: [From; 8] = [
    ("its own stream", "", JOIN),
    (
        "its own stream, past operators that give it out and read it",
        "connector Out = console()\n\n",
        "@\n    .to(Out)\n    .alert(message: \"{Order.v}\")\n    \
         .where(Payment.timestamp > 0 and v == 7)",
    ),
    ("a stream below", "stream M = @\n\n", "M"),
    (
        "one below a filter and an `.emit()` without a field",
        "stream M = @\n    .where(Order.v > 0)\n    .emit()\n\nstream N = M\n\n",
        "N",
    ),
    ("a merge", "stream M = @\n\n", "merge(M, Other)"),
    (
        "the branch of a merge",
        "stream M = @\n\n",
        "merge(stream Big = M .where(Payment.v > 0), stream Rest = Other)",
    ),
    (
        "a join of the join",
        "stream M = @\n\n",
        "join(M, D)\n    .on(M.k == D.k)\n    .window(1m)",
    ),
    (
        "a stream below a join of the join",
        "stream M = @\n\nstream J = join(D, M)\n    .on(M.k == D.k)\n    .window(1m)\n\n",
        "J",
    ),
];

/// A match and what is read of it, where.
struct Matched {
    /// The streams it reads.
    above: &'static str,
    text: &'static str,
    events: Vec<Event>,
    reads: Vec<(&'static str, Value)>,
    from: &'static [From],
}

/// The match of a sequence, and that of a join.
fn matches() -> [Matched; 2] {
    [
        Matched {
            above: "",
            text: MATCH,
            events: events(),
            reads: reads(),
            from: &OF_A_SEQUENCE,
        },
        Matched {
            above: PAYMENTS,
            text: JOIN,
            events: events_of_a_join(),
            reads: reads_of_a_join(),
            from: &OF_A_JOIN,
        },
    ]
}

/// The conditions that are read of a match, `M`, with no operator between.
const CONDITIONS: [(&str, Writes); 2] = [
    ("the condition of a merge's branch", |reads| {
        format!(
            "stream S = merge(stream Big = M .where({}), stream Rest = Other)\n    \
             .emit(holds: true)\n",
            holds(reads)
        )
    }),
    ("the condition of a step", |reads| {
        // It is written without a list, a map or a lambda.
        let mut fit = reads.to_vec();
        fit.retain(|(_, read, value)| {
            !read.contains("=>") && !matches!(value, Value::Array(_) | Value::Object(_))
        });
        let condition = if fit.is_empty() {
            "true".to_string()
        } else {
            holds(&fit)
        };
        format!(
            "stream S = M where {condition} as m -> D as d\n    .within(1m)\n    \
             .emit(holds: true)\n"
        )
    }),
];

/// A place, whether it gives the values, and the program it makes of the
/// reads.
type Written = (String, Gives, Box<dyn Fn(&Named<'_>) -> String + Sync>);

/// Every place where the match is read.
fn places(matched: &Matched) -> Vec<Written> {
    let Matched { above, text, .. } = *matched;
    let mut places: Vec<Written> = Vec::new();
    for &(from, between, stream) in matched.from {
        // A join gives each match on its own: nothing gathers them there.
        let of_a_join = stream.replace('@', text).contains("join(");
        for (operator, gives, program) in OPERATORS {
            if of_a_join && program(&[]).contains(".window(") {
                continue;
            }
            let above = format!("{above}{between}").replace('@', text);
            places.push((
                format!("{operator} of {from}"),
                gives,
                Box::new(move |reads| {
                    let program = program(reads).replace('@', stream);
                    format!("{above}{}", program.replace('@', text))
                }),
            ));
        }
    }
    for (condition, program) in CONDITIONS {
        let above = format!("{above}stream M = {text}\n\n");
        let program = move |reads: &Named<'_>| format!("{above}{}", program(reads));
        places.push((condition.to_string(), Gives::Holds, Box::new(program)));
    }
    places
}

/// The results of the stream `S` among `emits`, but those a `.to()` gives:
/// their fields alone.
fn of_s(emits: &[Emit]) -> Vec<Value> {
    let fields = |emit: &Emit| {
        let mut output = emit.to_json();
        let fields = output.as_object_mut().expect("an object");
        fields.remove("event_type");
        fields.remove("timestamp");
        output
    };
    let of_s = emits
        .iter()
        .filter(|emit| emit.stream == "S" && emit.sink.is_none());
    of_s.map(fields).collect()
}

/// What `vpl` gives by its stream `S`, on `events` then at their end. The
/// same comes, from a snapshot of any moment, on the events after it.
fn given(vpl: &str, events: &[Event], restored: bool) -> Vec<Value> {
    let compile = || Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut program = compile();
    let mut given = Vec::new();
    let mut moments = Vec::new();
    for (n, event) in events.iter().enumerate() {
        if restored {
            moments.push((n, given.len(), program.snapshot().expect("a snapshot")));
        }
        given.extend(of_s(&program.feed(event.clone()).expect("an event")));
    }
    if restored {
        let end = (events.len(), given.len(), program.snapshot());
        moments.push((end.0, end.1, end.2.expect("a snapshot")));
    }
    given.extend(of_s(&program.end_of_input().expect("the end")));
    let mut losses = program.losses();
    // An event without a usable time is counted, and read as the others.
    losses.times_unreadable = 0;
    assert_eq!(losses, LossCounters::default(), "{given:?}\n{vpl}");
    for (n, before, snapshot) in moments {
        let mut program = compile();
        program.restore(&snapshot).expect("a restore");
        let mut rest = Vec::new();
        for event in &events[n..] {
            rest.extend(of_s(&program.feed(event.clone()).expect("an event")));
        }
        rest.extend(of_s(&program.end_of_input().expect("the end")));
        assert_eq!(rest, given[before..], "restored before event {n}:\n{vpl}");
    }
    given
}

/// Run `each` on every one of `programs`, on threads.
fn on_threads<T: Sync>(programs: &[T], each: impl Fn(&T) + Sync) {
    let next = AtomicUsize::new(0);
    let work = || {
        while let Some(program) = programs.get(next.fetch_add(1, Ordering::Relaxed)) {
            each(program);
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(work);
        }
    });
}

/// The reads of `matched`, each with a name; `alone`, each in a program of
/// its own.
fn check(matched: &Matched, alone: bool) {
    let named: Vec<(String, &str, &Value)> = matched
        .reads
        .iter()
        .enumerate()
        .map(|(i, (read, value))| (format!("x{i}"), *read, value))
        .collect();
    let each = if alone { 1 } else { named.len() };
    let mut programs = Vec::new();
    for (place, gives, program) in places(matched) {
        for reads in named.chunks(each) {
            let expected = match gives {
                Gives::Values => {
                    let fields = reads
                        .iter()
                        .map(|(name, _, value)| (name.clone(), (*value).clone()));
                    Value::Object(fields.collect())
                }
                Gives::Holds => json!({ "holds": true }),
            };
            programs.push((place.clone(), program(reads), expected));
        }
    }
    on_threads(&programs, |(place, vpl, expected)| {
        let given = given(vpl, &matched.events, !alone);
        assert_eq!(given, std::slice::from_ref(expected), "in {place}:\n{vpl}");
    });
}

/// Every read in each place, all of them in one program.
#[test]
fn a_read_of_a_match_gives_one_value_wherever_it_is_written() {
    for matched in matches() {
        check(&matched, false);
    }
}

/// The same with each read alone: what the program reads beside it changes
/// nothing.
#[test]
fn a_read_of_a_match_gives_one_value_with_no_other_beside_it() {
    for matched in matches() {
        check(&matched, true);
    }
}

/// [`given`] is `expected`, in the program that never stopped and in one
/// restored at each moment.
fn check_given(vpl: &str, events: &[Event], expected: &[Value]) {
    assert_eq!(given(vpl, events, true), expected, "{vpl}");
}

/// A parameter or a variable named as a step: what its value has is read of
/// it, and what it does not have has no value.
#[test]
fn a_name_that_the_program_binds_comes_before_the_step_of_that_name() {
    let object = [
        ("b.v", json!(70)),
        ("b[\"v\"]", json!(70)),
        ("b.tag is null", json!(true)),
        ("b.LEN is null", json!(true)),
        ("b.timestamp is null", json!(true)),
        ("b.event_type is null", json!(true)),
        ("b[0] is null", json!(true)),
        ("len(b)", json!(1)),
    ];
    let list = [
        ("b[0]", json!(10)),
        ("b.v is null", json!(true)),
        ("len(b)", json!(2)),
        ("sum(b)", json!(30.0)),
        ("count(b)", json!(2)),
        ("first(b)", json!(10)),
        ("last(b)", json!(20)),
        ("b.map(b => b + 1)", json!([11, 21])),
    ];
    let number = [
        ("b + 1", json!(9)),
        ("b.v is null", json!(true)),
        ("b.timestamp is null", json!(true)),
        ("b[0] is null", json!(true)),
    ];
    let mut programs = Vec::new();
    for (value, reads) in [
        ("{ \"v\": 70 }", &object[..]),
        ("[10, 20]", &list[..]),
        ("8", &number[..]),
    ] {
        for (read, gives) in reads {
            for (above, x) in [
                (
                    format!("fn of(b: any) -> any:\n    return {read}\n\n"),
                    format!("of({value})"),
                ),
                (
                    format!("fn of() -> any:\n    let b = {value}\n    return {read}\n\n"),
                    "of()".to_string(),
                ),
                (String::new(), format!("[{value}].map(b => {read})[0]")),
            ] {
                let own = format!("{above}stream S = {MATCH}\n    .emit(x: {x})\n");
                let below =
                    format!("{above}stream M = {MATCH}\n\nstream S = M\n    .emit(x: {x})\n");
                programs.extend([(own, gives), (below, gives)]);
            }
        }
    }
    on_threads(&programs, |(vpl, gives)| {
        check_given(vpl, &events(), &[json!({ "x": gives })]);
    });
}

/// A step that took no event has how many it took, 0, and nothing else: the
/// lists of its events are empty.
#[test]
fn a_step_that_took_nothing_has_a_count_and_no_value() {
    let pattern = "pattern P = A as a -> (B as b or C as c) within 1m partition by k\n\n";
    let reads = [
        ("count(b)", json!(0)),
        ("b.LEN", json!(0)),
        ("collect(b)", json!([])),
        ("collect(b.v)", json!([])),
        ("b.v is null", json!(true)),
        ("b.timestamp is null", json!(true)),
        ("b.event_type is null", json!(true)),
        ("first(b) is null", json!(true)),
        ("last(b).v is null", json!(true)),
        ("b[0] is null", json!(true)),
        ("sum(b.v) is null", json!(true)),
        ("median(b.v) is null", json!(true)),
        ("count(c) + c.LEN", json!(2)),
        ("c.v", json!(9)),
    ];
    let events = [event("A", 1), event("C", 2).with_field("v", 9i64)];
    for (read, gives) in reads {
        let own = format!("{pattern}stream S = P\n    .emit(x: {read})\n");
        let below = format!("{pattern}stream M = P\n\nstream S = M\n    .emit(x: {read})\n");
        for vpl in [own, below] {
            check_given(&vpl, &events, &[json!({ "x": gives })]);
        }
    }
}

/// The side of an outer join that has no event has its key, `null`, and no
/// other value: on the match, below it, and in a join of the join.
#[test]
fn a_side_without_an_event_has_its_key_and_no_value() {
    let reads = [
        ("Payment.k", json!(null)),
        ("Payments.k is null", json!(true)),
        ("Payment.v is null", json!(true)),
        ("Payments.timestamp is null", json!(true)),
        ("Payment.event_type is null", json!(true)),
        ("coalesce(Payment.timestamp, Order.timestamp)", json!(1000)),
        ("Order.k", json!("x")),
        // The match has a field `v` of the order's, and its own time.
        ("v", json!(7)),
    ];
    let events = [
        event("Order", 1).with_field("v", 7i64),
        // It is no payment, and has what a payment would.
        event("D", 2)
            .with_field("v", 8i64)
            .with_field("Payment.v", 9i64),
    ];
    for (read, gives) in reads {
        let join = format!("left_{JOIN}");
        let of_the_join = "join(M, D)\n    .on(M.k == D.k)\n    .window(1m)";
        for vpl in [
            format!("{PAYMENTS}stream S = {join}\n    .emit(x: {read})\n"),
            format!("{PAYMENTS}stream M = {join}\n\nstream S = M\n    .emit(x: {read})\n"),
            format!(
                "{PAYMENTS}stream M = {join}\n\nstream S = {of_the_join}\n    .emit(x: {read})\n"
            ),
        ] {
            check_given(&vpl, &events, &[json!({ "x": gives })]);
        }
    }
}

/// A stream that reads the matches of another under an alias reads through
/// it what it reads without, in its operators and in the functions they call,
/// when a step of the match has that alias too.
#[test]
fn a_match_is_read_through_the_alias_of_its_source() {
    let anywhere = [
        ("@.a.v", json!(7)),
        ("@.b.v", json!(3)),
        ("@.b?.v", json!(3)),
        ("@.b.one is null", json!(true)),
        ("@.b.LEN", json!(3)),
        ("@.b.timestamp - @.a.timestamp", json!(4000)),
        ("@.b.event_type", json!("B")),
        ("sum(@.b.v)", json!(9.0)),
        ("max(@.b.v)", json!(4.0)),
        ("@.b_v", json!(3)),
        ("@.k", json!("x")),
        ("@.timestamp", json!(6000)),
        ("@.event_type", json!("M")),
        // A step alone, whose name may be that of the alias.
        ("count(b)", json!(3)),
        ("first(b).v + last(b).v", json!(5)),
        ("b[1].timestamp", json!(3000)),
        ("len(collect(b))", json!(3)),
    ];
    // `check` takes a step alone by its own name in an operator.
    let in_a_function = [
        ("count(@.b)", json!(3)),
        ("first(@.b).v", json!(2)),
        ("@.b[1].v", json!(4)),
        ("collect(@.b).map(@ => @.v)", json!([2, 4, 3])),
    ];
    let mut programs = Vec::new();
    for alias in ["m", "b"] {
        let of = |above: &str, ops: &str| {
            format!("stream M = {MATCH}\n\n{above}stream S = M as {alias}\n{ops}")
        };
        for (read, gives) in &anywhere {
            let read = read.replace('@', alias);
            programs.extend([
                (of("", &format!("    .emit(x: {read})\n")), gives),
                (
                    of(
                        "",
                        &format!(
                            "    .where(({read}) == {gives})\n    .select(y: {read})\n    \
                             .emit(x: y)\n"
                        ),
                    ),
                    gives,
                ),
                (
                    of(
                        "",
                        &format!(
                            "    .window(1)\n    .aggregate(y: last({read}))\n    .emit(x: y)\n"
                        ),
                    ),
                    gives,
                ),
            ]);
        }
        for (read, gives) in anywhere.iter().chain(&in_a_function) {
            let body = format!(
                "fn f() -> any:\n    return {}\n\n",
                read.replace('@', alias)
            );
            programs.push((of(&body, "    .emit(x: f())\n"), gives));
        }
    }
    on_threads(&programs, |(vpl, gives)| {
        check_given(vpl, &events(), &[json!({ "x": gives })]);
    });
}

/// A match that a step took is read as any event: its fields under the
/// step's name, and as a value, the fields it goes out with, its time and its
/// type.
#[test]
fn a_match_that_a_step_took_is_an_event() {
    let matches = format!("stream M = {MATCH}\n\n");
    let mut whole = given(
        &format!("{matches}stream S = M\n    .emit()\n"),
        &events(),
        false,
    );
    let mut whole = whole.remove(0);
    whole["timestamp"] = json!(6000);
    whole["event_type"] = json!("M");
    for (read, gives) in [
        ("first(m)", whole.clone()),
        ("m[0]", whole.clone()),
        ("collect(m)", json!([whole])),
        ("m.b_v", json!(3)),
        ("m.b_timestamp", json!(5000)),
        ("m.match_count", json!(5)),
        ("m.timestamp", json!(6000)),
        ("m.event_type", json!("M")),
        ("sum(m.b_v)", json!(3.0)),
        ("m_b_v", json!(3)),
    ] {
        let of_m = "M as m -> D as d\n    .within(1m)";
        let own = format!("{matches}stream S = {of_m}\n    .emit(x: {read})\n");
        let below = format!("{matches}stream N = {of_m}\n\nstream S = N\n    .emit(x: {read})\n");
        for vpl in [own, below] {
            check_given(&vpl, &events(), &[json!({ "x": gives })]);
        }
    }
}

/// No name of a field stands for anything else: an event of the outside
/// keeps each of its fields, beside a match in a merge, and any of them is
/// the key of a pattern.
#[test]
fn a_field_is_a_field_whatever_its_name() {
    for name in [
        "_count_b",
        "_first_b",
        "_last_b",
        "_events_b",
        "_agg_sum_b_v",
    ] {
        let with = |ty, second| event(ty, second).with_field(name, "z");
        let events = [
            with("A", 1),
            with("B", 2),
            with("B", 3),
            with("C", 4),
            with("D", 5),
        ];
        let pattern = format!(
            "A as a -> all B as b -> C as c\n    .within(1m)\n    .longest()\n    \
             .partition_by({name})"
        );
        let read = format!(".emit(x: {name}, n: count(b), of: b.{name}, last: last(b))");
        let last = json!({ "k": "x", name: "z", "timestamp": 3000, "event_type": "B" });
        let of_the_match = json!({ "x": "z", "n": 2, "of": "z", "last": last });
        check_given(
            &format!("stream S = {pattern}\n    {read}\n"),
            &events,
            std::slice::from_ref(&of_the_match),
        );
        check_given(
            &format!("stream M = {pattern}\n\nstream S = M\n    {read}\n"),
            &events,
            std::slice::from_ref(&of_the_match),
        );
        check_given(
            &format!(
                "stream M = {pattern}\n    .where(count(b) > 5)\n\n\
                 stream S = merge(M, D)\n    .where(match_count is null or count(b) > 5)\n    \
                 .emit()\n"
            ),
            &events,
            &[json!({ "k": "x", name: "z" })],
        );
    }
}

/// The time of a step's event is one, whatever the event holds under
/// `timestamp`; and an event without a usable time has none.
#[test]
fn the_time_of_a_step_is_that_of_its_event() {
    let events: Vec<Event> = [
        (
            "A",
            r#"{"@timestamp": "1970-01-01T00:00:01Z", "timestamp": 5}"#,
        ),
        ("B", r#"{"timestamp": 2000, "v": 1}"#),
        ("A", r#"{"timestamp": "1970-01-01T00:00:03Z"}"#),
        ("B", r#"{"timestamp": 4000, "v": 2}"#),
        ("A", r#"{"timestamp": "never"}"#),
        ("B", r#"{"timestamp": 6000, "v": 4}"#),
    ]
    .iter()
    .map(|(ty, payload)| event_from_json(ty, payload.as_bytes()).expect("an event"))
    .collect();
    let pattern = "A as a -> B as b\n    .within(1m)\n";
    let times = [json!(1000), json!(3000), json!("none")];
    for (read, gives) in [
        ("a_timestamp", &times),
        ("a.timestamp", &times),
        ("first(a).timestamp", &times),
        ("a[0].timestamp", &times),
        ("get(last(a), \"timestamp\")", &times),
        // The field `@timestamp` of the first, the time and the type.
        ("len(first(a))", &[json!(3), json!(2), json!(1)]),
    ] {
        let vpl = format!("stream S = {pattern}    .emit(x: coalesce({read}, \"none\"))\n");
        let mut expected = gives.each_ref().map(|x| json!({ "x": x }));
        // The match says of its own time what that event's says.
        expected[2]["@time_unreadable"] = json!(true);
        check_given(&vpl, &events, &expected);
    }
    let vpl = format!(
        "stream S = {pattern}    .window(2)\n    \
         .aggregate(at: max(b.timestamp), v: sum(b.v))\n    .emit(at: at, v: v)\n"
    );
    check_given(&vpl, &events, &[json!({ "at": 4000.0, "v": 3.0 })]);
}

/// In the condition of a step, an object of the event it judges comes before
/// a later step of that name.
#[test]
fn a_condition_reads_its_event_before_a_step_after_it() {
    let declared = "event Login:\n    user: any\n    role: str\n\nevent Grant:\n    role: str\n\n";
    let steps = "Login where role == user.role as first -> Grant as user";
    let emit = ".emit(x: first.role, y: user.role)\n";
    let events: Vec<Event> = [
        (
            "Login",
            r#"{"timestamp": 1000, "user": {"role": "guest"}, "role": "admin"}"#,
        ),
        (
            "Login",
            r#"{"timestamp": 2000, "user": {"role": "admin"}, "role": "admin"}"#,
        ),
        ("Grant", r#"{"timestamp": 3000, "role": "root"}"#),
    ]
    .iter()
    .map(|(ty, payload)| event_from_json(ty, payload.as_bytes()).expect("an event"))
    .collect();
    for vpl in [
        format!("{declared}stream S = {steps}\n    .within(1m)\n    {emit}"),
        format!("{declared}pattern P = {steps} within 1m\n\nstream S = P\n    {emit}"),
    ] {
        check_given(&vpl, &events, &[json!({ "x": "admin", "y": "root" })]);
    }
}
