//! A name read alone: a field of the event at hand, when it has one, and else
//! the event that the name stands for, the one that a step took, that of a
//! source of a join, or the one a stream reads.
//!
//! The event is a map of its fields, with its time and its type: what
//! `last(o)` gives of a step `o`. An alias that took no event is null.

mod common;

use common::{check_refused, check_warned, results, said_of, Events};
use serde_json::{json, Value};
use varpulis_engine::Program;

const VALID: &str = "fn is_valid(o: any) -> bool:\n    return o.amount > 5 and o.event_type != \"\" \
                     and o.timestamp > 0\n\nfn amount_of(o: any) -> any:\n    return o.amount\n\n";
const TYPES: &str = "event Order:\n    id: int\n    amount: float\nevent Payment:\n    id: int\n    \
                     paid: float\nevent Refund:\n    id: int\n\n";
const FED: Events<'_> = &[
    ("Order", r#""id": 1, "amount": 7.0"#),
    ("Payment", r#""id": 1, "paid": 6.5"#),
    ("Refund", r#""id": 1"#),
];

/// The fields of an event given whole.
fn fields(of: &Value) -> Value {
    let mut of = of.clone();
    if let Some(of) = of.as_object_mut() {
        assert!(of.remove("timestamp").is_some_and(|at| at.is_i64()), "{of:?}");
        // The time as the events of these tests carry it.
        of.remove("@timestamp");
    }
    of
}

fn order() -> Value {
    json!({ "id": 1, "amount": 7.0, "event_type": "Order" })
}

fn payment() -> Value {
    json!({ "id": 1, "paid": 6.5, "event_type": "Payment" })
}

/// `x` of the only result of `program`, which loads without a warning.
fn x(program: &str, fed: Events<'_>) -> Value {
    let program = format!("{VALID}{TYPES}{program}");
    let warnings = Program::check_with_warnings(&program).unwrap_or_else(|e| panic!("{e}\n{program}"));
    assert!(warnings.is_empty(), "{warnings:?}\n{program}");
    let results = results(&program, fed);
    assert_eq!(results.len(), 1, "{results:?}\n{program}");
    results[0]["x"].clone()
}

/// Each form that reads an event by its name, `@`, and what it gives of the
/// order.
fn forms() -> Vec<(&'static str, Value)> {
    vec![
        ("is_valid(@)", json!(true)),
        ("amount_of(@)", json!(7.0)),
        ("@ is null", json!(false)),
        ("@ is not null", json!(true)),
        ("is_null(@)", json!(false)),
        ("@[\"amount\"]", json!(7.0)),
        ("get(@, \"amount\")", json!(7.0)),
        ("keys(@).filter(k => k == \"amount\").len()", json!(1)),
        ("len([@, @])", json!(2)),
        ("[@].map(e => e.id)", json!([1])),
        ("{ \"o\": @ }.o.id", json!(1)),
        ("if @ is null then 0 else @.id", json!(1)),
        ("@ == @", json!(true)),
    ]
}

const PAIR: &str = "Order as o -> Payment as p\n    .within(1m)";
const JOINED: &str = "join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)";

/// Every form in every place that reads the order by the name `name`.
#[test]
fn a_name_alone_is_the_event_wherever_it_is_written() {
    // The stream that reads it, those above, and the name.
    let from = [
        ("", PAIR, "o"),
        ("", "Order as o", "o"),
        ("", "Order", "Order"),
        ("", JOINED, "Order"),
        ("stream M = Order as o -> Payment as p\n    .within(1m)\n\n", "M", "o"),
        ("stream M = Order as o -> Payment as p\n    .within(1m)\n\n", "M as m", "m.o"),
        ("stream M = Order as o -> Payment as p\n    .within(1m)\n\n", "merge(M, Refund)\n    .where(id is null)", "o"),
        ("stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)\n\n", "J", "Order"),
        ("stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)\n\n", "J as m", "m.Order"),
    ];
    for (above, stream, name) in from {
        for (form, gives) in forms() {
            let read = form.replace('@', name);
            let shown = json!(gives);
            let mut places = vec![
                format!("{above}stream S = {stream}\n    .emit(x: {read})\n"),
                format!("{above}stream S = {stream}\n    .select(x: {read})\n    .emit(x: x)\n"),
            ];
            if !name.contains('.') {
                let body = format!("fn f() -> any:\n    let read = {read}\n    return read\n\n");
                places.push(format!("{body}{above}stream S = {stream}\n    .emit(x: f())\n"));
            }
            if gives == json!(true) {
                places.push(format!("{above}stream S = {stream}\n    .where({read})\n    .emit(x: true)\n"));
            }
            for place in places {
                assert_eq!(x(&place, FED), shown, "{place}");
            }
        }
        let whole = format!("{above}stream S = {stream}\n    .emit(x: {name})\n");
        assert_eq!(fields(&x(&whole, FED)), order(), "{whole}");
    }
}

/// In the condition of a later step, and of the step that judges the event.
#[test]
fn a_step_reads_whole_events_in_its_condition() {
    for (condition, holds) in [
        ("is_valid(o)", true),
        ("amount_of(o) > paid", true),
        ("o is not null", true),
        ("o is null", false),
        ("o[\"id\"] == id", true),
        // The event it judges, by its own alias and by its type.
        ("amount_of(p) is null", true),
        ("p[\"paid\"] > 6.0", true),
        ("amount_of(Payment) is null", true),
        ("o != p", true),
    ] {
        let program = format!(
            "{VALID}{TYPES}stream S = Order as o -> Payment where {condition} as p\n    .within(1m)\n    \
             .emit(x: p.paid)\n"
        );
        let expected = if holds { vec![json!({ "x": 6.5 })] } else { Vec::new() };
        assert_eq!(results(&program, FED), expected, "{program}");
    }
}

/// The alias that took no event is null, and the side of a join without one.
#[test]
fn a_name_without_an_event_is_null() {
    let either = "pattern Either = Order as o or Payment as p within 1m\n\nstream S = Either\n    \
                  .emit(x: if p is null then amount_of(o) else 0)\n";
    assert_eq!(x(either, &FED[..1]), json!(7.0));
    let unpaid = "stream S = left_join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                  .window(1m)\n    .where(Payment is null)\n    .emit(x: Order)\n";
    assert_eq!(fields(&x(unpaid, &FED[..1])), order());
    let paid = unpaid.replace("Payment is null", "Payment is not null").replace("x: Order", "x: Payment");
    assert_eq!(fields(&x(&paid, FED)), payment());
}

/// By the name of its own stream, or of the alias it is read by, a match gives
/// the event of a source, and the fields of it.
#[test]
fn a_match_gives_the_event_of_a_source() {
    let own = format!("stream J = {JOINED}\n    .emit(x: @)\n");
    let below = format!("stream J = {JOINED}\n\nstream S = J as m\n    .emit(x: @)\n");
    for (program, name) in [(&own, "J"), (&below, "m")] {
        let of = |read: &str| program.replace('@', &format!("{name}.{read}"));
        assert_eq!(fields(&x(&of("Order"), FED)), order(), "{program}");
        assert_eq!(x(&of("Order.amount"), FED), json!(7.0), "{program}");
        assert_eq!(x(&of("Payment is null"), FED), json!(false), "{program}");
    }
}

/// The text of an alert writes the event that it names.
#[test]
fn a_text_names_whole_events() {
    let program = "stream S = Order as o\n    .alert(message: \"paid {o}, {o.id} {Order}\")\n    \
                   .emit(x: o.id)\n";
    assert_eq!(x(program, FED), json!(1));
}

/// An aggregate takes the event of each match.
#[test]
fn an_aggregate_takes_whole_events() {
    let program = "stream S = Order as o\n    .window(1)\n    .aggregate(x: last(o), n: count())\n    \
                   .emit(x: x)\n";
    assert_eq!(fields(&x(program, FED)), order());
}

/// What a name that is both an alias and a field reads. On an event that
/// nothing declares, what is compared or given under its own name is the
/// field.
#[test]
fn a_field_of_the_event_at_hand_comes_first() {
    let logins: Events<'_> = &[
        ("Login", r#""user": "ann", "n": 1"#),
        ("Logout", r#""user": "ann", "n": 2"#),
    ];
    let paid: Events<'_> = &[("Order", r#""id": 7"#), ("Payment", r#""order": 7, "amount": 3"#)];
    for (program, fed, gives) in [
        // The key of the pattern.
        (
            "stream S = Login as user -> Logout as o\n    .within(1m)\n    .partition_by(user)\n    \
             .emit(x: user)\n",
            logins,
            json!("ann"),
        ),
        (
            "stream S = Order as order -> Payment where order == order.id as p\n    .within(1m)\n    \
             .emit(x: p.amount)\n",
            paid,
            json!(3),
        ),
        ("stream S = Login as user\n    .emit(user: user, x: n)\n", logins, json!(1)),
        // The action that has no user, after the login of one.
        (
            "stream S = Login as user -> Action where user is null as a\n    .within(1m)\n    \
             .emit(x: a.n)\n",
            &[("Login", r#""user": "ann""#), ("Action", r#""n": 5"#)],
            json!(5),
        ),
    ] {
        assert_eq!(results(program, fed)[0]["x"], gives, "{program}");
    }
    let own_name = "stream S = Login as user\n    .emit(user: user)\n";
    assert_eq!(results(own_name, &logins[..1]), vec![json!({ "user": "ann" })]);

    // Which of the two is read is to be said, where nothing declares it.
    let either = "stream S = Login as user -> Action where user is null as a\n    .within(1m)\n    \
                  .emit(x: a.n)\n";
    check_warned(either, "1:26", "W055", &["`last(user) is null`", "declare the type"]);
    let declared = format!("event Login:\n    user: str\nevent Action:\n    n: int\n{either}");
    let fed: Events<'_> = &[("Login", r#""user": "ann""#), ("Action", r#""n": 5"#)];
    assert_eq!(results(&declared, fed), Vec::<Value>::new());
    let tested = declared.replace("user is null", "user is not null");
    assert_eq!(results(&tested, fed), vec![json!({ "x": 5 })]);
}

/// The alias of a closure is several events, and is refused alone.
#[test]
fn a_closure_alone_is_no_event() {
    let program = format!(
        "{VALID}{TYPES}stream S = all Order as o -> Payment as p\n    .within(1m)\n    \
         .emit(x: amount_of(o))\n"
    );
    let hint = ["alone, it stands for all the events it took", "`last(o)` is the last of them, `collect(o)`"];
    let line = program.lines().count();
    check_refused(&program, &format!("{line}:5"), "E055", &hint);
    let last = program.replace("amount_of(o)", "amount_of(last(o))");
    assert_eq!(results(&last, FED), vec![json!({ "x": 7.0 })]);
}

/// An event is a map: it is computed with, and compared with a number, by no
/// operator, and is no condition.
#[test]
fn an_event_is_a_map() {
    for wrong in ["o > 5", "o + 1", "not o", "upper(o)"] {
        let program = format!("{TYPES}stream S = {PAIR}\n    .emit(x: {wrong})\n");
        println!("{wrong}: {}", said_of(&program));
        assert!(said_of(&program).contains("error["), "{program}");
    }
}
