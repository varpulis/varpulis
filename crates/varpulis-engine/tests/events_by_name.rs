//! A name read alone: a field of the event at hand, when it has one, and else
//! the event that the name stands for, the one that a step took, that of a
//! source of a join, or the one a stream reads.
//!
//! The event is a map of its fields, with its time and its type: what
//! `last(o)` gives of a step `o`. An alias that took no event is null.

mod common;

use std::collections::BTreeSet;

use common::{check_refused, check_warned, followed, refused, results, said_of, warnings, Events};
use serde_json::{json, Value};
use varpulis_engine::Program;

const VALID: &str =
    "fn is_valid(o: any) -> bool:\n    return o.amount > 5 and o.event_type != \"\" \
                     and o.timestamp > 0\n\nfn amount_of(o: any) -> any:\n    return o.amount\n\n";
const TYPES: &str =
    "event Order:\n    id: int\n    amount: float\nevent Payment:\n    id: int\n    \
                     paid: float\nevent Refund:\n    id: int\n\n";
const FED: Events<'_> = &[
    ("Order", r#""id": 1, "amount": 7.0"#),
    ("Payment", r#""id": 1, "paid": 6.5"#),
    ("Refund", r#""id": 1"#),
];

/// `of`, with no time in the events it holds.
fn fields(of: &Value) -> Value {
    match of {
        Value::Object(of) => {
            let of = of.iter().filter(|(key, _)| !key.contains("timestamp"));
            of.map(|(key, of)| (key.clone(), fields(of))).collect()
        }
        Value::Array(of) => of.iter().map(fields).collect(),
        of => of.clone(),
    }
}

fn order() -> Value {
    json!({ "id": 1, "amount": 7.0, "event_type": "Order" })
}

fn payment() -> Value {
    json!({ "id": 1, "paid": 6.5, "event_type": "Payment" })
}

/// What `program` gives, which loads without a warning.
fn all(program: &str, fed: Events<'_>) -> Vec<Value> {
    let program = format!("{VALID}{TYPES}{program}");
    let warnings =
        Program::check_with_warnings(&program).unwrap_or_else(|e| panic!("{e}\n{program}"));
    assert!(warnings.is_empty(), "{warnings:?}\n{program}");
    results(&program, fed)
}

/// `x` of the only result of `program`, which loads without a warning.
fn x(program: &str, fed: Events<'_>) -> Value {
    let results = all(program, fed);
    assert_eq!(results.len(), 1, "{results:?}\n{program}");
    results[0]["x"].clone()
}

/// Each form that reads an event by its name, `@`, and what it gives of the
/// order.
fn forms() -> Vec<(&'static str, Value)> {
    vec![
        ("@", order()),
        ("if true then @ else null", order()),
        ("[@, 1]", json!([order(), 1])),
        ("{ \"e\": @ }", json!({ "e": order() })),
        ("{ \"e\": @ }.e.id", json!(1)),
        ("[@].map(e => e.id)", json!([1])),
        ("is_valid(@)", json!(true)),
        ("amount_of(@)", json!(7.0)),
        ("coalesce(@, 0)", order()),
        ("type_of(@)", json!("map")),
        ("keys(@).filter(k => k == \"amount\").len()", json!(1)),
        ("contains(@, \"amount\")", json!(true)),
        // `id`, `amount`, `@timestamp`, `timestamp` and `event_type`.
        ("len(@)", json!(5)),
        ("@.len()", json!(5)),
        ("@.keys().contains(\"amount\")", json!(true)),
        ("@.get(\"amount\")", json!(7.0)),
        ("@[\"amount\"]", json!(7.0)),
        ("@[\"event_type\"]", json!("Order")),
        ("get(@, \"amount\")", json!(7.0)),
        ("get(@, to_string(\"amount\"))", json!(7.0)),
        ("@ is null", json!(false)),
        ("@ is not null", json!(true)),
        ("is_null(@)", json!(false)),
        ("if @ is null then 0 else 1", json!(1)),
        ("@ ?? 0", order()),
        ("null ?? @", order()),
        ("[1].map(n => @)", json!([order()])),
        ("[1].map(n => @).map(e => e.id)", json!([1])),
        ("[1].map(n => { let q = @\n        q.id + n })", json!([2])),
        ("amount_of(if true then @ else null)", json!(7.0)),
        ("coalesce(null, @)", order()),
        ("contains([@], @)", json!(true)),
        ("push([], @)", json!([order()])),
        ("set({}, \"e\", @)", json!({ "e": order() })),
        ("is_map(@)", json!(true)),
        ("values(@).len()", json!(5)),
        ("to_string(@).contains(\"amount\")", json!(true)),
    ]
}

const PAIR: &str = "Order as o -> Payment as p\n    .within(1m)";
const JOINED: &str = "join(Order, Payment)\n    .on(Order.id == Payment.id)\n    .window(1m)";

/// The streams above `S`, what it reads, and what names the order there.
fn sources() -> Vec<(String, String, &'static str)> {
    let pair = format!("stream M = {PAIR}\n");
    let of_two = format!(
        "{pair}{}",
        pair.replace('M', "N")
            .replace("Payment as p", "Refund as r")
    );
    let joined = format!("stream J = {JOINED}\n");
    let of_two_joins = format!(
        "{joined}{}",
        joined.replace('J', "K").replace("Payment", "Refund")
    );
    let big = "stream Big = Order\n    .where(amount > 5)\n".to_string();
    let pattern = "pattern P = Order as o -> Payment as p within 1m\n".to_string();
    let later = "-> Refund as r\n    .within(1m)";
    let with_a_match = "join(M, Refund)\n    .on(M.o_id == Refund.id)\n    .window(1m)";
    let none = String::new;
    vec![
        (none(), PAIR.to_string(), "o"),
        (none(), "Order as o".to_string(), "o"),
        (none(), "Order as o".to_string(), "Order"),
        (none(), "Order".to_string(), "Order"),
        (none(), JOINED.to_string(), "Order"),
        (
            none(),
            format!("left_{JOINED}\n    .where(Payment is not null)"),
            "Order",
        ),
        (
            none(),
            "merge(Order, Payment)\n    .where(Order is not null)".to_string(),
            "Order",
        ),
        (pattern, "P".to_string(), "o"),
        (
            big,
            "Big as o -> Payment as p\n    .within(1m)".to_string(),
            "o",
        ),
        (pair.clone(), "M".to_string(), "o"),
        (pair.clone(), "M".to_string(), "M.o"),
        (pair.clone(), "M as m".to_string(), "m.o"),
        (pair.clone(), format!("M as m {later}"), "m.o"),
        (pair, with_a_match.to_string(), "o"),
        (
            of_two,
            "merge(M, N)\n    .where(p is not null)".to_string(),
            "o",
        ),
        (
            of_two_joins,
            "merge(J, K)\n    .where(paid is not null)".to_string(),
            "Order",
        ),
        (joined.clone(), "J".to_string(), "Order"),
        (joined.clone(), "J".to_string(), "J.Order"),
        (joined.clone(), "J as m".to_string(), "m.Order"),
        (joined, format!("J as m {later}"), "m.Order"),
    ]
}

/// Every form in every place that reads the order by its name, for each source,
/// but the body of a function
/// ([`the_body_of_a_function_reads_fields_of_the_event_it_is_called_for`]).
#[test]
fn a_name_alone_is_the_event_wherever_it_is_written() {
    for (above, source, name) in sources() {
        let forms: Vec<_> = forms()
            .into_iter()
            .map(|(form, gives)| (form.replace('@', name), gives))
            .collect();
        let each = |form: &dyn Fn(usize, &str) -> String| {
            let given = forms.iter().enumerate();
            given
                .map(|(n, (read, _))| form(n, read))
                .collect::<Vec<_>>()
        };
        let read = each(&|n, read| format!("x{n}: {read}")).join(", ");
        let again = each(&|n, _| format!("x{n}: x{n}")).join(", ");
        let holds: Vec<_> = forms
            .iter()
            .filter(|(_, gives)| *gives == json!(true))
            .collect();
        let holds = holds
            .iter()
            .map(|(read, _)| read.as_str())
            .collect::<Vec<_>>()
            .join(" and ");
        let mut places = vec![
            format!("{above}stream S = {source}\n    .emit({read})\n"),
            format!("{above}stream S = {source}\n    .select({read})\n    .emit({again})\n"),
            format!("{above}stream S = {source}\n    .where({holds})\n    .emit({read})\n"),
        ];
        // The operators of a join take each match as it comes.
        if !source.contains("join(") {
            let last = each(&|n, read| format!("x{n}: last({read})"));
            // `last(o)` is the event of the step.
            let last = last
                .into_iter()
                .filter(|last| !last.ends_with(&format!("last({name})")));
            let last = last.collect::<Vec<_>>().join(", ");
            places.push(format!(
                "{above}stream S = {source}\n    .window(1)\n    .aggregate({last}, x0: count())\n    \
                 .emit({again})\n"
            ));
        }
        for place in places {
            let given = all(&place, FED);
            assert_eq!(given.len(), 1, "{given:?}\n{place}");
            for (n, (read, gives)) in forms.iter().enumerate() {
                if n > 0 || !place.contains(".aggregate(") {
                    assert_eq!(
                        fields(&given[0][format!("x{n}")]),
                        *gives,
                        "{read}\n{place}"
                    );
                }
            }
        }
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
        // The event it judges, by its type.
        ("amount_of(Payment) is null", true),
        ("Payment[\"paid\"] > 6.0", true),
        ("o != Payment", true),
    ] {
        let program = format!(
            "{VALID}{TYPES}stream S = Order as o -> Payment where {condition} as p\n    .within(1m)\n    \
             .emit(x: p.paid)\n"
        );
        let expected = if holds {
            vec![json!({ "x": 6.5 })]
        } else {
            Vec::new()
        };
        assert_eq!(results(&program, FED), expected, "{program}");
    }
}

/// The alias of a step is bound once the step has taken its event: the condition
/// that judges it reads it by its type, in the `where` of the step and in a
/// `.where()` before the arrow.
#[test]
fn a_step_does_not_read_its_own_alias() {
    for condition in [
        "amount_of(@) is null",
        "@[\"paid\"] > 6.0",
        "@ is not null",
        "len(@) > 1",
        "@ != o",
    ] {
        let programs = |name: &str| {
            let condition = condition.replace('@', name);
            let after = "-> Refund as r\n    .within(1m)\n    .emit(x: p.id)\n";
            [
                format!("stream S = Order as o -> Payment where {condition} as p {after}"),
                format!("stream S = Order as o -> Payment as p\n    .where({condition}) {after}"),
            ]
        };
        for (program, code) in programs("p").iter().zip(["E055", "E022"]) {
            let error = refused(&format!("{VALID}{TYPES}{program}"));
            let its_own = format!("error[{code}]");
            assert!(error.contains(&its_own), "{program}\n{error}");
            assert!(error.contains("`Payment`, its type, "), "{error}");
        }
        for program in programs("Payment") {
            assert_eq!(x(&program, FED), json!(1), "{program}");
        }
    }
    // Where nothing declares the event, a test reads a field of that name.
    let open = format!(
        "{VALID}stream S = Order as o -> Payment where p is null as p\n    .within(1m)\n    \
         .emit(x: p.id)\n"
    );
    let says = "`Payment`, its type, the event judged, once an `event` declares it";
    check_warned(&open, "7:23", "W055", &[says]);
    // Compared, the alias is a field that the type does not declare: of the step
    // itself, and of a later one.
    for (condition, says) in [
        (
            "p == 5",
            "for the event, `id` is a field of it, and `Payment`",
        ),
        (
            "r == 5",
            "for the event, a step reads the aliases of the steps before it",
        ),
    ] {
        let program = format!(
            "{TYPES}stream S = Order as o -> Payment where {condition} as p -> Refund as r\n    \
             .within(1m)\n    .emit(x: p.id)\n"
        );
        check_warned(&program, "10:23", "W034", &["declare `", says]);
    }
    assert_eq!(results(&open, FED), [json!({ "x": 1 })]);
}

/// After a pattern, a condition on a step by its name alone is read by that step, as
/// one on a field of it is: it says which event the run takes. Where it filters the
/// match, `check` says so, and what to write for the step to read it (W039).
#[test]
fn a_condition_on_a_step_alone_is_read_by_the_step() {
    let fed: Events<'_> = &[
        FED[0],
        ("Payment", r#""id": 1"#),
        ("Payment", r#""id": 2, "paid": 6.5"#),
    ];
    let given = |program: &str| {
        let program = format!("{VALID}{TYPES}{program}\n    .emit(x: p.id)\n");
        (results(&program, fed), warnings(&program).join("\n"))
    };
    let second = vec![json!({ "x": 2 })];
    let inline = format!("stream S = {PAIR}");
    let named = |steps: &str| format!("pattern P = {steps} within 1m\nstream S = P");
    for condition in [
        "p.id > 1",
        "p[\"id\"] > 1",
        "len(p) > 4",
        "keys(p).contains(\"paid\")",
        "is_valid(o) and [p].map(e => e.id > 1)[0]",
        "if p is null then false else p.id > o.id",
    ] {
        for pattern in [&*inline, &named("Order as o -> Payment as p")] {
            let program = format!("{pattern}\n    .where({condition})");
            let picks = (second.clone(), String::new());
            assert_eq!(given(&program), picks, "{program}");
        }
    }
    let on = |pattern: &str, condition: &str| format!("{pattern}\n    .where({condition})");
    let above = format!("stream M = {PAIR}");
    let judged = format!("{}\nstream S = M", on(&above, "len(p) > 4"));
    for (filters, hint, picks) in [
        (
            on(&inline, "len(last(p)) > 4"),
            "read a field of it, `p.x`, or the event, `p`",
            on(&inline, "len(p) > 4"),
        ),
        (
            on(&format!("{above}\nstream S = M"), "len(p) > 4"),
            "write it in `M`, after its last step: `.where(len(p) > 4)`",
            judged.clone(),
        ),
        (
            on(&format!("{above}\nstream S = M as m"), "len(m.p) > 4"),
            "write it in `M`, after its last step: `.where(len(p) > 4)`",
            judged,
        ),
        (
            on(&named("Order as o and Payment as p"), "len(p) > 4"),
            "write it in that step, `Payment where len(Payment) > 4 as p`, in the pattern",
            named("Order as o and Payment where len(Payment) > 4 as p"),
        ),
    ] {
        let (results, said) = given(&filters);
        assert_eq!(results, Vec::<Value>::new(), "{filters}");
        assert_eq!(said.matches("warning[").count(), 1, "{filters}\n{said}");
        assert!(
            said.contains("[W039]") && said.contains(hint),
            "{filters}\n{said}"
        );
        assert_eq!(given(&picks), (second.clone(), String::new()), "{picks}");
    }
}

/// So is a condition on an event of the match that a step took, whatever the name of
/// that event is in the pattern that reads the match. In an `and` it filters the match,
/// and `check` says what to write in the `where` of the step, by the name it has there.
#[test]
fn a_condition_on_an_event_of_a_match_is_read_by_the_step_that_took_it() {
    let fed: Events<'_> = &[
        ("Login", "\"k\": 9"),
        ("Order", r#""id": 1, "amount": 1.0"#),
        ("Payment", r#""id": 1, "paid": 1.0"#),
        ("Order", r#""id": 9, "amount": 7.0"#),
        ("Payment", r#""id": 9, "paid": 6.5"#),
    ];
    for (matches, order) in [(PAIR, "o"), (JOINED, "Order")] {
        let given = |program: &str| {
            let program = format!(
                "{VALID}{TYPES}event Login:\n    k: int\n\nstream M = {matches}\n\
                 {program}\n    .emit(x: m.{order}.id)\n"
            );
            (results(&program, fed), warnings(&program).join("\n"))
        };
        let second = (vec![json!({ "x": 9 })], String::new());
        for first in ["l", order] {
            for condition in [
                format!("m.{order}.id == {first}.k"),
                format!("m.{order}[\"id\"] > 1"),
                format!("is_valid(m.{order})"),
                format!("[m.{order}].map(e => e.id > 1)[0]"),
            ] {
                let program = format!(
                    "stream S = Login as {first} -> M as m\n    .within(1h)\n    .where({condition})"
                );
                assert_eq!(given(&program), second, "{program}");
            }
        }
        for condition in ["@.id > 1", "is_valid(@)"] {
            let after = condition.replace('@', &format!("m.{order}"));
            let filters = format!(
                "pattern P = Login as l and M as m within 1h\nstream S = P\n    .where({after})"
            );
            let (results, said) = given(&filters);
            assert_eq!(results, Vec::<Value>::new(), "{filters}");
            let step = format!("M where {} as m", condition.replace('@', order));
            let hint = format!("write it in that step, `{step}`, in the pattern");
            assert!(
                said.contains("[W039]") && said.contains(&hint),
                "{filters}\n{said}"
            );
            let picks = format!("pattern P = Login as l and {step} within 1h\nstream S = P");
            assert_eq!(given(&picks), second, "{picks}");
        }
    }
}

/// A field that holds an event is compared with one that a step took, by the step
/// after it and by the one beside it in an `and`, which takes no event that has
/// another there.
#[test]
fn a_field_is_compared_with_a_whole_event() {
    let of = |n: i64, id: i64| {
        format!(
            r#""n": {n}, "of": {{"@timestamp": "2026-12-22T10:00:00Z", "id": {id}, "amount": 7.0,
            "timestamp": 1797933600000, "event_type": "Order"}}"#
        )
    };
    let (other, same) = (of(1, 2), of(2, 1));
    let fed: Events<'_> = &[FED[0], ("Copy", &other), ("Copy", &same)];
    for steps in ["->", "and"] {
        for (is, n) in [("==", 2), ("!=", 1)] {
            let program = format!(
                "event Copy:\n    of: any\n    n: int\n\n\
                 stream Copies = Copy\n    .emit(of: of, n: n)\n\
                 pattern P = Order as o {steps} Copies where of {is} o as c within 1m\n\
                 stream S = P\n    .emit(x: c.n)\n"
            );
            assert_eq!(all(&program, fed), [json!({ "x": n })], "{program}");
        }
    }
}

/// The key of a `.partition_by()` is a field: the event read is none, by its alias
/// or by its type, and `o.zz` is the field `zz` of it, which its type is to
/// declare.
#[test]
fn a_key_is_a_field_that_the_type_declares() {
    let program = |key: &str| {
        format!(
            "{TYPES}stream S = Order as o\n    .partition_by({key})\n    .window(1)\n    \
             .aggregate(n: count())\n    .emit(x: n)\n"
        )
    };
    for (key, field) in [("o", "o"), ("Order", "Order"), ("o.zz", "zz"), ("zz", "zz")] {
        let says = format!("unknown field '{field}' in .partition_by()");
        let says = [&*says, "available fields: id, amount"];
        check_warned(&program(key), "11:5", "W035", &says);
    }
    for key in ["id", "o.id"] {
        assert_eq!(warnings(&program(key)), Vec::<String>::new());
        assert_eq!(results(&program(key), FED), [json!({ "x": 1 })], "{key}");
    }
}

/// One program for each place that the tables above do not write: what `check`
/// says of it, if anything, and each `x` that it gives, or `None` where it is
/// refused.
#[test]
fn an_event_by_its_name_in_one_place_each() {
    let steps = format!("{TYPES}stream S = {PAIR}\n");
    let joined = format!("{TYPES}stream J = {JOINED}\n");
    let below = "stream S = J as m -> Refund as r\n    .within(1m)\n";
    let on = |a: &str, b: &str| format!("\n    .on({a} == {b})\n    .window(1m)\n");
    let of_two = format!(
        "{TYPES}stream M = {PAIR}\nstream One = join(M, Refund){}stream Two = join(M, Payment){}\
         stream S = join(One, Two){}",
        on("M.o_id", "Refund.id"),
        on("M.o_id", "Payment.id"),
        on("One.o_id", "Two.o_id"),
    );
    let fields_of = |n: usize| (0..n).map(|n| format!("\"f{n}\": {n}")).collect::<Vec<_>>();
    let wide = format!("\"amount\": 7.0, {}", fields_of(300).join(", "));
    let order_again = r#""of": {"@timestamp": "2026-12-22T10:00:00Z", "id": 1, "amount": 7.0,
        "timestamp": 1797933600000, "event_type": "Order"}, "n": 2"#;
    for (title, program, fed, says, gives) in [
        (
            "a key that the engine keeps for itself has no value",
            format!("{TYPES}stream S = Order as o\n    .emit(x: o[\"@time_unreadable\"])\n"),
            FED,
            "",
            Some(vec![Value::Null]),
        ),
        (
            "a constant that has the name of a step is not read where the step is",
            format!("const o = 5\n{steps}    .emit(x: o)\n"),
            FED,
            "",
            Some(vec![order()]),
        ),
        (
            "beside constants, and by keys that they hold",
            format!(
                "const LIMITS = {{low: 5, of: [\"amount\", \"o\"]}}\nconst KEY = LIMITS.of[0]\n{TYPES}\
                 stream M = {PAIR}\nstream S = M as m\n    .where(is_valid(m.o) and m.o[KEY] > LIMITS.low)\n    \
                 .emit(x: [m.o, LIMITS.low, get(m.o, KEY), {{of: m.p, low: LIMITS.of[1]}}])\n"
            ),
            FED,
            "",
            Some(vec![
                json!([order(), 5, 7.0, { "of": payment(), "low": "o" }]),
            ]),
        ),
        (
            "compared after the last step, it says which event completes the run",
            "event Copy:\n    of: any\n    n: int\nevent Order:\n    id: int\n\
             stream S = Order as o -> Copy as c\n    .within(1m)\n    .where(c.of == o)\n    \
             .emit(x: c.n)\n"
                .to_string(),
            &[FED[0], ("Copy", r#""of": 5, "n": 1"#), ("Copy", order_again)],
            "",
            Some(vec![json!(2)]),
        ),
        (
            "a field by its key, twenty thousand times, of an event of three hundred",
            format!(
                "{TYPES}stream S = Order as o\n    \
                 .emit(x: (0..20000).map(i => o[\"amount\"]).len())\n"
            ),
            &[("Order", &wide)],
            "",
            Some(vec![json!(20000)]),
        ),
        (
            "the same by a key that a constant holds",
            format!(
                "const KEY = \"amount\"\n{TYPES}stream S = Order as o\n    \
                 .emit(x: (0..20000).map(i => o[KEY]).len())\n"
            ),
            &[("Order", &wide)],
            "",
            Some(vec![json!(20000)]),
        ),
        (
            "a field of an object of a step, in the topic of a stream that reads the match",
            "connector Out = kafka(brokers: [\"k:9092\"], topic: \"t\")\n\
             stream M = Left as o -> Right as p\n    .within(1m)\n\
             stream S = M as m\n    .to(Out, topic: m.o.geo.city + \".\" + m.p.geo.city)\n"
                .to_string(),
            &[
                ("Left", r#""geo": {"city": "paris"}"#),
                ("Right", r#""geo": {"city": "rome"}"#),
            ],
            "",
            Some(vec![Value::Null]),
        ),
        (
            "a step that took no event, before a match that has a step of its name",
            "stream M = Refund as p -> Undo as e\n    .within(1m)\n\
             pattern P = Order as o -> (Payment as p or Void as v) -> M where p is null as m within 1m\n\
             stream S = P\n    .emit(x: o.id)\n"
                .to_string(),
            &[
                FED[0],
                ("Void", r#""id": 1"#),
                FED[2],
                ("Undo", r#""id": 1"#),
            ],
            "alias 'p' is bound by only some alternatives",
            Some(vec![json!(1)]),
        ),
        (
            "the alias of a `NOT`, in the condition of the step after it",
            format!(
                "{TYPES}pattern P = Order as o -> NOT Refund as n -> Payment where is_valid(n) as p \
                 within 1m\nstream S = P\n    .emit(x: p.id)\n"
            ),
            FED,
            "`n` is the alias of a `NOT`, which takes no event",
            None,
        ),
        (
            "the type of the event that a step took, which nothing declares",
            "stream S = Open as o -> Shut as p\n    .within(1m)\n    .emit(x: amount_of(Open))\n"
                .to_string(),
            FED,
            "write `o` for its event, `o.x` for one of its fields",
            None,
        ),
        (
            "a step of a match that each of two joins has",
            format!("{of_two}    .emit(x: o)\n"),
            FED,
            "`o` has no value here",
            None,
        ),
        (
            "the same by the name of the match",
            format!("{of_two}    .emit(x: M.o)\n"),
            FED,
            "`M.o` has no value here",
            None,
        ),
        (
            "`LEN` of a source of the match that a step took",
            format!("{joined}{below}    .emit(x: m.Order.LEN)\n"),
            FED,
            "write m.`Order.LEN`",
            None,
        ),
        (
            "a field of that source in the text of an alert",
            format!("{joined}{below}    .alert(message: \"of {{m.Order.id}}\")\n    .emit(x: 1)\n"),
            FED,
            "write m.`Order.id`",
            None,
        ),
    ] {
        let program = format!("{VALID}{program}");
        let said = said_of(&program);
        assert_eq!(said.is_empty(), says.is_empty(), "{title}\n{said}");
        assert!(said.contains(says), "{title}\n{said}");
        assert_eq!(said.contains("error["), gives.is_none(), "{title}\n{said}");
        if let Some(gives) = gives {
            let given: Vec<_> = results(&program, fed)
                .iter()
                .map(|given| fields(&given["x"]))
                .collect();
            assert_eq!(given, gives, "{title}");
        }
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
    let paid = unpaid
        .replace("Payment is null", "Payment is not null")
        .replace("x: Order", "x: Payment");
    assert_eq!(fields(&x(&paid, FED)), payment());
}

/// A match gives the event of a source, and the fields of it, by the name of
/// its own stream, by the alias it is read by, and by that of a step that took
/// it. So does the match of a sequence for its steps.
#[test]
fn a_match_gives_the_event_of_a_source() {
    let below = "stream S = J as m\n    .emit(x: @)\n";
    let taken = "stream S = J as m -> Refund as r\n    .within(1m)\n    .emit(x: @)\n";
    let pair = PAIR
        .replace("as o", "as Order")
        .replace("as p", "as Payment");
    for made in [JOINED, &pair] {
        for (program, name) in [
            (format!("stream S = {made}\n    .emit(x: @)\n"), "S"),
            (format!("stream J = {made}\n{below}"), "m"),
            (format!("stream J = {made}\n{taken}"), "m"),
        ] {
            let of = |read: &str| x(&program.replace('@', &format!("{name}.{read}")), FED);
            assert_eq!(fields(&of("Order")), order(), "{program}");
            assert_eq!(of("Order.amount"), json!(7.0), "{program}");
            assert_eq!(of("Order[\"amount\"]"), json!(7.0), "{program}");
            assert_eq!(of("Payment is null"), json!(false), "{program}");
            let is_valid = program.replace('@', &format!("is_valid({name}.Order)"));
            assert_eq!(x(&is_valid, FED), json!(true), "{program}");
        }
    }
    // An event that it does not hold: a field, or a name of nothing.
    let zz = format!(
        "{TYPES}stream J = {JOINED}\n{}",
        taken.replace('@', "m.Order.zz")
    );
    assert!(said_of(&zz).contains("reference to undeclared field 'zz' on event 'Order'"));
}

/// An object that an event has under the name of a source is under the name of
/// its own source alone, `network.process`: `process` is the event of the source
/// `process`, by its second name and through a join of joins too. A field that is
/// no object comes first, and one that may be either is warned about.
#[test]
fn an_object_that_has_the_name_of_a_source_is_no_field_of_the_match() {
    let fed: Events<'_> = &[
        (
            "network",
            r#""host": "h1", "port": 443, "process": {"pid": 7}"#,
        ),
        ("login", r#""host": "h1", "user": "ann""#),
        ("process", r#""host": "h1", "name": "curl""#),
    ];
    let declared = |of: &str, streams: &str| {
        format!(
            "type Proc:\n    pid: int\ntype Object = {{str: any}}\nevent network:\n    host: str\n    \
             port: int\n    process: {of}\nevent process:\n    host: str\n    name: str\nevent login:\n    \
             host: str\n    user: str\n\n\
             fn name_of(e: any) -> any:\n    return e.name\n\n{streams}"
        )
    };
    let on = |sources: &str| {
        let (one, other) = sources.split_once(", ").unwrap();
        let on = format!(".on({one}.host == {other}.host)\n    .window(1h)");
        format!("left_join({sources})\n    {on}")
    };
    let direct = on("network, process");
    let both = format!("stream J = {direct}\n");
    let forms = "gone: process is null, all: process, name: name_of(process), is: [process]";
    let of_the_source = [
        (String::new(), direct.clone(), forms.to_string()),
        (
            "stream Named = process.where(name != \"\")\n".to_string(),
            on("network, Named"),
            forms.to_string(),
        ),
        (
            "stream Net = network\n    .select(host, port, process)\n".to_string(),
            on("Net, process"),
            forms.to_string(),
        ),
        (
            "stream Net = network as n\n    .emit(host: n.host, process: n.process)\n".to_string(),
            on("Net, process"),
            forms.to_string(),
        ),
        (both.clone(), "J".to_string(), forms.to_string()),
        (
            both,
            "J as m".to_string(),
            forms.replace("process", "m.process"),
        ),
        (
            format!("stream L = {}\n", on("login, process")),
            on("network, L"),
            forms.to_string(),
        ),
    ];
    for of in ["map", "map?", "{str: any}", "Proc", "Object"] {
        for (above, source, forms) in &of_the_source {
            let program = declared(
                of,
                &format!("{above}stream S = {source}\n    .emit({forms})\n"),
            );
            assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
            let given = results(&program, fed);
            let last = given.last().unwrap();
            let named = ["process", "Named"][usize::from(above.contains("Named"))];
            let whole = json!({ "host": "h1", "name": "curl", "event_type": named });
            let expected = json!({
                "gone": false, "all": whole, "name": "curl", "is": [whole]
            });
            assert_eq!(fields(last), expected, "{program}");
        }
    }
    let unmatched = "    .where(process is null)\n    .emit(port: network.port)\n";
    let unmatched = declared("map", &format!("stream S = {direct}\n{unmatched}"));
    assert_eq!(results(&unmatched, &fed[..2]), [json!({ "port": 443 })]);
    // In the body of a function it is a field, which the match does not have.
    let body = "fn f() -> any:\n    return process is null\n";
    let body = declared(
        "map",
        &format!("{body}stream S = {direct}\n    .emit(x: f())\n"),
    );
    let line = body
        .lines()
        .position(|line| line.ends_with("process is null"));
    let place = format!("{}:5", line.unwrap() + 1);
    let says = [
        "`process` is a field here, and not the event `process`",
        "`f(process)`",
    ];
    check_warned(&body, &place, "W055", &says);
    let mut given = results(&body, fed);
    given.dedup();
    assert_eq!(given, [json!({ "x": true })]);

    // What is no object is the field.
    let read = "    .emit(gone: process is null, all: process)\n";
    let fed: Events<'_> = &[
        ("network", r#""host": "h1", "process": 7"#),
        ("process", r#""host": "h1", "name": "curl""#),
    ];
    for of in ["int", "any"] {
        let program = declared(of, &format!("stream S = {direct}\n{read}"));
        let mut given = results(&program, fed);
        given.dedup();
        let row = json!({ "gone": false, "all": 7 });
        assert_eq!(given, [row], "{program}");
    }
    let silent = declared("int", &format!("stream S = {direct}\n{read}"));
    assert_eq!(warnings(&silent), Vec::<String>::new());
    for (read, says) in [
        ("process is null", "test its key: `process.host is null`"),
        ("process", "read one of its fields: `process.host`"),
        ("process > 5", "read one of its fields: `process.host`"),
    ] {
        let either = declared(
            "any",
            &format!("stream S = {direct}\n    .emit(x: {read})\n"),
        );
        let place = format!("{}:5", either.lines().count());
        let says = [
            "`process` reads the field `process` of the events, and not the source `process`",
            says,
            "an object `process` is read as `network.process`: declare the type of that field",
        ];
        check_warned(&either, &place, "W055", &says);
    }
}

/// The alias that a stream reads a match by is that match, also where a step of
/// it, or a source, has the name: as `o.x` is a field of the match, and `o.o.x`
/// one of the step.
#[test]
fn an_alias_of_a_match_is_the_match() {
    let closure = "all Order as o -> Payment as p\n    .within(1m)";
    for (reads, alias, fields) in [
        (PAIR, "o", ["o_amount", "p_paid"]),
        (closure, "o", ["o_amount", "p_paid"]),
        (JOINED, "Order", ["amount", "paid"]),
    ] {
        let program = |read: &str| {
            format!("stream M = {reads}\nstream S = M as {alias}\n    .emit(x: {read})\n")
        };
        for (field, gives) in fields.into_iter().zip([json!(7.0), json!(6.5)]) {
            for read in [
                format!("{alias}.{field}"),
                format!("{alias}[\"{field}\"]"),
                format!("[{alias}][0].{field}"),
                format!("[{alias}].map(e => e.{field})[0]"),
            ] {
                assert_eq!(x(&program(&read), FED), gives, "{read}");
            }
        }
        // The first is of the step, and no field of the match.
        if alias == "o" {
            let wrong = format!("{TYPES}{}", program("o[\"amount\"]"));
            let place = format!("{}:5", wrong.lines().count());
            let says = ["`o.amount` has no value here"];
            check_refused(&wrong, &place, "E055", &says);
            assert_eq!(x(&program("o.o.amount"), FED), json!(7.0));
        }
    }
}

/// Two of the matches that are joined have an event under one name: it is
/// neither, alone, and its fields are read by that name.
#[test]
fn a_name_of_two_events_is_none() {
    for sources in ["One, Two", "Two, One"] {
        let program = |read: &str| {
            format!(
                "{VALID}{TYPES}stream One = Order as o -> Payment as p\n    .within(1m)\n\
                 stream Two = Refund as o -> Payment as q\n    .within(1m)\n\
                 stream S = join({sources})\n    .on(One.p_id == Two.q_id)\n    .window(1m)\n    \
                 .emit(x: {read})\n"
            )
        };
        for read in ["amount_of(o)", "[o]", "o is null", "o[\"amount\"]"] {
            check_refused(&program(read), "23:5", "E055", &["`o` has no value here"]);
        }
        let fed: Events<'_> = &[FED[0], FED[2], FED[1]];
        assert_eq!(results(&program("o.amount"), fed), [json!({ "x": 7.0 })]);
    }
}

/// A step that takes no event, `NOT`, and one that has not taken its own yet
/// have none under their alias: it is refused, or the field that it was.
#[test]
fn an_alias_that_has_taken_nothing_is_no_event() {
    let refuses = |program: &str, line: &str, says: &str| {
        let program = format!("{VALID}{TYPES}{program}");
        let line = program.lines().position(|of| of.contains(line)).unwrap() + 1;
        let said = refused(&program);
        let of_the_line = said
            .lines()
            .filter(|said| said.starts_with(&format!("{line}:")) && said.contains("error[E055]"));
        assert!(
            of_the_line.into_iter().any(|said| said.contains(says)),
            "{program}\n{said}"
        );
    };
    let nothing = "takes no event: there is nothing to read";
    for read in ["amount_of(n)", "[n]", "n", "n is null"] {
        let program = format!(
            "pattern P = Order as o -> NOT Refund as n -> Payment as p within 1m\nstream S = P\n    \
             .emit(x: {read})\n"
        );
        refuses(&program, ".emit(", "`n` has no value here");
        assert!(
            refused(&format!("{TYPES}{VALID}{program}")).contains(nothing),
            "{program}"
        );
    }
    for read in [
        "amount_of(p) > 1",
        "o == p",
        "p is null",
        "p ?? 1 == 1",
        "p[\"id\"] == 1",
        "get(p, \"id\") == 1",
        "len(p) > 1",
    ] {
        let program = format!(
            "stream S = Order as o -> Refund where {read} as r -> Payment as p\n    .within(1m)\n    \
             .emit(x: 1)\n"
        );
        refuses(
            &program,
            "stream S",
            "`p` has no value here: it takes its event after",
        );
    }
    // The alias of a closure, in its own condition and in a later one.
    for read in [
        "b is null",
        "b ?? 1 == 1",
        "b[\"id\"] == 1",
        "amount_of(b) > 1",
    ] {
        let of_each = format!("Order as o -> all Payment where {read} as b -> Refund as r");
        let later = format!("Order as o -> all Payment as b -> Refund where {read} as r");
        for (steps, hint) in [
            (
                of_each,
                "`b.id` is a field of the last of them, and `Payment`, its type, the event judged",
            ),
            (later, "`b.id` is a field of the last of them"),
        ] {
            let program = format!("stream S = {steps}\n    .within(1m)\n    .emit(x: 1)\n");
            refuses(
                &program,
                "stream S",
                "`b` has no value here: alone, it stands for all",
            );
            assert!(
                refused(&format!("{TYPES}{VALID}{program}")).contains(hint),
                "{program}"
            );
        }
    }
}

/// What the hint of a refusal says to write gives what is meant.
#[test]
fn the_hint_for_an_event_gives_it() {
    let of_a_step = "stream S = Order as o -> Payment where amount_of(Order) > 5 as p\n    \
                     .within(1m)\n    .emit(x: 7.0)\n";
    let after = format!("stream S = {PAIR}\n    .emit(x: amount_of(Order))\n");
    for program in [of_a_step, &after] {
        let program = format!("{VALID}{TYPES}{program}");
        let says = "write `o` for its event, `o.id` for one of its fields";
        assert!(refused(&program).contains(says), "{program}");
        let program = program.replace("(Order)", "(o)");
        assert_eq!(results(&program, FED), [json!({ "x": 7.0 })], "{program}");
    }
    // A key is a field of the match, and a text writes one, or a name given.
    let by_a_key = format!(
        "{TYPES}stream M = {PAIR}\n\nstream S = M\n    .partition_by(o)\n    .window(1)\n    \
         .aggregate(x: count())\n    .emit(x: x)\n"
    );
    let program = followed(&by_a_key, ".partition_by(o)");
    assert_eq!(results(&program, FED), [json!({ "x": 1 })], "{program}");
    let text =
        format!("{TYPES}stream S = {PAIR}\n    .alert(message: \"of {{o}}\")\n    .emit(x: 1)\n");
    check_refused(
        &text,
        "12:5",
        "E055",
        &["`.select(o_event: o, ...)`, then `{o_event}`"],
    );
    let named = text
        .replace("    .alert(", "    .select(o_event: o)\n    .alert(")
        .replace("{o}", "{o_event}");
    for program in [followed(&text, "{o}"), named] {
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
    }
    // An event is there or it is not.
    let tested =
        |test: &str| format!("{TYPES}stream S = {PAIR}\n    .where({test})\n    .emit(x: 1)\n");
    check_refused(
        &tested("o"),
        "12:5",
        "E060",
        &["write a test of it: `o is not null`"],
    );
    check_refused(
        &tested("p.id > 0 and o"),
        "12:5",
        "E060",
        &["`o is not null`"],
    );
    check_warned(
        &tested("not o"),
        "12:5",
        "W060",
        &["write a test of it: `o is null`"],
    );
    let key = format!("{TYPES}stream M = {PAIR}\n\nstream S = M as m\n    .emit(x: m[\"o\"])\n");
    check_refused(&key, "14:5", "E055", &["write `m.o`"]);
    let program = followed(&key, "m[\"o\"]");
    assert_eq!(
        fields(&results(&program, FED)[0]["x"]),
        order(),
        "{program}"
    );
}

/// In the condition of a step, the type of the event that it judges is that
/// event: of a closure, whose alias is that of several, and of a step after
/// another of the same type.
#[test]
fn the_type_of_the_event_judged_is_that_event() {
    let fed: Events<'_> = &[
        ("Order", r#""id": 1, "amount": 7.0"#),
        ("Payment", r#""id": 2, "paid": 6.5"#),
        ("Payment", r#""id": 3, "paid": 1.0"#),
        ("Order", r#""id": 4, "amount": 2.0"#),
        ("Refund", r#""id": 5"#),
    ];
    let paid = "fn paid_of(p: any) -> any:\n    return p.paid\n\n";
    for (steps, read, gives) in [
        (
            "Order as o -> all Payment where paid_of(Payment) > 5 as b -> Refund as r",
            "count(b)",
            1,
        ),
        (
            "Order as o -> all Payment where Payment[\"paid\"] < 5 as b -> Refund as r",
            "b.id",
            3,
        ),
        (
            "Order as o -> Order where amount_of(Order) < 5 as b",
            "b.id",
            4,
        ),
        (
            "Order as o -> Order where Order[\"id\"] > 1 as b",
            "b.id",
            4,
        ),
    ] {
        let program = format!(
            "{paid}{VALID}{TYPES}stream S = {steps}\n    .within(1m)\n    .longest()\n    \
             .emit(x: {read})\n"
        );
        assert_eq!(results(&program, fed), [json!({ "x": gives })], "{program}");
    }
}

/// `.select(o)` gives what `.select(o: o)` does.
#[test]
fn a_name_by_its_place_in_a_select_is_the_event() {
    for (above, source, name) in sources() {
        if name.contains('.') {
            continue;
        }
        for item in [name.to_string(), format!("{name}: {name}")] {
            let program = format!(
                "{above}stream S = {source}\n    .select({item}, n: 1)\n    .emit(x: {name})\n"
            );
            assert_eq!(fields(&x(&program, FED)), order(), "{program}");
        }
    }
}

/// Every event has its time and its type, so that `timestamp` is the time of the
/// event read, also where it is the alias of one.
#[test]
fn a_field_that_every_event_has_is_no_alias() {
    let time = 1_797_933_600_000_i64;
    for (reads, after) in [
        ("Order as timestamp", 0),
        ("Order as timestamp -> Payment as p\n    .within(1m)", 1000),
    ] {
        for (read, gives) in [
            ("timestamp", json!(time + after)),
            ("timestamp ?? 0", json!(time + after)),
            ("[timestamp]", json!([time + after])),
            ("timestamp.id", json!(1)),
        ] {
            let program = format!("stream S = {reads}\n    .emit(x: {read})\n");
            assert_eq!(x(&program, FED), gives, "{program}");
        }
    }
}

/// An aggregate takes the event of each match.
#[test]
fn an_aggregate_takes_whole_events() {
    let program =
        "stream S = Order as o\n    .window(1)\n    .aggregate(x: last(o), n: count())\n    \
                   .emit(x: x)\n";
    assert_eq!(fields(&x(program, FED)), order());
    // Over matches, `m.o` is a value of each, and `o` the events of a step.
    for name in ["m.o", "M.o"] {
        let program = format!(
            "stream M = {PAIR}\nstream S = M as m\n    .window(1)\n    \
             .aggregate(x: last({name}), n: count({name}))\n    .emit(x: [x, n])\n"
        );
        assert_eq!(fields(&x(&program, FED)), json!([order(), 1]), "{program}");
    }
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
    let paid: Events<'_> = &[
        ("Order", r#""id": 7"#),
        ("Payment", r#""order": 7, "amount": 3"#),
    ];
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
    assert_eq!(
        results(own_name, &logins[..1]),
        vec![json!({ "user": "ann" })]
    );

    // Which of the two is read is to be said, where nothing declares it.
    let either =
        "stream S = Login as user -> Action where user is null as a\n    .within(1m)\n    \
                  .emit(x: a.n)\n";
    check_warned(
        either,
        "1:26",
        "W055",
        &["declare `event Action`", "`user.x is null`"],
    );
    let declared = format!("event Login:\n    user: str\nevent Action:\n    n: int\n{either}");
    let fed: Events<'_> = &[("Login", r#""user": "ann""#), ("Action", r#""n": 5"#)];
    assert_eq!(results(&declared, fed), Vec::<Value>::new());
    let tested = declared.replace("user is null", "user is not null");
    assert_eq!(results(&tested, fed), vec![json!({ "x": 5 })]);

    // Compared or computed with, it is the field, which the event may carry.
    let fed: Events<'_> = &[
        ("Login", r#""user": "ann""#),
        ("Action", r#""n": 5, "user": "ann""#),
    ];
    for compared in [
        "user == \"ann\"",
        "user in [\"ann\"]",
        "user + \"\" == \"ann\"",
    ] {
        let program = declared.replace("user is null", compared);
        assert_eq!(results(&program, fed), [json!({ "x": 5 })], "{program}");
        let says = &[
            "field 'user' on event 'Action'",
            "declare `user` in `event Action` to read that field",
            "the event `user` is read by its fields, `user.user`",
        ];
        check_warned(&program, "5:26", "W034", says);
    }
}

/// The key of a pattern is a field of the event of each step, so it is that field
/// in a condition too, where a step has its name. One that a stream gives to a
/// named pattern is not: another stream may read the pattern without it.
#[test]
fn the_key_of_a_pattern_is_a_field_in_its_conditions() {
    let fed: Events<'_> = &[
        ("Login", r#""id": 1, "user": "ann""#),
        ("Action", r#""of": 1, "n": 5, "user": "ann""#),
    ];
    let functions = "fn is_ann(user: any) -> any:\n    return user == \"ann\"\n\n\
                     fn id_of(event: any) -> any:\n    return event.id\n\n";
    for condition in [
        "is_ann(user)",
        "user is not null",
        "[user][0] == \"ann\"",
        "len(user) == 3",
        "user.id == of and is_ann(user)",
    ] {
        for program in [
            format!(
                "stream S = Login as user -> Action where {condition} as a\n    .within(1h)\n    \
                 .partition_by(user)\n    .emit(x: a.n)\n"
            ),
            format!(
                "stream S = Login as user -> Action as a\n    .where({condition})\n    .within(1h)\n    \
                 .partition_by(a.user)\n    .emit(x: a.n)\n"
            )
            .replace("== of", "== a.of"),
            format!(
                "pattern P = Login as user -> Action where {condition} as a within 1h partition by user\n\
                 stream S = P\n    .emit(x: a.n)\n"
            ),
        ] {
            let program = format!("{functions}{program}");
            assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
            assert_eq!(results(&program, fed), [json!({ "x": 5 })], "{program}");
        }
    }
    for by in ["", "\n    .partition_by(user)"] {
        let program = format!(
            "{functions}pattern P = Login as user -> Action where id_of(user) == of as a within 1h\n\
             stream S = P{by}\n    .emit(x: a.n)\n"
        );
        assert_eq!(results(&program, fed), [json!({ "x": 5 })], "{program}");
    }
}

/// The events of a type that nothing declares may have a field of any name: `o`
/// is that field, but where it is given to a function or under another name.
#[test]
fn an_event_that_nothing_declares_may_have_the_field() {
    let fed: Events<'_> = &[("Order", r#""id": 1, "amount": 7.0, "o": {"amount": 3.0}"#)];
    let field = json!({ "amount": 3.0 });
    let mut whole = order();
    whole["o"] = field.clone();
    for (read, gives) in [
        ("amount_of(o)", json!(7.0)),
        ("[o].map(e => e.id)", json!([1])),
        ("o", whole.clone()),
        ("o[\"amount\"]", json!(3.0)),
        ("get(o, \"amount\")", json!(3.0)),
        ("o is null", json!(false)),
        ("len(o)", json!(1)),
        ("o ?? 0", field.clone()),
        ("o == { \"amount\": 3.0 }", json!(true)),
    ] {
        let program = format!("{VALID}stream S = Order as o\n    .emit(x: {read})\n");
        assert_eq!(fields(&results(&program, fed)[0]["x"]), gives, "{program}");
    }
    let own = "stream S = Order as o\n    .emit(o: o)\n";
    assert_eq!(results(own, fed), [json!({ "o": field })]);
    let selected = "stream S = Order as o\n    .select(o)\n    .emit(o: o)\n";
    assert_eq!(results(selected, fed), [json!({ "o": field })]);
}

/// Where nothing declares the event read, a name alone that would be an event if
/// it were declared is a field: which of the two is read is said, wherever it is
/// written, and what to write for the event.
#[test]
fn a_field_for_want_of_a_declaration_is_said() {
    // The last line that has it: an operator, after the source.
    let place = |program: &str, form: &str| {
        let lines: Vec<_> = program.lines().collect();
        let at = lines.iter().rposition(|line| line.contains(form)).unwrap();
        format!("{}:", at + 1)
    };
    let declared = "event Order:\n    id: int\n    amount: float\nevent Payment:\n    id: int\n\n";
    let given = |name: &str, form: &str, body: &str| {
        let form = form.replace('@', name);
        let program = format!("{VALID}{}", body.replace('#', &form));
        let place = place(&program, &form);
        let said = warnings(&program).join("\n");
        assert_eq!(said.matches("warning[").count(), 1, "{said}\n{program}");
        let says = format!("`{name}` has no value here unless the event carries a field `{name}`");
        assert!(
            said.starts_with(&place) && said.contains("[W055]"),
            "{said}\n{program}"
        );
        assert!(said.contains(&says), "{said}\n{program}");
        // With what the hint says, nothing is left to say, and it is the event.
        let program = format!("{declared}{program}");
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
        said
    };
    let either = [
        "@ is null",
        "@ is not null",
        "is_null(@)",
        "@ ?? 1 == 1",
        "coalesce(@, 1) == 1",
        "@[\"id\"] == 1",
        "get(@, \"id\") == 1",
        "keys(@) == []",
        "len(@) > 1",
        "is_map(@)",
        "type_of(@) == \"map\"",
        "to_string(@) == \"\"",
        "push([], @) == []",
    ];
    let asked = ["is_valid(@)", "[@] == []", "@"];
    for form in either {
        for (name, read) in [("o", "Order as o"), ("Order", "Order")] {
            let field = match form {
                _ if form.contains("null") || form.contains("??") => {
                    format!("test one of its fields, `{name}.x is null`")
                }
                _ if form.contains("\"id\"") => format!("read its field `{name}.id`"),
                _ => format!("read one of its fields, `{name}.x`"),
            };
            for body in [
                format!("stream S = {read}\n    .where(#)\n    .emit(x: 1)\n"),
                format!("stream S = {read}\n    .emit(x: #)\n"),
            ] {
                let said = given(name, form, &body);
                let hint = format!("declare `event Order` for `{name}` to be the event, or ");
                assert!(said.contains(&hint) && said.contains(&field), "{said}");
            }
        }
        // In the condition of a step: the event that it judges is the one to
        // declare.
        let step =
            "stream S = Order as o -> Payment where # as p\n    .within(1m)\n    .emit(x: 1)\n";
        let said = given("o", form, step);
        assert!(
            said.contains("declare `event Payment` for `o` to be the event, or "),
            "{said}"
        );
        let said = given("Payment", form, step);
        assert!(
            said.contains("declare `event Payment` for `Payment` to be the event"),
            "{said}"
        );
    }
    for form in asked {
        // By the alias it is the event, and by the type a field.
        let body = "stream S = Order\n    .emit(x: #)\n";
        given("Order", form, body);
        let by_the_alias = body
            .replace("Order", "Order as o")
            .replace('#', &form.replace('@', "o"));
        let program = format!("{VALID}{by_the_alias}");
        assert_eq!(warnings(&program), Vec::<String>::new(), "{program}");
    }
    // Given under its own name, by its place, and in an aggregate.
    for body in [
        "stream S = Order as o\n    .emit(o: #)\n",
        "stream S = Order as o\n    .select(#)\n    .emit(x: 1)\n",
        "stream S = Order as o\n    .window(1)\n    .aggregate(x: last(#))\n    .emit(x: x)\n",
        "stream S = Order as o\n    .window(1)\n    .aggregate(x: count(#))\n    .emit(x: x)\n",
    ] {
        given("o", "@", body);
    }
    // The type of another step is no name of its event.
    let other = format!(
        "{VALID}stream S = Order as o -> Payment where is_valid(Order) as p\n    .within(1m)\n    \
         .emit(x: 1)\n"
    );
    check_warned(
        &other,
        "7:23",
        "W055",
        &["the type of the event of another step", "`o.x`"],
    );
    // What compares or computes takes a field, and a field that is known is it.
    for silent in [
        "stream S = Order as o\n    .where(o == 5)\n    .emit(x: o + 1, y: upper(o), z: o[0])\n",
        "stream S = Order\n    .where(Order == 5)\n    .emit(x: 1)\n",
        "stream S = Order as o -> Payment where o == id as p\n    .within(1m)\n    .emit(x: 1)\n",
        "stream T = Order\n    .emit(o: id)\n\nstream S = T as o\n    .emit(x: o is null)\n",
    ] {
        assert_eq!(warnings(silent), Vec::<String>::new(), "{silent}");
    }
}

/// The alias of a closure is several events, and is refused alone.
#[test]
fn a_closure_alone_is_no_event() {
    let program = format!(
        "{VALID}{TYPES}stream S = all Order as o -> Payment as p\n    .within(1m)\n    \
         .emit(x: amount_of(o))\n"
    );
    let hint = [
        "alone, it stands for all the events it took",
        "`last(o)` is the last of them, `collect(o)`",
    ];
    let line = program.lines().count();
    check_refused(&program, &format!("{line}:5"), "E055", &hint);
    let last = program.replace("amount_of(o)", "amount_of(last(o))");
    assert_eq!(results(&last, FED), vec![json!({ "x": 7.0 })]);
}

/// An event is a map: it is computed with, and compared with a number, by no
/// operator, and is no condition.
#[test]
fn an_event_is_a_map() {
    let says = "`o` is a map";
    for (wrong, code, says) in [
        ("o > 5", "E062", says),
        ("o > 5", "E062", "read one of its fields: `o.id > 5`"),
        ("o < p", "E062", "compare a field of each: `o.id < p.id`"),
        ("o + p", "E062", "compare a field of each: `o.id + p.id`"),
        ("o + 1", "E062", says),
        ("o == 5", "E062", says),
        ("-o", "E062", "`o` is a map"),
        ("upper(o)", "E055", "read one of its fields: `o.id`"),
        (
            "o[0:1]",
            "E055",
            "`collect(o)` is the list of the events `o` took",
        ),
    ] {
        let program = format!("{TYPES}stream S = {PAIR}\n    .emit(x: {wrong})\n");
        check_refused(&program, "12:5", code, &[says]);
    }
}

/// By the two names, `m.o.amount` is of the kind that `o.amount` is, and is
/// refused where that has no value: it is no list, and its time is a number.
/// `m.o` is the step `o`: `sum()` reads its events, and it has one at a place. The
/// match of a join has a field `Order` there.
#[test]
fn a_field_by_two_names_is_of_its_kind() {
    let steps = format!("stream M = {PAIR}\n");
    let joined = format!("stream M = {JOINED}\n");
    let refund = "M as m -> Refund as r\n    .within(1m)";
    for (above, reads, of) in [
        ("", PAIR, "S.o"),
        ("", JOINED, "S.Order"),
        (&*steps, "M as m", "M.o"),
        (&steps, refund, "m.o"),
        (&joined, refund, "m.Order"),
    ] {
        let program = |read: &str| {
            let read = read.replace('@', of);
            format!("{above}stream S = {reads}\n    .emit(x: {read})\n")
        };
        let of_a_join = of.ends_with("Order");
        for (wrong, code) in [
            ("count(@.amount)", "E053"),
            ("last(@.amount)", "E053"),
            ("@.amount.sum()", "E053"),
            ("@.timestamp + \"a\"", "E062"),
        ] {
            let wrong = format!("{TYPES}{}", program(wrong));
            let place = format!("{}:5", wrong.lines().count());
            check_refused(&wrong, &place, code, &["has no value"]);
        }
        for (right, gives) in [
            ("@.amount + 1", json!(8.0)),
            ("max(@.amount, 9.0)", json!(9.0)),
            ("sum(@.amount)", json!(7.0)),
            ("@[0].amount + @[-1].amount", json!(14.0)),
        ] {
            if !(of_a_join && right.contains('[')) {
                assert_eq!(x(&program(right), FED), gives, "{right} {of}");
            }
        }
    }
}

/// The event of a source is one, whose number `sum()` and the others give: its time, and
/// a field that holds a number, a time or a duration, declared or not. A field declared
/// with another type has none: it is refused by the two names.
#[test]
fn the_sum_of_a_source_is_the_number_of_its_event() {
    let types = "event Order:\n    id: int\n    amount: float?\n    at: timestamp\n    \
                 took: duration\n    to: str\nevent Payment:\n    id: int\nevent Refund:\n    \
                 id: int\n\n";
    let fed: Events<'_> = &[
        (
            "Order",
            r#""id": 1, "amount": 7.5, "at": 1797933601000, "took": 5000, "to": "a""#,
        ),
        ("Payment", r#""id": 1"#),
        ("Refund", r#""id": 1"#),
    ];
    let joined = format!("stream M = {JOINED}\n");
    let refund = "M as m -> Refund as r\n    .within(1m)";
    for (above, reads, of) in [
        ("", JOINED, "Order"),
        ("", JOINED, "S.Order"),
        (&*joined, "M as m", "m.Order"),
        (&joined, "M", "M.Order"),
        (&joined, refund, "m.Order"),
    ] {
        let program = |types: &str, read: &str| {
            format!("{types}{above}stream S = {reads}\n    .emit(x: {read})\n")
        };
        for types in ["", types] {
            for name in ["sum", "avg", "min", "max"] {
                for (field, gives) in [
                    ("id", json!(1.0)),
                    ("amount", json!(7.5)),
                    ("at", json!(1797933601000.0)),
                    ("took", json!(5000.0)),
                    ("timestamp", json!(1797933600000.0)),
                ] {
                    let program = program(types, &format!("{name}({of}.{field})"));
                    let said = Program::check_with_warnings(&program)
                        .unwrap_or_else(|e| panic!("{e}\n{program}"));
                    assert!(said.is_empty(), "{said:?}\n{program}");
                    let given = results(&program, fed);
                    let given: Vec<_> = given.iter().map(|result| &result["x"]).collect();
                    assert_eq!(given, [&gives], "{program}");
                }
            }
        }
        if of.contains('.') && reads != "M as m" {
            let wrong = program(types, &format!("sum({of}.to)"));
            let place = format!("{}:5", wrong.lines().count());
            check_refused(&wrong, &place, "E053", &["has no value", "declared `str`"]);
        }
    }
}

/// The body of a function reads the fields of the event that it is called for,
/// under a name alone too: a name of nothing gives the same, in every form. It is
/// said that the name is an event's, and on the match of a join, which holds no
/// field of the name, it is refused.
#[test]
fn the_body_of_a_function_reads_fields_of_the_event_it_is_called_for() {
    let forms: Vec<_> = forms().into_iter().map(|(form, _)| form).collect();
    for (above, source, name) in sources() {
        let program = |name: &str| {
            let mut program = format!("{VALID}{TYPES}");
            let mut calls = Vec::new();
            for (n, form) in forms.iter().enumerate() {
                let read = form.replace('@', name);
                program += &format!("fn f{n}() -> any:\n    let read = {read}\n    return read\n");
                calls.push(format!("x{n}: f{n}()"));
            }
            let emitted = calls.join(", ");
            format!("{program}{above}stream S = {source}\n    .emit({emitted})\n")
        };
        let read = program(name);
        let on_a_join = source.starts_with("join(")
            || source.starts_with("left_join(")
            || (above.contains("join(") && !source.contains("->"));
        let said = said_of(&read);
        let mut says = vec![format!(
            "warning[W055] `{name}` is a field here, and not the event `{name}`"
        )];
        // The match of a join holds no field of that name: a form is refused, or
        // is said to read one.
        if on_a_join {
            let field = name.rsplit('.').next().unwrap();
            says.push(format!("error[E055] `{name}"));
            says.push(format!(
                "warning[W055] `{name}` reads the field `{field}` of the events"
            ));
        }
        let is_said = |line: &str| says.iter().any(|says| line.starts_with(says));
        let places: BTreeSet<_> = said
            .lines()
            .filter_map(|line| line.split_once(": ").filter(|(_, line)| is_said(line)))
            .map(|(place, _)| place)
            .collect();
        assert_eq!(places.len(), forms.len(), "{read}\n{said}");
        if !on_a_join {
            let nothing = program(&name.replace("Order", "o").replace('o', "zz"));
            assert_eq!(results(&read, FED), results(&nothing, FED), "{read}");
        }
    }
}

/// In a body, `Order ?? 0` on the match of a join is the default: no match holds a
/// field `Order`, and it is said.
#[test]
fn a_default_in_a_body_is_that_of_a_field() {
    let above = format!("stream J = {JOINED}\n");
    for (above, reads) in [("", JOINED), (&*above, "J")] {
        let program = format!(
            "{TYPES}fn f() -> any:\n    return Order ?? 0\nfn g() -> any:\n    \
             return null ?? Order ?? 1\n\n{above}stream S = {reads}\n    .emit(x: f(), y: g())\n"
        );
        let said = warnings(&program).join("\n");
        let says = "warning[W055] `Order` reads the field `Order` of the events";
        assert_eq!(said.matches(says).count(), 2, "{program}\n{said}");
        assert_eq!(
            results(&program, FED),
            [json!({ "x": 0, "y": 1 })],
            "{program}"
        );
    }
}

/// What is said of a name alone in the body of a function, and what to write in
/// its place, which gives the value. `@` is the name there, and then the call.
#[test]
fn a_body_is_given_the_event_as_a_parameter() {
    let of = "fn f(e: any) -> any:\n    return e.id\n";
    let pattern = "pattern Q = Order as o -> Payment as p within 1m\n";
    let matches = format!("stream M = {PAIR}\n");
    let below = "M as m -> Refund as r\n    .within(1m)";
    let joined = format!("stream M = {JOINED}\n");
    let merged = "stream M = Payment as order -> Refund as r\n    .within(1m)\n\
                  stream Last = Order\n    .emit(order: id)\n";
    let not = "pattern Q = Order as o -> NOT Refund as n -> Payment as p within 1m\n";
    for (above, reads, name, give) in [
        ("", PAIR, "o", "`f(o)`"),
        (
            "",
            "all Order as o -> Payment as p\n    .within(1m)",
            "o",
            "`f(last(o))` or `f(collect(o))`",
        ),
        ("", "Order as o", "o", "`f(o)`"),
        ("", "Order", "Order", "`f(Order)`"),
        // The type of a step, by its alias.
        ("", PAIR, "Order", "`f(o)`"),
        (&*matches, "M as m", "m.o", "`f(m.o)`"),
        (&matches, below, "m.o", "`f(m.o)`"),
        (&joined, below, "m.Order", "`f(m.Order)`"),
        (pattern, "Q", "Q.o", "`f(o)`"),
        (merged, "merge(M, Last)", "order", "`f(order)`"),
        (
            not,
            "Q",
            "n",
            "`n` is the alias of a `NOT`, which takes no event",
        ),
    ] {
        let program = |f: &str, call: &str| {
            format!("{f}{TYPES}{above}stream S = {reads}\n    .emit(x: {call})\n")
        };
        let body = format!("fn f() -> any:\n    return {name}\n");
        let says = [
            &*format!(
                "`{name}` is a field here, and not the event `{name}`: the body of a function"
            ),
            give,
            "the function is called here",
        ];
        check_warned(&program(&body, "f()"), "2:5", "W055", &says);
        let given = give.split('`').nth(1).unwrap();
        // The name alone is the field there, one of the merged events has it.
        if given.starts_with("f(") && !above.contains("Last") {
            assert_eq!(
                x(&program(of, given).replace(TYPES, ""), FED),
                json!(1),
                "{name}"
            );
        }
    }
    // Of two parameters, the name is one more. An event that nothing declares may
    // carry the field.
    let open =
        "fn f(n: int) -> any:\n    return user\nstream S = Login as user\n    .emit(x: f(1))\n";
    let says = ["`f(..., user)`, or declare the field `user` in the `event` that carries it"];
    check_warned(open, "2:5", "W055", &says);
    let fed: Events<'_> = &[("Login", r#""id": 1, "user": "ann""#)];
    assert_eq!(results(open, fed), [json!({ "x": "ann" })]);
    // In the condition of a step, of the step before and of the event it judges.
    for (name, give) in [("o", "f(o)"), ("p", "f(Payment)")] {
        let program = |f: &str, condition: &str| {
            format!("{f}{TYPES}stream S = Order as o -> Payment where {condition} as p\n    .within(1m)\n    .emit(x: 1)\n")
        };
        let body = format!("fn f() -> any:\n    return {name}\n");
        let says = [&*format!(
            "give the function the event as a parameter: `{give}`"
        )];
        let read = program(&body, "f() is null");
        check_warned(&read, "2:5", "W055", &says);
        assert_eq!(results(&read, FED), [json!({ "x": 1 })]);
        let holds = format!("{give} == 1");
        assert_eq!(results(&program(of, &holds), FED), [json!({ "x": 1 })]);
    }
}

/// Once an operator has given other fields, the alias of the event that the
/// stream reads, and its type, are no event: the operator is to give it.
#[test]
fn an_event_is_given_by_the_operator_that_gives_other_fields() {
    let is_large = "fn is_large(o: any) -> bool:\n    return o.amount > 5\n";
    let selected = |reads: &str| format!("stream S = {reads}\n    .select(id: id@)\n");
    let counted =
        |reads: &str| format!("stream S = {reads}\n    .window(1)\n    .aggregate(n: count()@)\n");
    for (stream, name, given, says) in [
        (
            selected("Order as o"),
            "o",
            "o_event: o",
            "the `.select()` before gives `id` and",
        ),
        (
            selected("Order"),
            "Order",
            "order_event: Order",
            "the `.select()` before gives `id` and",
        ),
        (
            counted("Order as o"),
            "o",
            "o_event: last(o)",
            "the `.aggregate()` before gives `n` and",
        ),
    ] {
        let field = given.split(':').next().unwrap();
        for (read, gives) in [
            ("@", order()),
            ("[@]", json!([order()])),
            ("@ is null", json!(false)),
            ("is_large(@)", json!(true)),
            ("@[\"amount\"]", json!(7.0)),
        ] {
            let program = |stream: &str, name: &str| {
                let read = read.replace('@', name);
                format!("{is_large}{TYPES}{stream}    .emit(x: {read})\n")
            };
            let refused = program(&stream.replace('@', ""), name);
            let place = format!("{}:5", refused.lines().count());
            let write = format!("{given}`, and write `{field}`").replace("last(o)`", "last(o))`");
            check_refused(&refused, &place, "E055", &[says, &write]);
            let works = program(&stream.replace('@', &format!(", {given}")), field);
            assert_eq!(fields(&x(&works.replace(TYPES, ""), FED)), gives, "{works}");
        }
    }
    // What the operator gives is its fields, and an event in a stream below.
    let stream = selected("Order as o").replace('@', "");
    assert_eq!(x(&format!("{stream}    .emit(x: o.id)\n"), FED), json!(1));
    let below = stream.replace("stream S", "stream T");
    let below = format!("{below}stream S = T as t\n    .emit(x: t)\n");
    let whole = json!({ "id": 1, "event_type": "T" });
    assert_eq!(fields(&x(&below, FED)), whole);
}

/// `b["x"]` is `b.x`: a `.where()` after the last step is its condition, which an
/// event that fails leaves the run open, and a key of a trend makes a group of its
/// events.
#[test]
fn a_field_of_a_step_by_its_key_is_the_one_after_a_dot() {
    let types = "const KEY = \"x\"\nconst KEYS = {of: [KEY, \"g\"]}\n\n\
                 event A:\n    id: int\nevent B:\n    x: int\n\n";
    let fed: Events<'_> = &[("A", r#""id": 1"#), ("B", r#""x": 1"#), ("B", r#""x": 2"#)];
    for read in ["b.x", "b[\"x\"]", "b[KEY]", "b[KEYS.of[0]]"] {
        let program = format!(
            "{types}stream S = A as a -> B as b\n    .within(1h)\n    .where({read} == 2)\n    .emit(x: {read})\n"
        );
        assert_eq!(results(&program, fed), [json!({ "x": 2 })], "{program}");
    }
    let of = |g: &str, v: i64| ("T", format!(r#""g": "{g}", "v": {v}"#));
    let fed = [
        of("x", 10),
        of("y", 50),
        of("x", 12),
        of("y", 60),
        of("x", 14),
        of("y", 1),
        of("x", 1),
    ];
    let fed: Vec<_> = fed
        .iter()
        .map(|(ty, fields)| (*ty, fields.as_str()))
        .collect();
    for same in [
        "g == first.g",
        "g == first[\"g\"]",
        "first[\"g\"] == g",
        "g == first[KEY]",
    ] {
        let program = format!(
            "const KEY = \"g\"\n\nevent T:\n    g: str\n    v: int\n\nstream S = T as first -> all T where {same} and v > rising.v as rising\n    \
             .longest()\n    .within(1h)\n    .emit(g: first.g, start: first.v, peak: rising.v)\n"
        );
        let expected = [
            json!({ "g": "y", "start": 50, "peak": 60 }),
            json!({ "g": "x", "start": 10, "peak": 14 }),
        ];
        assert_eq!(results(&program, &fed), expected, "{program}");
    }
}

/// The event that a condition judges, by a key: the field of the event, also
/// where the key is the name of a constant, of a parameter or of a step.
#[test]
fn a_key_of_the_event_at_hand_is_no_other_name() {
    let fed: Events<'_> = &[("B", r#""x": 1"#), ("B", r#""x": 2, "a": 5"#)];
    let types = "const a = 7\n\nevent B:\n    x: int\n    a: int?\n\n";
    for (condition, x) in [
        ("b[\"a\"] == 5", 2),
        ("b[\"a\"] is null", 1),
        ("([1].map(x => x + b[\"x\"]).contains(3))", 2),
    ] {
        let program = format!("{types}stream S = B where {condition} as b\n    .emit(x: b.x)\n");
        assert_eq!(results(&program, fed), [json!({ "x": x })], "{program}");
    }
    let of_a_step = "event A:\n    id: int\nevent B:\n    x: int\n    a: int?\n\n\
                     stream S = A as a -> B where B[\"a\"] is null as b\n    .within(1h)\n    .emit(x: b.x)\n";
    let fed: Events<'_> = &[
        ("A", r#""id": 1"#),
        ("B", r#""x": 2, "a": 5"#),
        ("B", r#""x": 1"#),
    ];
    assert_eq!(results(of_a_step, fed), [json!({ "x": 1 })]);
}

/// One body that several events are read by: each reads its own field, or none.
#[test]
fn a_body_reads_the_field_of_each_event_it_is_called_for() {
    let program = "event Order:\n    id: int\n    o: str\nevent Payment:\n    id: int\n\n\
                   fn f() -> any:\n    return o\n\n\
                   stream T = Order\n    .emit(of: f())\n\
                   stream P = Order as o -> Payment as p\n    .within(1m)\n    .emit(of: f())\n\
                   stream S = merge(T, P)\n    .emit(x: of)\n";
    let fed: Events<'_> = &[
        ("Order", r#""id": 1, "o": "field""#),
        ("Payment", r#""id": 1"#),
    ];
    assert_eq!(results(program, fed), [json!({ "x": "field" }), json!({})]);
    let says = ["give the function the event as a parameter: `f(o)`", "14:5"];
    check_warned(program, "8:5", "W055", &says);
}

/// A name that a function or a loop around binds is the function's, above its
/// `let` in the loop too, where it has no value on the first pass, then the one
/// that the pass before gave. So are a parameter, a constant of the program and a
/// `var`. None is said to be an event.
#[test]
fn a_name_that_a_loop_binds_is_the_functions() {
    let last = "    for i in [1, 2, 3]:\n        let was = o\n        let o = i\n    return was\n";
    let first = "    for i in [1, 2]:\n        if o is null:\n            n := n + 1\n        \
                 let o = i\n    return n\n";
    let in_a_while = "    while n < 3:\n        n := n + 1\n        if o is null:\n            \
                      m := m + 1\n        let o = n\n    return m\n";
    let nested = "    for i in [1, 2]:\n        for j in [1, 2]:\n            if o is null:\n                \
                  n := n + 1\n        let o = i\n    return n\n";
    let of_a_for =
        "    var seen = []\n    for i in [1, 2]:\n        seen := push(seen, o)\n        \
                    for o in [1, 2]:\n            m := o\n    return seen\n";
    // The condition of a `while` is read again after its body.
    let tested =
        "    while o is null or o < 3:\n        n := n + 1\n        let o = n\n    return n\n";
    let kept = "    for i in [1, 2]:\n        let o = set(o ?? {}, \"k\", i)\n    return o\n";
    let field = "    for i in [1, 2]:\n        let was = o.id\n        let o = { \"id\": 5 }\n    \
                 return was\n";
    let match_ = "    var seen = []\n    for i in [1, 2]:\n        seen := push(seen, S.o is null)\n        \
                  let S = i\n    return seen\n";
    let parameter = "    return [1, 2].map(o => o + 1)\n";
    for (body, gives) in [
        (last, json!(2)),
        (first, json!(1)),
        (in_a_while, json!(1)),
        (nested, json!(2)),
        (of_a_for, json!([null, 2])),
        (tested, json!(3)),
        (kept, json!({ "k": 2 })),
        (field, json!(5)),
        (match_, json!([true, true])),
        (parameter, json!([2, 3])),
    ] {
        let of = format!("fn of() -> any:\n    var n = 0\n    var m = 0\n{body}\n");
        let program = format!("{of}{TYPES}stream S = {PAIR}\n    .emit(x: of())\n");
        assert_eq!(results(&program, FED), [json!({ "x": gives })], "{body}");
        assert_eq!(warnings(&program), Vec::<String>::new(), "{body}");
    }
    let of = "fn of() -> any:\n    return o\n";
    let constant = format!("const o = 5\n{of}{TYPES}stream S = Order as o\n    .emit(x: of())\n");
    assert_eq!(warnings(&constant), Vec::<String>::new());
    assert_eq!(results(&constant, FED), [json!({ "x": 5 })]);
    let variable = constant.replace("const o", "var o");
    let said = warnings(&variable).join("\n");
    assert!(!said.contains("is a field here"), "{said}");
    // Outside of a loop, a name above its `let` is a field.
    let above = format!("fn of() -> any:\n    let was = o\n    let o = 5\n    return was\n{TYPES}stream S = Order as o\n    .emit(x: of())\n");
    check_warned(
        &above,
        "2:5",
        "W055",
        &["`o` is a field here, and not the event `o`"],
    );
    assert_eq!(results(&above, FED), [json!({})]);
}
