//! Where `Floats` makes a float of an integer: every type that can hold a
//! `float`, and the types that name themselves or each other without end
//! (`docs/language/types.md`, An Integer in a `float`).

use std::fmt::Write as _;

use serde_json::{json, Value as Json};
use varpulis_core::ast::{Program, Stmt};
use varpulis_core::decode::EventDecoder;
use varpulis_core::floats::Floats;
use varpulis_core::span::Spanned;
use varpulis_core::{Event, Type};

fn parse(program: &str) -> Program {
    varpulis_parser::parse(program).unwrap_or_else(|e| panic!("{program}\n{e}"))
}

fn floats(program: &str) -> Floats {
    let mut floats = Floats::default();
    floats.add(&parse(program));
    floats
}

fn event(json: &Json) -> Event {
    let payload = json.to_string();
    EventDecoder::new().decode("E", payload.as_bytes()).unwrap()
}

/// The fields of `json` once they are held to what `floats` says of the
/// event `name`.
fn held_as(floats: &Floats, name: &str, json: &Json) -> Json {
    let mut event = event(json);
    event.event_type = name.into();
    floats.hold_event(&mut event);
    let mut fields = serde_json::Map::new();
    for (name, value) in &event.data {
        fields.insert(name.to_string(), serde_json::to_value(value).unwrap());
    }
    Json::Object(fields)
}

fn held(floats: &Floats, json: &Json) -> Json {
    held_as(floats, "E", json)
}

/// The field `x` of an event `E` that declares it with `ty`, beside
/// `types`: what it holds of each value, `(what comes, what it is)`.
fn check(types: &str, ty: &str, values: &[(Json, Json)]) {
    // The declarations may come after what names them.
    for program in [
        format!("{types}event E:\n    x: {ty}\n"),
        format!("event E:\n    x: {ty}\n{types}"),
    ] {
        let floats = floats(&program);
        for (comes, is) in values {
            let given = held(&floats, &json!({ "x": comes, "y": comes }));
            assert_eq!(given, json!({ "x": is, "y": comes }), "{program}");
        }
    }
}

/// `values` stay as they come.
fn check_untouched(types: &str, ty: &str, values: &[Json]) {
    let same: Vec<_> = values.iter().map(|v| (v.clone(), v.clone())).collect();
    check(types, ty, &same);
}

#[test]
fn an_integer_is_the_nearest_float() {
    let digits = |n: usize| "9".repeat(n);
    let float = |text: &str| json!(text.parse::<f64>().unwrap());
    for ty in ["float", "float?"] {
        check(
            "",
            ty,
            &[
                (json!(5), json!(5.0)),
                (json!(-5), json!(-5.0)),
                (json!(0), json!(0.0)),
                (
                    json!(9_007_199_254_740_993_i64),
                    json!(9_007_199_254_740_992.0),
                ),
                (json!(i64::MAX), json!(9_223_372_036_854_775_808.0)),
                (json!(i64::MIN), json!(-9_223_372_036_854_775_808.0)),
                // Past the 64-bit integers, the digits come as a text.
                (
                    json!("9223372036854775808"),
                    json!(9_223_372_036_854_775_808.0),
                ),
                (
                    json!("-9223372036854775809"),
                    json!(-9_223_372_036_854_775_808.0),
                ),
                (json!("100000000000000000000"), json!(1e20)),
                (json!(digits(308)), float(&digits(308))),
                (json!(format!("-1{}", "0".repeat(308))), json!(-1e308)),
            ],
        );
        check_untouched(
            "",
            ty,
            &[
                json!(5.5),
                json!(null),
                json!(true),
                json!([5]),
                json!({"x": 5}),
                json!(""),
                json!("5"),
                // An integer of 64 bits comes as a number: this is a text.
                json!("9223372036854775807"),
                json!("-9223372036854775808"),
                json!("09223372036854775808"),
                json!("+9223372036854775808"),
                json!("9223372036854775808.0"),
                json!("9223372036854775808 "),
                json!("92233720368547758_08"),
                json!("9223372036854775e10"),
                // Past the floats.
                json!(digits(309)),
                json!(format!("-{}", digits(309))),
                json!(digits(5_000)),
            ],
        );
    }
}

#[test]
fn a_type_that_holds_no_float_changes_nothing() {
    let program = "type Id = int\ntype Ids = [Id]\nevent E:\n    a: int\n    b: str\n    \
                   c: [Ids]\n    d: Unknown\n";
    assert!(floats(program).is_empty());
    let given = json!({"a": 1, "b": 2, "c": [[3]], "d": 4, "e": 5});
    assert_eq!(held(&floats(program), &given), given);
}

#[test]
fn a_float_is_held_in_what_holds_it() {
    let types = "type Rate = float\ntype Rates = [Rate]\ntype Again = Rates\n\
                 type Leg:\n    price: float\n    size: int\n    more: {str: [Rate]}\n";
    for (ty, comes, is) in [
        (
            "[float]",
            json!([1, "a", null, 2.5]),
            json!([1.0, "a", null, 2.5]),
        ),
        ("[float]?", json!([1]), json!([1.0])),
        ("[[float]]", json!([[1], 2, [3]]), json!([[1.0], 2, [3.0]])),
        (
            "{str: float}",
            json!({"a": 1, "b": "c"}),
            json!({"a": 1.0, "b": "c"}),
        ),
        (
            "(str, float, int)",
            json!([1, 2, 3, 4]),
            json!([1, 2.0, 3, 4]),
        ),
        ("(int, [float])", json!([1]), json!([1])),
        ("Rate", json!(1), json!(1.0)),
        ("Rate?", json!(1), json!(1.0)),
        ("Rates", json!([1]), json!([1.0])),
        ("[Again]", json!([[1], 2]), json!([[1.0], 2])),
        (
            "[Leg]",
            json!([{"price": 1, "size": 2, "more": {"a": [3]}, "other": 4}, 5]),
            json!([{"price": 1.0, "size": 2, "more": {"a": [3.0]}, "other": 4}, 5]),
        ),
        ("Leg", json!([1]), json!([1])),
    ] {
        check(types, ty, &[(comes, is)]);
    }
}

/// The walk goes down a value, not down a type.
#[test]
fn a_type_that_names_itself_is_held_as_far_as_its_value_goes() {
    let node = "type Node:\n    price: float\n    next: Node\n    legs: [Node]\n";
    let leaf = |price: Json| json!({"price": price, "next": null, "legs": []});
    let nested = |price: fn(i64) -> Json| {
        (1..20).fold(
            leaf(price(0)),
            |next, i| json!({"price": price(i), "next": next, "legs": [leaf(price(i)), 7]}),
        )
    };
    let (comes, is) = (nested(|n| json!(n)), nested(|n| json!(n as f64)));
    check(node, "Node", &[(comes, is)]);

    // Those that hold nothing but themselves hold no `float`.
    for types in [
        "type T = T\n",
        "type T = [T]\n",
        "type T = U\ntype U = T\n",
        "type T = {str: U}\ntype U = (T, V)\ntype V = [U]\n",
        "type T:\n    next: T\n    n: int\n",
    ] {
        assert!(
            floats(&format!("{types}event E:\n    x: T\n")).is_empty(),
            "{types}"
        );
        check_untouched(
            types,
            "T",
            &[json!(1), json!([1]), json!({"n": 1, "next": [1]})],
        );
    }
    // One beside them does.
    let types = "type T = [U]\ntype U = (T, float)\n";
    check(
        types,
        "T",
        &[(json!([[[[[], 1]], 2]]), json!([[[[[], 1.0]], 2.0]]))],
    );
}

#[test]
fn an_event_has_the_types_of_the_ones_above_it() {
    let program = "event A:\n    x: float\n    y: float\n    z: int\n\
                   event B extends A:\n    y: int\n    z: float\n\
                   event E extends B:\n    w: float\n\
                   event F extends Nothing:\n    x: float\n    e: E\n";
    let floats = floats(program);
    let given = json!({"w": 1, "x": 2, "y": 3, "z": 4, "v": 5});
    let is = json!({"w": 1.0, "x": 2.0, "y": 3, "z": 4.0, "v": 5});
    assert_eq!(held(&floats, &given), is);
    // As a type, and in an event that extends one that no `event` declares.
    let nested = json!({"x": 1, "e": given});
    assert_eq!(held_as(&floats, "F", &nested), json!({"x": 1.0, "e": is}));
    assert_eq!(held_as(&floats, "Nothing", &nested), nested);
}

/// 32 events above are looked at, and an event above itself has an end.
#[test]
fn an_event_is_looked_for_in_32_above() {
    let chain = |last: usize| {
        let mut program = "event A0:\n    x: float\n".to_string();
        for i in 1..=last {
            let name = if i == last {
                "E".to_string()
            } else {
                format!("A{i}")
            };
            let _ = write!(program, "event {name} extends A{}:\n    y{i}: int\n", i - 1);
        }
        floats(&program)
    };
    let given = json!({"x": 1, "y1": 2});
    assert_eq!(held(&chain(32), &given), json!({"x": 1.0, "y1": 2}));
    assert_eq!(held(&chain(33), &given), given);

    let circle = floats("event E extends A:\n    x: int\nevent A extends E:\n    y: float\n");
    let given = json!({"x": 1, "y": 2, "z": 3});
    assert_eq!(held(&circle, &given), json!({"x": 1, "y": 2.0, "z": 3}));
}

/// An event has the type of its `event`, and a name in a type is what the
/// `type` of that name says, else the `event`.
#[test]
fn a_type_and_an_event_of_one_name_are_two() {
    let program = "event Rate:\n    x: float\ntype Rate = [float]\n\
                   event E:\n    x: Rate\n    y: Other\nevent Other:\n    z: float\n";
    let mut floats = floats(program);
    let given = json!({"x": [1, {"x": 2}], "y": {"z": 3}});
    assert_eq!(
        held(&floats, &given),
        json!({"x": [1.0, {"x": 2}], "y": {"z": 3.0}})
    );
    let rate = held_as(&floats, "Rate", &json!({"x": 1}));
    assert_eq!(rate, json!({"x": 1.0}));
    // `name` reads the name as a type does.
    let mut named = |name: &str| floats.name(&Type::Named(name.to_string())).is_some();
    assert!(named("Rate") && named("E") && !named("Nothing"));
}

/// The time of an event is an integer whatever its type says. A struct holds
/// none.
#[test]
fn the_time_of_an_event_stays_an_integer() {
    let times = floats("event E:\n    timestamp: float\n");
    assert!(times.is_empty());
    let floats = floats(
        "event E extends A:\n    x: At\nevent A:\n    timestamp: float\n    y: float\n\
         type At:\n    timestamp: float\n",
    );
    let given = json!({"timestamp": 1, "x": {"timestamp": 1}, "y": 1});
    let is = json!({"timestamp": 1, "x": {"timestamp": 1.0}, "y": 1.0});
    assert_eq!(held(&floats, &given), is);
}

/// The types of a second program take the place of those of their name, and
/// what was declared with the ones before keeps them.
#[test]
fn a_second_program_adds_its_types() {
    let mut floats = floats("type Rate = float\nevent E:\n    x: Rate\n    y: int\n");
    let given = json!({"x": 1, "y": 2});
    floats.add(&parse("type Rate = int\nevent F:\n    x: Rate\n"));
    assert_eq!(held(&floats, &given), json!({"x": 1.0, "y": 2}));
    assert_eq!(held_as(&floats, "F", &given), given);
    floats.add(&parse(
        "event E extends A:\n    y: float\nevent A:\n    z: Rate\n",
    ));
    assert_eq!(held(&floats, &given), json!({"x": 1, "y": 2.0}));
    floats.add(&parse("event E:\n    x: Rate\n"));
    assert_eq!(held(&floats, &given), given);
}

/// What a value costs does not grow with the program: a chain of 20,000 names
/// is one step.
#[test]
fn a_chain_of_names_is_one_step() {
    let mut program = parse("type A0 = float\ntype A1 = A0\nevent E:\n    x: [A20000]\n");
    let event = program.statements.pop().unwrap();
    let alias = program.statements.pop().unwrap();
    for i in 1..=20_000 {
        let mut next = alias.clone();
        next.node = Stmt::TypeDecl {
            name: format!("A{i}"),
            ty: Some(Type::Named(format!("A{}", i - 1))),
            fields: Vec::new(),
        };
        program.statements.push(next);
    }
    program.statements.push(event);
    let mut floats = Floats::default();
    floats.add(&program);
    let given = held(&floats, &json!({ "x": vec![1; 1_000] }));
    assert_eq!(given, json!({ "x": vec![1.0; 1_000] }));
}

/// The parameters, the result and the body of a function.
type Function = (Vec<(String, Type)>, Option<Type>, Vec<Spanned<Stmt>>);

/// The last function of `program`.
fn function(program: &str) -> Function {
    let last = parse(program).statements.pop().unwrap().node;
    let Stmt::FnDecl {
        params, ret, body, ..
    } = last
    else {
        panic!("{program}");
    };
    let params = params.into_iter().map(|p| (p.name, p.ty)).collect();
    (params, ret, body)
}

/// The steps an evaluation pays for: one for each value that a list, a map,
/// a tuple, a struct or an event holds, for 256 bytes of a field's name, and
/// for each type written in the one it reads, none once that one is named.
#[test]
fn a_value_is_paid_for_by_what_it_holds() {
    let types = "type Rate = float\ntype Leg:\n    price: Rate\n    size: int\n";
    let long = "n".repeat(1_000);
    for (ty, value, steps, written) in [
        ("float", json!(1), 0, 0),
        ("[int]", json!([1, 2, 3]), 0, 1),
        ("[float]", json!([1, 2, 3]), 3, 1),
        ("[Rate]", json!([1, 2, 3]), 3, 1),
        ("(int, float)", json!([1, 2, 3]), 2, 2),
        ("{str: float}", json!({"a": 1, "b": "c"}), 2, 2),
        ("Leg", json!({"price": 1, "size": 2, "more": [3]}), 3, 0),
        ("Leg", json!({ long: 1 }), 1 + 1_000 / 256, 0),
        ("[Leg]", json!([{"price": 1}, {"price": 2}]), 4, 1),
        ("[(Rate?, {int: [int]})]", json!([[1]]), 2, 7),
    ] {
        let program = format!("{types}fn f(x: {ty}):\n    return x\n");
        let (params, ..) = function(&program);
        let mut floats = floats(&program);
        let value = event(&json!({ "x": value })).get("x").unwrap().clone();
        let paid = floats.hold(&mut value.clone(), &params[0].1);
        assert_eq!(paid, steps + written, "{program}");
        let named = floats.name(&params[0].1);
        assert_eq!(named.is_some(), ty != "[int]", "{program}");
        let paid = named.map_or(0, |ty| floats.hold(&mut value.clone(), &ty));
        assert_eq!(paid, steps, "{program}");
    }
    let mut unknown = event(&json!({"x": 1})).get("x").unwrap().clone();
    let ty = Type::Named("Unknown".to_string());
    assert_eq!(floats(types).hold(&mut unknown, &ty), 0);
}

/// The types of a function are read as it loads, not by its calls: each is
/// then a `float`, a name, or none, whatever its size.
#[test]
fn the_types_of_a_function_are_named_once() {
    let wide = vec!["int"; 40].join(", ");
    let program = format!(
        "fn f(a: float, b: [float], c: ({wide}), d: ({wide}, float)) -> ({wide}):\n    \
         var x: [float] = b\n    var y: ({wide}) = c\n    if a > 1.0:\n        \
         x := b\n        y := c\n    return y\n"
    );
    let (mut params, mut result, mut body) = function(&program);
    floats(&program).name_function(&mut params, &mut result, &mut body);
    let types: Vec<_> = params.iter().map(|(_, ty)| ty).collect();
    let [Type::Float, Type::Named(_), Type::Any, Type::Named(_)] = types[..] else {
        panic!("{types:?}");
    };
    assert_eq!(result, None);
    let [x, y, branch, _] = &body[..] else {
        panic!("{body:?}");
    };
    let declared = |stmt: &Spanned<Stmt>| match &stmt.node {
        Stmt::VarDecl { ty, .. } => ty.clone(),
        _ => None,
    };
    let named = declared(x);
    assert!(matches!(named, Some(Type::Named(_))), "{named:?}");
    assert_eq!(declared(y), None);
    let Stmt::If { then_branch, .. } = &branch.node else {
        panic!("{branch:?}");
    };
    assert_eq!(
        then_branch.iter().map(declared).collect::<Vec<_>>(),
        [named, None]
    );
    assert!(matches!(then_branch[1].node, Stmt::Assignment { .. }));
}
