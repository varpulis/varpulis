//! The condition of a source, `A where ... as a`, and of a step of a sequence,
//! `-> B where ... as b`: it reads as the same condition does in `.where()`,
//! and ends where an operator of the stream starts.

use std::collections::BTreeSet;

use varpulis_core::ast::{Expr, Stmt, StreamOp, StreamSource};
use varpulis_core::validate::args::render;
use varpulis_core::validate::validate;
use varpulis_parser::{parse, ParseError};

/// The source and the operations of the stream `source` declares.
fn stream(source: &str) -> (StreamSource, Vec<StreamOp>) {
    let program = parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
    match program.statements.into_iter().next().map(|s| s.node) {
        Some(Stmt::StreamDecl { source, ops, .. }) => (source, ops),
        other => panic!("expected a stream, got {other:?}\n{source}"),
    }
}

/// The condition of the source, or that of the step, of the stream `source`
/// declares.
fn condition(source: &str) -> Expr {
    let (from, ops) = stream(source);
    if let StreamSource::IdentWithFilterAndAlias { filter, .. } = from {
        return filter;
    }
    let step = ops.into_iter().find_map(|op| match op {
        StreamOp::FollowedBy(clause) => clause.filter,
        _ => None,
    });
    step.unwrap_or_else(|| panic!("no condition\n{source}"))
}

/// The forms a source and a step have a condition in, `~` standing for it.
const FORMS: [&str; 12] = [
    "stream S = A where ~ as a\n    .emit(x: 1)\n",
    "stream S = A where ~\n    .emit(x: 1)\n",
    "stream S = A where ~ .emit(x: 1)\n",
    "stream S = A where ~\n",
    "stream S = A where ~ as a -> B as b\n    .within(5m)\n",
    "stream S = A as a -> B where ~ as b\n    .within(5m)\n",
    "stream S = A as a\n    -> B where ~\n    .within(5m)\n",
    "stream S = A as a -> B where ~ -> C as c\n    .within(5m)\n",
    "stream S = A as a -> all B where ~ as b .within(5m)\n",
    "stream S = A as a -> each B where ~ as b .within(5m)\n",
    "stream S = A as a -> strict B where ~ as b .within(5m)\n",
    "stream S = A as a -> B.increasing(x) where ~ as b\n    .emit as T (x: 1)\n",
];

/// Conditions of every kind.
const CONDITIONS: [&str; 50] = [
    "s.starts_with(\"a\")",
    "starts_with(s, \"a\")",
    "b.s.starts_with(\"a\")",
    "not s.starts_with(\"a\")",
    "s.starts_with(\"a\") and x > 1",
    "x > 1 or s.len() > 2 and s.contains(\"b\")",
    "s.lower().starts_with(prefix)",
    "\"abc\".contains(s)",
    "`cs-uri`.contains(\"a\")",
    "tags[0].starts_with(\"a\")",
    "f(x).contains(\"a\")",
    "a?.b.contains(\"x\")",
    "s\n        .starts_with(\"a\")",
    "s . starts_with (\"a\")",
    // A field may have any name, that of an operator included.
    "a.emit > 1",
    "a.emit",
    "a.where > b.within",
    "a.log == 1 and a.`if` > 1",
    // Between parentheses stands a whole expression.
    "(s.starts_with(\"a\"))",
    "(s.starts_with(\"a\") or x in [1, 2]) and y > 2",
    "(x & 1) == 1",
    "(x ** 2) > (y in z)",
    "(if x > 1 then y else z) > 2",
    // There a name after a dot is a member's, whatever it is.
    "(s.where(\"a\") and t.first() > 1) or (x.log() > 1)",
    // Every form of an expression, without them.
    "v in [1.0, 2.0]",
    "not v in [1.0]",
    "user in [\"a\", \"b\"] or port in 1..1024",
    "x + 1 in 1..=y * 2",
    "s == \"a\" and v ** 2.0 > 1.0",
    "-x ** 2 < 0",
    "items[0:2].len() > 1",
    "s[:2] == \"ab\" or s[1:] == \"b\"",
    "v & 1 == 1",
    "x | 2 ^ 1 << 3 > ~y",
    "--x > 1",
    "[1, 2].contains(v)",
    "{\"a\": 1}.a == v",
    "{a: 1}[s] == v",
    "s ?? \"none\" == \"none\"",
    "x ?? y ?? 0",
    "x > limits[s] ?? 1000 and (x + y) ?? 0 > x + (y ?? -1)",
    "x in 1..y ?? 9 or not z ?? true",
    "x ?? (y ?? 0) == null ?? (-z)",
    "x ?? if y ?? z then 1 else 2",
    "s is not null and x is null",
    "if v > 1 then a else b",
    "if v > 1 then s.lower() else s.upper()",
    "if a then b else if c then d else e > 1 or f",
    "@2026-12-01T09:00:00Z < timestamp - 5m",
    "f(x => x.first(), xs.map(y => y.last()))",
];

/// The operators that stand between two operands.
const BINARY: [&str; 26] = [
    "??", "or", "and", "==", "!=", "<=", ">=", "<", ">", "in", "not in", "is", "is not", "..",
    "..=", "|", "^", "&", "<<", ">>", "+", "-", "*", "/", "%", "**",
];

/// Of two operators, the one that holds its operands is the one that does in
/// `.where()`, and where that condition is refused so is the step's.
#[test]
fn two_operators_of_a_condition_read_as_in_where() {
    let mut read = 0;
    for one in BINARY {
        for other in BINARY {
            for text in [
                format!("x {one} y {other} z"),
                format!("not x {one} -y {other} ~z"),
            ] {
                let is_read = parse(&format!("stream S = A\n    .where({text})\n")).is_ok();
                for form in [
                    "stream S = A where ~\n    .emit(x: 1)\n",
                    "stream S = A as a -> B where ~ as b\n    .within(5m)\n",
                ] {
                    let source = form.replace('~', &text);
                    if is_read {
                        assert_eq!(condition(&source), in_where(&text), "{source}");
                        read += 1;
                    } else {
                        assert!(parse(&source).is_err(), "{source}");
                    }
                }
            }
        }
    }
    assert!(read > 2_000, "{read}");
}

/// `text` as `.where()` reads it.
fn in_where(text: &str) -> Expr {
    let (_, ops) = stream(&format!("stream S = A\n    .where({text})\n"));
    match ops.into_iter().next() {
        Some(StreamOp::Where(condition)) => condition,
        other => panic!("{text}: {other:?}"),
    }
}

#[test]
fn a_condition_reads_as_in_where() {
    for text in CONDITIONS {
        let expected = in_where(text);
        for form in FORMS {
            let source = form.replace('~', text);
            assert_eq!(condition(&source), expected, "{source}");
        }
        // The other places a step is written in.
        for form in [
            "pattern P = A as a -> B where ~ as b within 5m\n",
            "stream S = sequence(a: A, b: B where ~)\n",
            "stream S = A as a -> C as c\n    .not(B where ~)\n    .within(5m)\n",
        ] {
            let source = form.replace('~', text);
            let program = parse(&source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
            let tree = format!("{program:?}");
            assert!(tree.contains(&format!("{expected:?}")), "{source}\n{tree}");
        }
    }
}

/// `??` binds tighter than a range, a comparison, `not`, `and` and `or`: each
/// condition reads as the same one with the parentheses.
#[test]
fn a_default_binds_tighter_than_what_compares() {
    for (written, meant) in [
        ("v ?? 0 > 5", "(v ?? 0) > 5"),
        ("v > lim ?? 5", "v > (lim ?? 5)"),
        ("v == lim ?? 7", "v == (lim ?? 7)"),
        ("ok ?? false and v > 5", "(ok ?? false) and v > 5"),
        ("v > 5 and ok ?? true", "v > 5 and (ok ?? true)"),
        ("not ok ?? true", "not (ok ?? true)"),
        ("v in xs ?? [7]", "v in (xs ?? [7])"),
        ("v not in xs ?? [7]", "v not in (xs ?? [7])"),
        ("k ?? \"none\" == \"none\"", "(k ?? \"none\") == \"none\""),
        ("k ?? \"none\" is null", "(k ?? \"none\") is null"),
        (
            "v > lim ?? 5 or ok ?? false",
            "(v > (lim ?? 5)) or (ok ?? false)",
        ),
        ("v ?? lim ?? 0 > 5", "((v ?? lim) ?? 0) > 5"),
        ("v in 1..lim ?? 9", "v in 1..(lim ?? 9)"),
        ("v in lim ?? 1..=9", "v in (lim ?? 1)..=9"),
        ("v > lim ?? -1", "v > (lim ?? (-1))"),
        ("v > xs[0] ?? 5", "v > (xs[0] ?? 5)"),
        ("v > e.lim ?? len(xs)", "v > (e.lim ?? len(xs))"),
        (
            "if ok ?? false then true else v > lim ?? 5",
            "if (ok ?? false) then true else (v > (lim ?? 5))",
        ),
        ("(xs.map(x => x ?? 0)) == ys", "xs.map(x => (x ?? 0)) == ys"),
    ] {
        assert_eq!(in_where(written), in_where(meant), "{written}");
        for form in FORMS {
            let source = form.replace('~', written);
            assert_eq!(condition(&source), in_where(meant), "{source}");
        }
    }
}

/// Beside an operator that computes, `??` reads two ways and takes parentheses.
/// A literal before it leaves its default unread. The program is refused with
/// what to write, and what it says to write is read.
#[test]
fn a_default_that_reads_two_ways_is_refused_with_both() {
    let two = |text: &str| {
        format!("`{text}` reads two ways: beside an operator that computes, `??` takes parentheses")
    };
    let unread = |literal: &str| {
        format!("`{literal}` always has a value: what follows its `??` is never read")
    };
    let alone = "write the literal alone, or before the `??` what may have no value";
    for (written, column, message, hint) in [
        (
            "v + lim ?? 0 > 5",
            0,
            two("v + lim ?? 0"),
            "write `(v + lim) ?? 0`, or `v + (lim ?? 0)`",
        ),
        (
            "k == 1 and v ?? 0 + 1 > 5",
            11,
            two("v ?? 0 + 1"),
            "write `v ?? (0 + 1)`, or `(v ?? 0) + 1`",
        ),
        (
            "-v ?? 5 > 5",
            0,
            two("-v ?? 5"),
            "write `(-v) ?? 5`, or `-(v ?? 5)`",
        ),
        (
            "v > a ** b ?? c",
            4,
            two("a ** b ?? c"),
            "write `(a ** b) ?? c`, or `a ** (b ?? c)`",
        ),
        (
            "a + b * c ?? d ?? e",
            0,
            two("a + b * c ?? d ?? e"),
            "write `(a + b * c) ?? d ?? e`, or `a + b * (c ?? d ?? e)`",
        ),
        (
            "a ?? b << c ?? d",
            0,
            two("a ?? b << c ?? d"),
            "write `a ?? (b << c) ?? d`, or `(a ?? b) << (c ?? d)`",
        ),
        (
            "a + b ?? c * d",
            0,
            two("a + b ?? c * d"),
            "write `(a + b) ?? (c * d)`, or `a + (b ?? c) * d`",
        ),
        // One way only: the other holds a literal before the `??`, or `-b`
        // beside it.
        (
            "v + 1 ?? 0 > 5",
            0,
            two("v + 1 ?? 0"),
            "write `(v + 1) ?? 0`",
        ),
        (
            "a ?? -b + c > 5",
            0,
            two("a ?? -b + c"),
            "write `a ?? (-b + c)`",
        ),
        // Told on one line, without the comment.
        (
            "v + # the limit\n        lim ?? 0 > 5",
            0,
            two("v + lim ?? 0"),
            "write `(v + lim) ?? 0`, or `v + (lim ?? 0)`",
        ),
        (
            "zz > 5 ?? true",
            5,
            unread("5"),
            "for a default of the comparison, write `(zz > 5) ?? true`",
        ),
        (
            "zz in 1..lim ?? 5 ?? xs",
            16,
            unread("5"),
            "for a default of the comparison, write `(zz in 1..lim ?? 5) ?? xs`",
        ),
        ("-5 ?? v > 5", 0, unread("-5"), alone),
        ("v > 5 and \"a\" ?? k == s", 10, unread("\"a\""), alone),
    ] {
        for form in [
            "stream S = A\n    .where(~)\n",
            "stream S = A where ~\n",
            "stream S = A as a\n    -> B where ~ as b\n    .within(5m)\n",
            "pattern P = A as a -> B where ~ as b within 5m\n",
            "fn f(v: int) -> any:\n    return ~\n",
            "const C = [~]\n",
        ] {
            let source = form.replace('~', written);
            let at = form.find('~').unwrap() + column;
            let start = form[..form.find('~').unwrap()]
                .rfind('\n')
                .map_or(0, |n| n + 1);
            let line = 1 + form[..form.find('~').unwrap()].matches('\n').count();
            assert_eq!(
                refusal(&source),
                (line, 1 + at - start, message.clone(), hint.to_string()),
                "{source}"
            );
        }
        // Each way is read where the condition stands.
        for way in hint.split('`').skip(1).step_by(2) {
            if hint != alone {
                in_where(way);
            }
        }
    }
    // What holds together takes a default as it is, and so does `null`.
    for read in [
        "a.b ?? 0",
        "f(a + b) ?? 0",
        "(a + b) ?? 0",
        "[a + b] ?? 0",
        "a[b + 1]?.c ?? -5",
        "null ?? a",
        "(5) ?? a",
        "a ?? null ?? b",
    ] {
        in_where(read);
    }
}

/// The checker writes in its messages what the parser reads: a condition it
/// prints is the same condition.
#[test]
fn a_printed_condition_reads_as_it_was() {
    for text in CONDITIONS {
        let read = in_where(text);
        let printed = render(&read);
        assert_eq!(in_where(&printed), read, "{text}\n{printed}");
    }
    for one in BINARY {
        for other in BINARY {
            for form in ["(x one y) other z", "x one (y other z)", "not (x one (-y))"] {
                let text = form.replace("one", one).replace("other", other);
                let read = in_where(&text);
                let printed = render(&read);
                assert_eq!(in_where(&printed), read, "{text}\n{printed}");
            }
        }
    }
}

/// The operators the grammar has after a dot, each with arguments it reads.
const OPERATORS: [(&str, &str); 43] = [
    ("aggregate", "n: count()"),
    ("alert", "message: \"m\""),
    ("all", ""),
    ("allowed_lateness", "5m"),
    ("any", "2"),
    ("collect", ""),
    ("concurrent", "workers: 2"),
    ("context", "c"),
    ("distinct", "z"),
    ("each", ""),
    ("emit", "z: z"),
    ("enrich", "Api, key: z"),
    ("filter", "z > 1"),
    ("first", ""),
    ("forecast", ""),
    ("fork", "p: .emit(z: z)"),
    ("having", "z > 1"),
    ("latest", ""),
    ("limit", "2"),
    ("log", "message: \"m\""),
    ("longest", ""),
    ("map", "z"),
    ("not", "B"),
    ("on", "a.z == b.z"),
    ("on_error", "z"),
    ("order_by", "z desc"),
    ("partition_by", "z"),
    ("pattern", "p: e => e"),
    ("print", ""),
    ("process", "f(z)"),
    ("score", "model: \"m\""),
    ("select", "z"),
    ("stam", ""),
    ("stnm", ""),
    ("strict", ""),
    ("subsets", ""),
    ("tap", "z: 1"),
    ("to", "C"),
    ("trend_aggregate", "n: count_trends()"),
    ("watermark", "out_of_order: 5m"),
    ("where", "z > 1"),
    ("window", "5m"),
    ("within", "5m"),
];

/// A condition ends where an operator starts, on its line or on the next, with
/// or without a blank around the dot.
#[test]
fn a_condition_ends_where_an_operator_starts() {
    let source = |form: &str, operation: &str| form.replace('~', &format!("x > y{operation}"));
    for (name, arguments) in OPERATORS {
        for operation in [
            format!(".{name}({arguments})"),
            format!(" . {name} ({arguments})"),
            format!("\n    .{name}({arguments})"),
        ] {
            for form in ["stream S = A where ~\n", "stream S = A as a -> B where ~\n"] {
                let without = source(form, "");
                let with = source(form, &operation);
                assert_eq!(condition(&with), condition(&without), "{with}");
                let operations = |source: &str| stream(source).1.len();
                assert_eq!(operations(&with), operations(&without) + 1, "{with}");
            }
        }
    }
    // The one with a type before its parenthesis.
    let with = source("stream S = A where ~\n", ".emit as T (x: x)");
    let (_, ops) = stream(&with);
    assert!(
        matches!(&ops[..], [StreamOp::Emit { output_type: Some(output), .. }] if output == "T"),
        "{ops:?}"
    );
}

/// Every operator of the grammar ends a condition, and nothing else does: the
/// names it lists for a condition are those its operators start with.
#[test]
fn the_names_that_end_a_condition_are_the_operators() {
    let grammar = include_str!("../src/varpulis.pest");
    // What the rule `name` is, up to the end of its braces on a line.
    let rule = |name: &str| {
        let start = grammar.find(&format!("\n{name} = ")).expect(name) + 1;
        let rule = &grammar[start..];
        let end = rule.find("}\n").expect(name);
        // `dot_op` closes with `)}`.
        &rule[..end]
    };
    let strings = |rule: &str| -> Vec<String> {
        let quoted = rule.split('"').skip(1).step_by(2);
        quoted.map(str::to_string).collect()
    };
    let operators: BTreeSet<String> = rule("dot_op")
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|name| name.ends_with("_op") && *name != "dot_op")
        .map(|name| strings(rule(name))[0].clone())
        .collect();
    let listed: BTreeSet<String> = strings(rule("operator_name")).into_iter().collect();
    assert_eq!(listed, operators);
    let tested = OPERATORS.iter().map(|(name, _)| (*name).to_string());
    assert_eq!(tested.collect::<BTreeSet<_>>(), operators);
}

/// The error of `source`: its line, its column, its message and its hint.
fn refusal(source: &str) -> (usize, usize, String, String) {
    match parse(source) {
        Err(ParseError::Located {
            line,
            column,
            message,
            hint,
            ..
        }) => (line, column, message, hint.unwrap_or_default()),
        other => panic!("expected a located error, got {other:?}\n{source}"),
    }
}

/// A call after a condition whose name is no operator's and no method's is
/// refused at the name, with the two things it may stand for.
#[test]
fn a_name_that_is_neither_a_method_nor_an_operator_is_refused() {
    for form in FORMS {
        for (text, before) in [
            ("s.frobnicate(\"a\")", "s."),
            ("x > 1 and s.lower().frobnicate()", "x > 1 and s.lower()."),
            ("x > 1 .frobnicate(y)", "x > 1 ."),
        ] {
            let source = form.replace('~', text);
            let at = source.find(before).unwrap() + before.len();
            let start = source[..at].rfind('\n').map_or(0, |n| n + 1);
            let (line, column, message, hint) = refusal(&source);
            assert_eq!(
                (line, column),
                (1 + source[..at].matches('\n').count(), 1 + at - start),
                "{source}"
            );
            assert_eq!(
                message,
                "`.frobnicate()` after a condition is neither a method nor an operator"
            );
            assert!(
                hint.starts_with(
                    "a method is a built-in function of the value before the dot, \
                     `s.starts_with(\"a\")`, and a function of the program is called by its name, \
                     `frobnicate(...)`; the operators are .where(), "
                ),
                "{hint}"
            );
        }
        // Between parentheses it is read as in `.where()`, for the validator.
        condition(&form.replace('~', "(s.frobnicate(\"a\"))"));
    }
}

/// A condition stops where an operator of the stream starts, which may have the
/// name of a method. The hint says so, and what to write.
#[test]
fn a_method_named_as_an_operator_is_told_so() {
    let operator = |name: &str, call: &str| {
        let hint = format!(
            "`.{name}(` after a condition is the operator of the stream: put the condition between \
             parentheses to call the method"
        );
        if call.is_empty() {
            hint
        } else {
            format!("{hint}, or write `{call}`")
        }
    };
    for (text, expected) in [
        ("tags.first() == \"x\"", operator("first", "first(tags)")),
        ("v > 1 and a.v.log() < 2", operator("log", "log(a.v)")),
        (
            "items.collect() /* c */ .len() > 1",
            operator("collect", "collect(items)"),
        ),
        (
            "b.items.filter(i => i.active).len() > 0",
            operator("filter", ""),
        ),
        ("items.map(i => i.sku).contains(\"x\")", operator("map", "")),
        // In the operand of an operator, and after the `else` of an `if`.
        ("v in tags.first() + [1]", operator("first", "first(tags)")),
        (
            "if v > 1 then a else tags.first() == \"x\"",
            operator("first", "first(tags)"),
        ),
    ] {
        for form in FORMS {
            let source = form.replace('~', text);
            let (_, _, message, hint) = refusal(&source);
            assert_eq!(hint, expected, "{source}{message}");
            // It is read there, as in `.where()`.
            assert_eq!(
                condition(&form.replace('~', &format!("({text})"))),
                in_where(text),
                "{source}"
            );
        }
    }
    // Parentheses would change nothing to these.
    for source in [
        "stream S = A where v > > 1\n",
        "stream S = A where v > 1\nlet a = = 1\n",
        "stream S = A where v > 1\n    .emit(x: = 1)\n",
        "stream S = A where tags.first()\n    .emit(x: = 1)\n",
        "stream S = A\n    .where(v in [1) > 1)\n",
        "stream S = A as a\n    -> B where v > 1 as b c\n",
        "let where_v = 1 1\n",
    ] {
        let (_, _, _, hint) = refusal(source);
        assert!(!hint.contains("parenthes"), "{source}{hint}");
    }
    for source in [
        "stream S = A where v > 1\n    .log()\n    .frobnicate()\n",
        "stream S = A where v > 1\n    .first() .frobnicate()\n",
        "stream S = A where v > 1 .emit(x: v) .frobnicate()\n",
        "stream S = A\n    .where(v in [1])\n    .frobnicate()\n",
    ] {
        let (_, _, message, hint) = refusal(source);
        assert_eq!(message, "unknown stream operation");
        assert!(
            hint.starts_with("valid operations: .where(), "),
            "{source}{hint}"
        );
    }
}

/// The operators a hint names are those a program loads with.
#[test]
fn the_operators_a_hint_names_are_accepted() {
    let (_, _, message, hint) = refusal("stream S = A.frobnicate(1)\n");
    assert_eq!(message, "unknown stream operation");
    let named = hint.strip_prefix("valid operations: ").expect(&hint);
    let (_, _, _, hint) = refusal("stream S = A where x.frobnicate(1)\n");
    assert!(
        hint.ends_with(&format!("the operators are {named}")),
        "{hint}"
    );

    let named: Vec<&str> = named
        .split(", ")
        .map(|name| name.strip_prefix('.').and_then(|n| n.strip_suffix("()")))
        .map(|name| name.expect("a name between a dot and parentheses"))
        .collect();
    assert!(named.len() > 20, "{named:?}");
    for name in named {
        let sequence = "A as a -> B as b\n    .within(5m)";
        let operations: &str = match name {
            "where" => "A\n    .where(x > 1)",
            "select" => "A\n    .select(x)",
            "emit" => "A\n    .emit(x: x)",
            "window" | "aggregate" => "A\n    .window(5m)\n    .aggregate(n: count())",
            "having" => "A\n    .window(5m)\n    .aggregate(n: count())\n    .having(n > 1)",
            "partition_by" => "A\n    .partition_by(x)\n    .window(2)\n    .aggregate(n: count())",
            "on" => "join(A, B)\n    .on(A.x == B.x)\n    .window(5m)",
            "within" => sequence,
            "to" => "A\n    .to(Out)",
            "not" => "A as a -> B as b\n    .not(C)\n    .within(5m)",
            "process" => "A\n    .process(f(x))",
            "pattern" => "A\n    .window(2)\n    .pattern(p: es => es.len() > 1)",
            "log" => "A\n    .log()",
            "print" => "A\n    .print()",
            "alert" => "A\n    .alert(message: \"m\")",
            "watermark" => "A\n    .watermark(out_of_order: 5s)",
            "allowed_lateness" => {
                "A\n    .watermark(out_of_order: 5s)\n    .allowed_lateness(5s)\n    .window(5m)\n    \
                 .aggregate(n: count())"
            }
            "strict" | "stnm" | "stam" | "latest" => &format!("{sequence}\n    .{name}()"),
            "each" | "longest" | "subsets" => {
                &format!("A as a -> all B as b\n    .within(5m)\n    .{name}()")
            }
            other => panic!("`.{other}()` has no program here"),
        };
        assert!(operations.contains(&format!(".{name}(")), "{operations}");
        let source = format!(
            "connector Out = console()\nevent A:\n    x: int\nevent B:\n    x: int\nevent C:\n    x: int\n\
             fn f(x: int):\n    emit T(x: x)\nstream S = {operations}\n"
        );
        let program = parse(&source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
        let result = validate(&source, &program);
        assert!(
            !result.has_errors(),
            "{}\n{source}",
            result.format_unplaced()
        );
    }
}
