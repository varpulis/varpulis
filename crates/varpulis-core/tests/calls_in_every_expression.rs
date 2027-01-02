//! The walk over a program looks at every expression it holds.
//!
//! A call of a function the engine does not know has no value: a rule with
//! one loads, runs and never fires. The tests below put one in each place an
//! expression can be written, and read the kinds of expression, of operator,
//! of source and of statement from `ast.rs`: a kind added there fails them
//! until a program here has it.

use std::collections::BTreeSet;

use varpulis_core::ast::{Arg, BinOp, Expr, Program, Stmt, StreamOp, StreamSource, UnaryOp};
use varpulis_core::beside::Time;
use varpulis_core::constant::Constant;
use varpulis_core::span::{Span, Spanned};
use varpulis_core::validate::builtins::{signature, BUILTIN_FUNCTIONS, OVER_A_STEP, SIGNATURES};
use varpulis_core::validate::support::check_sync_engine_support;
use varpulis_core::validate::{validate, Diagnostic, Severity};
use varpulis_parser::parse;

/// The names of the variants of an enum of `ast.rs`, read from its source.
fn variants(name: &str) -> BTreeSet<String> {
    let src = include_str!("../src/ast.rs").replace("\r\n", "\n");
    let head = format!("pub enum {name} {{\n");
    let start = src.find(&head).expect("the enum is in ast.rs") + head.len();
    let body = &src[start..start + src[start..].find("\n}\n").expect("the enum ends")];
    let variant = |line: &str| {
        let name = line.strip_prefix("    ")?;
        let end = name
            .find(|c: char| !c.is_ascii_alphanumeric())
            .unwrap_or(name.len());
        (name.starts_with(|c: char| c.is_ascii_uppercase())).then(|| name[..end].to_string())
    };
    let names: BTreeSet<String> = body.lines().filter_map(variant).collect();
    assert!(names.len() > 8, "the variants of {name}: {names:?}");
    names
}

/// The name of the variant of a value, as `Debug` writes it.
fn variant_of(value: &dyn std::fmt::Debug) -> String {
    let text = format!("{value:?}");
    let end = text
        .find(|c: char| !c.is_ascii_alphanumeric())
        .unwrap_or(text.len());
    text[..end].to_string()
}

/// A call of a function nothing declares, each `i` under its own name.
fn unknown(i: usize) -> Expr {
    Expr::Call {
        func: Box::new(Expr::Ident(format!("nosuch{i}"))),
        args: Vec::new(),
    }
}

/// The errors of `program`: the validator's, and those of what an engine
/// does not run, the period of a `timer()` among them.
fn errors(source: &str, program: &Program) -> Vec<Diagnostic> {
    let mut found = validate(source, program).diagnostics;
    found.extend(check_sync_engine_support(program).diagnostics);
    found.retain(|d| d.severity == Severity::Error);
    found
}

fn errors_in(source: &str) -> Vec<Diagnostic> {
    let program = parse(source).unwrap_or_else(|e| panic!("{source}\n{e}"));
    errors(source, &program)
}

/// The calls `nosuch0`, `nosuch1`, ... that E050 refuses, in order.
fn refused(errors: &[Diagnostic]) -> Vec<usize> {
    let mut calls: Vec<usize> = errors
        .iter()
        .filter(|d| d.code == Some("E050"))
        .filter_map(|d| {
            let name = d.message.strip_prefix("unknown function 'nosuch")?;
            name.strip_suffix('\'')?.parse().ok()
        })
        .collect();
    calls.sort_unstable();
    calls
}

/// An expression of each kind, and how many expressions it holds: each is a
/// call of its own.
fn expressions() -> Vec<(Expr, usize)> {
    let b = |i| Box::new(unknown(i));
    let field = || Box::new(Expr::Ident("x".into()));
    vec![
        (Expr::Null, 0),
        (Expr::Bool(true), 0),
        (Expr::Int(1), 0),
        (Expr::Float(1.5), 0),
        (Expr::Str("s".into()), 0),
        (Expr::Duration(1), 0),
        (Expr::Timestamp(1), 0),
        (
            Expr::Constant(Constant::new(Expr::Int(1)).expect("a literal").into()),
            0,
        ),
        (
            Expr::OfTimes {
                operation: Box::new(Expr::Binary {
                    op: BinOp::Lt,
                    left: b(0),
                    right: b(1),
                }),
                declared: [Some(Time::Date), None],
            },
            2,
        ),
        (Expr::Array(vec![unknown(0), unknown(1)]), 2),
        (
            Expr::Map(vec![("a".into(), unknown(0)), ("b".into(), unknown(1))]),
            2,
        ),
        (Expr::Ident("x".into()), 0),
        (
            Expr::Binary {
                op: BinOp::And,
                left: b(0),
                right: b(1),
            },
            2,
        ),
        (
            Expr::Unary {
                op: UnaryOp::Not,
                expr: b(0),
            },
            1,
        ),
        (
            Expr::Member {
                expr: b(0),
                member: "k".into(),
            },
            1,
        ),
        (
            Expr::OptionalMember {
                expr: b(0),
                member: "k".into(),
            },
            1,
        ),
        (
            Expr::Index {
                expr: b(0),
                index: b(1),
            },
            2,
        ),
        (
            Expr::Slice {
                expr: b(0),
                start: Some(b(1)),
                end: Some(b(2)),
            },
            3,
        ),
        // Of a function, then of a method: the value it is called on.
        (
            Expr::Call {
                func: Box::new(Expr::Ident("pow".into())),
                args: vec![Arg::Positional(unknown(0)), Arg::Positional(unknown(1))],
            },
            2,
        ),
        (
            Expr::Call {
                func: Box::new(Expr::Member {
                    expr: b(0),
                    member: "replace".into(),
                }),
                args: vec![Arg::Positional(unknown(1)), Arg::Positional(unknown(2))],
            },
            3,
        ),
        (
            Expr::Call {
                func: Box::new(Expr::Member {
                    expr: field(),
                    member: "map".into(),
                }),
                args: vec![Arg::Positional(Expr::Lambda {
                    params: vec!["x".into()],
                    body: b(0),
                })],
            },
            1,
        ),
        (
            Expr::Lambda {
                params: vec!["x".into()],
                body: b(0),
            },
            1,
        ),
        (
            Expr::If {
                cond: b(0),
                then_branch: b(1),
                else_branch: b(2),
            },
            3,
        ),
        (
            Expr::Coalesce {
                expr: b(0),
                default: b(1),
            },
            2,
        ),
        (
            Expr::Range {
                start: b(0),
                end: b(1),
                inclusive: true,
            },
            2,
        ),
        (
            Expr::Block {
                stmts: vec![
                    ("y".into(), None, unknown(0), false),
                    ("z".into(), None, unknown(1), true),
                ],
                result: b(2),
            },
            3,
        ),
    ]
}

/// `stream S = A.where(condition)`, built without the parser: a block is
/// written in a lambda only.
fn where_of(condition: Expr) -> Program {
    let stream = Stmt::StreamDecl {
        name: "S".into(),
        type_annotation: None,
        source: StreamSource::Ident("A".into()),
        ops: vec![StreamOp::Where(condition)],
        op_spans: Vec::new(),
    };
    Program {
        statements: vec![Spanned::new(stream, Span::new(0, 1))],
    }
}

#[test]
fn a_call_is_looked_at_in_every_kind_of_expression() {
    let mut kinds = BTreeSet::new();
    for (e, holds) in expressions() {
        kinds.insert(variant_of(&e));
        let program = where_of(e.clone());
        let found = refused(&errors("", &program));
        assert_eq!(found, (0..holds).collect::<Vec<_>>(), "{e:?}");
    }
    assert_eq!(kinds, variants("Expr"), "an expression of each kind");
}

/// How the calls an operator, a source or a statement holds are refused.
enum Refused {
    /// Each of them, by its name (E050).
    Each,
    /// By the check of the operator, which takes no call there, under this
    /// code.
    ByItsOwn(&'static str),
    /// It holds no expression.
    Nothing,
}
use Refused::{ByItsOwn, Each, Nothing};

/// The number of the calls `nosuch0()`, `nosuch1()`, ... in `source`.
fn calls_in(source: &str) -> usize {
    let mut calls = 0;
    while source.contains(&format!("nosuch{calls}(")) {
        calls += 1;
    }
    calls
}

fn check(source: &str, expected: &Refused) {
    let found = errors_in(source);
    let calls = calls_in(source);
    match expected {
        Each => {
            assert!(calls > 0, "{source}");
            assert_eq!(
                refused(&found),
                (0..calls).collect::<Vec<_>>(),
                "{source}\n{found:#?}"
            );
        }
        ByItsOwn(code) => {
            assert!(calls > 0, "{source}");
            assert!(
                found.iter().any(|d| d.code == Some(*code)),
                "{code}\n{source}\n{found:#?}"
            );
            assert!(
                refused(&found).is_empty(),
                "refused once\n{source}\n{found:#?}"
            );
        }
        Nothing => assert_eq!(calls, 0, "{source}"),
    }
}

/// The operators of the streams of `program`, a `.fork()` path's included.
fn operators(program: &Program) -> Vec<&StreamOp> {
    fn of<'a>(ops: &'a [StreamOp], out: &mut Vec<&'a StreamOp>) {
        for op in ops {
            out.push(op);
            if let StreamOp::Fork(paths) = op {
                for path in paths {
                    of(&path.ops, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    for stmt in &program.statements {
        if let Stmt::StreamDecl { ops, .. } = &stmt.node {
            of(ops, &mut out);
        }
    }
    out
}

/// A program for each operator, with a call wherever it takes an expression.
const OPERATORS: &[(&str, Refused)] = &[
    ("A.where(nosuch0())", Each),
    ("A.select(a: nosuch0(), b: nosuch1(), c)", Each),
    ("A.window(nosuch0())", ByItsOwn("E061")),
    ("A.window(5m, sliding: nosuch0())", ByItsOwn("E061")),
    ("A.window(session: nosuch0())", ByItsOwn("E061")),
    (
        "A.window(5).aggregate(a: sum(nosuch0()), b: count(distinct(nosuch1())), \
         c: max(x + nosuch2()) - min(nosuch3()))",
        Each,
    ),
    ("A.window(5).aggregate(a: nosuch0(x))", ByItsOwn("E070")),
    ("A.window(5).aggregate(a: 1 + nosuch0(x))", ByItsOwn("E070")),
    (
        "A.window(5).aggregate(a: count()).having(a > nosuch0())",
        Each,
    ),
    ("A.partition_by(nosuch0())", ByItsOwn("E092")),
    ("A.order_by(nosuch0())", ByItsOwn("E090")),
    ("A.limit(nosuch0())", ByItsOwn("E090")),
    ("A.distinct(nosuch0())", ByItsOwn("E090")),
    ("A.map(nosuch0())", ByItsOwn("E090")),
    ("A.filter(nosuch0())", ByItsOwn("E090")),
    ("A.tap(a: nosuch0(), b: nosuch1())", Each),
    ("A.print(nosuch0(), nosuch1())", Each),
    ("A.log(message: \"m\", data: nosuch0())", Each),
    ("A.emit(a: nosuch0(), b: nosuch1())", Each),
    ("A.emit as T(a: nosuch0())", Each),
    (
        "A.to(Out, topic: \"t.\" + nosuch0(x), qos: nosuch1())",
        ByItsOwn("E061"),
    ),
    ("A.pattern(p: events => nosuch0() > len(events))", Each),
    ("A.concurrent(workers: nosuch0())", ByItsOwn("E090")),
    ("A.process(nosuch0())", Each),
    ("A.on_error(nosuch0())", ByItsOwn("E090")),
    ("A.collect()", Nothing),
    (
        "join(A, B).on(A.k == nosuch0(B.k)).window(1m)",
        ByItsOwn("E016"),
    ),
    (
        "A as a -> B where nosuch0() as b -> all C where c.x > nosuch1() as c -> D as d\n    \
         .within(1m)",
        Each,
    ),
    (
        "A as a -> each B where nosuch0() as b\n    .within(1m)",
        Each,
    ),
    (
        "A as a -> strict B where nosuch0() as b\n    .within(1m)",
        Each,
    ),
    (
        "A as a -> strict all strict B where nosuch0() as b\n    .within(1m)",
        Each,
    ),
    (
        "A as a -> all B where nosuch0() as b until C where nosuch1()\n    .within(1m)",
        Each,
    ),
    ("A as a -> B as b\n    .within(nosuch0())", ByItsOwn("E061")),
    (
        "A as a -> B as b\n    .not(C where nosuch0(a.x))\n    .within(1m)",
        Each,
    ),
    ("A.fork(p: .where(nosuch0()))", ByItsOwn("E090")),
    ("A.any(2)", Nothing),
    ("A.all()", Nothing),
    ("A.first()", Nothing),
    ("A.context(c)", Nothing),
    ("A.watermark(out_of_order: nosuch0())", ByItsOwn("E061")),
    ("A.allowed_lateness(nosuch0())", ByItsOwn("E061")),
    (
        "A as a -> all B as b\n    .within(1m)\n    .trend_aggregate(n: sum_trends(nosuch0()))",
        ByItsOwn("E090"),
    ),
    (
        "A.score(model: \"m.onnx\", inputs: [x], outputs: [y])",
        Nothing,
    ),
    (
        "A as a -> B as b\n    .within(1m)\n    .forecast(confidence: nosuch0())",
        ByItsOwn("E090"),
    ),
    ("A.enrich(Api, key: nosuch0(), fields: [t])", Each),
    (
        "A.alert(webhook: \"https://example.com\", message: nosuch0())",
        Each,
    ),
    (
        "A as a -> B as b\n    .stnm()\n    .each()\n    .latest()\n    .within(1m)",
        Nothing,
    ),
];

#[test]
fn a_call_is_looked_at_in_every_operator() {
    let mut kinds = BTreeSet::new();
    for (stream, expected) in OPERATORS {
        let source = format!("stream S = {stream}\n");
        check(&source, expected);
        let program = parse(&source).unwrap();
        for op in operators(&program) {
            kinds.insert(variant_of(op));
        }
    }
    let mut every = variants("StreamOp");
    // `.to(expression)`: no text gives one.
    assert!(every.remove("ToExpr"));
    assert_eq!(kinds, every, "a program with each operator");
}

/// A program for each source, with a call wherever it takes an expression.
const SOURCES: &[(&str, Refused)] = &[
    ("A", Nothing),
    ("A as a", Nothing),
    ("A where nosuch0() as a", Each),
    ("A.from(In, topic: nosuch0())", ByItsOwn("E061")),
    ("all A as a -> B as b\n    .within(1m)", Nothing),
    (
        "all A as a until C where nosuch0() -> B as b\n    .within(1m)",
        Each,
    ),
    (
        "sequence(a: A where nosuch0(), b: B where a.x > nosuch1())",
        Each,
    ),
    ("sequence(a: A, b: B.within(nosuch0()))", ByItsOwn("E020")),
    (
        "merge(stream L = A.where(nosuch0()), stream R = B.where(nosuch1()))",
        Each,
    ),
    (
        "join(stream L = A.on(L.k == nosuch0(R.k)), stream R = B).window(1m)",
        ByItsOwn("E016"),
    ),
    ("timer(nosuch0())", ByItsOwn("E102")),
    ("timer(5s, initial_delay: nosuch0())", ByItsOwn("E102")),
];

#[test]
fn a_call_is_looked_at_in_every_source() {
    let mut kinds = BTreeSet::new();
    for (stream, expected) in SOURCES {
        let source = format!("stream S = {stream}\n");
        check(&source, expected);
        for stmt in parse(&source).unwrap().statements {
            if let Stmt::StreamDecl { source, .. } = stmt.node {
                kinds.insert(variant_of(&source));
            }
        }
    }
    assert_eq!(
        kinds,
        variants("StreamSource"),
        "a program with each source"
    );
}

/// A program for each statement, with a call wherever it takes an
/// expression.
const STATEMENTS: &[(&str, Refused)] = &[
    (
        "connector C = mqtt (host: nosuch0(), port: 1883)",
        ByItsOwn("E061"),
    ),
    ("stream S = A.where(nosuch0())", Each),
    ("event A:\n    x: int", Nothing),
    ("type T = int", Nothing),
    ("let x = nosuch0()\nvar y = nosuch1()", Each),
    ("const X = nosuch0()", Each),
    (
        "fn f(x: int) -> int:\n    let y = nosuch0(x)\n    var z = 1\n    z := nosuch1(y)\n    \
         nosuch2(z)\n    return nosuch3(z)",
        Each,
    ),
    (
        "fn f(x: int):\n    if nosuch0(x):\n        emit T(a: nosuch1(x))\n    \
         elif nosuch2(x):\n        return nosuch3(x)\n    else:\n        return nosuch4(x)",
        Each,
    ),
    (
        "fn f(x: int):\n    for y in nosuch0(x):\n        nosuch1(y)\n        break",
        Each,
    ),
    (
        "fn f(x: int):\n    while nosuch0(x):\n        nosuch1(x)\n        continue\n    return",
        Each,
    ),
    ("config c {\n    a: 1\n}", Nothing),
    ("context c (cores: [0, 1])", Nothing),
    ("import \"other.vpl\"", Nothing),
    ("import fn f(x: int) -> int from \"f.wasm\"", Nothing),
    ("var x = 1\nx := nosuch0()", Each),
    (
        "pattern P = A where nosuch0() as a -> all B where nosuch1() as b within 1m",
        Each,
    ),
    (
        "pattern P = A as a -> each B where nosuch0() as b within 1m",
        Each,
    ),
    (
        "pattern P = A as a -> strict B where nosuch0() as b within 1m",
        Each,
    ),
    (
        "pattern P = A as a -> strict all strict B where nosuch0() as b within 1m",
        Each,
    ),
    (
        "pattern P = all A where nosuch0() as a until C where nosuch1() within 1m",
        Each,
    ),
    (
        "pattern P = (A where nosuch0() as a) and (B where nosuch1() as b) within 1m",
        Each,
    ),
    (
        "pattern P = A as a -> B as b within nosuch0()",
        ByItsOwn("E061"),
    ),
];

#[test]
fn a_call_is_looked_at_in_every_statement() {
    fn kinds_of(statements: &[Spanned<Stmt>], out: &mut BTreeSet<String>) {
        for stmt in statements {
            out.insert(variant_of(&stmt.node));
            match &stmt.node {
                Stmt::FnDecl { body, .. } | Stmt::For { body, .. } | Stmt::While { body, .. } => {
                    kinds_of(body, out);
                }
                Stmt::If {
                    then_branch,
                    elif_branches,
                    else_branch,
                    ..
                } => {
                    kinds_of(then_branch, out);
                    for (_, branch) in elif_branches {
                        kinds_of(branch, out);
                    }
                    if let Some(branch) = else_branch {
                        kinds_of(branch, out);
                    }
                }
                _ => {}
            }
        }
    }
    let mut kinds = BTreeSet::new();
    for (source, expected) in STATEMENTS {
        let source = format!("{source}\n");
        check(&source, expected);
        kinds_of(&parse(&source).unwrap().statements, &mut kinds);
    }
    assert_eq!(kinds, variants("Stmt"), "a program with each statement");
}

/// Every built-in function has a signature, in the order they are listed,
/// and so has each function of a step's events that is no built-in.
#[test]
fn every_function_has_a_signature() {
    let names: Vec<&str> = SIGNATURES.iter().map(|s| s.name).collect();
    let (built_in, others) = names.split_at(BUILTIN_FUNCTIONS.len());
    assert_eq!(built_in, BUILTIN_FUNCTIONS);
    for name in others {
        assert!(OVER_A_STEP.contains(name), "{name}");
    }
    for name in OVER_A_STEP {
        assert!(names.contains(name), "{name}");
    }
    for s in SIGNATURES {
        assert!(s.least >= 1, "{s:?}");
        assert!(s.most.is_none_or(|most| most >= s.least), "{s:?}");
        // The usage shows the call with the least arguments first.
        let shown = &s.usage[s.name.len() + 1..s.usage.find(')').unwrap()];
        assert!(s.usage.starts_with(&format!("{}(", s.name)), "{s:?}");
        let commas = shown.matches(',').count();
        assert!(
            commas + 1 == s.least || s.name == "coalesce" || matches!(s.name, "min" | "max"),
            "{s:?}"
        );
    }
}

/// A call of each built-in, as a function and as a method, with each number
/// of arguments from none to one past the most it reads: refused outside its
/// signature (E051), and nowhere else.
#[test]
fn a_built_in_is_called_with_the_arguments_it_reads() {
    for s in SIGNATURES {
        let most = s.most.unwrap_or(4);
        for given in 0..=most + 1 {
            let fits = given >= s.least && s.most.is_none_or(|most| given <= most);
            let args: Vec<String> = (0..given).map(|i| format!("x{i}")).collect();
            let call = format!("{}({})", s.name, args.join(", "));
            let source = format!("stream S = A\n    .emit(v: {call})\n");
            let found = errors_in(&source);
            let wrong = found.iter().filter(|d| d.code == Some("E051")).count();
            // An aggregate function with none is one written out of its
            // place (E053).
            let aggregate = varpulis_core::validate::builtins::is_aggregate_function(s.name);
            if given == 0 && aggregate {
                assert_eq!(wrong, 0, "{call}");
                assert!(found.iter().any(|d| d.code == Some("E053")), "{call}");
            } else {
                assert_eq!(wrong, usize::from(!fits), "{call}\n{found:#?}");
            }
            if given == 0 || OVER_A_STEP.contains(&s.name) {
                continue;
            }
            let call = format!("x0.{}({})", s.name, args[1..].join(", "));
            let source = format!("stream S = A\n    .emit(v: {call})\n");
            let found = errors_in(&source);
            let wrong = found.iter().filter(|d| d.code == Some("E051")).count();
            assert_eq!(wrong, usize::from(!fits), "{call}\n{found:#?}");
        }
        // A named argument: the engine reads them in order.
        if s.least == 1 && !OVER_A_STEP.contains(&s.name) {
            let source = format!("stream S = A\n    .emit(v: {}(value: x0))\n", s.name);
            let found = errors_in(&source);
            assert!(
                found.len() == 1 && found[0].code == Some("E051"),
                "{source}\n{found:#?}"
            );
        }
    }
    assert!(signature("nosuch").is_none());
}
