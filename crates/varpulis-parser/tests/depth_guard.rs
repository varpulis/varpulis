//! A deep tree must be refused with an error, never built.
//!
//! A stack overflow aborts the process: no error, no unwinding, nothing the
//! parser's guard thread can catch. `if c then 1 else if ...`, `2 ** 2 ** ...`
//! and `a => a => ...` recursed in pest itself; `x + x + ...`, `x.a.a...` and
//! `x[0][0]...` were flat for pest but left-deep in the AST, and overflowed
//! later, in folding, validation, compilation, evaluation or `Drop`; nested
//! `for`/`while`/`fn` blocks did both. Each is generated here from 10 to a
//! million levels: the parse must succeed or say why it refused, with the
//! position of the construct in the caller's source, and stay fast.

use std::time::{Duration, Instant};

use varpulis_core::ast::{Expr, Stmt};
use varpulis_core::types::Type;
use varpulis_parser::{parse, ParseError};

const HEAD: &str = "event Order:\n    x: float\n    c: bool\n\n";

fn emit(expr: &str) -> String {
    format!("{HEAD}stream S = Order\n    .where(x > 0.0)\n    .emit(v: {expr})\n")
}

/// Nested blocks, one space of indentation each, so the source stays
/// quadratic only in small depths.
fn blocks(header: &str, n: usize) -> String {
    let mut out = format!("{HEAD}fn f() -> int:\n");
    for depth in 1..=n {
        out.push_str(&" ".repeat(depth));
        out.push_str(header);
        out.push('\n');
    }
    out.push_str(&" ".repeat(n + 1));
    out.push_str("return 1\n return 1\n");
    out
}

/// Every construct, its source at depth `n`, and the text the error must
/// point at when it is refused (alternatives split by `|`).
fn constructs(n: usize) -> Vec<(&'static str, String, &'static str)> {
    let mut all = vec![
        ("else if", emit(&format!("{}1", "if c then 1 else ".repeat(n))), "if"),
        ("**", emit(&format!("{}2", "2 ** ".repeat(n))), "**"),
        ("=>", emit(&format!("{}1", "a => ".repeat(n))), "=>"),
        ("+", emit(&format!("{}x", "x + ".repeat(n))), "+"),
        ("or", emit(&format!("{}x", "x or ".repeat(n))), "or"),
        (
            "== or",
            emit(&format!("{}c", "x == 1.0 or ".repeat(n))),
            "or|==",
        ),
        (".member", emit(&format!("x{}", ".a".repeat(n))), "."),
        ("call", emit(&format!("x{}", "()".repeat(n))), "("),
        ("index", emit(&format!("x{}", "[0]".repeat(n))), "["),
        (
            "where",
            format!("{HEAD}stream S = Order as a\n    -> Order where {}x > 0.0 as b\n    .within(10s)\n    .emit(v: a.x)\n", "x + ".repeat(n)),
            "+",
        ),
        (
            "->",
            format!("{HEAD}pattern P = {}Order within 10s\n", "Order -> ".repeat(n)),
            "->",
        ),
        // A newline does not end an expression.
        (
            "multiline +",
            format!("{HEAD}const k = 1\n{}", "+ 1\n".repeat(n)),
            "+",
        ),
        // A timestamp's `-` belongs to it; the ones after it do not.
        (
            "timestamp -",
            emit(&format!("@2026-01-01{}", "-x".repeat(n))),
            "-",
        ),
    ];
    // Blocks are quadratic in source size.
    if n <= 3000 {
        all.push(("for", blocks("for i in [1]:", n), "for|in|["));
        all.push(("while", blocks("while false:", n), "while"));
        all.push(("fn", blocks("fn g() -> int:", n), "fn|(|->|int"));
    }
    all
}

#[test]
fn deep_constructs_are_refused_with_their_position() {
    for n in [10, 100, 1_000, 10_000, 100_000, 1_000_000] {
        for (name, source, at) in constructs(n) {
            let started = Instant::now();
            let result = parse(&source);
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_secs(10),
                "{name} at {n}: {elapsed:?}"
            );
            let Err(error) = result else {
                assert!(n <= 100, "{name} at {n} was accepted");
                continue;
            };
            let message = error.to_string();
            assert!(
                message.contains("nesting exceeds"),
                "{name} at {n}: {message}"
            );
            let ParseError::InvalidToken { position, .. } = error else {
                panic!("{name} at {n}: {error:?}");
            };
            assert!(
                at.split('|').any(|at| source[position..].starts_with(at)),
                "{name} at {n}: points at {:?}",
                &source[position..(position + 20).min(source.len())]
            );
        }
    }
}

#[test]
fn real_depths_are_accepted() {
    for (name, source, _) in constructs(10) {
        assert!(parse(&source).is_ok(), "{name}: {:?}", parse(&source).err());
    }
    // 31 `else if` fit; an `if` counts eight levels, pest re-entering the
    // whole expression grammar for each.
    assert!(parse(&emit(&format!("{}1", "if c then 1 else ".repeat(31)))).is_ok());
    // Operands do not stack: 200 alternatives of a Sigma-style rule, each
    // with its own accesses and call, are 200 levels.
    let rule = format!(
        "{HEAD}stream S = Order\n    .where({}false)\n    .emit(v: x)\n",
        "Image.lower().contains(\"x\") or ".repeat(200)
    );
    assert!(parse(&rule).is_ok(), "{:?}", parse(&rule).err());
    // A comparison per alternative does not stack: 250 alternatives of
    // `a == "x" or ...` are 250 levels, not 500.
    let alternatives = emit(&format!("{}false", "x == 1.0 or ".repeat(250)));
    assert!(
        parse(&alternatives).is_ok(),
        "{:?}",
        parse(&alternatives).err()
    );
    // A name that starts with a keyword is a name: `ifX` costs what `x`
    // costs, not what an `if` does.
    let names = emit(&format!("{}x", "ifX + order_id + ".repeat(100)));
    assert!(parse(&names).is_ok(), "{:?}", parse(&names).err());
    // Siblings do not stack either: wide is not deep.
    let wide = emit(&format!("[{}1]", "x + x, ".repeat(20_000)));
    assert!(parse(&wide).is_ok(), "{:?}", parse(&wide).err());
    let mut many = HEAD.to_string();
    for i in 0..10_000 {
        many.push_str(&format!("const k{i} = {i} + {i} * 2\n"));
    }
    assert!(parse(&many).is_ok());
    // A float's `.` and exponent sign are not operators.
    assert!(parse(&emit(&format!("{}1.5e+3", "1.5e+3 * ".repeat(200)))).is_ok());
}

#[test]
fn the_limit_is_on_depth_through_brackets_and_blocks() {
    // 100 levels outside a call, 100 inside it: 200 deep, accepted.
    let ok = emit(&format!("{}f({}x)", "x + ".repeat(100), "x + ".repeat(100)));
    assert!(parse(&ok).is_ok(), "{:?}", parse(&ok).err());
    // 150 and 150: refused, though neither part is deep alone.
    let deep = emit(&format!("{}f({}x)", "x + ".repeat(150), "x + ".repeat(150)));
    assert!(parse(&deep).is_err());
    // A call closed before the operators still counts below them.
    let deep = emit(&format!("f({}x){}", "x + ".repeat(150), " + x".repeat(150)));
    assert!(parse(&deep).is_err());
}

// ----------------------------------------------------------------------
// A type nests as brackets do
// ----------------------------------------------------------------------

/// `inner` in `n` types, each an `open` ... `close` around the next.
fn nested(n: usize, open: &str, inner: &str, close: &str) -> String {
    format!("{}{inner}{}", open.repeat(n), close.repeat(n))
}

/// The type a `let` declares.
fn declared(source: &str) -> Type {
    let program = parse(source).unwrap_or_else(|e| panic!("{e}\n{source}"));
    match &program.statements[0].node {
        Stmt::VarDecl { ty: Some(ty), .. } => ty.clone(),
        other => panic!("expected a typed `let`, got {other:?}"),
    }
}

/// The text the nesting error points at in `source`, and the error.
fn nesting_refusal(source: &str) -> (&str, String) {
    match parse(source) {
        Err(ParseError::InvalidToken { position, message }) => (&source[position..], message),
        other => panic!("expected the nesting error, got {other:?}\n{source}"),
    }
}

const TOO_DEEP: &str = "Nesting depth exceeds maximum of 10 levels";

#[test]
fn a_type_nests_ten_levels_and_no_more() {
    let stream = |inner| Type::Stream(Box::new(inner));
    let ten = (0..10).fold(Type::Int, |ty, _| stream(ty));
    // `>>` closes two, and blanks, comments and line ends change nothing.
    for (open, close) in [
        ("Stream<", ">"),
        ("Stream <", " >"),
        ("Stream /* < */\n<", "\n    >"),
    ] {
        let accepted = format!("let x: {} = null\n", nested(10, open, "int", close));
        assert_eq!(declared(&accepted), ten, "{open}");
        let refused = format!("let x: {} = null\n", nested(11, open, "int", close));
        let (at, message) = nesting_refusal(&refused);
        assert_eq!(message, TOO_DEEP);
        assert!(at.starts_with("<int"), "{at}");
    }
    // Nor does a `=` right after the last one.
    let source = format!("let x: {}= null\n", nested(10, "Stream<", "int", ">"));
    assert_eq!(declared(&source), ten);
    // Every bracket of a type is a level, whatever stands beside it. One type
    // more around the others is accepted until there is an eleventh level,
    // which is what is refused.
    for (before, open, close, after) in [
        ("Stream<", "[", "]", ">"),
        ("[[[[", "Stream<", ">", "]]]]"),
        ("", "Stream<[", "]>", ""),
        ("", "Stream<{str: ", "}>", ""),
        ("", "Stream<{Trade: ", "}>", ""),
        ("", "Stream<(int, ", ")>", ""),
        ("", "Stream<(int?, Trade?, ", ")>", ""),
        ("", "Stream<(Stream<Stream<int>>, ", ")>", ""),
        ("", "Stream<({_a: [int]}, (int, int), ", ")>", ""),
        ("", "Stream<[{str: (int, Stream<", ">)}]>", ""),
    ] {
        for end in [" = null", "= null"] {
            for n in 1.. {
                let ty = nested(n, open, "int", close);
                let source = format!("let x: {before}{ty}{after}{end}\n");
                let mut levels = 0;
                let eleventh = source.find(|c: char| {
                    match c {
                        '<' | '[' | '{' | '(' => levels += 1,
                        '>' | ']' | '}' | ')' => levels -= 1,
                        _ => {}
                    }
                    levels == 11
                });
                if let Some(at) = eleventh {
                    let (refused, message) = nesting_refusal(&source);
                    assert_eq!((refused, message.as_str()), (&source[at..], TOO_DEEP));
                    break;
                }
                declared(&source);
            }
        }
    }
}

/// Every place that reads a type is bounded: each of these holds a type
/// twelve levels deep.
#[test]
fn a_type_is_bounded_wherever_it_stands() {
    let deep = nested(12, "Stream<", "int", ">");
    for source in [
        format!("event E:\n    a: {deep}\n"),
        format!("event E:\n    a: int\n    b: {deep}?\n"),
        format!("type T = {deep}\n"),
        format!("type T:\n    a: {deep}\n"),
        format!("stream S: {deep} = E\n"),
        format!("var x: {deep} = 1\n"),
        format!("const x: {deep} = 1\n"),
        format!("fn f(a: int, b: {deep}):\n    return 1\n"),
        format!("fn f() -> {deep}:\n    return 1\n"),
        format!("fn f():\n    let x: {deep} = 1\n    return x\n"),
        format!("import fn f(a: {deep}) -> int from \"f.wasm\"\n"),
        format!("import fn f(a: int) -> {deep} from \"f.wasm\"\n"),
        format!("let f = a => {{ let x: {deep} = 1\n a }}\n"),
    ] {
        let (at, message) = nesting_refusal(&source);
        assert_eq!(message, TOO_DEEP, "{source}");
        // A parameter's type is in the parenthesis of the list, a level too.
        assert!(
            at.starts_with("<Stream<int") || at.starts_with("<Stream<Stream<int"),
            "{at}"
        );
    }
}

/// Types side by side do not nest, however many they are.
#[test]
fn types_side_by_side_do_not_nest() {
    let nine = nested(9, "Stream<", "int", ">");
    let mut source = String::from("event E:\n");
    for i in 0..30 {
        source += &format!("    a{i}: {nine}\n    b{i}: Stream<E>?\n");
    }
    let params: Vec<String> = (0..30).map(|i| format!("p{i}: {nine}")).collect();
    source += &format!("fn f({}) -> {nine}:\n    return 1\n", params.join(", "));
    source += &format!(
        "type T = {{str: ({})}}\n",
        vec!["Stream<int>"; 30].join(", ")
    );
    assert_eq!(parse(&source).unwrap().statements.len(), 3);
}

/// `Stream` names a field as well: `Stream < 5` is a comparison, not a
/// type, and comparisons side by side do not nest.
#[test]
fn a_field_named_stream_is_compared_as_any_other() {
    for (one, joined_by) in [
        ("Stream < 5", " and "),
        ("Stream < limit", " or "),
        ("Stream < -1", " and not "),
        ("(Stream < x)", " or "),
        ("f(Stream < x, a.Stream < \"b\")", " and "),
        ("[Stream < x][0]", " and "),
        ("Stream < `c-d`", " or "),
        ("Stream < x.y", " and "),
        ("Stream < f(x)", " and "),
        ("Stream <= x", " and "),
        ("Stream << 2 < x", " and "),
        ("Stream > x", " and "),
        ("x < Stream", " and "),
    ] {
        let source = format!(
            "stream S = E\n    .where({})\n",
            vec![one; 25].join(joined_by)
        );
        assert!(parse(&source).is_ok(), "{one}: {:?}", parse(&source).err());
    }
    // A chain of `if`s, whose words follow the compared name.
    let chain = "if Stream < a then b else ".repeat(20);
    assert!(parse(&format!("let x = {chain} c\n")).is_ok());
    // One to a line.
    let lines = "let x = Stream < y\n".repeat(30);
    let program = parse(&lines).unwrap();
    assert_eq!(program.statements.len(), 30);
    assert!(matches!(
        &program.statements[29].node,
        Stmt::VarDecl {
            value: Expr::Binary { .. },
            ..
        }
    ));
    // The brackets of what it is compared with nest as deep as elsewhere,
    // whether or not a type could hold them, and before a `>>` too.
    for (open, inner, close, after) in [
        ("(", "1", ")", ""),
        ("(", "x", ")", ""),
        ("[", "x", "]", ""),
        ("(", "x", ")", " >> 2"),
        ("[", "x", "]", " >> 2 >> y"),
        ("{k: ", "x", "}", ""),
        ("f(y, ", "x", ")", ""),
        ("(Stream < ", "x", ")", ""),
        ("(Stream < ", "x", " >> 2)", ""),
        ("(Stream < x >> ", "y", ")", ""),
    ] {
        for field in ["Stream", "Price"] {
            let source = |n: usize| {
                let nest = nested(n, open, inner, close).replace("Stream", field);
                // A type above says nothing of the comparison.
                format!("let t: [Stream<int>] = null\nlet x = {field} < {nest}{after}\n")
            };
            assert!(parse(&source(10)).is_ok(), "{}", source(10));
            let refused = source(11);
            assert_eq!(nesting_refusal(&refused).1, TOO_DEEP, "{refused}");
        }
    }
    // Nor does it count around a type in the block of a lambda.
    let ty = nested(8, "Stream<", "int", ">");
    let source = format!("let f = Stream < (a => {{ let b: {ty} = 1\n b }})\n");
    assert!(
        parse(&source).is_ok(),
        "{:?}\n{source}",
        parse(&source).err()
    );
}

/// The most copies of `one`, side by side, that `wrap` makes a program of.
fn most(one: &str, wrap: impl Fn(&str) -> String) -> usize {
    let accepted = |n: usize| parse(&wrap(&one.repeat(n))).is_ok();
    let (mut fits, mut past) = (1, 300);
    assert!(accepted(fits) && !accepted(past), "{one}");
    while past - fits > 1 {
        let middle = usize::midpoint(fits, past);
        if accepted(middle) {
            fits = middle;
        } else {
            past = middle;
        }
    }
    fits
}

/// The levels a comparison and a type add to the tree are the same whether
/// `Stream<` or another name or bracket writes them.
#[test]
fn a_stream_bracket_counts_in_the_depth_of_the_tree() {
    let filter = |alternatives: &str| emit(&format!("{alternatives}c"));
    for alternative in [
        "Stream < 1.0 or ",
        "Stream <= 1.0 or ",
        "Stream << 2 or ",
        "Stream << 2 < x or ",
        "Stream < x >> 2 or ",
        "Stream > 1.0 or ",
    ] {
        assert_eq!(
            most(alternative, filter),
            most(&alternative.replace("Stream", "Price"), filter),
            "{alternative}"
        );
    }
    // A type in the block of a lambda, under others.
    let typed = |open: &str, close: &str| {
        let ty = nested(8, open, "int", close);
        most("a => ", |lambdas| {
            format!("let f = {lambdas}{{ let x: {ty} = 1\n x }}\n")
        })
    };
    assert_eq!(typed("Stream<", ">"), typed("[", "]"));
}

/// A `Stream<` that nothing closes is an unmatched bracket.
#[test]
fn a_type_left_open_is_an_unmatched_bracket() {
    let open = |n: usize| format!("let x: {}", "Stream<".repeat(n));
    let refused = open(7);
    let (at, message) = nesting_refusal(&refused);
    assert_eq!(
        (at, message.as_str()),
        ("<", "Too many unmatched open brackets (7); maximum is 6")
    );
    let error = parse(&open(6)).unwrap_err().to_string();
    assert!(!error.contains("unmatched"), "{error}");
}
