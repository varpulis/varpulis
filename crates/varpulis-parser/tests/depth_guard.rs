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

use varpulis_core::ast::Stmt;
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
// A stream of streams
// ----------------------------------------------------------------------

/// `inner` in `n` types, each an `open` ... `close` around the next.
fn nested(n: usize, open: &str, inner: &str, close: &str) -> String {
    format!("{}{inner}{}", open.repeat(n), close.repeat(n))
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

/// A stream's type is a level of the tree in another's, as a bracket is,
/// and has no limit of its own.
#[test]
fn a_stream_in_a_streams_type_is_a_level_of_the_tree() {
    let twelve = (0..12).fold(Type::Int, |ty, _| Type::Stream(Box::new(ty)));
    for (open, close) in [
        ("Stream<", ">"),
        ("Stream <", " >"),
        ("Stream /* < */\n<", "\n    >"),
    ] {
        let source = format!("let x: {}= null\n", nested(12, open, "int", close));
        let program = parse(&source).unwrap_or_else(|e| panic!("{e}\n{source}"));
        assert!(
            matches!(&program.statements[0].node, Stmt::VarDecl { ty: Some(ty), .. } if *ty == twelve),
            "{source}"
        );
    }
    // In the block of a lambda, under others: eight leave as many of them as
    // eight brackets do.
    let lambdas = |open: &str, close: &str| {
        let ty = nested(8, open, "int", close);
        most("a => ", |lambdas| {
            format!("let f = {lambdas}{{ let x: {ty} = 1\n x }}\n")
        })
    };
    let brackets = lambdas("[", "]");
    assert_eq!(lambdas("Stream<", " >"), brackets);
    assert_eq!(lambdas("Stream /* a */ <\n", " >"), brackets);
    // Side by side they do not stack.
    let mut source = String::from("event E:\n");
    for i in 0..200 {
        source += &format!("    a{i}: Stream<Stream<int>>?\n");
    }
    source += &format!(
        "type T = {{str: ({})}}\n",
        vec!["Stream<Stream<int>>"; 200].join(", ")
    );
    assert_eq!(parse(&source).unwrap().statements.len(), 2);
}

/// `Stream` names a field as well: `Stream < 5` is a comparison, which adds
/// to the depth what `Stream == 5` does.
#[test]
fn a_field_named_stream_is_compared_as_any_other() {
    let filter = |alternatives: &str| emit(&format!("{alternatives}c"));
    for alternative in [
        "Stream < 1.0 or ",
        "Stream << 2 < x or ",
        "Stream < x >> 2 or ",
        "x < Stream or ",
        "Stream < Stream or ",
        "x < Stream and Stream < 2 or ",
        "(x < Stream) or ",
        "f(x < Stream, Stream < x) or ",
    ] {
        assert_eq!(
            most(alternative, filter),
            most(&alternative.replace(" < ", " == "), filter),
            "{alternative}"
        );
    }
}
