//! A lambda's block holds `let` and `var` declarations, then the expression
//! that gives the lambda's value. The parser refuses anything else in it,
//! where it starts: a statement the block does not hold, an expression
//! before the last, and a block that does not end with an expression, on its
//! closing brace. The error is the first in source order, ahead of an error
//! inside the statement it names or further down. A block it takes gives an
//! `Expr::Block` of its declarations and its expression, or the expression
//! alone.

use varpulis_core::ast::{BinOp, Expr, Stmt};
use varpulis_core::validate::diagnostic_position;
use varpulis_parser::{parse, ParseError};

const HOLDS: &str =
    "the block holds `let` and `var` declarations, then the expression that gives its value";
const IN_A_FN: &str = "write the statements in a `fn` and call it from the lambda";
const AT_TOP_LEVEL: &str = "write it at the top level of the program";

/// `let f = x => {`, the lines of `body` indented under it, then `}`.
fn block(body: &str) -> String {
    let mut src = String::from("let f = x => {\n");
    for line in body.lines() {
        src.push_str("    ");
        src.push_str(line);
        src.push('\n');
    }
    src.push_str("}\n");
    src
}

/// `fn w(x: float) -> float:`, the lines of `body` indented under it: a
/// body that holds any statement.
fn in_a_fn(body: &str) -> String {
    let mut src = String::from("fn w(x: float) -> float:\n");
    for line in body.lines() {
        src.push_str("    ");
        src.push_str(line);
        src.push('\n');
    }
    src
}

/// The error `src` is refused with: its message, its hint, and its line and
/// column, after checking that its byte position is `at` and agrees with
/// them.
fn refusal(src: &str, at: usize) -> (String, String, (usize, usize)) {
    match parse(src) {
        Err(ParseError::Located {
            line,
            column,
            position,
            message,
            hint,
        }) => {
            assert_eq!(position, at, "{src}: {message}");
            assert_eq!(diagnostic_position(src, position), (line, column), "{src}");
            (message, hint.expect("a hint"), (line, column))
        }
        other => panic!("{src}: expected a located parse error, got {other:?}"),
    }
}

/// The lambda `let f = ...` holds, in a program of that one statement.
fn lambda_of(src: &str) -> Expr {
    let program = parse(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    match &program.statements[..] {
        [stmt] => match &stmt.node {
            Stmt::VarDecl { value, .. } => value.clone(),
            other => panic!("{src}: {other:?}"),
        },
        other => panic!("{src}: {other:?}"),
    }
}

fn ident(name: &str) -> Expr {
    Expr::Ident(name.to_string())
}

fn binary(op: BinOp, left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

fn lambda(params: &[&str], body: Expr) -> Expr {
    Expr::Lambda {
        params: params.iter().map(|p| p.to_string()).collect(),
        body: Box::new(body),
    }
}

/// Each statement a lambda's block does not hold is refused where it starts,
/// with what it is and what to write in its place. Each body is written as
/// a line of its own, then `x`.
#[test]
fn each_statement_a_block_does_not_hold_is_refused_where_it_starts() {
    let cases: &[(&str, &str, &str, &str)] = &[
        (
            "const k = 2",
            "const k",
            "a `const`",
            "write `let`: in a block, `let` names a value for the rest of the block",
        ),
        (
            "var c = x\nc := c + 1",
            "c :=",
            "an assignment `:=`",
            IN_A_FN,
        ),
        (
            "if x > 1:\n    x",
            "if x",
            "an `if` block",
            "for a value, write an `if` expression, `if c then x else y`; \
             for statements, write them in a `fn` and call it from the lambda",
        ),
        ("for i in 0..2:\n    i", "for i", "a `for` loop", IN_A_FN),
        ("while x > 5:\n    x", "while x", "a `while` loop", IN_A_FN),
        (
            "return x",
            "return x",
            "a `return`",
            "end the block with the value, without `return`; for a `return` \
             before the end, write the statements in a `fn` and call it from the lambda",
        ),
        ("break", "break", "a `break`", IN_A_FN),
        ("continue", "continue", "a `continue`", IN_A_FN),
        (
            "emit Big(v: x)",
            "emit Big",
            "an `emit`",
            "write it in a `fn` that a `.process()` calls: an `emit` makes an event there",
        ),
        (
            "fn h(a: int) -> int:\n    return a",
            "fn h",
            "a `fn` declaration",
            "declare the `fn` at the top level of the program, and call it from the lambda",
        ),
        (
            "stream U = T",
            "stream U",
            "a `stream` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "event E:\n    a: int",
            "event E",
            "an `event` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "type K = int",
            "type K",
            "a `type` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "pattern P = T -> T",
            "pattern P",
            "a `pattern` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "connector C = mqtt(host: \"h\")",
            "connector C",
            "a `connector` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "context c",
            "context c",
            "a `context` declaration",
            AT_TOP_LEVEL,
        ),
        (
            "config:\n    a: 1",
            "config:",
            "a `config` block",
            AT_TOP_LEVEL,
        ),
        (
            "import \"other.vpl\"",
            "import \"",
            "an `import`",
            AT_TOP_LEVEL,
        ),
        (
            "import fn h(a: int) -> int from \"m.wasm\"",
            "import fn",
            "an `import`",
            AT_TOP_LEVEL,
        ),
    ];
    for &(body, starts, what, hint) in cases {
        let src = block(&format!("{body}\nx"));
        let at = src.find(starts).unwrap();
        let (message, given, _) = refusal(&src, at);
        assert_eq!(
            message,
            format!("{what} in a lambda's block: {HOLDS}"),
            "{src}"
        );
        assert_eq!(given, hint, "{src}");
    }
}

/// An expression before the last is refused where it starts: only the last
/// one gives the block's value. A `let` after the block's expression makes
/// that expression one before the last.
#[test]
fn an_expression_before_the_last_is_refused_where_it_starts() {
    for (body, starts) in [
        ("g(x)\nx", "g(x)"),
        ("let y = x\ny * 2\ny", "y * 2"),
        ("x + 1\nlet y = 2", "x + 1"),
        ("x\nreturn x", "x\n    return"),
    ] {
        let src = block(body);
        let (message, hint, _) = refusal(&src, src.find(starts).unwrap());
        assert_eq!(
            message,
            "an expression before the end of a lambda's block: \
             only the last one gives the block's value",
            "{src}"
        );
        assert_eq!(
            hint,
            "name its value with `let` for the rest of the block to read, \
             or write the statements in a `fn` and call it from the lambda",
            "{src}"
        );
    }
    // On one line, as in a stream's operator.
    let src = "let f = x => { log(x) x }";
    refusal(src, src.find("log").unwrap());
}

/// A block that does not end with an expression is refused on its closing
/// brace, an empty one included. The error for an empty block says that a
/// `{` right after `=>` opens a block, and what to write for null or for an
/// empty map; both give what it says.
#[test]
fn a_block_that_does_not_end_with_an_expression_is_refused_on_its_closing_brace() {
    let declarations_only = block("let y = x");
    for src in [declarations_only.as_str(), "let f = x => { var c = 1 }"] {
        let (message, hint, _) = refusal(src, src.rfind('}').unwrap());
        assert_eq!(
            message,
            format!("a lambda's block that does not end with an expression: {HOLDS}"),
            "{src}"
        );
        assert_eq!(
            hint, "end the block with the expression that gives the lambda's value",
            "{src}"
        );
    }
    for src in ["let f = x => {}", "let f = x => { }", "let f = x => {\n}\n"] {
        let (message, hint, _) = refusal(src, src.rfind('}').unwrap());
        assert_eq!(
            message,
            format!("an empty lambda's block: {HOLDS}"),
            "{src}"
        );
        assert_eq!(
            hint,
            "a `{` right after `=>` opens a block: write `=> null` for a lambda \
             that gives null, or `=> ({})` for one that gives an empty map",
            "{src}"
        );
    }
    assert_eq!(lambda_of("let f = x => null"), lambda(&["x"], Expr::Null));
    assert_eq!(
        lambda_of("let f = x => ({})"),
        lambda(&["x"], Expr::Map(vec![]))
    );
}

/// The first line the block does not hold is the one refused, at the line
/// and column an editor counts, inside a stream, a nested lambda's block
/// and a block written after comments and blank lines.
#[test]
fn the_first_line_the_block_does_not_hold_is_refused_at_its_line_and_column() {
    let src = "event T:\n    xs: [int]\n\nstream S = T\n    .emit(v: xs.map(x => {\n        \
               let y = x * 2\n        const k = 3\n        emit Big(v: y)\n        y\n    }).first())\n";
    let (message, _, place) = refusal(src, src.find("const").unwrap());
    assert!(
        message.starts_with("a `const` in a lambda's block"),
        "{message}"
    );
    assert_eq!(place, (7, 9));

    let src = "let f = x => {\n    let g = y => {\n        # the inner block\n\n        \
               y := y + 1\n        y\n    }\n    g\n}\n";
    let (message, _, place) = refusal(src, src.find("y :=").unwrap());
    assert!(message.starts_with("an assignment `:=`"), "{message}");
    assert_eq!(place, (5, 9));

    let src = "let f = x => { let y = x return y }";
    let (message, _, place) = refusal(src, src.find("return").unwrap());
    assert!(message.starts_with("a `return`"), "{message}");
    assert_eq!(place, (1, 26));
}

/// The first line the block does not hold is refused ahead of a nested
/// lambda's block further down that refuses a line of its own: here, after
/// an expression before the last.
#[test]
fn a_first_line_before_a_nested_refusal_an_expression_before_the_last() {
    let src = "let f = x => {\n    log(x)\n    let g = q => {\n        const c = 1\n        \
               q\n    }\n    g(x)\n}\n";
    let (message, _, place) = refusal(src, src.find("log").unwrap());
    assert!(
        message.starts_with("an expression before the end of a lambda's block"),
        "{message}"
    );
    assert_eq!(place, (2, 5));
}

/// An `if` block the block does not hold is refused where it starts, ahead
/// of a nested lambda's block in its body that refuses a line of its own.
#[test]
fn a_first_line_before_a_nested_refusal_an_if_block() {
    let src = "let f = x => {\n    if x > 1:\n        let g = q => { const c = 1 q }\n    x\n}\n";
    let (message, _, place) = refusal(src, src.find("if x").unwrap());
    assert!(
        message.starts_with("an `if` block in a lambda's block"),
        "{message}"
    );
    assert_eq!(place, (2, 5));
}

/// A `return` is refused where it starts, ahead of a nested lambda's block
/// in its value that refuses a line of its own.
#[test]
fn a_first_line_before_a_nested_refusal_a_return() {
    let src =
        "let f = x => {\n    return [x].map(q => {\n        const c = 1\n        q\n    })\n}\n";
    let (message, _, place) = refusal(src, src.find("return").unwrap());
    assert!(
        message.starts_with("a `return` in a lambda's block"),
        "{message}"
    );
    assert_eq!(place, (2, 5));
}

/// A statement the block does not hold is refused where it starts, with its
/// own message, ahead of an error inside it: here `1.0e999`, past the
/// floats, in each statement that holds an expression or a config value. In
/// a function's body, the same statement gives the error inside it.
#[test]
fn a_statement_the_block_does_not_hold_is_refused_ahead_of_an_error_inside_it() {
    let cases: &[(&str, &str, &str)] = &[
        ("const k = 1.0e999", "const k", "a `const`"),
        ("var c = x\nc := 1.0e999", "c :=", "an assignment `:=`"),
        ("if x > 1.0e999:\n    x", "if x", "an `if` block"),
        ("for i in [1.0e999]:\n    i", "for i", "a `for` loop"),
        ("while x > 1.0e999:\n    x", "while x", "a `while` loop"),
        ("return 1.0e999", "return", "a `return`"),
        ("emit Big(v: 1.0e999)", "emit Big", "an `emit`"),
        (
            "fn h(a: int) -> float:\n    return 1.0e999",
            "fn h",
            "a `fn` declaration",
        ),
        (
            "stream U = T.emit(v: 1.0e999)",
            "stream U",
            "a `stream` declaration",
        ),
        (
            "pattern P = T -> T within 1.0e999",
            "pattern P",
            "a `pattern` declaration",
        ),
        (
            "connector C = mqtt(host: \"h\", qos: 1.0e999)",
            "connector C",
            "a `connector` declaration",
        ),
        ("config:\n    a: 1.0e999", "config:", "a `config` block"),
    ];
    for &(body, starts, what) in cases {
        let alone = in_a_fn(body);
        let (message, _, _) = refusal(&alone, alone.find("1.0e999").unwrap());
        assert_eq!(message, "`1.0e999` is past the floats", "{alone}");

        let src = block(&format!("{body}\nx"));
        let (message, _, _) = refusal(&src, src.find(starts).unwrap());
        assert_eq!(
            message,
            format!("{what} in a lambda's block: {HOLDS}"),
            "{src}"
        );
    }
}

/// An error inside a declaration or inside the block's expression is the
/// block's error, where it sits. An expression before the last is refused
/// where it starts, ahead of an error inside it.
#[test]
fn an_error_inside_a_declaration_or_the_expression_is_the_blocks_error() {
    for body in ["let y = 1.0e999\ny", "var y = x\ny * 1.0e999"] {
        let src = block(body);
        let (message, _, _) = refusal(&src, src.find("1.0e999").unwrap());
        assert_eq!(message, "`1.0e999` is past the floats", "{src}");
    }
    let src = block("[1.0e999]\nx");
    let (message, _, _) = refusal(&src, src.find("[1.0e999]").unwrap());
    assert!(
        message.starts_with("an expression before the end of a lambda's block"),
        "{message}"
    );
}

/// A block of declarations and an expression gives an `Expr::Block` of
/// them, and a block of one expression gives that expression alone.
#[test]
fn a_block_of_declarations_and_an_expression_gives_its_tree() {
    let doubled = binary(BinOp::Mul, ident("x"), Expr::Int(2));
    assert_eq!(
        lambda_of("let f = x => { let y = x * 2 y + 1 }"),
        lambda(
            &["x"],
            Expr::Block {
                stmts: vec![("y".to_string(), None, doubled.clone(), false)],
                result: Box::new(binary(BinOp::Add, ident("y"), Expr::Int(1))),
            }
        )
    );
    // Written on lines of their own, with comments and a blank line.
    assert_eq!(
        lambda_of(&block(
            "# twice x\nlet y = x * 2\n\nvar z = y  # kept\nz + 1"
        )),
        lambda(
            &["x"],
            Expr::Block {
                stmts: vec![
                    ("y".to_string(), None, doubled.clone(), false),
                    ("z".to_string(), None, ident("y"), true),
                ],
                result: Box::new(binary(BinOp::Add, ident("z"), Expr::Int(1))),
            }
        )
    );
    // No declaration: the expression alone, as `x => x * 2`.
    assert_eq!(
        lambda_of("let f = x => { x * 2 }"),
        lambda_of("let f = x => x * 2")
    );
    assert_eq!(lambda_of(&block("x * 2")), lambda(&["x"], doubled));
    // An `if` expression ends a block.
    assert_eq!(
        lambda_of("let f = x => { if x > 0 then 1 else 2 }"),
        lambda_of("let f = x => if x > 0 then 1 else 2")
    );
    // Two parameters, and a nested lambda with its own block.
    assert_eq!(
        lambda_of("let f = (a, b) => { let s = a + b s * 2 }"),
        lambda(
            &["a", "b"],
            Expr::Block {
                stmts: vec![(
                    "s".to_string(),
                    None,
                    binary(BinOp::Add, ident("a"), ident("b")),
                    false
                )],
                result: Box::new(binary(BinOp::Mul, ident("s"), Expr::Int(2))),
            }
        )
    );
    assert_eq!(
        lambda_of(&block("let g = y => {\n    let z = y + 1\n    z\n}\ng(x)")),
        lambda(
            &["x"],
            Expr::Block {
                stmts: vec![(
                    "g".to_string(),
                    None,
                    lambda(
                        &["y"],
                        Expr::Block {
                            stmts: vec![(
                                "z".to_string(),
                                None,
                                binary(BinOp::Add, ident("y"), Expr::Int(1)),
                                false
                            )],
                            result: Box::new(ident("z")),
                        }
                    ),
                    false
                )],
                result: Box::new(Expr::Call {
                    func: Box::new(ident("g")),
                    args: vec![varpulis_core::ast::Arg::Positional(ident("x"))],
                }),
            }
        )
    );
    // Braces that hold a map's entries are a map.
    assert_eq!(
        lambda_of("let f = x => { \"a\": 1 }"),
        lambda(&["x"], Expr::Map(vec![("a".to_string(), Expr::Int(1))]))
    );
}
