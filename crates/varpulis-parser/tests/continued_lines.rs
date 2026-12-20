//! A line that starts with `(`, `[` or `-` continues the expression above it
//! as a call, an index or a subtraction when it is indented further than the
//! line where its statement starts. Indented no further, it is refused where
//! it starts, in every kind of block, with how to write either reading. The
//! error is the first in source order. Inside a bracket its statement
//! opened, a line goes on as written, and so does a line that starts with
//! `->` or with a sign that cannot start a statement.

use varpulis_core::ast::{BinOp, Expr, Stmt};
use varpulis_core::validate::diagnostic_position;
use varpulis_parser::{parse, ParseError};

/// The three signs, what a line that starts with each would make of the
/// expression above it, and a line that starts with it.
const SIGNS: [(&str, &str, &str); 3] = [
    ("(", "a call", "(1)"),
    ("[", "an index", "[0]"),
    ("-", "a subtraction", "-1"),
];

/// The message and the hint of a line refused for `sign`, read as `reading`.
fn expected(sign: &str, reading: &str) -> (String, String) {
    (
        format!("a line that starts with `{sign}` would continue the line above as {reading}"),
        format!(
            "indent it further than the line where the statement starts to continue \
             the statement; to start a statement, begin it otherwise: for a value, \
             `return` in a `fn`, a `let`, or the expression written so that it does \
             not start with `{sign}`"
        ),
    )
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

/// `src` is refused where the first of its lines whose code is `line`
/// starts, as a line that starts with `sign` and would be read as `reading`.
fn refused_at_line(src: &str, line: &str, sign: &str, reading: &str) {
    let at = line_start_of(src, line);
    let (message, hint, _) = refusal(src, at);
    assert_eq!((message, hint), expected(sign, reading), "{src}");
}

/// Where `line`, as the code of a line of `src`, starts.
fn line_start_of(src: &str, line: &str) -> usize {
    let mut at = 0;
    for text in src.split_inclusive('\n') {
        let code = text.trim_start();
        if code.trim_end() == line {
            return at + (text.len() - code.len());
        }
        at += text.len();
    }
    panic!("{src}: no line {line:?}")
}

/// The statements of `src`, which must parse.
fn statements(src: &str) -> Vec<Stmt> {
    match parse(src) {
        Ok(program) => program.statements.into_iter().map(|s| s.node).collect(),
        Err(e) => panic!("{src}: {e}"),
    }
}

/// The value of the first statement of `src`, a `let`.
fn let_value(src: &str) -> Expr {
    match statements(src).remove(0) {
        Stmt::VarDecl { value, .. } => value,
        other => panic!("{src}: {other:?}"),
    }
}

fn ident(name: &str) -> Expr {
    Expr::Ident(name.to_string())
}

fn sub(left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        op: BinOp::Sub,
        left: Box::new(left),
        right: Box::new(right),
    }
}

/// An expression before the last in a lambda's block, whose next line starts
/// with `-` or `(` as far indented, is not read as one expression with it.
#[test]
fn c_an_expression_before_the_last_joined_to_the_next_line() {
    for src in [
        "let f = x => {\n    log(x)\n    -x\n}\n",
        "let f = x => {\n    let a = x * 2\n    a\n    (a + 1)\n}\n",
    ] {
        assert!(
            parse(src).is_err(),
            "{src}: taken as {:?}",
            parse(src).map(|p| p.statements)
        );
    }
}

/// Each sign, in each kind of block, indented as far as the line where its
/// statement starts: refused where it starts.
#[test]
fn each_sign_in_each_block_is_refused_where_it_starts() {
    let blocks: [(&str, &str); 9] = [
        ("the top level", "let a = b\n{line}\n"),
        (
            "a `fn` body",
            "fn w(x: int) -> int:\n    let y = x\n    {line}\n    return y\n",
        ),
        (
            "an `if` body",
            "fn w(x: int) -> int:\n    if x > 0:\n        let y = x\n        {line}\n        \
             return y\n    return 0\n",
        ),
        (
            "an `else` body",
            "fn w(x: int) -> int:\n    if x > 0:\n        return 1\n    else:\n        \
             let y = x\n        {line}\n        return y\n    return 0\n",
        ),
        (
            "a `for` body",
            "fn w(xs: [int]) -> int:\n    for x in xs:\n        let y = x\n        {line}\n    \
             return 0\n",
        ),
        (
            "a `while` body",
            "fn w(x: int) -> int:\n    while x > 0:\n        x := x\n        {line}\n    \
             return 0\n",
        ),
        (
            "a lambda's block",
            "let f = x => {\n    let y = x\n    {line}\n    y\n}\n",
        ),
        (
            "a lambda's block, its last expression",
            "let f = x => {\n    let y = x\n    y\n    {line}\n}\n",
        ),
        (
            "a lambda's block in a stream",
            "stream S = T\n    .emit(v: xs.map(x => {\n        x\n        {line}\n    }))\n",
        ),
    ];
    for (_, template) in blocks {
        for (sign, reading, line) in SIGNS {
            let src = template.replace("{line}", line);
            refused_at_line(&src, line, sign, reading);
        }
    }
}

/// The other statements that hold an expression: a `const`, an assignment,
/// a `return`, an expression, a stream's `where` and a pattern's `where`
/// and `within`; and a slice, an index too.
#[test]
fn each_statement_that_holds_an_expression_is_refused() {
    for (src, line, sign, reading) in [
        ("const C = 100\n-1\n", "-1", "-", "a subtraction"),
        ("a := b\n(1)\n", "(1)", "(", "a call"),
        (
            "fn w(x: int) -> int:\n    return x\n    -1\n",
            "-1",
            "-",
            "a subtraction",
        ),
        (
            "fn w(x: int) -> int:\n    g(x)\n    (x)\n    return x\n",
            "(x)",
            "(",
            "a call",
        ),
        (
            "fn w(xs: [int]) -> [int]:\n    let a = xs\n    [1:2]\n    return a\n",
            "[1:2]",
            "[",
            "an index",
        ),
        (
            "stream S = T where x > 1\n-1\n    .emit(v: x)\n",
            "-1",
            "-",
            "a subtraction",
        ),
        (
            "pattern P = A where x > 1\n-1 -> B within 5m\n",
            "-1 -> B within 5m",
            "-",
            "a subtraction",
        ),
        (
            "pattern P = A -> B\nwithin 5m\n- 1m\n",
            "- 1m",
            "-",
            "a subtraction",
        ),
        ("let f = x => x * 2\n(3)\n", "(3)", "(", "a call"),
    ] {
        refused_at_line(src, line, sign, reading);
    }
}

/// A lambda's block whose last line is joined into a `let`: the error is
/// the joined line's, where it starts, not the block's on its closing brace.
#[test]
fn a_last_line_joined_into_a_let_is_refused_where_it_starts() {
    let src = "let f = x => {\n    let y = x * 2\n    (y + 1) * 3\n}\n";
    let (message, _, place) = refusal(src, src.find("(y").unwrap());
    assert_eq!(message, expected("(", "a call").0);
    assert_eq!(place, (3, 5));
}

/// A line indented less than the line where its statement starts is
/// refused too, and so is one below blank and comment lines, after CRLF
/// line ends or tabs.
#[test]
fn a_line_indented_less_or_below_comments_is_refused() {
    for (src, line, sign, reading) in [
        ("    let a = b\n-1\n", "-1", "-", "a subtraction"),
        (
            "let f = x => {\n    let a = x\n  (a)\n    a\n}\n",
            "(a)",
            "(",
            "a call",
        ),
        (
            "let a = b\n# a (note\n\n/* [ */\n-1\n",
            "-1",
            "-",
            "a subtraction",
        ),
        ("let a = b\r\n-1\r\n", "-1", "-", "a subtraction"),
        (
            "fn w(x: int) -> int:\n\tlet y = x\n\t-1\n\treturn y\n",
            "-1",
            "-",
            "a subtraction",
        ),
    ] {
        refused_at_line(src, line, sign, reading);
    }
    // In a declaration loop, at the place in the loop's body.
    let src = "for i in 0..2:\n    let a{i} = b\n    -1\n";
    let (_, _, place) = refusal(src, src.find("-1").unwrap());
    assert_eq!(place, (3, 5));
}

/// A declaration loop's variable that starts a line stands for its value:
/// a negative value makes a line that starts with `-`.
#[test]
fn a_loop_variable_that_stands_for_a_negative_number_is_refused() {
    let src = "for i in -2..0:\n    let a = 1\n    {i}\n";
    let (message, _, place) = refusal(src, src.find("{i}").unwrap());
    assert_eq!(message, expected("-", "a subtraction").0);
    assert_eq!(place, (3, 5));
}

/// The indentation that counts is that of the line where the statement
/// starts, also when the statement starts after other code on it.
#[test]
fn the_line_where_the_statement_starts_counts() {
    let src = "let f = x => { x\n-1 }\n";
    refused_at_line(src, "-1 }", "-", "a subtraction");
    let src = "let f = x => { x\n    -1 }\n";
    let Expr::Lambda { body, .. } = let_value(src) else {
        panic!("{src}")
    };
    assert_eq!(*body, sub(ident("x"), Expr::Int(1)));
}

/// Indented further than the line where its statement starts, a line
/// continues the statement.
#[test]
fn a_line_indented_further_continues_its_statement() {
    assert_eq!(
        let_value("let a = b\n    -1\n"),
        sub(ident("b"), Expr::Int(1))
    );
    assert_eq!(
        let_value("let a = b\n    (1)\n"),
        Expr::Call {
            func: Box::new(ident("b")),
            args: vec![varpulis_core::ast::Arg::Positional(Expr::Int(1))],
        }
    );
    assert_eq!(
        let_value("let a = b\n    [0]\n"),
        Expr::Index {
            expr: Box::new(ident("b")),
            index: Box::new(Expr::Int(0)),
        }
    );
    // In each kind of block: the program parses.
    for src in [
        "fn w(x: int) -> int:\n    let y = x\n        -1\n    return y\n",
        "fn w(x: int) -> int:\n    if x > 0:\n        let y = x\n            -1\n        return y\n    return 0\n",
        "let f = x => {\n    let y = x\n        -1\n    y\n}\n",
        "stream S = T\n    .emit(v: xs.map(x => {\n        x\n            -1\n    }))\n",
    ] {
        statements(src);
    }
}

/// Inside a bracket its statement opened, a line goes on as written, a
/// bracket in a comment before it included; and a lambda's block inside a
/// bracket has statements of its own.
#[test]
fn a_line_inside_a_bracket_goes_on() {
    assert_eq!(
        let_value("let a = h(b\n-1)\n"),
        Expr::Call {
            func: Box::new(ident("h")),
            args: vec![varpulis_core::ast::Arg::Positional(sub(
                ident("b"),
                Expr::Int(1)
            ))],
        }
    );
    assert_eq!(
        let_value("let a = [b\n-1]\n"),
        Expr::Array(vec![sub(ident("b"), Expr::Int(1))])
    );
    assert_eq!(
        let_value("let a = (b\n-1)\n"),
        sub(ident("b"), Expr::Int(1))
    );
    for src in [
        "let a = h( # )\nb\n-1)\n",
        "let a = h( /* ] */\nb\n-1)\n",
        "let a = {\"k\": b\n-1}\n",
        "stream S = T\n    .emit(v: x\n    -1)\n",
        "stream S = T\n    .where(x\n    (1))\n",
    ] {
        statements(src);
    }
    let src = "stream S = T\n    .emit(v: xs.map(x => {\n        x\n        -1\n    }))\n";
    refused_at_line(src, "-1", "-", "a subtraction");
}

/// A bracket the statement opened and closed before the line does not
/// hold it: a lambda's parameters.
#[test]
fn a_bracket_closed_before_the_line_does_not_hold_it() {
    refused_at_line("let f = (x) => x\n-1\n", "-1", "-", "a subtraction");
}

/// A line that starts with `->`, `+`, `.` or another sign that cannot start
/// a statement goes on, and so does a sign after other code on its line.
/// Each program also has a line that starts with `-` in a bracket.
#[test]
fn other_lines_go_on() {
    for src in [
        "stream S = A\n-> B\n    .emit(x: 1)\n",
        "stream S = A where x > 1\n-> B where y > 2\n    .emit(x: 1)\n",
        "pattern P = A\n-> B\nwithin 5m\n",
        "stream S = A\n.where(x > h(1\n-1))\n",
    ] {
        statements(src);
    }
    assert_eq!(
        let_value("let a = b\n+ 1\nlet c = h(d\n-1)\n"),
        Expr::Binary {
            op: BinOp::Add,
            left: Box::new(ident("b")),
            right: Box::new(Expr::Int(1)),
        }
    );
    assert_eq!(
        let_value("    let a = b +\n1 - 2\nlet c = h(d\n-1)\n"),
        sub(
            Expr::Binary {
                op: BinOp::Add,
                left: Box::new(ident("b")),
                right: Box::new(Expr::Int(1)),
            },
            Expr::Int(2)
        )
    );
}

/// The error is the first in source order: a joined line ahead of a
/// statement a lambda's block does not hold further down, and behind one
/// above it; ahead of a number the parser cannot read, which has no place.
#[test]
fn the_first_error_in_source_order() {
    let src =
        "let f = x => {\n    let a = x\n    (a)\n    let g = q => {\n        const c = 1\n        \
               q\n    }\n    g(a)\n}\n";
    refused_at_line(src, "(a)", "(", "a call");

    let src = "let f = x => {\n    const c = 1\n    let a = x\n    (a)\n    a\n}\n";
    let (message, _, _) = refusal(src, src.find("const").unwrap());
    assert!(
        message.starts_with("a `const` in a lambda's block"),
        "{message}"
    );

    let src = "let a = 99999999999999999999\n-1\n";
    refused_at_line(src, "-1", "-", "a subtraction");
}
