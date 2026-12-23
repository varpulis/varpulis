//! A line that starts with `(`, `[` or `-` continues the statement above it
//! when it is indented further than the line where that statement starts:
//! with the same blanks and more. Indented no further, it is refused where
//! it starts when the statement could end without it, in every kind of
//! block, with how to write either reading: a call's arguments, an index, a
//! subtraction, or another part of the statement, such as `timer`'s
//! duration or a `return`'s value. A line in the body of a declaration loop
//! continues no statement from outside the body, nor one after the loop a
//! statement of the body, whatever the line starts with. The error is the first in
//! source order. Inside a bracket its statement opened, a line goes on as
//! written, and so does a line that starts with `->` or with a sign that
//! cannot start a statement, and a line its statement cannot end without.

use varpulis_core::ast::{BinOp, Expr, Stmt};
use varpulis_core::validate::diagnostic_position;
use varpulis_parser::{parse, ParseError};

/// The three signs, what a line that starts with each would make of the
/// statement above it, and a line that starts with it.
const SIGNS: [(&str, &str, &str); 3] = [
    ("(", "a call", "(1)"),
    ("[", "an index", "[0]"),
    ("-", "a subtraction", "-1"),
];

/// Where a statement stands, for what its hint offers to start one there.
#[derive(Debug, Clone, Copy)]
enum Place {
    TopLevel,
    Function,
    Block,
}
use Place::*;

/// The message of a line that starts with `sign` and would continue the
/// statement on line `from`, read as `reading`, or as another part of it
/// when `reading` is empty.
fn message(sign: &str, from: usize, reading: &str) -> String {
    let mut message =
        format!("a line that starts with `{sign}` would continue the statement on line {from}");
    if !reading.is_empty() {
        message += &format!(" as {reading}");
    }
    message
}

/// What the hint offers to start a statement in `place`.
fn forms(sign: &str, place: Place) -> String {
    match place {
        TopLevel => "for a value, a `let`".to_string(),
        Function => format!(
            "for a value, `return`, a `let`, or the expression written so that it does not \
             start with `{sign}`"
        ),
        Block => format!(
            "for a value, a `let`, or the expression written so that it does not start with \
             `{sign}`"
        ),
    }
}

/// The hint for such a line in `place`.
fn hint(sign: &str, from: usize, place: Place) -> String {
    format!(
        "indent it further than line {from} to continue the statement; to start a statement, \
         begin it otherwise: {}",
        forms(sign, place)
    )
}

/// The hint for a line in the body of a declaration loop.
fn loop_hint() -> String {
    format!(
        "a line in the body of a `for` loop continues only a statement that starts in the \
         body, for the same value of the loop's variable; to start a statement, begin it \
         otherwise: {}",
        forms("", TopLevel)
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
/// starts, as a line that would continue the statement on line `from`,
/// read as `reading`, with the hint for `place`.
fn refused_at_line(src: &str, line: &str, from: usize, reading: &str, place: Place) {
    let sign = &line[..1];
    let refused = refusal(src, line_start_of(src, line));
    assert_eq!(
        (refused.0, refused.1),
        (message(sign, from, reading), hint(sign, from, place)),
        "{src}"
    );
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
/// statement starts: refused where it starts, with the forms that start a
/// statement there.
#[test]
fn each_sign_in_each_block_is_refused_where_it_starts() {
    let blocks: [(&str, &str, Place); 9] = [
        ("the top level", "let a = b\n{line}\n", TopLevel),
        (
            "a `fn` body",
            "fn w(x: int) -> int:\n    let y = x\n    {line}\n    return y\n",
            Function,
        ),
        (
            "an `if` body",
            "fn w(x: int) -> int:\n    if x > 0:\n        let y = x\n        {line}\n        \
             return y\n    return 0\n",
            Function,
        ),
        (
            "an `else` body",
            "fn w(x: int) -> int:\n    if x > 0:\n        return 1\n    else:\n        \
             let y = x\n        {line}\n        return y\n    return 0\n",
            Function,
        ),
        (
            "a `for` body",
            "fn w(xs: [int]) -> int:\n    for x in xs:\n        let y = x\n        {line}\n    \
             return 0\n",
            Function,
        ),
        (
            "a `while` body",
            "fn w(x: int) -> int:\n    while x > 0:\n        x := x\n        {line}\n    \
             return 0\n",
            Function,
        ),
        (
            "a lambda's block",
            "let f = x => {\n    let y = x\n    {line}\n    y\n}\n",
            Block,
        ),
        (
            "a lambda's block, its last expression",
            "let f = x => {\n    let y = x\n    y\n    {line}\n}\n",
            Block,
        ),
        (
            "a lambda's block in a stream",
            "stream S = T\n    .emit(v: xs.map(x => {\n        x\n        {line}\n    }))\n",
            Block,
        ),
    ];
    for (_, template, place) in blocks {
        for (_, reading, line) in SIGNS {
            let src = template.replace("{line}", line);
            // The statement is on the line above.
            let from = diagnostic_position(&src, line_start_of(&src, line)).0 - 1;
            refused_at_line(&src, line, from, reading, place);
        }
    }
}

/// The other statements that hold an expression: a `const`, an assignment,
/// a `return`, an expression, a stream's `where` and a pattern's `where`
/// and `within`; and a slice, an index too.
#[test]
fn each_statement_that_holds_an_expression_is_refused() {
    for (src, line, from, reading, place) in [
        ("const C = 100\n-1\n", "-1", 1, "a subtraction", TopLevel),
        ("a := b\n(1)\n", "(1)", 1, "a call", TopLevel),
        (
            "fn w(x: int) -> int:\n    return x\n    -1\n",
            "-1",
            2,
            "a subtraction",
            Function,
        ),
        (
            "fn w(x: int) -> int:\n    g(x)\n    (x)\n    return x\n",
            "(x)",
            2,
            "a call",
            Function,
        ),
        (
            "fn w(xs: [int]) -> [int]:\n    let a = xs\n    [1:2]\n    return a\n",
            "[1:2]",
            2,
            "an index",
            Function,
        ),
        (
            "stream S = T where x > 1\n-1\n    .emit(v: x)\n",
            "-1",
            1,
            "a subtraction",
            TopLevel,
        ),
        (
            "stream S = T where x > b\n(1)\n",
            "(1)",
            1,
            "a call",
            TopLevel,
        ),
        ("let a = xs.map\n(f)\n", "(f)", 1, "a call", TopLevel),
        (
            "stream S = T where x > b\n[0]\n",
            "[0]",
            1,
            "an index",
            TopLevel,
        ),
        (
            "pattern P = A where x > 1\n-1 -> B within 5m\n",
            "-1 -> B within 5m",
            1,
            "a subtraction",
            TopLevel,
        ),
        (
            "pattern P = A -> B\nwithin 5m\n- 1m\n",
            "- 1m",
            1,
            "a subtraction",
            TopLevel,
        ),
        ("let f = x => x * 2\n(3)\n", "(3)", 1, "a call", TopLevel),
    ] {
        refused_at_line(src, line, from, reading, place);
    }
}

/// A `(` that a stream source reads, `timer`'s, on a line of its own as far
/// indented as the stream in a `fn`'s body: `stream S = timer` is a
/// statement without it.
#[test]
fn f_timer_a_stream_source_paren_line_in_a_fn_body() {
    let src = "fn w():\n    stream S = timer\n    (5s)\n";
    refused_at_line(src, "(5s)", 2, "", Function);
}

/// Whatever part of the statement the line would be: a stream source's
/// bracket, a context's parameters, a `return`'s value. The statement could
/// end without it, before a comment too.
#[test]
fn any_part_the_statement_could_end_without_is_refused() {
    for (src, line, from, place) in [
        ("stream S = timer\n(5s)\n", "(5s)", 1, TopLevel),
        ("stream S = merge\n(A, B)\n", "(A, B)", 1, TopLevel),
        ("stream S = join\n(A, B)\n", "(A, B)", 1, TopLevel),
        ("context c\n(cores: [0])\n", "(cores: [0])", 1, TopLevel),
        (
            "fn w(x: int) -> int:\n    return\n    -x\n",
            "-x",
            2,
            Function,
        ),
        (
            "fn w(x: int) -> [int]:\n    return\n    [x]\n",
            "[x]",
            2,
            Function,
        ),
        ("stream S = timer # every\n(5s)\n", "(5s)", 1, TopLevel),
        ("stream S = timer /* every */\n(5s)\n", "(5s)", 1, TopLevel),
    ] {
        refused_at_line(src, line, from, "", place);
    }
}

/// A lambda's block whose last line is joined into a `let`: the error is
/// the joined line's, where it starts, not the block's on its closing brace.
#[test]
fn a_last_line_joined_into_a_let_is_refused_where_it_starts() {
    let src = "let f = x => {\n    let y = x * 2\n    (y + 1) * 3\n}\n";
    let (refused, _, place) = refusal(src, src.find("(y").unwrap());
    assert_eq!(refused, message("(", 2, "a call"));
    assert_eq!(place, (3, 5));
}

/// A line indented less than the line where its statement starts is
/// refused too, and so is one below blank and comment lines, after CRLF
/// line ends or tabs.
#[test]
fn a_line_indented_less_or_below_comments_is_refused() {
    for (src, line, from, reading, place) in [
        ("    let a = b\n-1\n", "-1", 1, "a subtraction", TopLevel),
        (
            "let f = x => {\n    let a = x\n  (a)\n    a\n}\n",
            "(a)",
            2,
            "a call",
            Block,
        ),
        (
            "let a = b\n# a (note\n\n/* [ */\n-1\n",
            "-1",
            1,
            "a subtraction",
            TopLevel,
        ),
        ("let a = b\r\n-1\r\n", "-1", 1, "a subtraction", TopLevel),
        (
            "fn w(x: int) -> int:\n\tlet y = x\n\t-1\n\treturn y\n",
            "-1",
            2,
            "a subtraction",
            Function,
        ),
    ] {
        refused_at_line(src, line, from, reading, place);
    }
    // In a declaration loop, at the place in the loop's body.
    let src = "for i in 0..2:\n    let a{i} = b\n    -1\n";
    let (_, _, place) = refusal(src, src.find("-1").unwrap());
    assert_eq!(place, (3, 5));
}

/// A line's first code decides, past a comment that starts the line, and is
/// on the line where that comment starts, however many lines it takes.
#[test]
fn a_sign_after_a_comment_that_starts_the_line_is_refused() {
    for src in [
        "let a = b\n/* c */ -1\n",
        "let a = b\n/* c\n*/ -1\n",
        "let a = b\n/* c\n    */ -1\n",
        "  let a = b\n  /* c\n\n      */ /* d */ -1\n",
        "let a = b /* c\n*/\n-1\n",
    ] {
        let (refused, _, _) = refusal(src, src.find("-1").unwrap());
        assert_eq!(refused, message("-", 1, "a subtraction"), "{src}");
    }
    // Indented further, or after a comment that starts no line.
    for src in [
        "let a = b\n    /* c */ -1\n",
        "let a = b\n    /* c\n*/ -1\n",
        "/* c\n    */ let a = b\n  -1\n",
        "let a = b /* c */ -1\n",
        "let a = b /* c\n*/ -1\n",
        "let a = b /* c\n    */ -1\n",
    ] {
        assert_eq!(let_value(src), sub(ident("b"), Expr::Int(1)), "{src}");
    }
}

/// A declaration loop's variable that starts a line stands for its value:
/// a negative value makes a line that starts with `-`, named as written.
#[test]
fn a_loop_variable_that_stands_for_a_negative_number_is_refused() {
    let src = "for i in -2..0:\n    let a = 1\n    {i}\n";
    let (refused, _, place) = refusal(src, src.find("{i}").unwrap());
    assert_eq!(
        refused,
        "a line that starts with `{i}` would continue the statement on line 2 as a \
         subtraction when `{i}` is -2"
    );
    assert_eq!(place, (3, 5));
}

/// A line in the body of a declaration loop continues no statement from
/// outside the body: not the one above the `for` line, however far the body
/// is indented, nor one of the body's copy for another value, nor that of
/// an enclosing loop's body. The body's own statements go on.
#[test]
fn f_loop_body_does_not_join_the_statement_above_the_loop() {
    for (src, line, from, reading) in [
        ("let a = b\nfor i in 0..2:\n    (1)\n", "(1)", 1, "a call"),
        (
            "let a = b\nfor i in 0..1:\n    - 1\n",
            "- 1",
            1,
            "a subtraction",
        ),
        (
            "stream S = T where x > b\nfor i in 0..1:\n    -1\n",
            "-1",
            1,
            "a subtraction",
        ),
        (
            "const c = b\nfor i in 0..1:\n    -1\n    let a{i} = c\n",
            "-1",
            1,
            "a subtraction",
        ),
        ("let a = b +\nfor i in 0..1:\n    -1\n", "-1", 1, ""),
        (
            "for r in 0..2:\n    let x{r} = b\n    for c in 0..2:\n        -1\n",
            "-1",
            2,
            "a subtraction",
        ),
        (
            "let a = b\nfor r in 0..2:\n    (1)\n    for c in 0..1:\n        let y{r} = 1\n",
            "(1)",
            1,
            "a call",
        ),
    ] {
        let (refused, hint, _) = refusal(src, line_start_of(src, line));
        assert_eq!(refused, message(&line[..1], from, reading), "{src}");
        assert_eq!(hint, loop_hint(), "{src}");
    }
    let src = "let a = b\nfor i in -1..0:\n    {i}\n";
    let (refused, _, place) = refusal(src, src.find("{i}").unwrap());
    assert_eq!(
        refused,
        "a line that starts with `{i}` would continue the statement on line 1 as a \
         subtraction when `{i}` is -1"
    );
    assert_eq!(place, (3, 5));
    for src in [
        "for i in 0..2:\n    let a{i} = b\n        -1\n",
        "for i in 0..2:\n    let a{i} = h(b\n    -1)\n",
        "for i in 0..2:\n    let a{i} = 1\nlet c = d\n    -1\n",
    ] {
        statements(src);
    }
}

/// A statement is whole in one copy of a declaration loop's body, or outside
/// the loop. No line goes on across the edge of what a loop writes, whatever
/// it starts with: neither in the body with a statement that starts above the
/// loop or in the copy before, nor after the loop with a statement of its body.
/// It is the same between a loop and one in its body.
#[test]
fn no_statement_goes_on_across_the_edge_of_a_loop() {
    let above = "write it above the loop to continue that statement: a line in the body of a \
                 `for` loop continues only a statement that starts in the body, for the same value \
                 of the loop's variable";
    let refused_across = |src: &str, line: &str, from: usize, edge: &str| {
        let (refused, hint, _) = refusal(src, line_start_of(src, line));
        assert_eq!(
            refused,
            format!(
                "this line would continue the statement on line {from}, and a `for` loop {edge} \
                 between them"
            ),
            "{src}"
        );
        let expected = match edge {
            "starts" => above.to_string(),
            _ => format!(
                "indent it further than line {from} to continue the statement in each copy of the \
                 body"
            ),
        };
        assert_eq!(hint, expected, "{src}");
    };

    // The line, and the statement it would go on with. Of one that cannot end
    // without the line, the loop writes a single copy.
    let lines = [
        ("+ 10", "let a{i} = 1", "0..2"),
        ("* 10", "let a{i} = 1 +\n        2", "0..2"),
        ("and x", "let a{i} = y", "0..2"),
        (")", "let a{i} = g(\n        1", "0..1"),
        ("x)", "let a{i} = g(1,", "0..1"),
        ("2", "let a{i} = 1 +", "0..1"),
        (".where(x > 1)", "stream S{i} = A", "0..2"),
        (
            ".emit(x: x)",
            "stream S{i} = A\n        .where(x > 1)",
            "0..2",
        ),
        ("-> B as b", "stream S{i} = A as a", "0..2"),
        ("as a", "stream S{i} = A", "0..2"),
        ("}", "config C{i} {\n        a: 1", "0..1"),
    ];
    for (line, statement, values) in lines {
        // After the loop, at the margin, whatever stands between them.
        for between in ["", "\n    # note\n# note\n"] {
            let src = format!("for i in {values}:\n    {statement}\n{between}{line}\n");
            refused_across(&src, line, 2, "ends");
            refused_across(&format!("{src}let c = 2\n"), line, 2, "ends");
        }
        // In the body, with the statement above the loop.
        let above_the_loop = statement.replace("{i}", "").replace("        ", "    ");
        let src = format!("{above_the_loop}\nfor i in 0..1:\n    {line}\nlet c = 2\n");
        refused_across(&src, line, 1, "starts");
        // After a loop that writes nothing.
        let src = format!("{above_the_loop}\nfor i in 0..0:\n    let b{{i}} = 1\n{line}\n");
        refused_across(&src, line, 1, "starts");
        // Between a loop and the one in its body, both ways.
        let src = format!(
            "for i in 0..2:\n    {statement}\n    for j in 0..1:\n        {line}\n    let c{{i}} = 2\n"
        );
        refused_across(&src, line, 2, "starts");
        let src = format!(
            "for r in 0..2:\n    for i in {values}:\n        {}\n    {line}\n    let c{{r}} = 2\n",
            statement.replace('\n', "\n    ")
        );
        refused_across(&src, line, 3, "ends");
        // From the last loop of the body to after all of them.
        let src = format!(
            "for r in {values}:\n    for i in {values}:\n        {}\n{line}\n",
            statement.replace('\n', "\n    ")
        );
        refused_across(&src, line, 3, "ends");
        // Further in than the statement, the line goes on with it, in each copy.
        let src = format!("for i in 0..2:\n    {statement}\n        {line}\nlet c = 2\n");
        assert_eq!(statements(&src).len(), 3, "{src}");
    }

    // The line's code is where it is refused, past a comment before it.
    let src = "for i in 0..2:\n    let a{i} = 1\n/* note */ + 10\n";
    let (_, _, place) = refusal(src, src.find("+ 10").unwrap());
    assert_eq!(place, (3, 12));
    // What a loop writes begins and ends anywhere between two statements.
    let src = "let a = 1 # note\n# note\nfor i in 0..2:\n\n    # note\n    let b{i} = 1 # note\n\n    \
               # note\n    let c{i} = 2\n    # note\n\n# note\nfor i in 0..0:\n    let d = 1\nlet e = 3\n";
    assert_eq!(statements(src).len(), 6);
}

/// Indentation is compared by its blanks: a line is indented further when
/// its blanks are its statement line's and more. When neither line's blanks
/// start the other's, tabs and spaces are mixed, and the line is refused,
/// saying so: two spaces against a tab.
#[test]
fn f_tabs_a_line_shown_left_of_its_statement_is_refused() {
    let src = "\tlet a = b\n  -1\n";
    let (refused, hint, _) = refusal(src, src.find("-1").unwrap());
    assert_eq!(refused, mixed());
    assert_eq!(hint, mixed_hint());
}

/// A tab against two spaces: mixed too. The same blanks and more go on.
#[test]
fn f_tabs_a_line_shown_right_of_its_statement_is_refused() {
    let src = "  let a = b\n\t-1\n";
    let (refused, hint, _) = refusal(src, src.find("-1").unwrap());
    assert_eq!(refused, mixed());
    assert_eq!(hint, mixed_hint());
    for src in [
        "\tlet a = b\n\t\t-1\n",
        "\tlet a = b\n\t  -1\n",
        "  let a = b\n  \t-1\n",
    ] {
        assert_eq!(let_value(src), sub(ident("b"), Expr::Int(1)), "{src:?}");
    }
}

/// The message for a line that mixes tabs and spaces with the line where
/// its statement starts, line 1, and would continue it as a subtraction.
fn mixed() -> String {
    message("-", 1, "a subtraction")
        + ", and this line and line 1 mix tabs and spaces in their indentation"
}

/// Its hint, at the top level.
fn mixed_hint() -> String {
    format!(
        "indent it with the blanks of line 1 and more to continue the statement; to start a \
         statement, begin it otherwise: {}",
        forms("-", TopLevel)
    )
}

/// At the top level, the hint offers only what parses there: a statement
/// there holds no expression of its own.
#[test]
fn f_hint_at_the_top_level_offers_forms_that_parse() {
    let src = "const C = b\n(1 + 2) * 3\n";
    let (_, refused_hint, _) = refusal(src, src.find("(1").unwrap());
    assert_eq!(refused_hint, hint("(", 1, TopLevel));
    statements("const C = b\n    (1 + 2) * 3\n");
    statements("const C = b\nlet v = (1 + 2) * 3\n");
}

/// The message names the line where the statement starts, not the line
/// above, which may be blank or a comment.
#[test]
fn f_msg_names_the_statement_not_the_line_above() {
    let src = "let a = b\n# note\n\n-1\n";
    let (refused, _, _) = refusal(src, src.find("-1").unwrap());
    assert_eq!(refused, message("-", 1, "a subtraction"));
}

/// The indentation that counts is that of the line where the statement
/// starts, also when the statement starts after other code on it.
#[test]
fn the_line_where_the_statement_starts_counts() {
    let src = "let f = x => { x\n-1 }\n";
    refused_at_line(src, "-1 }", 1, "a subtraction", Block);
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
        "fn w():\n    stream S = timer\n        (5s)\n",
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
    refused_at_line(src, "-1", 3, "a subtraction", Block);
}

/// A bracket the statement opened and closed before the line does not
/// hold it: a lambda's parameters.
#[test]
fn a_bracket_closed_before_the_line_does_not_hold_it() {
    refused_at_line("let f = (x) => x\n-1\n", "-1", 1, "a subtraction", TopLevel);
}

/// A line that starts with `->`, `+`, `.` or another sign that cannot start
/// a statement goes on, and so does a sign after other code on its line.
/// Each program also has a line that starts with `-` in a bracket. A line
/// its statement cannot end without goes on too: after an `=`, an operator
/// or a keyword that takes an operand, or a part that needs its bracket.
#[test]
fn other_lines_go_on() {
    for src in [
        "stream S = A\n-> B\n    .emit(x: 1)\n",
        "stream S = A where x > 1\n-> B where y > 2\n    .emit(x: 1)\n",
        "pattern P = A\n-> B\nwithin 5m\n",
        "stream S = A\n.where(x > h(1\n-1))\n",
        "let f =\n(x) => x\n",
        "let a =\n-1\n",
        "let a = b +\n-1\n",
        "let a = b ==\n-1\n",
        "let a = b and\n(c)\n",
        "let a = b in\n[1, 2]\n",
        "let a = b ??\n-1\n",
        "let a = b ??\n(c)\n",
        "let a = b..\n-1\n",
        "stream S = A\n    .where(x > y ??\n-1)\n",
        "let a = if b then\n-1 else 1\n",
        "fn w():\n    emit Alert\n    (x: 1)\n",
        "stream S = T\n.where\n(x > 1)\n",
        "stream S = T where x > a.emit\n(x: 1)\n",
        "let a = \"x\n-1\"\n",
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
/// above it; ahead of a number too large for its type in the statement the
/// line continues, an error without a place in the source.
#[test]
fn the_first_error_in_source_order() {
    let src =
        "let f = x => {\n    let a = x\n    (a)\n    let g = q => {\n        const c = 1\n        \
               q\n    }\n    g(a)\n}\n";
    refused_at_line(src, "(a)", 2, "a call", Block);

    let src = "let f = x => {\n    const c = 1\n    let a = x\n    (a)\n    a\n}\n";
    let (refused, _, _) = refusal(src, src.find("const").unwrap());
    assert!(
        refused.starts_with("a `const` in a lambda's block"),
        "{refused}"
    );

    let src = "let a = 99999999999999999999\n-1\n";
    refused_at_line(src, "-1", 1, "a subtraction", TopLevel);
}

/// An error the constants raise above the line comes first, and one below
/// it comes after; so does a number too large for its type in a statement
/// that ends above the line, and an error without a place in a statement
/// below the line comes after it.
#[test]
fn f_order_an_earlier_error_comes_first() {
    let mut lines = vec!["const k0 = [1, 1]".to_string()];
    for n in 1..=20 {
        lines.push(format!("const k{n} = [k{}, k{}]", n - 1, n - 1));
    }
    let constants = lines.join("\n");
    let src = format!("{constants}\nlet c = b\n-1\n");
    match parse(&src) {
        Err(ParseError::Located { line, message, .. }) => assert_eq!(line, 18, "{message}"),
        other => panic!("{other:?}"),
    }
    let src = format!("let c = b\n-1\n{constants}\n");
    refused_at_line(&src, "-1", 1, "a subtraction", TopLevel);

    let src = "let a = 99999999999999999999\nlet c = b\n-1\n";
    match parse(src) {
        Err(ParseError::InvalidNumber(_)) => {}
        other => panic!("{src:?}: {other:?}"),
    }
    // An error the builder has no position for, in a statement below.
    let src = "let c = b\n-1\nstream S = T\n    .enrich(W, fields: [a])\n";
    refused_at_line(src, "-1", 1, "a subtraction", TopLevel);
}
