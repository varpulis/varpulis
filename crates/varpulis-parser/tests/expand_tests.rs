//! Integration tests for compile-time loop expansion

use varpulis_core::ast::{Expr, Program, Stmt};
use varpulis_core::validate::diagnostic_position;
use varpulis_parser::expand::expand_declaration_loops;
use varpulis_parser::{parse, ParseError};

#[test]
fn test_expand_mandelbrot_contexts() {
    let input = r"for row in 0..4:
    for col in 0..4:
        context t{row}{col}
";
    let expanded = expand_declaration_loops(input).unwrap();
    // Should produce 16 context declarations
    assert_eq!(expanded.matches("context t").count(), 16);
    // Spot-check specific ones
    assert!(expanded.contains("context t00"));
    assert!(expanded.contains("context t33"));
    assert!(expanded.contains("context t12"));
}

#[test]
fn test_expand_mandelbrot_streams() {
    let input = r#"for row in 0..4:
    for col in 0..4:
        stream Tile{row}{col} = ComputeTile{row}{col}
            .context(t{row}{col})
            .process(compute_tile({col} * 250, {row} * 250, 250, 256))
            .to(MqttOut, topic: "mandelbrot/pixels")
"#;
    let expanded = expand_declaration_loops(input).unwrap();
    // Should produce 16 stream declarations
    assert_eq!(expanded.matches("stream Tile").count(), 16);
    // Spot-check substitutions
    assert!(expanded.contains("stream Tile00 = ComputeTile00"));
    assert!(expanded.contains(".context(t00)"));
    assert!(expanded.contains(".process(compute_tile(0 * 250, 0 * 250, 250, 256))"));
    assert!(expanded.contains("stream Tile33 = ComputeTile33"));
    assert!(expanded.contains(".process(compute_tile(3 * 250, 3 * 250, 250, 256))"));
}

#[test]
fn test_parse_expanded_contexts() {
    // Verify that expanded context declarations actually parse
    let input = r"for i in 0..3:
    context c{i}
";
    let expanded = expand_declaration_loops(input).unwrap();
    let result = parse(&expanded);
    assert!(
        result.is_ok(),
        "Expanded contexts should parse successfully: {:?}",
        result.err()
    );
    let program = result.unwrap();
    assert_eq!(program.statements.len(), 3);
}

#[test]
fn test_expanded_stream_arithmetic_args_parse() {
    // Verify that `0 * 250` style expressions in .process() args parse correctly.
    // This is what loop expansion produces (vs pre-computed literal values).
    let input = r"
fn compute(x: int, y: int):
    emit Result(x: x, y: y)

for i in 0..2:
    stream S{i} = Trigger{i}
        .process(compute({i} * 100, {i} * 200))
";
    let result = parse(input);
    assert!(
        result.is_ok(),
        "Arithmetic expressions in .process() args should parse: {:?}",
        result.err()
    );
    let program = result.unwrap();
    // 1 function + 2 streams
    assert_eq!(program.statements.len(), 3);
}

#[test]
fn test_expanded_mandelbrot_text_matches_original_structure() {
    // Verify that the expanded compact VPL produces the same structure
    // as the original hand-written version
    let compact = r"for row in 0..4:
    for col in 0..4:
        context t{row}{col}
";
    let expanded = expand_declaration_loops(compact).unwrap();
    let lines: Vec<&str> = expanded.lines().filter(|l| !l.trim().is_empty()).collect();

    // Should produce exactly 16 lines, one per context
    assert_eq!(lines.len(), 16);

    // Verify ordering: row-major (t00, t01, t02, t03, t10, t11, ...)
    let expected = [
        "context t00",
        "context t01",
        "context t02",
        "context t03",
        "context t10",
        "context t11",
        "context t12",
        "context t13",
        "context t20",
        "context t21",
        "context t22",
        "context t23",
        "context t30",
        "context t31",
        "context t32",
        "context t33",
    ];
    for (i, line) in lines.iter().enumerate() {
        assert_eq!(
            line.trim(),
            expected[i],
            "Line {} mismatch: got '{}', expected '{}'",
            i,
            line.trim(),
            expected[i]
        );
    }
}

#[test]
fn test_expanded_stream_args_match_original() {
    // Verify the expanded .process() args produce the correct offsets
    // Row 0: x_off = col*250, y_off = 0
    // Row 3: x_off = col*250, y_off = 3*250
    let input = r"for row in 0..4:
    for col in 0..4:
        stream Tile{row}{col} = ComputeTile{row}{col}
            .process(compute_tile({col} * 250, {row} * 250, 250, 256))
";
    let expanded = expand_declaration_loops(input).unwrap();

    // Spot-check corner and edge tiles
    assert!(
        expanded.contains(".process(compute_tile(0 * 250, 0 * 250, 250, 256))"),
        "Tile00 should have col=0, row=0 offsets"
    );
    assert!(
        expanded.contains(".process(compute_tile(3 * 250, 0 * 250, 250, 256))"),
        "Tile03 should have col=3, row=0 offsets"
    );
    assert!(
        expanded.contains(".process(compute_tile(0 * 250, 3 * 250, 250, 256))"),
        "Tile30 should have col=0, row=3 offsets"
    );
    assert!(
        expanded.contains(".process(compute_tile(3 * 250, 3 * 250, 250, 256))"),
        "Tile33 should have col=3, row=3 offsets"
    );
    assert!(
        expanded.contains(".process(compute_tile(2 * 250, 1 * 250, 250, 256))"),
        "Tile12 should have col=2, row=1 offsets"
    );
}

// ----------------------------------------------------------------------
// A loop's body keeps every byte of its code
// ----------------------------------------------------------------------

fn parsed(source: &str) -> Program {
    parse(source).unwrap_or_else(|e| panic!("{e}\n{source}"))
}

/// The statements of `source`, but for their spans, which say where each is
/// written: a loop's copies are written in its body.
fn statements(source: &str) -> Vec<String> {
    let mut statements = format!("{:?}", parsed(source).statements);
    while let Some(start) = statements.find("Span {") {
        let end = start + statements[start..].find('}').unwrap() + 1;
        statements.replace_range(start..end, "");
    }
    statements.split("Spanned").map(str::to_string).collect()
}

/// The strings that the `let` and `const` declarations of `source` hold, by
/// name.
fn strings(source: &str) -> Vec<(String, String)> {
    parsed(source)
        .statements
        .iter()
        .filter_map(|s| match &s.node {
            Stmt::VarDecl {
                name,
                value: Expr::Str(value),
                ..
            }
            | Stmt::ConstDecl {
                name,
                value: Expr::Str(value),
                ..
            } => Some((name.clone(), value.to_string())),
            _ => None,
        })
        .collect()
}

/// The line, the column, the message and the hint of the error `source` is
/// refused with, after checking that its position is that line and column.
fn refusal(source: &str) -> (usize, usize, String, String) {
    match parse(source) {
        Err(ParseError::Located {
            line,
            column,
            position,
            message,
            hint,
        }) => {
            assert_eq!(diagnostic_position(source, position), (line, column));
            (line, column, message, hint.unwrap_or_default())
        }
        other => panic!("expected a located error, got {other:?}\n{source}"),
    }
}

#[test]
fn a_copy_leaves_out_the_indentation_of_the_bodys_first_line_and_no_more() {
    let written_out = "context c0\nstream S0 = E0\n    .where(x > 0)\n\
                       context c1\nstream S1 = E1\n    .where(x > 1)\n";
    for indent in ["  ", "    ", "         ", "\t", "\t\t", "\t  ", " \t"] {
        for further in ["    ", " ", "\t"] {
            let source = format!(
                "for i in 0..2:\n{indent}context c{{i}}\n{indent}stream S{{i}} = E{{i}}\n\
                 {indent}{further}.where(x > {{i}})\n"
            );
            let copy =
                |i: usize| format!("context c{i}\nstream S{i} = E{i}\n{further}.where(x > {i})\n");
            assert_eq!(
                expand_declaration_loops(&source).unwrap(),
                copy(0) + &copy(1)
            );
            assert_eq!(statements(&source), statements(written_out), "{source:?}");
        }
    }
}

#[test]
fn a_block_in_a_body_keeps_its_shape() {
    let source = "for i in 1..3:\n  fn f{i}(x: int) -> int:\n    if x > {i}:\n        return x * {i}\n    return {i}\n";
    let written_out = "fn f1(x: int) -> int:\n  if x > 1:\n      return x * 1\n  return 1\nfn f2(x: int) -> int:\n  if x > 2:\n      return x * 2\n  return 2\n";
    assert_eq!(expand_declaration_loops(source).unwrap(), written_out);
    assert_eq!(statements(source), statements(written_out));
}

#[test]
fn a_body_line_that_does_not_begin_as_the_first_does_is_refused() {
    // Four spaces less than the first line of the body.
    let source = "let a = 1\nfor i in 0..2:\n        context a{i}\n    context b{i}\n";
    assert_eq!(
        refusal(source),
        (
            4,
            5,
            "the indentation of this line, 4 spaces, is that of no block above it".to_string(),
            "indent it with 8 spaces to be in the block of the `for` on line 2, or not at all to \
             be after it"
                .to_string()
        )
    );
    // One space less, after lines that are indented further.
    let source = "for i in 0..2:\n    stream S{i} = E\n        .where(x > 1)\n   .emit(x: x)\n";
    let (line, column, message, _) = refusal(source);
    assert_eq!((line, column), (4, 4), "{message}");
    // A tab is not four spaces, nor eight, and an order is one.
    for (first, other, want, has) in [
        ("\t", "    ", "1 tab", "4 spaces"),
        ("    ", "\t", "4 spaces", "1 tab"),
        ("\t  ", "  \t", "1 tab and 2 spaces", "2 spaces and 1 tab"),
        ("  \t", "  ", "2 spaces and 1 tab", "2 spaces"),
    ] {
        let source = format!("for i in 0..2:\n{first}let a{{i}} = 1\n{other}let b{{i}} = 2\n");
        assert_eq!(
            refusal(&source),
            (
                3,
                1 + other.len(),
                format!("the indentation of this line, {has}, is that of no block above it"),
                format!(
                    "indent it with {want} to be in the block of the `for` on line 1, or not at \
                     all to be after it"
                )
            ),
            "{source:?}"
        );
    }
    // It is refused whatever the loop writes, nothing included.
    refusal("for i in 0..0:\n    let a{i} = 1\n  let b{i} = 2\n");
    // With `\r\n` line ends as well.
    let source = "for i in 0..2:\r\n    let a{i} = 1\r\n  let b{i} = 2\r\n";
    assert_eq!(refusal(source).0, 3);
}

/// A loop writes nothing when no line of code is under it, whatever its range,
/// and is refused at its `for`.
#[test]
fn a_loop_without_a_line_of_code_in_its_body_is_refused() {
    for (source, line, column) in [
        ("for i in 0..2:\n", 1, 1),
        ("for i in 0..2:", 1, 1),
        ("for i in 0..0:\n\ncontext a\n", 1, 1),
        (
            "let a = 1\nfor i in 0..2: # the body\n    # note\ncontext a\n",
            2,
            1,
        ),
        ("for i in 0..2:\n    /* a\n */\n", 1, 1),
        ("/* a */ for i in 0..2:\ncontext a{i}\n", 1, 9),
        (
            "for i in 0..2:\n    context a{i}\n    for j in 0..2:\n    context b{i}\n",
            3,
            5,
        ),
    ] {
        assert_eq!(
            refusal(source),
            (
                line,
                column,
                "this `for` loop has no line of code in its body".to_string(),
                "the body is the lines of code after the `for` line that are indented further \
                 than it"
                    .to_string()
            ),
            "{source:?}"
        );
    }
}

/// The lines of a loop in a loop's body are told as the source has them:
/// its own lines, and the whole of their indentation.
#[test]
fn a_nested_loops_body_is_read_as_any_other() {
    let source = "for i in 0..2:\n    for j in 0..2:\n          context a{i}{j}\n          context b{i}{j}\n    context c{i}\n";
    assert_eq!(
        expand_declaration_loops(source).unwrap(),
        "context a00\ncontext b00\ncontext a01\ncontext b01\ncontext c0\n\
         context a10\ncontext b10\ncontext a11\ncontext b11\ncontext c1\n"
    );
    let source = "let a = 1\nfor i in 0..2:\n    for j in 0..2:\n        context a{i}{j}\n      context b{i}{j}\n";
    assert_eq!(
        refusal(source),
        (
            5,
            7,
            "the indentation of this line, 6 spaces, is that of no block above it".to_string(),
            "indent it with 8 spaces to be in the block of the `for` on line 3, or with 4 spaces \
             to be after it"
                .to_string()
        )
    );
}

/// A line that holds only a comment is no code: it may be indented as it
/// likes, and does not end the body.
#[test]
fn a_comment_in_a_body_may_be_indented_as_it_likes() {
    let written_out =
        "stream S0 = E\n    .where(x > 0)\nstream S1 = E\n    .where(x > 1)\nlet a = 1\n";
    for comment in [
        "# note",
        "  # note",
        "            # note",
        "\t# note",
        "/* note */",
        "  /* a */ /* b */ # c",
        "/* note\n   over\n\nlines */",
        "  /* note\nfor j in 0..3:\n  */",
    ] {
        let source = format!(
            "for i in 0..2:\n{comment}\n    stream S{{i}} = E\n{comment}\n        .where(x > {{i}})\n{comment}\nlet a = 1\n"
        );
        assert_eq!(statements(&source), statements(written_out), "{source}");
        // Whole, but for the body's indentation when it has it.
        let expanded = expand_declaration_loops(&source).unwrap();
        let copied = comment.strip_prefix("    ").unwrap_or(comment);
        assert_eq!(
            expanded.matches(&format!("\n{copied}\n    .where")).count(),
            2,
            "{expanded}"
        );
    }
}

/// A comment that is not indented and has no code of the body after it is
/// after the loop, and so is the code after its end.
#[test]
fn a_comment_after_the_body_is_after_the_loop() {
    for (after, expanded) in [
        (
            "# note\ncontext last\n",
            "context c0\ncontext c1\n# note\ncontext last\n",
        ),
        (
            "/* note\n\n    over lines */\ncontext last\n",
            "context c0\ncontext c1\n/* note\n\n    over lines */\ncontext last\n",
        ),
        (
            "/* note\n    */ context last\n",
            "context c0\ncontext c1\n/* note\n    */ context last\n",
        ),
        // A blank line and an indented comment go with the line before them.
        (
            "\n    # {i}\n\n# note\n    # {i}\ncontext last\n",
            "context c0\n\n# 0\n\ncontext c1\n\n# 1\n\n# note\n    # {i}\ncontext last\n",
        ),
    ] {
        let source = format!("for i in 0..2:\n    context c{{i}}\n{after}");
        assert_eq!(expand_declaration_loops(&source).unwrap(), expanded);
        assert_eq!(
            statements(&source),
            statements("context c0\ncontext c1\ncontext last\n"),
            "{source}"
        );
    }
}

/// Code after a comment that begins a line is indented as the comment is,
/// whether the comment ends on that line or on a later one: it reads as
/// without the comment, in the body, after it, or refused.
#[test]
fn code_after_a_comment_is_indented_as_the_comment() {
    // `~` stands for a blank or a line end in the comment.
    for blanks in ["~", "~ ", "~      ", "~\t", "~~            "] {
        let program = |source: &str, line_end: &str| {
            source
                .replace('~', blanks)
                .replace('~', &format!(" {line_end}"))
        };
        for source in [
            "for i in 0..2:\n    /* a~*/ context c{i}\n    context d{i}\ncontext last\n",
            "for i in 0..2:\n    context c{i}\n    /* a~*//* b~*/ context d{i}\ncontext last\n",
            "for i in 0..2:\n  /* a~*/ context c{i}\n  context d{i}\n/* b~*/ context last\n",
            "for i in 0..2:\n\tcontext c{i} /* a~*/ context d{i}\n/* b~*/ context last\n",
            "for i in 0..2:\n    context c{i}\n# one\n    /* a~*/ context d{i}\ncontext last\n",
            "for i in 0..2:\n  context c{i}\n  /* a~*/ context d{i}\ncontext last\n",
        ] {
            for line_end in ["", "\n", "\r\n"] {
                let source = program(source, line_end);
                assert_eq!(
                    statements(&source),
                    statements("context c0\ncontext d0\ncontext c1\ncontext d1\ncontext last\n"),
                    "{source}"
                );
            }
        }
        // The comment is indented less than the body, or with other blanks, or
        // further.
        let in_none = "is that of no block above it";
        let further = "is further than that of its block, 2 spaces";
        for (source, has, refused) in [
            (
                "for i in 0..2:\n    context c{i}\n  /* a~*/ context d{i}\n",
                "2 spaces",
                in_none,
            ),
            (
                "for i in 0..2:\n    /* a */ context c{i}\n\t/* b~*/ context d{i}\n",
                "1 tab",
                in_none,
            ),
            (
                "for i in 0..2:\n  context c{i}\n      /* a~*/ context d{i}\ncontext last\n",
                "6 spaces",
                further,
            ),
        ] {
            for line_end in ["", "\n", "\r\n"] {
                let source = program(source, line_end);
                let (line, column, message, _) = refusal(&source);
                // At the comment.
                assert_eq!(
                    (line, column),
                    diagnostic_position(&source, source.rfind("/*").unwrap()),
                    "{message}"
                );
                assert_eq!(line, 3, "{message}");
                assert_eq!(
                    message,
                    format!("the indentation of this line, {has}, {refused}")
                );
            }
        }
    }
}

/// A `for` line with a comment before it is one, and the comment stays.
#[test]
fn a_comment_may_stand_before_a_loop() {
    for (comment, kept) in [
        ("/* one */ ", "/* one */ \n"),
        ("/* a */ /* b */", "/* a */ /* b */\n"),
        ("/* over\n   lines */ ", "/* over\n   lines */ \n"),
        ("/* over\r\n\tlines */", "/* over\n\tlines */\n"),
    ] {
        let source = format!("{comment}for i in 0..2:\n    context c{{i}}\n");
        assert_eq!(
            expand_declaration_loops(&source).unwrap(),
            format!("{kept}context c0\ncontext c1\n")
        );
        assert_eq!(statements(&source), statements("context c0\ncontext c1\n"));
        // In a loop's body, whose copies hold it.
        let source =
            format!("for i in 0..2:\n  {comment}for j in 0..2:\n    context c{{i}}{{j}}\n");
        assert_eq!(
            expand_declaration_loops(&source).unwrap(),
            format!("{kept}context c00\ncontext c01\n{kept}context c10\ncontext c11\n")
        );
        // An error is at the `for`, in the body where the body has it.
        let source = format!("let a = 1\n{comment}for i in 3..2:\n    context c{{i}}\n");
        let (line, column, message, _) = refusal(&source);
        assert_eq!(message, "the range `3..2` ends before it starts");
        assert_eq!(
            (line, column),
            diagnostic_position(&source, source.find("for").unwrap())
        );
        let source = format!("{comment}for i in 0..2:\n    let a{{i}} = 1 !! 2\n");
        let (line, column, ..) = refusal(&source);
        assert_eq!(
            (line, column),
            diagnostic_position(&source, source.find("!!").unwrap())
        );
    }
    // Nor is it one in a comment, before the end of another, or indented.
    for source in [
        "/* a */ /* for i in 0..2: */ let a = 1\n",
        "fn f() -> int:\n    /* a */ for i in 0..2:\n        g(i)\n    return 1\n",
        "fn f() -> int:\n    /* a\n*/ for i in 0..2:\n        g(i)\n    return 1\n",
    ] {
        assert_eq!(expand_declaration_loops(source).unwrap(), source);
        parsed(source);
    }
}

/// A line that begins inside a string is the string's, whatever its
/// indentation, and so are the blanks at the end of the line before it.
#[test]
fn a_string_over_lines_is_whole_in_each_copy() {
    for quote in ['"', '\''] {
        let inside = "a  \n  # {i}\n\nfor j in 0..2:\n    x{j}\n\t/* \n      if x:\n        b  ";
        let source = format!(
            "for i in 0..2:\n    let s{{i}} = {quote}{inside}{quote}\n    let t{{i}} = \"t\"\nlet last = {quote}{inside}{quote}\n"
        );
        let copy = |i: &str| inside.replace("{i}", i);
        assert_eq!(
            strings(&source),
            [
                ("s0".to_string(), copy("0")),
                ("t0".to_string(), "t".to_string()),
                ("s1".to_string(), copy("1")),
                ("t1".to_string(), "t".to_string()),
                ("last".to_string(), inside.to_string()),
            ],
            "{source}"
        );
        // A line of a file with `\r\n` line ends ends there too.
        assert_eq!(strings(&source.replace('\n', "\r\n")), strings(&source));
    }
}

#[test]
fn a_string_or_a_comment_a_body_leaves_open_is_refused() {
    // The quotes of two copies would close each other.
    for (body, mark, what) in [
        ("let s{i} = \"", "\"", "string"),
        ("let s{i} = \"\n", "\"", "string"),
        ("let s{i} = 'a\n\n  b {i}\nlet t = 1\n", "'", "string"),
        ("let s{i} = 1 /* a\n", "*/", "comment"),
    ] {
        let source = format!("let a = 1\nfor i in 0..2:\n    {body}");
        let (line, column, message, hint) = refusal(&source);
        assert_eq!(
            (line, column),
            (3, 5 + body.find(['"', '\'', '/']).unwrap())
        );
        assert_eq!(
            message,
            format!("a {what} that starts in the body of the `for` loop on line 2 has no end")
        );
        assert_eq!(hint, format!("close it with `{mark}`"));
    }
}

/// An empty line, or one of blanks only, ends nothing and is not checked.
#[test]
fn an_empty_line_in_a_body_is_kept_as_one() {
    let written_out = "context a0\ncontext b0\ncontext a1\ncontext b1\n";
    for blank in ["", " ", "  \t ", "                "] {
        for line_end in ["\n", "\r\n"] {
            let source = format!(
                "for i in 0..2:\n{blank}\n    context a{{i}}\n{blank}\n{blank}\n    context b{{i}}\n{blank}\n"
            )
            .replace('\n', line_end);
            assert_eq!(
                expand_declaration_loops(&source).unwrap(),
                "\ncontext a0\n\n\ncontext b0\n\n\ncontext a1\n\n\ncontext b1\n\n"
            );
            assert_eq!(statements(&source), statements(written_out), "{source:?}");
        }
    }
}

/// An error in a copy is where the body has it, past what the copy keeps
/// whole or leaves out.
#[test]
fn an_error_in_a_copy_is_where_the_body_has_it() {
    // The text that is wrong, the only `!!` of the program.
    for before in [
        "",
        "    let b{i} = \"é\n  b\n\n      c\"\n",
        "# a comment\n    /* another\n  one */\n",
        "\n    # {i} {i}\n",
        "    for j in 0..2:\n        let c{i}{j} = '\n {j}'\n",
    ] {
        for value in ["0", "{i}{i}", "\"\n   \" + {i}"] {
            for line_end in ["\n", "\r\n"] {
                let source =
                    format!("let a = 1\nfor i in 0..2:\n{before}    let d{{i}} = {value} !! 1\n")
                        .replace('\n', line_end);
                let (line, column, message, _) = refusal(&source);
                assert_eq!(
                    (line, column),
                    diagnostic_position(&source, source.find("!!").unwrap()),
                    "{message}\n{source}"
                );
            }
        }
    }
    // In the body of a loop in a loop's.
    let source = "for i in 0..2:\n  for j in 0..2:\n\tlet a = 1\n";
    let (line, column, message, _) = refusal(source);
    assert_eq!((line, column), (3, 2), "{message}");
    let source = "for i in 0..2:\n  for j in 0..2:\n   let a{i} = '\n {j}' + {i} !! {j}\n";
    let (line, column, _, _) = refusal(source);
    assert_eq!(
        (line, column),
        diagnostic_position(source, source.find("!!").unwrap())
    );
}

// ----------------------------------------------------------------------
// What is a loop
// ----------------------------------------------------------------------

/// The expansion reads code: a `for` line in a comment or a string is the
/// comment's or the string's.
#[test]
fn a_loop_in_a_comment_or_a_string_is_not_one() {
    let source = "/*\nfor i in 0..2:\n    context c{i}\n*/\nlet a = 1\n";
    assert_eq!(expand_declaration_loops(source).unwrap(), source);
    assert_eq!(statements(source), statements("let a = 1\n"));
    // Nor is a line that begins in a comment and goes on with code: the error
    // is the grammar's, and says nothing of a loop.
    let (.., message, _) = refusal("/*\nfor */ i in 0..2:\n    context c{i}\n");
    assert!(!message.contains("loop"), "{message}");
    for quote in ['"', '\''] {
        let inside = "\nfor i in 0..2:\n    context c{i}\n";
        let source =
            format!("let a = {quote}{inside}{quote}\nfor i in 0..1:\n    let b{{i}} = \"b\"\n");
        assert_eq!(
            strings(&source),
            [
                ("a".to_string(), inside.to_string()),
                ("b0".to_string(), "b".to_string())
            ]
        );
    }
}

#[test]
fn a_comment_may_follow_the_first_line_of_a_loop() {
    for comment in ["  # two", " /* two */", "# for x in 0..9:", "  "] {
        let source = format!("for i in 0..2:{comment}\n    context c{{i}}\n");
        assert_eq!(
            statements(&source),
            statements("context c0\ncontext c1\n"),
            "{source}"
        );
    }
}

/// A `for` at the top level that is not written as a declaration loop is
/// refused with the way one is written, at the `for`.
#[test]
fn a_for_that_starts_no_loop_is_refused_with_the_way_one_is_written() {
    let refused = |source: &str| {
        let (line, column, message, hint) = refusal(source);
        assert_eq!(
            message,
            "a `for` at the top level is written `for NAME in START..END:` or \
             `for NAME in START..=END:`",
            "{source}"
        );
        assert_eq!(
            hint,
            "START and END are integers, the line is not indented and holds nothing after the \
             colon but a comment that ends on it, and the body is the indented lines that follow; \
             any other loop goes in a function"
        );
        let at = source.find("for").unwrap();
        assert_eq!((line, column), diagnostic_position(source, at), "{source}");
    };
    let before = ["", "let a = 1\n", "stream S = A\n", "# one\n\n"];
    for header in [
        "for i in 0..N:",
        "for i in items:",
        "for i in [1, 2]:",
        "for i in 0..2",
        "for i in 0..2.5:",
        "for i in range(0, 2):",
        "for i of 0..2:",
        "for i in 0..2: context c{i}",
        // The comment ends in the body.
        "for i in 0..2: /* two\n  */",
        "for",
        "for:",
    ] {
        for before in before.iter().chain(&["/* one */ ", "/* one\n  */ "]) {
            refused(&format!("{before}{header}\n    context c{{i}}\n"));
        }
    }
    for blanks in ["  ", "\t", "  /* one */ ", " /* one\n*/ "] {
        for before in before {
            refused(&format!(
                "{before}{blanks}for i in 0..2:\n        context c{{i}}\n"
            ));
        }
    }
    // `for` may name a variable, and the start of a name is no word.
    parsed("for := 1\nformat := 2\nfor_all := 3\n");
    for source in ["format x\n", "for_all\n", "let a = 1\nforward(a) b\n"] {
        let (.., message, _) = refusal(source);
        assert!(!message.contains("a `for`"), "{source}: {message}");
    }
    // In a block, the grammar says what it expects.
    let (.., message, _) = refusal("event E:\n    for i in 0..2:\n        a{i}: int\n");
    assert!(!message.contains("a `for`"), "{message}");
}

#[test]
fn a_loop_whose_range_it_cannot_count_through_is_refused_at_its_line() {
    let refused = |range: &str| {
        let source = format!("let a = 1\nfor i in {range}:\n    context c{{i}}\n");
        let (line, column, message, _) = refusal(&source);
        assert_eq!((line, column), (2, 1), "{range}: {message}");
        message
    };
    for range in ["5..2", "3..2", "3..=2", "0..=-1"] {
        assert_eq!(
            refused(range),
            format!("the range `{range}` ends before it starts")
        );
    }
    assert_eq!(
        refused("0..10001"),
        "the range `0..10001` holds 10001 values, and a `for` loop takes at most 10000"
    );
    assert_eq!(
        refused("0..=9223372036854775807"),
        "`0..=9223372036854775807` holds the largest integer, and a loop ends after its last value"
    );
    assert_eq!(
        refused("0..9223372036854775808"),
        "`9223372036854775808` does not fit: the bound of a `for` loop goes from \
         -9223372036854775808 to 9223372036854775807"
    );
    // `START..END` holds nothing when it ends where it starts, and
    // `START..=END` one value.
    for (range, written) in [
        ("3..3", ""),
        ("-1..-1", ""),
        ("3..=3", "context c3\n"),
        ("-1..=0", "context c-1\ncontext c0\n"),
    ] {
        assert_eq!(
            expand_declaration_loops(&format!("for i in {range}:\n    context c{{i}}\n")).unwrap(),
            written,
            "{range}"
        );
    }
    // The bounds of a loop in a loop may come from the outer one.
    assert_eq!(
        statements("for i in 0..3:\n    for j in 0..{i}:\n        context c{i}{j}\n"),
        statements("context c10\ncontext c20\ncontext c21\n")
    );
    // One that runs backwards for a value is refused where it is written.
    for (range, value) in [("1..{i}", "1..0"), ("1..={i}", "1..=0")] {
        let source =
            format!("for i in 0..3:\n    for j in {range}:\n        context c{{i}}{{j}}\n");
        let (line, column, message, _) = refusal(&source);
        assert_eq!((line, column), (2, 5));
        assert_eq!(
            message,
            format!("the range `{value}` ends before it starts")
        );
    }
}

#[test]
fn a_loop_takes_ten_thousand_values() {
    let program = parsed("for i in 0..10000:\n    let a = 1\n");
    assert_eq!(program.statements.len(), 10_000);
}

/// What the loops of a program write is bounded, whatever their number of
/// values: the error says by how much, at the loop that goes past it.
#[test]
fn what_the_loops_of_a_program_write_is_bounded() {
    let loops = |values: usize| {
        format!("let a = 1\nfor i in 0..{values}:\n    let a{{i}} = 1\nfor i in 0..{values}:\n    let b{{i}} = 1\n")
    };
    assert_eq!(parsed(&loops(4_000)).statements.len(), 8_001);
    let (line, column, message, hint) = refusal(&loops(5_000));
    assert_eq!((line, column), (4, 1));
    assert_eq!(
        message,
        "this `for` loop takes the program past the 1500000 bytes its declaration loops may write"
    );
    assert_eq!(
        hint,
        "give the loops fewer values, or a shorter body; what they write is every copy of their \
         bodies and a record of where it comes from"
    );
}

#[test]
fn a_loops_variable_that_is_not_a_name_is_refused() {
    for var in ["(a, b)", "2x", "if", "a.b", "`a`"] {
        let source = format!("for {var} in 0..2:\n    context c\n");
        let (line, column, message, _) = refusal(&source);
        assert_eq!((line, column), (1, 1));
        assert_eq!(
            message,
            format!("the variable of a `for` loop is a name, and `{var}` is not one")
        );
    }
}
