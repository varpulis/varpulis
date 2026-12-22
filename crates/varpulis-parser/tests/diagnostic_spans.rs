//! Diagnostics point at the user's source, not at the text the parser
//! rewrites it into before parsing.
//!
//! The parser turns indentation into block markers and normalizes line
//! endings before the grammar runs. Every span, position, line and column a
//! caller sees must still be a place in the text the caller passed in.

use varpulis_core::ast::Stmt;
use varpulis_core::validate::{diagnostic_position, validate};
use varpulis_parser::error::SourceLocation;
use varpulis_parser::{parse, ParseError};

/// 1-based (line, column) of a parse error, after checking that the byte
/// position it carries agrees with its line and column.
fn parse_error_at(source: &str) -> (usize, usize) {
    match parse(source) {
        Err(ParseError::Located {
            line,
            column,
            position,
            ..
        }) => {
            assert!(position <= source.len(), "position {position} past the end");
            assert_eq!(
                diagnostic_position(source, position),
                (line, column),
                "position {position} and line:column disagree"
            );
            (line, column)
        }
        other => panic!("expected a located parse error, got {other:?}"),
    }
}

/// 1-based (line, column) of the first validator diagnostic with `code`.
fn diagnostic_at(source: &str, code: &str) -> (usize, usize) {
    let program = parse(source).expect("source parses");
    let result = validate(source, &program);
    let d = result
        .diagnostics
        .iter()
        .find(|d| d.code == Some(code))
        .unwrap_or_else(|| panic!("no {code} in {:?}", result.diagnostics));
    assert!(d.span.start <= d.span.end && d.span.end <= source.len());
    diagnostic_position(source, d.span.start)
}

/// Line and column of the first occurrence of `needle`, the way an editor
/// counts them.
fn find(source: &str, needle: &str) -> (usize, usize) {
    let at = source.find(needle).expect("needle in source");
    diagnostic_position(source, at)
}

const EVENT: &str = "event Trade:\n    symbol: str\n    price: float\n";

#[test]
fn parse_error_before_any_block() {
    let src = format!("stream S = Trade.wher(price > 1)\n{EVENT}");
    assert_eq!(parse_error_at(&src), (1, 18));
}

#[test]
fn parse_error_inside_a_block() {
    // The field rule fails as a whole: the error sits on its first token.
    let src = "event Trade:\n    symbol: str\n    price float\n";
    assert_eq!(parse_error_at(src), (3, 5));
}

#[test]
fn parse_error_inside_nested_blocks() {
    let src = "fn f(x: int) -> int:\n    if x > 1:\n        let y = x\n        return y ?? 2\n    return 0\n";
    assert_eq!(parse_error_at(src), (4, 18));
}

#[test]
fn parse_error_after_an_expanded_loop() {
    let src =
        format!("{EVENT}for i in 0..3:\n    context c{{i}}\n\nstream S = Trade.wher(price > 1)\n");
    assert_eq!(parse_error_at(&src), (7, 18));
}

#[test]
fn parse_error_inside_an_expanded_loop_body() {
    // Every copy of the body points back at the one the user wrote.
    let src = format!("{EVENT}for i in 0..2:\n    stream S{{i}} = Trade.wher(price > {{i}})\n");
    assert_eq!(parse_error_at(&src), find(&src, "wher"));
    assert_eq!(parse_error_at(&src), (5, 25));
}

#[test]
fn validator_diagnostic_in_an_expanded_loop_body() {
    // `S{i}` expands to S0 and S1, then `stream S1` collides with the copy.
    let src = format!("{EVENT}for i in 0..2:\n    stream S{{i}} = Trade\n\nstream S1 = Trade\n");
    assert_eq!(diagnostic_at(&src, "E002"), (7, 1));
    let program = parse(&src).unwrap();
    let result = validate(&src, &program);
    let d = result
        .diagnostics
        .iter()
        .find(|d| d.code == Some("E002"))
        .unwrap();
    assert_eq!(diagnostic_position(&src, d.related[0].span.start), (5, 5));
}

/// Every statement span of every example program starts on a token the
/// user wrote and slices the source on character boundaries.
#[test]
fn example_programs_have_spans_on_their_own_text() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let mut files = Vec::new();
    let mut dirs = vec![root];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "vpl") {
                files.push(path);
            }
        }
    }
    assert!(!files.is_empty());
    let mut checked = 0;
    for path in files {
        let src = std::fs::read_to_string(&path).unwrap();
        let Ok(program) = parse(&src) else { continue };
        for stmt in &program.statements {
            let text = src.get(stmt.span.start..stmt.span.end).unwrap_or_else(|| {
                panic!("{}: span {:?} off the source", path.display(), stmt.span)
            });
            assert!(
                text.starts_with(|c: char| !c.is_whitespace()),
                "{}: statement span starts on whitespace: {text:?}",
                path.display()
            );
            checked += 1;
        }
    }
    assert!(checked > 100, "only {checked} statements checked");
}

#[test]
fn parse_error_after_one_block() {
    let src = format!("{EVENT}\nstream S = Trade.wher(price > 1)\n");
    assert_eq!(parse_error_at(&src), find(&src, "wher"));
    assert_eq!(parse_error_at(&src), (5, 18));
}

#[test]
fn parse_error_after_nested_blocks() {
    let src = format!(
        "{EVENT}\nfn grade(x: int) -> int:\n    if x > 10:\n        if x > 100:\n            return 2\n        else:\n            return 1\n    return 0\n\nstream S = Trade.wher(price > 1)\n"
    );
    assert_eq!(parse_error_at(&src), find(&src, "wher"));
    assert_eq!(parse_error_at(&src), (13, 18));
}

#[test]
fn parse_error_on_last_line_without_newline() {
    let src = format!("{EVENT}\nstream S = Trade.wher(price > 1)");
    assert_eq!(parse_error_at(&src), (5, 18));
}

#[test]
fn parse_error_with_crlf_line_endings() {
    let src = format!("{EVENT}\nstream S = Trade.wher(price > 1)\n").replace('\n', "\r\n");
    assert_eq!(parse_error_at(&src), find(&src, "wher"));
    assert_eq!(parse_error_at(&src), (5, 18));
}

#[test]
fn parse_error_after_multibyte_text_and_tabs() {
    // A comment with two-, three- and four-byte characters inside the block,
    // tab indentation, and a multi-byte string before the error on its line.
    let src = "event Trade:\n\t# prix en €, 💶 ou £\n\tsymbol: str\n\tprice: float\n\nstream S = Trade.where(symbol == \"é\").wher(price > 1)\n";
    assert_eq!(parse_error_at(src), find(src, "wher("));
    assert_eq!(parse_error_at(src), (6, 39));
}

#[test]
fn validator_diagnostic_before_any_block() {
    let src = format!("stream S = Trade\nstream S = Trade\n{EVENT}");
    assert_eq!(diagnostic_at(&src, "E002"), (2, 1));
}

#[test]
fn validator_diagnostic_after_one_block() {
    let src = format!("{EVENT}\nstream S = Trade\nstream S = Trade\n");
    assert_eq!(diagnostic_at(&src, "E002"), (6, 1));
}

#[test]
fn validator_diagnostic_inside_and_after_nested_blocks() {
    let src = format!(
        "{EVENT}\nfn grade(x: int) -> int:\n    if x > 10:\n        if x > 100:\n            return 2\n        else:\n            return 1\n    return 0\n\nstream S = Trade\n    .where(price > 1)\n\nstream S = Trade"
    );
    assert_eq!(diagnostic_at(&src, "E002"), (16, 1));
    // The related span points at the first declaration.
    let program = parse(&src).unwrap();
    let result = validate(&src, &program);
    let d = result
        .diagnostics
        .iter()
        .find(|d| d.code == Some("E002"))
        .unwrap();
    assert_eq!(diagnostic_position(&src, d.related[0].span.start), (13, 1));
}

#[test]
fn validator_diagnostic_with_crlf_and_multibyte() {
    let src = "event Trade:\r\n    # prix en €\r\n    symbol: str\r\n\r\nstream S = Trade\r\nstream S = Trade\r\n";
    assert_eq!(diagnostic_at(src, "E002"), (6, 1));
}

#[test]
fn statement_and_operation_spans_cover_the_source_text() {
    let src = format!(
        "{EVENT}\nfn f(x: int) -> int:\n    if x > 1:\n        return x\n    return 0\n\nstream S = Trade\n    .where(price > 1)\n    .emit(p: price)"
    );
    let program = parse(&src).unwrap();
    let mut texts = Vec::new();
    for stmt in &program.statements {
        texts.push(&src[stmt.span.start..stmt.span.end]);
        if let Stmt::StreamDecl { op_spans, .. } = &stmt.node {
            for s in op_spans {
                texts.push(&src[s.start..s.end]);
            }
        }
    }
    assert!(texts[0].starts_with("event Trade:"), "{texts:?}");
    assert!(texts[0].trim_end().ends_with("price: float"), "{texts:?}");
    assert!(texts[1].starts_with("fn f(x: int)"), "{texts:?}");
    assert!(texts[1].trim_end().ends_with("return 0"), "{texts:?}");
    assert!(texts[2].starts_with("stream S = Trade"), "{texts:?}");
    assert!(texts[2].ends_with(".emit(p: price)"), "{texts:?}");
    assert_eq!(texts[3], ".where(price > 1)");
    assert_eq!(texts[4], ".emit(p: price)");
}

#[test]
fn source_location_counts_bytes_in_and_characters_out() {
    // "é" and "€" take 2 and 3 bytes: byte 7 is the "x" on line 2.
    let src = "é\n€ = x";
    let loc = SourceLocation::from_position(src, src.find('x').unwrap());
    assert_eq!((loc.line, loc.column), (2, 5));
    assert_eq!(
        (loc.line, loc.column),
        diagnostic_position(src, loc.position)
    );
}

/// The text of each top-level statement.
fn statement_texts(src: &str) -> Vec<&str> {
    parse(src)
        .expect("source parses")
        .statements
        .iter()
        .map(|s| &src[s.span.start..s.span.end])
        .collect()
}

/// A block statement ends with its last line of code, not with the blank
/// lines and comments between it and the next statement.
#[test]
fn block_spans_end_at_their_last_code() {
    let src = "event E:\n    a: int\n\n# c\n\nstream S = E\n";
    assert_eq!(statement_texts(src)[0], "event E:\n    a: int");

    // A comment closing the last line is not part of the code either.
    let src = "event E:\n    a: int  # the \"a\" field\n    # more\nstream S = E\n";
    assert_eq!(statement_texts(src)[0], "event E:\n    a: int");

    // Nor are the blanks after it, whatever they are.
    let src = "event E:\n    a: int \u{a0}\t\u{b}\u{3000}\nstream S = E\n";
    assert_eq!(statement_texts(src)[0], "event E:\n    a: int");

    // The last code may go on after a comment or a string over lines.
    for block in [
        "fn f() -> int:\n    return 1 /* c\n */ + 2",
        "fn f() -> str:\n    return \"a\n b\"",
    ] {
        let src = format!("{block}  \n\n# c\nstream S = E\n");
        assert_eq!(statement_texts(&src)[0], block);
    }

    // Nested blocks closing on the same line, and blocks closed by the end
    // of the file.
    let src = "fn f(x: int) -> int:\n    if x > 1:\n        return x\n\n    # done\n\nfn g() -> str:\n    return \"#\" # tail\n\n# end\n";
    let texts = statement_texts(src);
    assert_eq!(
        texts[0],
        "fn f(x: int) -> int:\n    if x > 1:\n        return x"
    );
    assert_eq!(texts[1], "fn g() -> str:\n    return \"#\"");
}

/// An error found where a block closes is the next statement's: the
/// marker that closes the block stands before that statement's first token.
#[test]
fn parse_error_where_a_block_closes_points_at_the_next_token() {
    for comment in ["", "/* c */ ", "/* c\n   d */"] {
        let src = format!("fn f(x: int) -> int:\n    return x +\n\n# c\n\n{comment}stream S = E\n");
        assert_eq!(parse_error_at(&src), find(&src, "stream"));
    }
}

/// Comments that open or close a line around code do not move where a
/// block's code ends.
#[test]
fn block_spans_skip_block_comments() {
    let src = "event E:\n    a: int /* starts\n    b: int ends */\n\nstream S = E\n";
    assert_eq!(statement_texts(src)[0], "event E:\n    a: int");

    let src = "fn f() -> int:\n    let y = 1\n    /* c */ return y\n\nstream S = E\n";
    assert_eq!(
        statement_texts(src)[0],
        "fn f() -> int:\n    let y = 1\n    /* c */ return y"
    );

    // Nor does one before the code that comes after the block.
    for comment in ["/* c */", "/* c\n    d */", "/* c */ /*\n*/"] {
        let src = format!("event E:\n    a: int\n\n{comment} stream S = E\n");
        let texts = statement_texts(&src);
        assert_eq!(texts[0], "event E:\n    a: int", "{src}");
        assert!(texts[1].starts_with("stream S = E"), "{src}");
    }
}

/// A statement of a loop's body ends in the body where it does when it is
/// written by hand, whatever its line ends with, and past a value's `{i}`.
#[test]
fn a_statement_of_a_loops_body_ends_where_the_body_has_its_end() {
    for line_end in ["\n", "\r\n", ""] {
        let statement = format!("stream S = E{line_end}");
        let src = format!("for i in 0..2:\n    {statement}");
        assert_eq!(
            statement_texts(&src),
            [statement_texts(&statement)[0]; 2],
            "{src:?}"
        );
    }
    let body = "fn f{i}() -> int:\n        return {i}";
    let src = format!("for i in 0..2:\n    {body}  # c\n");
    assert_eq!(statement_texts(&src), [body; 2]);
}

/// The last statement of a copy stops where the copy does, whatever the next
/// one begins with, so every copy of a statement is the same text of the body.
#[test]
fn the_last_statement_of_a_copy_stops_where_the_copy_does() {
    for first in [
        "",
        "# note\n",
        "  \n",
        "    /* a\n b */\n",
        "  # note\n\n\t# more\n",
    ] {
        let body = |from: &str| {
            format!(
                "for i in {from}:\n{first}    stream S{{i}} = E\n    stream T{{i}} = E\nstream U = E\n"
            )
        };
        let (once, thrice) = (body("0..1"), body("0..3"));
        let [s, t, u] = statement_texts(&once)[..] else {
            panic!("{once}");
        };
        assert_eq!(t.trim_end(), "stream T{i} = E", "{first:?}");
        assert_eq!(statement_texts(&thrice), [s, t, s, t, s, t, u], "{first:?}");

        // In a loop in a loop's body too.
        let nest = format!(
            "for i in 0..2:\n{first}    for j in 0..2:\n{first}        stream S{{i}}{{j}} = E\n    \
             stream T{{i}} = E\n"
        );
        let texts = statement_texts(&nest);
        assert_eq!(texts[0].trim_end(), "stream S{i}{j} = E", "{first:?}");
        assert_eq!(texts[2].trim_end(), "stream T{i} = E", "{first:?}");
        assert_eq!(texts[0], texts[1], "{first:?}");
        assert_eq!(texts[3..], texts[..3], "{first:?}");
    }
}
