//! A line that begins inside a string or a `/* */` comment is not code: the
//! blanks it begins with are the string's or the comment's, and no
//! indentation. Code after a comment that begins a line is indented as the
//! comment is, on whatever line the comment ends.

use varpulis_parser::parse;

/// What the parser reads in `source`, with the line ends that its strings
/// hold written as blanks.
fn read(source: &str) -> String {
    let program = parse(source).unwrap_or_else(|e| panic!("{e}\n{source}"));
    format!("{:?}", program.statements).replace("\\n", " ")
}

/// [`read`], without the spans.
fn read_but_for_spans(source: &str) -> String {
    let mut read = read(source);
    while let Some(start) = read.find("Span {") {
        let end = start + read[start..].find('}').unwrap() + 1;
        read.replace_range(start..end, "");
    }
    read
}

/// In each program, `~` stands for a blank or a line end in a string or a
/// comment: it reads the same either way, spans included.
#[test]
fn a_line_that_begins_inside_opens_and_closes_no_block() {
    for program in [
        "fn f(x: int) -> int:\n    let y = /* c~*/x\n    return y\n",
        "fn f(x: int) -> int: /* c~*/\n    return x\n",
        "fn f(x: int) -> int:\n    if x > 1:\n        return 1 /*~if x:~*/\n    return 0\n",
        "fn f() -> str:\n    let s = \"a~b\"\n    return s\n",
        "fn f() -> str:\n    let s = 'a~if x:~b'\n    return s\nlet a = 1\n",
        "event E:\n    a: int /* c~d */\n    b: str\nstream S = E\n    .where(b == \"~\")\n",
        "let a = /* c~*/ 1\nlet b = \"~fn f():~\" /*~*/ + \"c\"\n",
        // An event on one line: the comment after a colon is not a block.
        "  event E: /* c~*/ a: int\n  event F: b: /*~*/ int\n  stream S = E\n",
    ] {
        for blanks in ["", " ", "      ", "            ", "\t"] {
            let one_line = program.replace('~', &format!(" {blanks}"));
            let over_lines = program.replace('~', &format!("\n{blanks}"));
            assert_eq!(read(&over_lines), read(&one_line), "{over_lines}");
        }
    }
}

/// A comment before the code of a line changes nothing to the block that
/// code is in, closes or opens: each program reads as without its comments,
/// which take one line or several.
#[test]
fn a_comment_before_code_changes_no_block() {
    for program in [
        // The code after it closes a block, or several.
        "fn f(x: int) -> int:\n    if x > 1:\n        return 1\n    /*~*/ return 0\nlet a = 1\n",
        "event E:\n    a: int\n/*~*/ stream S = E\n    .where(a > 1)\n",
        "fn f(x: int) -> int:\n    for i in 0..3:\n        while x > i:\n            return i\n/*~*/ let a = 1\n",
        // It opens one: it is the first of the block, or the block's header.
        "fn f(x: int) -> int:\n    /*~*/ let y = x\n    return y\n",
        "event E:\n    /*~*/ a: int\n    b: str\n",
        "/*~*/ fn f(x: int) -> int:\n    /*~*/ if x > 1:\n        return 1\n    return 0\nlet a = 1\n",
        "fn f(x: int) -> int:\n    if x > 1:\n        return 1\n    /*~*/ /*~*/ else:\n        /*~*/ return 2\n    /*~*/ let y = 1\n    return y\n",
        // It is in the block of the line above.
        "fn f() -> int:\n    let y = 1\n    /*~*/ return y\n",
        // Indented further, it goes on with that line.
        "stream S = E\n    /*~*/ .where(a > 1)\n        /*~*/ .emit(b: a)\nlet a = 1\n",
        // A loop's.
        "/*~*/ for i in 0..2:\n    /*~*/ fn f{i}() -> int:\n        return {i}\n    /*~*/ let b{i} = 1\n/*~*/ let a = 1\n",
    ] {
        let without = read_but_for_spans(&program.replace("/*~*/ ", ""));
        for comment in [
            " c ",
            "\n",
            " if x:\n",
            " c\n    ",
            "\n\n                d ",
            "\r\n\t",
        ] {
            let source = program.replace('~', comment);
            assert_eq!(read_but_for_spans(&source), without, "{source}");
        }
    }
}

/// The blanks at the end of a line of code are dropped, wherever the line
/// begins.
#[test]
fn the_blanks_after_the_code_of_a_line_are_dropped() {
    for program in [
        "let a = 1",
        "/* c */ let a = 1",
        "/* c\n*/ let a = 1",
        "let a = 1 + /* c\n*/ 2",
        "let a = \"b\n  c  \"",
        "fn f():\n    return 'b\nc' + /*\n*/ 'd'",
    ] {
        let without = read_but_for_spans(program);
        for blanks in [" ", "\t  ", "\u{a0}", " \u{b}\u{3000} "] {
            for line_end in ["", "\n", "\r\n"] {
                let source = format!("{program}{blanks}{line_end}");
                assert_eq!(read_but_for_spans(&source), without, "{source:?}");
            }
        }
    }
}
