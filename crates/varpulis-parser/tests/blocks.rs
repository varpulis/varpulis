//! Which block each line of code is in, by the rule docs/language/syntax.md
//! gives under "Blocks". The lines of a block begin with the blanks of its
//! first line of code. A line that begins with the blanks of the line that
//! opened a block, or of the lines of a block further out, closes the blocks
//! between. Any other line of code is refused, with its indentation and that
//! of the block it is nearest to.

use varpulis_core::validate::diagnostic_position;
use varpulis_parser::{parse, ParseError};

/// Every kind of block, in each other where the grammar allows it, and
/// statements that go on over lines. `~` stands for a level of indentation.
const PROGRAM: &str = r#"event E:
~a: int
~b: str
config:
~max: 10
~name: "x"
fn f(x: int) -> int:
~let a = x
~if x > 1:
~~if x > 2:
~~~for i in 0..x:
~~~~while a > i:
~~~~~a := a - 1
~~~~a := a + 1
~~~return 3
~~return 2
~elif x == 1:
~~return
~~~~1
~else:
~~if x < 0:
~~~return 0
~return g(
~~a,
~~~x)
fn g(x: int, y: int) -> int:
~while x > y:
~~for i in 0..3:
~~~if i > x:
~~~~return i
stream S = E
~.where(a > 1
~~and b == "x")
~.emit(a: a)
"#;

/// `program` with `level(n)` for the blanks of a line `n` levels deep.
fn indented(program: &str, level: impl Fn(usize) -> String) -> String {
    let mut text = String::new();
    for line in program.lines() {
        let code = line.trim_start_matches('~');
        text += &level(line.len() - code.len());
        text += code;
        text.push('\n');
    }
    text
}

/// `program` as the pages write it, four spaces a level.
fn plain(program: &str) -> String {
    indented(program, |n| "    ".repeat(n))
}

/// What `source` reads as, but for its spans.
fn read(source: &str) -> String {
    let program = parse(source).unwrap_or_else(|e| panic!("{e:?}\n{source}"));
    let mut tree = format!("{program:?}");
    while let Some(start) = tree.find("Span {") {
        let end = start + tree[start..].find('}').unwrap() + 1;
        tree.replace_range(start..end, "");
    }
    tree
}

/// The line, the column, the message and the hint `source` is refused with.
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

/// `source` is refused at `line` and `column` for its indentation, `has`, with
/// `hint`, whatever ends its lines.
fn misplaced(source: &str, (line, column): (usize, usize), has: &str, hint: &str) {
    for end in ["\n", "\r\n"] {
        let source = source.replace('\n', end);
        assert_eq!(
            refusal(&source),
            (
                line,
                column,
                format!("the indentation of this line, {has}, is that of no block above it"),
                hint.to_string()
            ),
            "{source:?}"
        );
    }
}

/// A level is any blanks after those of the level around it, and the program is
/// the same.
#[test]
fn a_block_is_indented_with_any_blanks() {
    let expected = read(&plain(PROGRAM));
    for blanks in ["  ", " ", "\t", "\t ", " \t", "         ", "\u{a0}"] {
        assert_eq!(read(&indented(PROGRAM, |n| blanks.repeat(n))), expected);
    }
    // Each level with its own.
    for levels in [
        ["\t", "  ", " ", "    ", "\t\t"],
        [" ", "\t", " \t ", " ", "  "],
    ] {
        assert_eq!(read(&indented(PROGRAM, |n| levels[..n].concat())), expected);
    }
}

/// Two blocks beside each other need not be indented alike.
#[test]
fn each_block_has_the_blanks_of_its_own_first_line() {
    let written = "event E:\n  a: int\n  b: str\nfn f(x: int) -> int:\n\tif x > 1:\n\t  return 2\n\
                   \telse:\n\t\t\treturn 3\n\treturn 1\nstream S = E\n";
    let program =
        "event E:\n~a: int\n~b: str\nfn f(x: int) -> int:\n~if x > 1:\n~~return 2\n~else:\n\
         ~~return 3\n~return 1\nstream S = E\n";
    assert_eq!(read(written), read(&plain(program)));
}

/// A line indented as the line that opened a block is after it, wherever that
/// line is: at the start of its own block, further in, or in a program indented
/// as a whole, whose last blocks the end of the text closes.
#[test]
fn a_line_indented_as_the_opener_closes_its_block() {
    let expected = read(&plain(PROGRAM));
    for around in ["    ", "\t", "  \t"] {
        let whole = indented(PROGRAM, |n| format!("{around}{}", "  ".repeat(n)));
        assert_eq!(read(&whole), expected);
    }

    let last =
        "event E:\n~a: int\nfn f(x: int) -> int:\n~if x > 1:\n~~return 2\n~else:\n~~return 1";
    let expected = read(&plain(last));
    let whole = indented(last, |n| "    ".repeat(n + 1));
    let whole = whole.trim_end();
    for end in [
        "",
        "\n",
        "\n\n    ",
        "\n# note",
        "\n  # note\n",
        "\n    # note\n",
        "\n/* over\n  lines */\n",
        "\n      /* over\n\n lines */ # note\n\n",
    ] {
        assert_eq!(read(&format!("{whole}{end}")), expected, "{end:?}");
    }

    // The `if` goes on at the indentation of no block: the function's lines
    // have four spaces, and it has eight.
    let further =
        "fn f(x: int) -> int:\n    let a = x\n        if x > 1:\n            return 2\n        \
                   return a\n    return 1\n";
    let program =
        "fn f(x: int) -> int:\n~let a = x\n~if x > 1:\n~~return 2\n~return a\n~return 1\n";
    assert_eq!(read(further), read(&plain(program)));
    misplaced(
        &further.replace("        return a", "          return a"),
        (5, 11),
        "10 spaces",
        "indent it with 12 spaces to be in the block of the `if` on line 3, or with 8 spaces to be \
         after it",
    );
}

/// The same where the block is on a line of an operation's argument: a lambda's
/// block holds no `if`, which is what is said of it once its own block is
/// closed.
#[test]
fn a_block_opened_in_an_argument_is_closed_the_same_way() {
    let source = |closing: &str| {
        format!(
            "stream S = E\n    .process(e => {{\n        if e.a > 1:\n            \
             e.a\n{closing}}})\n    .emit(a: 1)\n"
        )
    };
    let (line, column, message, _) = refusal(&source("        "));
    assert_eq!((line, column), (3, 9), "{message}");
    assert!(
        message.starts_with("an `if` block in a lambda's block"),
        "{message}"
    );
    for closing in ["    ", "          ", "\t"] {
        let has = match closing {
            "\t" => "1 tab".to_string(),
            blanks => format!("{} spaces", blanks.len()),
        };
        misplaced(
            &source(closing),
            (5, 1 + closing.len()),
            &has,
            "indent it with 12 spaces to be in the block of the `if` on line 3, or with 8 spaces \
             to be after it",
        );
    }
}

/// A line of code that begins with the blanks of no block is refused, with the
/// block it is nearest to.
#[test]
fn a_line_with_the_indentation_of_no_block_is_refused() {
    // The page's.
    misplaced(
        "fn level(score: int) -> str:\n    if score > 90:\n        return \"high\"\n      return \
         \"low\"\n",
        (4, 7),
        "6 spaces",
        "indent it with 8 spaces to be in the block of the `if` on line 2, or with 4 spaces to be \
         after it",
    );
    // Less than the lines of the only block.
    let in_f =
        "indent it with 4 spaces to be in the block of the `fn` on line 1, or not at all to \
                be after it";
    for (blanks, has) in [
        ("  ", "2 spaces"),
        ("   ", "3 spaces"),
        // A tab stands for no number of spaces, nor does another blank.
        ("\t", "1 tab"),
        ("  \t", "2 spaces and 1 tab"),
        ("\u{a0}\u{a0}\u{a0}\u{a0}", "4 no-break spaces"),
    ] {
        let source = format!("fn f() -> int:\n    let a = 1\n{blanks}return a\n");
        misplaced(&source, (3, 1 + blanks.chars().count()), has, in_f);
        // It is so inside a bracket, and after an operator.
        let source = format!("fn f() -> int:\n    let a = g(1,\n{blanks}2) +\n    3\n");
        misplaced(&source, (3, 1 + blanks.chars().count()), has, in_f);
    }
    // Of the blocks that hold it, the first it does not begin as.
    let blocks = "fn f(x: int) -> int:\n\tif x > 1:\n\t\tif x > 2:\n\t\t\treturn 3\n";
    for (line, column, has, block, within, after) in [
        (
            "  return 2",
            3,
            "2 spaces",
            "`if` on line 3",
            "3 tabs",
            "with 2 tabs",
        ),
        (
            "\t  return 2",
            4,
            "1 tab and 2 spaces",
            "`if` on line 2",
            "2 tabs",
            "with 1 tab",
        ),
        (
            "\t\t return 2",
            4,
            "2 tabs and 1 space",
            "`if` on line 3",
            "3 tabs",
            "with 2 tabs",
        ),
    ] {
        misplaced(
            &format!("{blocks}{line}\n"),
            (5, column),
            has,
            &format!("indent it with {within} to be in the block of the {block}, or {after} to be after it"),
        );
    }
    // Right under the line that opens the block.
    misplaced(
        "fn f(x: int) -> int:\n    if x > 1:\n  return 2\n",
        (3, 3),
        "2 spaces",
        "indent it with 4 spaces, then more, to be in the block of the `if` on line 2",
    );
    // In a program indented as a whole.
    misplaced(
        "    event E:\n        a: int\n  stream S = E\n",
        (3, 3),
        "2 spaces",
        "indent it with 8 spaces to be in the block of the `event` on line 1, or with 4 spaces to \
         be after it",
    );
    // Code after a comment is indented as the comment.
    misplaced(
        "fn f() -> int:\n    let a = 1\n  /* note */ return a\n",
        (3, 3),
        "2 spaces",
        in_f,
    );
    // In the body of a declaration loop, whose copies leave its blanks out: they
    // are told as the program has them.
    misplaced(
        "for i in 0..2:\n    fn f{i}(x: int) -> int:\n        if x > {i}:\n            return 1\n          \
         return 2\n",
        (5, 11),
        "10 spaces",
        "indent it with 12 spaces to be in the block of the `if` on line 3, or with 8 spaces to be \
         after it",
    );
}

/// Blank lines and comments may be indented in any way, and so may the lines of
/// a string.
#[test]
fn what_is_no_code_is_in_no_block() {
    let program = plain(PROGRAM);
    let expected = read(&program);
    for between in [
        "",
        "  ",
        "\t",
        "\u{a0}",
        " \u{a0}\t",
        "# note",
        "  # note",
        "\u{a0}# note",
        "\t\t# if x > 1:",
        "/* note */",
        "      /* fn f():\n  return 1 */",
        "  /* a */ /* b\n*/ # c",
    ] {
        let lines: Vec<&str> = program.lines().collect();
        let source = lines.join(&format!("\n{between}\n"));
        assert_eq!(read(&source), expected, "{between:?}");
        assert_eq!(read(&source.replace('\n', "\r\n")), expected, "{between:?}");
    }

    let string = "fn f() -> str:\n    let a = \"one\n  two\n\t# three\n\"\n    return a\n";
    assert!(read(string).contains("one\\n  two\\n\\t# three\\n"));
}

/// The blanks between a comment and the code after it are of any kind.
#[test]
fn a_comment_before_code_counts_as_its_indentation() {
    let plain = "fn f(x: int) -> int:\n    if x > 1:\n        return 2\n    return 1\n";
    for blanks in [" ", "", "\t", "\u{a0}", "        "] {
        let source = plain
            .replace("return", &format!("/* note */{blanks}return"))
            .replace("if", &format!("/* a\n */ /* b */{blanks}if"));
        assert_eq!(read(&source), read(plain), "{source:?}");
    }
}

/// A line opens a block with its first word and its colon, whatever is written
/// around what the block needs.
#[test]
fn a_line_that_opens_a_block() {
    let plain =
        "fn f(x: int) -> int:\n    while x > 9:\n        return 9\n    for i in 0..3:\n        \
                 return i\n    if x > 1:\n        return 2\n    elif x > 0:\n        return 1\n    \
                 else:\n        return 0\n";
    for (from, to) in [
        ("else:", "else :"),
        ("else:", "else\t: # note"),
        ("else:", "else/* note */:"),
        ("if x > 1:", "if(x > 1):"),
        ("if x > 1:", "if (x > 1) :"),
        ("if x > 1:", "if\tx > 1 /* note */ :  # note"),
        ("if x > 1:", "if/* note */x > 1:"),
        ("elif x > 0:", "elif(x > 0):"),
        ("while x > 9:", "while(x > 9):"),
        ("for i in 0..3:", "for\ti in 0..3 :"),
        ("fn f(x: int) -> int:", "fn\tf(x: int) -> int :"),
        (
            "fn f(x: int) -> int:",
            "fn /* note */ f(x: int) -> int: # note",
        ),
    ] {
        assert!(plain.contains(from));
        assert_eq!(read(&plain.replacen(from, to, 1)), read(plain), "{to}");
    }

    // A name that starts with a word, and the word for a name, open none.
    let plain = "stream S = E\n    .emit(event: a, iffy: b)\n";
    for source in [
        "stream S = E\n    .emit(\n        event:\n            a,\n        iffy:\n            b)\n",
        "stream S = E\n    .emit(\n        event:\n    a,\n        iffy:\n  b)\n",
    ] {
        assert_eq!(read(source), read(plain), "{source}");
    }
}

/// The line that opens a block is whole, and its lines are under it.
#[test]
fn a_block_without_its_lines_is_refused_with_what_a_block_is() {
    for (source, line, column) in [
        ("fn f() -> int:\nreturn 1\n", 2, 1),
        ("fn f() -> int: return 1\n", 1, 16),
        (
            "fn f(x: int) -> int:\n    if x > 1: return 1\n    return 2\n",
            2,
            15,
        ),
        (
            "fn f(x: int) -> int:\n    if x > 1\n        and x < 3:\n        return 1\n",
            4,
            9,
        ),
        ("fn f(x: int) -> int:\n    if x > 1:\n    return 1\n", 3, 5),
        // Further than the lines of the block around, and not than the `if`.
        (
            "fn f(x: int) -> int:\n    let a = x\n        if x > 1:\n      return 2\n",
            4,
            7,
        ),
    ] {
        let (at_line, at_column, message, hint) = refusal(source);
        assert_eq!(
            (at_line, at_column, message.as_str(), hint.as_str()),
            (
                line,
                column,
                "Expected indented block",
                "a block is the lines under the one that opens it, indented further than it; the \
                 one that opens it is a single line, from its first word to its colon"
            ),
            "{source}"
        );
    }
}

/// A line that starts with `for`, `while` or `elif` opens a loop or a branch,
/// or is refused: these words are no names there.
#[test]
fn a_loop_or_a_branch_without_its_colon_is_refused() {
    for (header, word, what, form) in [
        ("for i in 0..2", "for", "loop", "for i in 0..10:"),
        ("for i 0..2", "for", "loop", "for i in 0..10:"),
        ("for i in 0..2 # :", "for", "loop", "for i in 0..10:"),
        ("while x > 1", "while", "loop", "while n > 0:"),
        ("while (x > 1)", "while", "loop", "while n > 0:"),
        ("elif x > 1", "elif", "branch", "elif n > 0:"),
        ("elif (x > 1)", "elif", "branch", "elif n > 0:"),
    ] {
        let source = format!(
            "fn f(x: int) -> int:\n    if x > 5:\n        return 5\n    {header}\n        return 1\n    \
             return 2\n"
        );
        assert_eq!(
            refusal(&source),
            (
                4,
                5,
                format!("this `{word}` opens no {what}: its line does not end with a colon"),
                format!("write `{form}`, and the lines of the {what} under it, indented further"),
            ),
            "{source}"
        );
    }
    // As a part of a name, or elsewhere in an expression, it is no such word.
    read("fn f(x: int) -> int:\n    forward(x)\n    while_x := 1\n    x.for\n    return 2\n");
}
