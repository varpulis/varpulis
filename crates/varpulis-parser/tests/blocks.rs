//! Which block each line of code is in, by the rule docs/language/syntax.md
//! gives under "Blocks". The lines of a block begin with the blanks of its
//! first line of code. A line that begins with the blanks of the line that
//! opened a block, or of the lines of a block further out, closes the blocks
//! between. Any other line of code is refused, with its indentation and that
//! of the block it is nearest to, and so is a statement that begins further in
//! than its block. What is wrong further up is said first.

use varpulis_core::validate::diagnostic_position;
use varpulis_core::Span;
use varpulis_parser::indent::preprocess_indentation;
use varpulis_parser::{parse, ParseError};

/// Every kind of block, in each other where the grammar allows it, and
/// statements that go on over lines. `~` stands for a level of indentation.
const PROGRAM: &str = r#"event E:
~a: int
~b: str
type T:
~a: int
~b: [int]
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

/// `source` is refused at `line` and `column` for its indentation.
fn misplaced_at(source: &str, (line, column): (usize, usize)) {
    let refused = refusal(source);
    assert_eq!((refused.0, refused.1), (line, column), "{source}");
    assert!(
        refused.2.ends_with("is that of no block above it"),
        "{}",
        refused.2
    );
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

    // A line at the margin is after all of them.
    let whole =
        "    event E:\n        a: int\n    fn f(x: int) -> int:\n        if x > 1:\n            \
                 return 2\nstream S = E\n";
    let program = "event E:\n~a: int\nfn f(x: int) -> int:\n~if x > 1:\n~~return 2\nstream S = E\n";
    assert_eq!(read(whole), read(&plain(program)));
}

/// The same where the block is on a line of an argument: it is closed by a line
/// indented as the line that opened it, or as the lines of a block around it.
/// The markers of the blocks tell how many it closes: a lambda's block holds no
/// `if`, which is what is said of a program whose lines are all in a block.
#[test]
fn a_block_opened_in_an_argument_is_closed_the_same_way() {
    let source = |closing: &str| {
        format!(
            "fn f(x: int) -> int:\n    return g(e => {{\n            if e.a > 1:\n                \
             e.a\n{closing}}})\n"
        )
    };
    let blanks = |n| " ".repeat(n);
    for (closing, closed) in [(blanks(12), 1), (blanks(4), 1), (blanks(0), 2)] {
        let marked = preprocess_indentation(&source(&closing)).unwrap();
        let line = marked.lines().nth(4).unwrap();
        assert_eq!(line, format!("{}}})", "\u{ab}DEDENT\u{bb}".repeat(closed)));
    }
    for closing in [blanks(12), blanks(4)] {
        let (line, column, message, _) = refusal(&source(&closing));
        assert_eq!((line, column), (3, 13), "{message}");
        assert!(
            message.starts_with("an `if` block in a lambda's block"),
            "{message}"
        );
    }
    for (closing, has) in [
        (blanks(8), "8 spaces"),
        (blanks(14), "14 spaces"),
        (blanks(2), "2 spaces"),
        ("\t".to_string(), "1 tab"),
    ] {
        let (line, column, message, _) = refusal(&source(&closing));
        assert_eq!(
            (line, column, message.as_str()),
            (
                5,
                1 + closing.len(),
                format!("the indentation of this line, {has}, is that of no block above it")
                    .as_str()
            )
        );
        assert_eq!(
            preprocess_indentation(&source(&closing)),
            Err(format!("Line {line}, column {column}: {message}"))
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

/// A statement of a block begins with the blanks of the block's lines and no
/// more, and so do a field of an event or a type and an item of a `config:`. A
/// line that goes on with the one above it is indented as one likes.
#[test]
fn a_statement_further_in_than_its_block_is_refused() {
    let mut refused = vec![
        // Under a block that is closed.
        (
            "fn f(x: int) -> int:\n    var a = 0\n    if x > 1:\n        if x > 2:\n            a := \
             2\n        a := a + 1\n            a := a + 5\n    return a\n"
                .to_string(),
            (7, 13),
            ("12 spaces", "8 spaces"),
            ("if", 3),
        ),
        // The line that opens a block.
        (
            "fn f(x: int) -> int:\n    let a = x\n        if x > 1:\n            return 2\n        \
             return a\n    return 1\n"
                .to_string(),
            (3, 9),
            ("8 spaces", "4 spaces"),
            ("fn", 1),
        ),
        (
            "fn f() -> int:\n\tlet a = 1\n\t return a\n".to_string(),
            (3, 3),
            ("1 tab and 1 space", "1 tab"),
            ("fn", 1),
        ),
        // Code after a comment is indented as the comment.
        (
            "fn f() -> int:\n    let a = 1\n      /* note */ return a\n".to_string(),
            (3, 7),
            ("6 spaces", "4 spaces"),
            ("fn", 1),
        ),
        // In the body of a declaration loop, which is a block, and in a block
        // of its body.
        (
            "for i in 0..2:\n    let a{i} = 1\n      let b{i} = 2\n".to_string(),
            (3, 7),
            ("6 spaces", "4 spaces"),
            ("for", 1),
        ),
        (
            "for i in 0..2:\n    for j in 0..2:\n        let a{i}{j} = 1\n    let b{i} = 2\n        \
             let c{i} = 3\n"
                .to_string(),
            (5, 9),
            ("8 spaces", "4 spaces"),
            ("for", 1),
        ),
        (
            "for i in 0..2:\n    fn f{i}() -> int:\n        let a = 1\n          return a\n"
                .to_string(),
            (4, 11),
            ("10 spaces", "8 spaces"),
            ("fn", 2),
        ),
    ];
    for header in [
        "if x > 1:",
        "elif x > 1:",
        "else:",
        "for i in 0..3:",
        "while x > 1:",
    ] {
        refused.push((
            format!(
                "fn f(x: int) -> int:\n    if x > 9:\n        return 9\n    {header}\n        \
                 g(x)\n          h(x)\n    return 1\n"
            ),
            (6, 11),
            ("10 spaces", "8 spaces"),
            (header.split([' ', ':']).next().unwrap(), 4),
        ));
    }
    for (header, line) in [
        ("event E:", "a: int"),
        ("type T:", "a: int"),
        ("config:", "a: 1"),
    ] {
        refused.push((
            format!("let x = 1\n{header}\n    {line}\n      {line}\n"),
            (4, 7),
            ("6 spaces", "4 spaces"),
            (header.split([' ', ':']).next().unwrap(), 2),
        ));
    }
    for (source, (line, column), (own, within), (word, opener)) in refused {
        for end in ["\n", "\r\n"] {
            let source = source.replace('\n', end);
            assert_eq!(
                refusal(&source),
                (
                    line,
                    column,
                    format!(
                        "the indentation of this line, {own}, is further than that of its block, \
                         {within}"
                    ),
                    format!(
                        "indent it with {within} to be in the block of the `{word}` on line \
                         {opener}; only a line that goes on with the one above it may be indented \
                         further"
                    )
                ),
                "{source:?}"
            );
        }
    }

    // What the lines below hold is in the statement above them: the statements
    // of a lambda's block, the items between braces, the fields that begin on
    // the line of their event.
    for (source, program) in [
        (
            "fn f(x: int) -> int:\n    let g = e => {\n            let a = 1\n          let b = \
             2\n        a + b }\n    return 1\n",
            "fn f(x: int) -> int:\n~let g = e => {\nlet a = 1\nlet b = 2\na + b }\n~return 1\n"
                .replace("\nlet", " let")
                .replace("\na +", " a +"),
        ),
        (
            "for i in 0..2:\n    config C{i} {\n        a: 1\n          b: 2\n    }\n",
            "config C0 { a: 1 b: 2 }\nconfig C1 { a: 1 b: 2 }\n".to_string(),
        ),
        (
            "for i in 0..2:\n    event E{i}: a: int\n        b: int\n",
            "event E0:\n~a: int\n~b: int\nevent E1:\n~a: int\n~b: int\n".to_string(),
        ),
        // The program's own statements are in no block.
        (
            "let a = 1\n    let b = 2\n  let c = 3\n",
            "let a = 1\nlet b = 2\nlet c = 3\n".to_string(),
        ),
    ] {
        assert_eq!(read(source), read(&plain(&program)), "{source}");
    }
}

/// A line in no block refuses the program, which is read up to it: what is
/// wrong further up is said in its place, and may be why it is in none. Nothing
/// below the line changes what is said.
#[test]
fn what_is_wrong_further_up_is_said_first() {
    // The statement at the margin closed the function and the `if`.
    let at_the_margin =
        "fn f(x: int) -> int:\n    if x > 1:\nlet a = 3\n        if a > 2:\n            \
                         return a\n    return 2\n";
    let (line, column, message, _) = refusal(at_the_margin);
    assert_eq!(
        (line, column, message.as_str()),
        (3, 1, "Expected indented block")
    );

    let faults = [
        // Refused by the grammar, before it and after it.
        "let a = = 1\n".to_string(),
        "stream S = A\n    .frobnicate()\n".to_string(),
        format!("let a = {}1{}\n", "(".repeat(200), ")".repeat(200)),
        "event E:\n    a: int??\n".to_string(),
        "let a = 99999999999999999999\n".to_string(),
        "fn g(x: int) -> int:\n    while x > 1\n    return 1\n".to_string(),
        // For how they are indented.
        "let a = b\n(1)\n".to_string(),
        "let a = 1\nfor i in 0..2:\n    + {i}\n".to_string(),
        "fn g() -> int:\n    let a = 1\n      return a\n".to_string(),
        "fn g() -> int:\n    let a = 1\n   return a\n".to_string(),
    ];
    let misplaced = [
        "fn f() -> int:\n    let a = 1\n  return a\n",
        "for i in 0..2:\n    fn f{i}() -> int:\n        let a = 1\n      return a\n",
        // The line begins with a comment over lines.
        "fn f() -> int:\n    let a = 1\n  /* a\n */ return a\n",
    ];
    let below = [
        // Blocks past the levels a program may nest.
        (3..300).fold(String::new(), |text, n| {
            text + &" ".repeat(n) + "if x > 1:\n"
        }),
        "for i in 9..0:\n    let a = 1\n".to_string(),
        "let s = \"\n/*\n".to_string(),
    ];
    let said = |source: &str| format!("{:?}", parse(source).expect_err(source));
    for fault in &faults {
        for misplaced in misplaced {
            for (first, second) in [(fault.as_str(), misplaced), (misplaced, fault.as_str())] {
                let source = format!("{first}{second}");
                assert_eq!(said(&source), said(first), "{source}");
            }
            for below in &below {
                let source = format!("{fault}{misplaced}{below}");
                assert_eq!(said(&source), said(fault), "{source}");
                let source = format!("{misplaced}{below}");
                assert_eq!(said(&source), said(misplaced), "{source}");
            }
        }
    }

    // A statement that the lines above only begin is whole.
    for (source, place) in [
        (
            "fn f(x: int) -> int:\n    let a = if x > 1 then 2\n  else 3\n    return a\n",
            (3, 3),
        ),
        (
            "fn f() -> int:\n    let a = g(1,\n  2\n    return a\n",
            (3, 3),
        ),
        ("fn f() -> int:\n    let a =\n  1\n    return a\n", (3, 3)),
        ("fn f() -> int:\n    if x > 1:\n  return 1\n", (3, 3)),
        // The same in a loop's body, whatever the values.
        ("for i in 0..2:\n    let a{i} = 1 +\n  2\n", (3, 3)),
        (
            "for i in 0..2:\n    fn f{i}() -> int:\n        return 1 +\n      2\n",
            (4, 7),
        ),
        (
            "for i in 0..2:\n    fn f{i}() -> int:\n  return 1\n",
            (3, 3),
        ),
        ("for i in 0..2:\n    for j in 0..2:\n  let a = 1\n", (3, 3)),
        (
            "for i in 0..2:\n    for j in 0..2:\n        # note\n  /* a\n */ let a = 1\n    let b \
             = 1\n",
            (4, 3),
        ),
        ("for i in 0..0:\n    let a = 1\n  let b = 1\n", (3, 3)),
    ] {
        misplaced_at(source, place);
    }
}

/// A block ends the statement that holds it: a line after it that starts with
/// `and`, `or`, `in` or `is` has none to go on with. The grammar would read the
/// word as a name and what follows it as a statement of its own.
#[test]
fn a_line_that_starts_with_an_operator_after_a_block_is_refused() {
    for (word, rest) in [
        ("and", "x == 10"),
        ("or", "not x == 10"),
        ("or", "/* c */ y.a"),
        ("in", "XS"),
        ("is", "null"),
        ("is", "not null"),
    ] {
        for block in [
            "if x > 1:\n~~return 1",
            "if x > 1:\n~~return 1\n~else:\n~~return 2",
            "if x > 1:\n~~for i in 0..3:\n~~~return 1",
            "for i in 0..3:\n~~return 1\n~# note",
            "while x > 1:\n~~return 1\n",
        ] {
            let above = format!("fn f(x: int) -> int:\n~let a = x\n~{block}\n");
            let source = plain(&format!("{above}~{word} {rest}\n~return 0\n"));
            assert_eq!(
                refusal(&source),
                (
                    above.lines().count() + 1,
                    5,
                    format!(
                        "a line that starts with `{word}` would continue the statement above it, \
                         which ends with its block"
                    ),
                    "to continue a statement of that block, indent it further than the line where \
                     the statement starts"
                        .to_string()
                ),
                "{source}"
            );
            // The first of two, whichever block they are in.
            let twice = format!("~~if x > 3:\n~~~return 3\n~~{word} {rest}\n~{word} {rest}\n");
            let source = plain(&format!("fn f(x: int) -> int:\n~if x > 2:\n{twice}"));
            assert_eq!(refusal(&source).0, 5, "{source}");
        }
        // Without a block between the two, it goes on with the statement.
        let joined = format!("fn f(x: int) -> int:\n~let a = x\n~{word} {rest}\n~return 0\n");
        let on_one_line = joined.replace("x\n~", "x ");
        assert_eq!(read(&plain(&joined)), read(&plain(&on_one_line)));
    }
    // The word may be a name of the program's, read or given a value.
    for statement in [
        "in + 1",
        "in",
        "in := 2",
        "in.contains(1)",
        "return in",
        "in in [1]",
    ] {
        let source = plain(&format!(
            "fn f(in: int) -> int:\n~if in > 1:\n~~return 1\n~{statement}\n"
        ));
        read(&source);
    }
}

/// An editor may write a byte order mark before the program: it is no part of
/// the first line, whose columns do not count it.
#[test]
fn a_byte_order_mark_is_no_part_of_the_program() {
    let marked = |source: &str| format!("\u{feff}{source}");
    let whole = indented(PROGRAM, |n| " ".repeat(2 * n + 3));
    for source in [
        "",
        "\n",
        "# note\nstream S = E\n",
        "/* note */ stream S = E",
        "stream S = E\r\n    .emit(x: 1)\r\n",
        "for i in 0..2:\n    stream S{i} = E\n",
        "/* note */ for i in 0..2:\n    stream S{i} = E\n",
        "const A = \"\"\n",
        &plain(PROGRAM),
        &whole,
    ] {
        let source_with_it = marked(source);
        assert_eq!(read(&source_with_it), read(source), "{source}");
        // Each statement is where it is in the text that holds the mark.
        let spans = |source: &str| {
            let statements = parse(source).unwrap().statements.into_iter();
            statements.map(|stmt| stmt.span).collect::<Vec<_>>()
        };
        let moved = spans(source).into_iter();
        let moved: Vec<_> = moved.map(|s| Span::new(s.start + 3, s.end + 3)).collect();
        assert_eq!(spans(&source_with_it), moved, "{source}");
    }
    for source in [
        "strem S = E\n",
        "stream S = E .wher(x > 1)\n",
        "event E:\n    a: int\nstream S = E\n    .wher(x > 1)\n",
        "fn f() -> int:\n    let a = 1\n  return a\n",
        "   fn f() -> int:\n        let a = 1\n     return a\n",
        "for i in 3..2:\n    context c{i}\n",
        "let a = 99999999999999999999\n",
        "const A = \"a\n",
    ] {
        assert_eq!(refusal(&marked(source)), refusal(source), "{source}");
    }
    // It is one at the start alone.
    for source in [
        "event E:\n    a: int\n\u{feff}stream S = E\n",
        "\u{feff}\u{feff}stream S = E\n",
        " \u{feff}stream S = E\n",
    ] {
        assert!(parse(source).is_err(), "{source:?}");
    }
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
    for word in ["fn", "elif", "for", "while", "event", "type", "config"] {
        let plain = format!("fn f(x: int) -> int:\n    return g({word}: x, a: 1)\n");
        for blanks in ["            ", "        ", "    "] {
            let source = format!(
                "fn f(x: int) -> int:\n    return g(\n        {word}:\n{blanks}x,\n        a: 1)\n"
            );
            assert_eq!(read(&source), read(&plain), "{source}");
        }
    }
}

/// `config:` opens a block over an item, a name and its colon. Over anything
/// else it is a name with its value under it, wherever a name may be.
#[test]
fn config_opens_a_block_over_its_items() {
    for (written, plain) in [
        ("config :", "config:"),
        ("config /* note */ : # note", "config:"),
        ("config:\n\n    # note\n", "config:"),
    ] {
        let items = "    max: 10\n    name /* note */ : \"x\"\n";
        assert_eq!(
            read(&format!("{written}\n{items}")),
            read(&format!("{plain}\n{items}")),
            "{written}"
        );
    }

    for (around, value) in [
        ("stream S = A\n    .emit(\n        ~\n            x)\n", "x"),
        (
            "stream S = A\n    .emit(\n        ~\n            \"a: b\")\n",
            "\"a: b\"",
        ),
        ("let m = {\n    ~\n        1,\n    b: 2\n}\n", "1"),
        (
            "fn f() -> int:\n    let m = {\n        ~\n            [1, 2]\n    }\n    return 1\n",
            "[1, 2]",
        ),
        ("event E:\n    ~\n        int\n    b: int\n", "int"),
        ("config:\n    ~\n        1\n    b: 2\n", "1"),
        ("config C {\n    ~\n        1,\n    b: 2\n}\n", "1"),
        (
            "connector C = kafka (\n    ~\n        \"a\",\n    b: \"c\"\n)\n",
            "\"a\"",
        ),
        ("stream S = sequence(\n    ~\n        A,\n    b: B)\n", "A"),
    ] {
        for name in [
            "config:",
            "config :",
            "config /* note */ :",
            "config\t: # note",
        ] {
            let source = around.replace('~', name);
            let (before, after) = around.split_once('~').unwrap();
            let after = after.trim_start().strip_prefix(value).unwrap();
            let on_a_line = format!("{before}config: {value}{after}");
            assert_eq!(read(&source), read(&on_a_line), "{source}");
        }
    }

    // A loop's variable may stand in the name.
    assert_eq!(
        read("for i in 0..2:\n    config:\n        port{i}: {i}\n        host: \"a\"\n"),
        read("config:\n    port0: 0\n    host: \"a\"\nconfig:\n    port1: 1\n    host: \"a\"\n")
    );
    assert_eq!(
        read("let m = {\n    config:\n        {a: 1},\n    b: 2\n}\n"),
        read("let m = {config: {a: 1}, b: 2}\n")
    );

    // What is under it is told to be no item.
    for source in [
        "config:\n    log-level: 1\n",
        "config:\n    {a: 1}: 2\n",
        "config:\n    1\n",
        "config :\nlet a = 1\n",
    ] {
        let (line, _, message, hint) = refusal(source);
        assert_eq!(
            (line, message.as_str(), hint.as_str()),
            (
                2,
                "Expected config item",
                "an item of `config:` is written `name: value`"
            ),
            "{source}"
        );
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
        ("config:\nmax: 10\n", 2, 1),
        // The fields of an event and of a type.
        ("event E:\na: int\n    b: int\n", 2, 1),
        ("type T:\na: int\nb: int\n", 2, 1),
        (
            "    event E extends B : # note\n\n    # note\n    a: int\n",
            4,
            5,
        ),
        ("event E\n    :\n    a: int\n", 3, 5),
        ("for i in 0..2:\n    type T{i}:\n    a: int\n", 3, 5),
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
    // An event or a type may begin its fields on its line, after the colon, so
    // where it has none there are two things to write.
    for source in [
        "event E:\nstream S = E\n",
        "type T:\n    # note\n",
        "event E: 1\n",
    ] {
        let (_, _, message, hint) = refusal(source);
        assert!(
            message.starts_with("Expected one of: indented block, "),
            "{source}{message}"
        );
        assert!(
            hint.starts_with("a block is the lines under the one that opens it"),
            "{hint}"
        );
    }
    let fields = "event E:\n    a: int\n    b: int\n";
    for source in [
        "event E: a: int b: int\n",
        "event E: a: int\n    b: int\n",
        "event E: /* over\n lines */ a: int\nb: int\n",
        "event E\n    : a: int\n    b: int\n",
    ] {
        assert_eq!(read(source), read(fields), "{source}");
        let (source, fields) = (
            source.replace("event", "type"),
            fields.replace("event", "type"),
        );
        assert_eq!(read(&source), read(&fields), "{source}");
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
