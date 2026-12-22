//! Tests for parser error handling

use varpulis_parser::parse;

#[test]
fn test_invalid_syntax_returns_error_not_panic() {
    // These should return errors, not panic
    let invalid_inputs = [
        "stream = ",                    // incomplete stream
        "stream X = Y.window(",         // unclosed paren
        "stream X = Event.where(a ==)", // incomplete comparison
    ];

    for input in &invalid_inputs {
        let result = parse(input);
        assert!(
            result.is_err(),
            "Should return error for invalid input: {input:?}"
        );
    }
}

#[test]
fn test_incomplete_stream_descriptive_error() {
    let input = "stream MyStream = ";
    let result = parse(input);
    assert!(result.is_err());

    let err = result.unwrap_err();
    // Error should mention what was expected
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("Expected")
            || err_msg.contains("expected")
            || err_msg.contains("Unexpected"),
        "Error should be descriptive: {err_msg}"
    );
}

#[test]
fn test_missing_field_type_error_with_location() {
    let input = r"
event BadEvent:
    name:
    value: float
";
    let result = parse(input);
    assert!(result.is_err());

    let err = result.unwrap_err();
    let err_msg = err.to_string();
    // Error should include line/column information
    assert!(
        err_msg.contains("line") || err_msg.contains('3') || err_msg.contains("column"),
        "Error should include location: {err_msg}"
    );
}

#[test]
fn test_unclosed_block_error() {
    let input = r#"
stream X = Event
    .where(value > 0
    .emit(event_type: "Alert")
"#;
    let result = parse(input);
    assert!(result.is_err());

    let err = result.unwrap_err();
    // Should not panic but return a descriptive error
    let err_msg = err.to_string();
    assert!(!err_msg.is_empty(), "Error message should not be empty");
}

#[test]
fn test_fuzz_input_no_panic() {
    // Random/garbage input should not cause panics
    let fuzz_inputs = [
        "",                             // empty
        "   ",                          // whitespace only
        "123456",                       // just numbers
        "!@#$%^&*()",                   // special characters
        "stream",                       // keyword only
        "event",                        // keyword only
        "where where where",            // repeated keywords
        "...",                          // dots
        "->->->",                       // arrows
        "== != <= >= < >",              // operators only
        "((((()))))",                   // unbalanced/nested parens
        "stream X = event where where", // malformed
        "\0\0\0",                       // null bytes
        "stream\nstream\nstream",       // repeated keyword lines
    ];

    for input in &fuzz_inputs {
        // Should not panic - either parse successfully or return error
        let result = std::panic::catch_unwind(|| parse(input));
        assert!(result.is_ok(), "Parser panicked on input: {input:?}");
    }
}

#[test]
fn test_unicode_input_no_panic() {
    // Unicode and non-ASCII input should not cause panics
    let unicode_inputs = [
        "stream 日本語 = Event",     // Japanese
        "event Événement: nom: str", // French accents
        "stream 🚀 = Data",          // Emoji
        "# Comment with émojis 🎉",  // Emoji in comment
    ];

    for input in &unicode_inputs {
        let result = std::panic::catch_unwind(|| parse(input));
        assert!(
            result.is_ok(),
            "Parser panicked on unicode input: {input:?}"
        );
    }
}

#[test]
fn test_valid_syntax_still_works() {
    // Ensure valid syntax still parses correctly after error handling changes
    let valid_inputs = [
        r"
event Temperature:
    sensor_id: str
    value: float

stream TempStream = Temperature
",
        r#"
stream Filtered = SomeEvent
    .where(value > 100)
    .emit(event_type: "Alert")
"#,
        r"
# A comment
event Simple:
    data: str
",
    ];

    for input in &valid_inputs {
        let result = parse(input);
        assert!(
            result.is_ok(),
            "Valid syntax should parse: {:?}, error: {:?}",
            input,
            result.err()
        );
    }
}

#[test]
fn test_deeply_nested_expression_no_overflow() {
    // Deeply nested expressions should not cause stack overflow
    // Note: Using 9 levels (under the 10-level nesting limit) to test deep but valid parsing
    let mut nested = "stream X = Event.where(".to_string();
    for _ in 0..8 {
        nested.push_str("(value + ");
    }
    nested.push('1');
    for _ in 0..8 {
        nested.push(')');
    }
    nested.push(')');

    // Should either parse or return error, not overflow
    let result = std::panic::catch_unwind(|| parse(&nested));
    assert!(result.is_ok(), "Parser should not overflow on nested input");
}

/// Regression tests for fuzzer-discovered timeouts.
/// Deeply nested unclosed brackets with `if`/`[` cause O(2.35^depth)
/// backtracking in pest. The nesting depth pre-scan must reject these in O(n).
///
/// Crash inputs from fuzz runs:
/// - run 22473258567: timeout (depth 20, >1200s)
/// - run 22473258567: slow-unit (depth 22)
/// - run 22485603473: timeout (depth 16, 39s with -timeout=30)
#[test]
fn test_fuzz_timeout_regression_nested_unclosed_brackets() {
    use std::time::Instant;

    // Exact input from fuzzer timeout-91f24904a035f087af20e69f70df9309c5ca6c74
    // 20 opening brackets, 0 closers
    let timeout_input = "( ifg\n[ifg\n[if( ifq\n[ifg\n[if( ifg\n[ifg\n[ifg\n[\n[ifg\n[if( ifq\n[ifg\n[if( ifg\n[ifg\n[ifg\n[igfigfg u";

    // Exact input from fuzzer slow-unit-ea2c9b801d6f18edd355d087fd38055e97e4c5e7
    // 22 opening brackets, 0 closers
    let slow_input = "conr(ififg\n(2 [ifgr(ififg\n(2 [ifga(ififg\n(2[ ifg\n [ifgr(ififg\n(2 [ifga(ififg\n(2[ ifg\nsa(ififg\n(2[ sa(ififg\n(2[ ifg\ns";

    // Exact input from fuzzer timeout-a3f48e35955b8e60d081d5b7d1185c316f142ba5
    // 16 opening brackets, 0 closers (hit 39s timeout at depth=16 limit)
    let timeout_input_2 = "ile&ifr0wt&0&it0wt&0%wt&tresa-we[mresa-we[m[rgKeream/w[K[d[Zjjjj[tream   .et   .et(eim[rgKeream/w[K[d[Zjjjj[tream   .et   .et(eim[i&i0wt&0%wt&ifr0wt&tjwhile&ifr0wt&1&it0fr0w&0%wt&i0wt&0%wt&ifr0wt&tjwhile&ifr0wt&1&it0wt&0%wt&ifr0w&v(stuyl andA\0ju";

    for (label, input) in [
        ("timeout-depth20", timeout_input),
        ("slow-unit-depth22", slow_input),
        ("timeout-depth16", timeout_input_2),
    ] {
        let start = Instant::now();
        let result = parse(input);
        let elapsed = start.elapsed();

        // Must be rejected (nesting depth exceeded)
        assert!(result.is_err(), "{label}: should be rejected");

        // Must complete in <1 second (was >1200s / 39s before fix)
        assert!(
            elapsed.as_secs() < 1,
            "{label}: took {elapsed:?}, should be rejected instantly by nesting check"
        );

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Nesting depth"),
            "{label}: error should mention nesting depth, got: {err_msg}"
        );
    }
}

/// Keyword recursion must be bounded, not just bracket nesting.
///
/// `if_expr` recurses through `expr` back into `primary_expr` with no bracket,
/// so the bracket-only pre-scan let `if if if ... 1` through. At ~18 pest stack
/// frames per token that overflows the stack, which aborts the process: not a
/// catchable panic, so the parser's own guard thread and timeout cannot
/// intervene. Reachable from two unauthenticated HTTP routes.
///
/// Fail-before: with only bracket counting, this input aborts the test binary.
#[test]
fn keyword_recursion_is_bounded() {
    let bomb = format!(
        "event E:\n    v: int\n\nstream S = E\n    .where({}1)\n",
        "if ".repeat(1000)
    );
    let start = std::time::Instant::now();
    let result = varpulis_parser::parse(&bomb);
    let elapsed = start.elapsed();

    let err = result.expect_err("1000 nested `if` keywords must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("Conditional nesting"),
        "error should name conditional nesting, got: {msg}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "must be rejected by the O(n) pre-scan, took {elapsed:?}"
    );
}

/// The guard must not fire on legitimate code: `if`/`else` pair, so sequential
/// and modestly nested conditionals stay well under the limit, and identifiers
/// that merely start with the keyword are not keywords.
#[test]
fn keyword_recursion_guard_allows_real_programs() {
    let nested = r#"event E:
    v: int

stream S = E
    .emit(r: if v > 10 then "hi" else if v > 5 then "mid" else "lo")
"#;
    assert!(
        varpulis_parser::parse(nested).is_ok(),
        "nested if/else within the limit must parse"
    );

    let wordlike = r"event E:
    notify: int
    elsewhere: int

stream S = E
    .where(notify > 1 and elsewhere < 2)
";
    assert!(
        varpulis_parser::parse(wordlike).is_ok(),
        "identifiers containing `if`/`else` must not count as keywords"
    );
}

/// `depth` `if` statements, each inside the block of the one before, in a
/// function. The innermost `if` sits on line `depth + 1`, indented by
/// `4 * depth` spaces.
fn nested_if_statements(depth: usize) -> String {
    let mut src = String::from("fn f(x: int) -> int:\n");
    for level in 1..=depth {
        src.push_str(&format!("{}if x > {level}:\n", "    ".repeat(level)));
    }
    src.push_str(&format!("{}return 1\n", "    ".repeat(depth + 1)));
    src.push_str("    return 0\n");
    src
}

/// Conditional nesting counts the `if`s around each `if`, not every `if`
/// in the file: a statement `if` without `else` closes with its block.
///
/// Fail-before: each block-form `if` opened a level that only an `else`
/// closed, so eleven one-`if` functions read as eleven nested levels.
#[test]
fn sequential_if_statements_do_not_nest() {
    let mut flat = String::new();
    for n in 0..11 {
        flat.push_str(&format!(
            "fn f{n}(x: int) -> int:\n    if x > {n}:\n        return 1\n    return 0\n\n"
        ));
    }
    assert!(
        varpulis_parser::parse(&flat).is_ok(),
        "{:?}",
        varpulis_parser::parse(&flat).err()
    );

    // `elif` chains, `if`s in loops, and `if`s after an `if`/`else` in the
    // same block are siblings too.
    let mut siblings = String::from("fn g(x: int) -> int:\n    var n = 0\n");
    for k in 0..12 {
        siblings.push_str(&format!(
            "    if x > {k}:\n        n := n + 1\n    elif x < -{k}:\n        n := n - 1\n    else:\n        n := n\n    for i in 0..2:\n        if i > {k}:\n            n := n + i\n    while n > 100:\n        if n > 1000:\n            n := n - 1000\n        n := n - 1\n"
        ));
    }
    siblings.push_str("    return n\n");
    assert!(
        varpulis_parser::parse(&siblings).is_ok(),
        "{:?}",
        varpulis_parser::parse(&siblings).err()
    );
}

/// The limit still holds where `if`s truly nest: ten levels parse, the
/// eleventh is refused at its own `if`.
#[test]
fn nested_if_statements_are_bounded() {
    let ten = nested_if_statements(10);
    assert!(
        varpulis_parser::parse(&ten).is_ok(),
        "{:?}",
        varpulis_parser::parse(&ten).err()
    );

    let eleven = nested_if_statements(11);
    match varpulis_parser::parse(&eleven) {
        Err(varpulis_parser::ParseError::InvalidToken { position, message }) => {
            assert!(message.contains("Conditional nesting"), "{message}");
            // The innermost `if`, in the caller's source.
            assert_eq!(
                varpulis_core::validate::diagnostic_position(&eleven, position),
                (12, 45)
            );
            assert!(eleven[position..].starts_with("if x > 11:"));
        }
        other => panic!("eleven nested `if`s must be refused, got {other:?}"),
    }

    // Through `else` and `elif` blocks, and with `if` expressions inside
    // the innermost block, the levels add up the same way.
    let mut through_else = String::from("fn h(x: int) -> int:\n");
    for level in 1..=6 {
        let pad = "    ".repeat(level);
        through_else.push_str(&format!("{pad}if x > {level}:\n{pad}    return 0\n"));
        through_else.push_str(&format!(
            "{pad}{}:\n",
            if level % 2 == 0 { "else" } else { "elif x < 0" }
        ));
    }
    let pad = "    ".repeat(7);
    let refused = format!(
        "{through_else}{pad}return if x > 1 then (if x > 2 then (if x > 3 then (if x > 4 then (if x > 5 then 1 else 2) else 3) else 4) else 5) else 6\n    return 0\n"
    );
    let accepted = refused.replace("(if x > 5 then 1 else 2)", "1");
    assert!(
        varpulis_parser::parse(&accepted).is_ok(),
        "{:?}",
        varpulis_parser::parse(&accepted).err()
    );
    let err = varpulis_parser::parse(&refused).expect_err("eleven levels must be refused");
    assert!(err.to_string().contains("Conditional nesting"), "{err}");
}

/// An `if` expression on a line that looks like a block header, because a
/// comment closes the line with a colon, still counts: it gets no block,
/// so nothing but its `else` closes it.
///
/// Fail-before (on the first version of the block-aware scan): such an
/// `if` was taken for a header and never counted, and ten thousand of them
/// overflowed the stack.
#[test]
fn if_expressions_on_header_like_lines_are_bounded() {
    let lines = "if c then # :\n".repeat(10_000);
    let top_level = format!("const x =\n{lines}1\n");
    let in_fn = format!(
        "fn f(c: bool) -> int:\n    return 0 +\n{}    1\n",
        "    if c then # :\n".repeat(10_000)
    );
    for src in [top_level, in_fn] {
        let err = varpulis_parser::parse(&src).expect_err("must be refused");
        assert!(err.to_string().contains("Conditional nesting"), "{err}");
    }
}

/// A header `if` may hold an `else` that closes it before its block opens.
/// The block then takes over the header's level once, without
/// undercounting. `else` is a keyword now, not a name (H42), so the parse
/// refuses the line, after the nesting pre-scan has read it.
///
/// Fail-before: the block's level was taken back by subtracting, which
/// underflowed (a debug panic) or wrapped and let deeper nesting through.
#[test]
fn header_if_holding_an_else_identifier() {
    let refused_for_the_name = |src: &str| {
        let err = varpulis_parser::parse(src).expect_err("`else` is not a name");
        assert!(!err.to_string().contains("Conditional nesting"), "{err}");
    };
    refused_for_the_name("fn f() -> int:\n    if else:\n        return 1\n    return 0\n");

    let with_else = |src: String| {
        src.lines()
            .map(|l| match l.find("if x > ") {
                Some(at) => format!("{}if else:", &l[..at]),
                None => l.to_string(),
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    };
    refused_for_the_name(&with_else(nested_if_statements(10)));
    let eleven = with_else(nested_if_statements(11));
    let err = varpulis_parser::parse(&eleven).expect_err("eleven levels must be refused");
    assert!(err.to_string().contains("Conditional nesting"), "{err}");
}

/// A comment after a block header's colon does not hide the colon.
#[test]
fn block_header_with_trailing_comment() {
    for header in ["if x > 1:  # note", "if x > 1: /* note */"] {
        let src = format!("fn f(x: int) -> int:\n    {header}\n        return 1\n    return 0\n");
        assert!(
            varpulis_parser::parse(&src).is_ok(),
            "{header}: {:?}",
            varpulis_parser::parse(&src).err()
        );
    }
    let src = "event E:  # fields\n    a: int\n";
    assert!(
        varpulis_parser::parse(src).is_ok(),
        "{:?}",
        varpulis_parser::parse(src).err()
    );
}

/// An integer literal that the place it stands in cannot hold is refused:
/// the error names it, says what it may be, and points at it. The largest
/// that fits is read as written.
#[test]
fn an_integer_literal_that_does_not_fit_is_refused_where_it_stands() {
    let stream = "stream S = E\n    ";
    // The program before the literal and after it, what the error calls it,
    // the largest that fits, and the one after.
    let (count, id, int) = (usize::MAX as u128, i32::MAX as u128, i64::MAX as u128);
    for (before, after, what, max) in [
        (
            "context c (cores: [0, ".into(),
            "])\n",
            "a context's core",
            count,
        ),
        (
            format!("{stream}.any("),
            ")\n",
            "the count of `.any()`",
            count,
        ),
        (
            format!("{stream}.score(model: \"m\", inputs: [a], outputs: [b], batch_size: "),
            ")\n",
            "`batch_size`",
            count,
        ),
        (
            format!("{stream}.score(model: \"m\", inputs: [a], outputs: [b], device: "),
            ")\n",
            "`device`",
            id,
        ),
        (
            format!("{stream}.score(model: \"m\", inputs: [a], outputs: [b], device_id: "),
            ", gpu: true)\n",
            "`device_id`",
            id,
        ),
        (
            "config c {\n    n: ".into(),
            "\n}\n",
            "an integer here",
            int,
        ),
        ("config c { n: [1, ".into(), "] }\n", "an integer here", int),
        (
            "connector C = mqtt (host: \"h\", port: ".into(),
            ")\n",
            "an integer here",
            int,
        ),
        (format!("{stream}.to(C, n: "), ")\n", "an integer here", int),
    ] {
        let source = format!("{before}{max}{after}");
        let program = parse(&source).unwrap_or_else(|e| panic!("{e}\n{source}"));
        let ast = format!("{:?}", program.statements);
        assert!(ast.contains(&max.to_string()), "{ast}");

        for literal in [(max + 1).to_string(), "9".repeat(40)] {
            let source = format!("let a = 1\n{before}{literal}{after}");
            match parse(&source) {
                Err(varpulis_parser::ParseError::Located {
                    line,
                    column,
                    position,
                    message,
                    ..
                }) => {
                    assert_eq!(
                        message,
                        format!("`{literal}` does not fit: {what} goes from 0 to {max}")
                    );
                    assert!(source[position..].starts_with(&literal), "{source}");
                    assert_eq!(
                        varpulis_core::validate::diagnostic_position(&source, position),
                        (line, column)
                    );
                }
                other => panic!("{other:?}\n{source}"),
            }
        }
    }
    // In an expression, where the error names it as well.
    assert!(parse(&format!("let x = {int}\n")).is_ok());
    let literal = (int + 1).to_string();
    let error = parse(&format!("let x = {literal}\n")).unwrap_err();
    assert!(error.to_string().contains(&literal), "{error}");
}

/// An index is any expression and a slice starts with an arithmetic one:
/// another is refused where it is written, with what to write.
#[test]
fn a_slice_starts_with_an_arithmetic_expression() {
    let read = |brackets: &str| parse(&format!("let v = x[{brackets}]\n"));
    let refused = |start: &str| {
        for end in ["", "3"] {
            match read(&format!("{start}:{end}")) {
                Err(varpulis_parser::ParseError::Located {
                    position,
                    message,
                    hint,
                    ..
                }) => {
                    assert_eq!(position, "let v = x[".len(), "{start}");
                    assert_eq!(message, "a slice starts with an arithmetic expression");
                    assert_eq!(hint.as_deref(), Some("put this one in parentheses"));
                }
                other => panic!("{start}: {other:?}"),
            }
        }
    };
    for start in [
        "a < b",
        "a in b",
        "not a",
        "a or b",
        "a and b",
        "a | b",
        "a ^ b",
        "a & b",
        "a << 1",
        "1..2",
        "a => a",
        "1 + 2 == b",
    ] {
        assert!(read(start).is_ok(), "{start}");
        assert!(read(&format!("({start}):")).is_ok(), "{start}");
        refused(start);
    }
    // Nor is the body of a lambda the start.
    refused("() => a");
    for start in [
        "1",
        "-a",
        "a + b * 2",
        "a ** 2",
        "f(a)[1]",
        "if a then b else c",
    ] {
        assert!(read(&format!("{start}:")).is_ok(), "{start}");
    }
}

/// An operator that takes the name of a field, given a name in two: what to
/// write is said, wherever the item stands in the list.
#[test]
fn a_name_in_two_where_an_operator_takes_one() {
    let said = |op: &str| {
        let err = parse(&format!("stream K = J\n    {op}\n")).unwrap_err();
        let varpulis_parser::ParseError::Located { message, hint, .. } = err else {
            panic!("{op}: {err}");
        };
        (message, hint.unwrap_or_default())
    };
    for select in [
        ".select(Payment.region)",
        ".select(id, Payment.region)",
        ".select(id: Order.id, Payment.region)",
        ".select(id, total: max(a, b), n, Payment.region, x: 1)",
        ".select(\n        id: Order.id,\n        Payment.region,\n    )",
    ] {
        let (message, hint) = said(select);
        assert!(
            message.ends_with("not `Payment.region`"),
            "{select}: {message}"
        );
        assert_eq!(hint, "write `region: Payment.region`", "{select}");
    }
    for (select, writes) in [
        (".select(m.Order.id)", "write `id: m.Order.id`"),
        (".select(m.`Order.id`)", "write id: m.`Order.id`"),
        (".select(x: 1, `Order.id`)", "write id: `Order.id`"),
    ] {
        assert_eq!(said(select).1, writes, "{select}");
    }
    let (message, hint) = said("-> all Tick.increasing(Payment.amount) as t");
    assert!(message.ends_with("not `Payment.amount`"), "{message}");
    assert!(hint.contains("`.increasing(amount)`"), "{hint}");
    assert!(
        hint.contains("`.select(amount: Payment.amount, ...)`"),
        "{hint}"
    );
    // Where something else is wrong, or in another operator.
    for other in [
        ".select(x: 1 +, b.c)",
        ".select(x: f(a, b.c, d) e)",
        ".select(x: 1 +) .emit(a.b)",
        ".select(x: f(1 e, b.c))",
        ".shuffle(Payment.region)",
        ".emit(id: id, Payment.region)",
        ".select(3)",
    ] {
        let (message, _) = said(other);
        assert!(!message.contains("takes the name"), "{other}: {message}");
    }
}
