//! Array methods that take a lambda, in the expressions a stream evaluates.
//!
//! `arr.filter(x => cond)` and `arr.map(x => expr)` are documented, and any
//! program using one aborted the process with a stack overflow: the lambda,
//! evaluated as an ordinary argument, fell to the evaluator's fallback arm,
//! which called the evaluator again with the same expression. An abort is not
//! a panic, so a host (Vejas) went down with every unit it was running.

use varpulis_engine::Program;

fn emit_of(expr: &str) -> serde_json::Value {
    let src = format!("stream R = T\n    .emit(v: {expr})\n");
    let mut program = Program::compile(&src).unwrap();
    let emits = program
        .feed_json(
            "T",
            br#"{"type": "T", "@timestamp": "2026-09-22T10:00:00Z", "n": 2}"#,
        )
        .unwrap();
    emits[0].to_json()["v"].clone()
}

#[test]
fn filter_and_map_take_their_lambda() {
    assert_eq!(emit_of("len([1, 2, 3].filter(x => x > 1))"), 2);
    assert_eq!(emit_of("[1, 2].map(x => x * 10).first()"), 10);
    // The lambda sees the event's fields too.
    assert_eq!(emit_of("len([1, 2, 3].filter(x => x > n))"), 1);
}

/// The same fallback took `a?.b` and timestamp literals down with it.
#[test]
fn optional_member_access_and_timestamp_literals_evaluate() {
    let src = "stream R = T\n    .where(n > 1)\n    .emit(a: shipping?.country, t: @2026-09-22T10:00:00Z, gone: missing?.field)\n";
    let mut program = Program::compile(src).unwrap();
    let emits = program
        .feed_json(
            "T",
            br#"{"type": "T", "@timestamp": "2026-09-22T10:00:00Z", "n": 2, "shipping": {"country": "FR"}}"#,
        )
        .unwrap();
    let json = emits[0].to_json();
    assert_eq!(json["a"], "FR", "{json}");
    assert!(json.get("t").is_some(), "{json}");
    assert!(json.get("gone").is_none(), "{json}");
}

/// A lambda's block holds `let` and `var` declarations, then the expression
/// that gives its value: on one line or on several, with no declaration, in
/// a nested lambda, with two parameters, reading the event's fields.
#[test]
fn a_lambdas_block_gives_the_value_of_its_last_expression() {
    assert_eq!(
        emit_of("[1, 2].map(x => { let y = x * 10 y + 1 }).first()"),
        11
    );
    assert_eq!(
        emit_of(
            "[1, 2].map(x => {\n        let y = x * 10\n        var z = y + n\n        z + 1\n    }).first()"
        ),
        13
    );
    assert_eq!(emit_of("[1, 2].map(x => { x * 10 }).last()"), 20);
    assert_eq!(
        emit_of(
            "[[1, 2], [3, 4]].map(xs => { let ys = xs.map(x => { let y = x * 10 y }) ys.last() + 1 }).last()"
        ),
        41
    );
    assert_eq!(
        emit_of("[[1, 2]].map((a, b) => { let s = a + b s * 2 }).first()"),
        6
    );
    assert_eq!(
        emit_of("len([1, 2, 3].filter(x => { let big = x > n big }))"),
        1
    );
}

/// A stream whose `.emit()` maps `[1, 2]` with `x => {`, the lines of
/// `body` at column 9, then `}`.
fn mapped(body: &str) -> String {
    let mut src = String::from("stream R = T\n    .emit(v: [1, 2].map(x => {\n");
    for line in body.lines() {
        src.push_str("        ");
        src.push_str(line);
        src.push('\n');
    }
    src.push_str("    }).first())\n");
    src
}

/// `Program::check`, which is what `varpulis check` and the load run,
/// refuses each line a lambda's block does not hold with the parser's
/// error: where the line starts, what it is, and the hint.
#[test]
fn check_refuses_each_line_a_lambdas_block_does_not_hold() {
    const HOLDS: &str =
        "the block holds `let` and `var` declarations, then the expression that gives its value";
    let cases: &[(&str, &str, &str)] = &[
        ("const k = 2", "const", "a `const`"),
        ("var c = x\nc := c + 1", "c :=", "an assignment `:=`"),
        ("if x > 1:\n    x", "if x", "an `if` block"),
        ("for i in 0..2:\n    i", "for i", "a `for` loop"),
        ("while x > 5:\n    x", "while", "a `while` loop"),
        ("return x", "return", "a `return`"),
        ("break", "break", "a `break`"),
        ("continue", "continue", "a `continue`"),
        ("emit Big(v: x)", "emit Big", "an `emit`"),
        (
            "fn h(a: int) -> int:\n    return a",
            "fn h",
            "a `fn` declaration",
        ),
        ("stream U = T", "stream U", "a `stream` declaration"),
        ("event E:\n    a: int", "event E", "an `event` declaration"),
        ("type K = int", "type K", "a `type` declaration"),
        ("pattern P = T -> T", "pattern P", "a `pattern` declaration"),
        (
            "connector C = mqtt(host: \"h\")",
            "connector",
            "a `connector` declaration",
        ),
        ("context c", "context", "a `context` declaration"),
        ("config:\n    a: 1", "config", "a `config` block"),
        ("import \"other.vpl\"", "import", "an `import`"),
        (
            "import fn h(a: int) -> int from \"m.wasm\"",
            "import",
            "an `import`",
        ),
    ];
    // Each program, where its error sits, and its message.
    let mut refusals: Vec<(String, usize, String)> = cases
        .iter()
        .map(|&(body, starts, what)| {
            let src = mapped(&format!("{body}\nx"));
            let at = src.find(starts).unwrap();
            (src, at, format!("{what} in a lambda's block: {HOLDS}"))
        })
        .collect();
    let src = mapped("x * 2\nx");
    let at = src.find("x * 2").unwrap();
    refusals.push((
        src,
        at,
        "an expression before the end of a lambda's block: \
         only the last one gives the block's value"
            .to_string(),
    ));
    // An `if` block, ahead of a nested lambda's block in its body that
    // refuses a line of its own.
    let src = mapped("if x > 1:\n    let g = q => { const c = 1 q }\nx");
    let at = src.find("if x").unwrap();
    refusals.push((
        src,
        at,
        format!("an `if` block in a lambda's block: {HOLDS}"),
    ));
    // On the block's closing brace.
    let src = mapped("let y = x");
    let at = src.rfind('}').unwrap();
    refusals.push((
        src,
        at,
        format!("a lambda's block that does not end with an expression: {HOLDS}"),
    ));
    let src = mapped("");
    let at = src.rfind('}').unwrap();
    refusals.push((src, at, format!("an empty lambda's block: {HOLDS}")));
    for (src, at, message) in refusals {
        let (line, column) = varpulis_core::validate::diagnostic_position(&src, at);
        let err = Program::check(&src).unwrap_err();
        let parsed = varpulis_parser::parse(&src).unwrap_err();
        let hint = parsed.hint().expect("a hint");
        assert_eq!(
            err.to_string(),
            format!("VPL does not parse: Line {line}, column {column}: {message}\n  hint: {hint}"),
            "{src}"
        );
        assert!(matches!(err, varpulis_engine::Error::Parse(_)), "{src}");
    }
}
