//! A keyword is a whole word: it never matches the head of a longer one.
//!
//! Matched bare, `or` read `order_id` as `or der_id` and `if` read `ifName`
//! as the start of an `if` expression: a different program, or, on a chain
//! of `ifName == ... or ifName == ...`, a parse that backtracked
//! exponentially (25 alternatives ran into the parse timeout).

use std::time::{Duration, Instant};

use varpulis_core::ast::{BinOp, Expr, Stmt};
use varpulis_parser::parse;

/// The value of `let v = <expr>`, as parsed.
fn value(expr: &str) -> Result<Expr, String> {
    let source = format!("let v = {expr}\n");
    let program = parse(&source).map_err(|e| e.to_string())?;
    match program.statements.into_iter().next().map(|s| s.node) {
        Some(Stmt::VarDecl { value, .. }) => Ok(value),
        other => panic!("{expr}: expected a let, got {other:?}"),
    }
}

fn ident(name: &str) -> Expr {
    Expr::Ident(name.to_string())
}

#[test]
fn a_name_that_starts_with_a_keyword_is_a_name() {
    for name in [
        "ifc",
        "ifName",
        "order_id",
        "orange",
        "android",
        "inner",
        "isActive",
        "notional",
        "thenable",
        "elsewhere",
        "trueValue",
        "falsey",
        "nullable",
        "xorKey",
        "within_ms",
        "asset",
        "letter",
        "constant",
        "format",
        "returned",
    ] {
        assert_eq!(value(name), Ok(ident(name)), "{name}");
    }
    assert_eq!(
        value("order_id or orange"),
        Ok(Expr::Binary {
            op: BinOp::Or,
            left: Box::new(ident("order_id")),
            right: Box::new(ident("orange")),
        })
    );
}

#[test]
fn a_keyword_glued_to_its_operand_is_refused() {
    // Each of these parsed before, as `if c then 1 else 2`, `1 or 1`,
    // `a in ner`, `1 and x`, `5m in s`.
    for expr in [
        "ifc then 1 else 2",
        "1or 1",
        "1 or1",
        "a inner",
        "1and x",
        "5mins",
    ] {
        assert!(value(expr).is_err(), "{expr} parsed as {:?}", value(expr));
    }
    // A keyword still needs no space next to punctuation.
    assert!(value("(1)or(2)").is_ok());
    assert!(value("\"a\"or\"b\"").is_ok());
    assert!(matches!(
        value("if(true)then(1)else(2)"),
        Ok(Expr::If { .. })
    ));
}

#[test]
fn declarations_read_whole_words() {
    // `letter = 1` was `let ter = 1`, `constant = 1` was `const ant = 1`.
    for source in ["letter = 1\n", "constant = 1\n", "variable = 1\n"] {
        assert!(parse(source).is_err(), "{source} parsed");
    }
    for source in ["letter := 1\n", "constant := 1\n", "variable := 1\n"] {
        let program = parse(source).unwrap_or_else(|e| panic!("{source}: {e}"));
        assert!(
            matches!(&program.statements[0].node, Stmt::Assignment { .. }),
            "{source}: {:?}",
            program.statements[0].node
        );
    }
    // A pattern step named `allocation` or `NOTIFY` is that event type, not
    // `all ocation` or `NOT IFY`.
    let source = "pattern P = Order -> allocation -> NOTIFY within 10s\n";
    let program = parse(source).unwrap_or_else(|e| panic!("{e}"));
    let text = format!("{:?}", program.statements[0].node);
    assert!(text.contains("\"allocation\""), "{text}");
    assert!(text.contains("\"NOTIFY\""), "{text}");
}

/// `.where(f == "v0" or f == "v1" or ...)` with `n` alternatives.
fn filter(field: &str, n: usize) -> String {
    let alternatives: Vec<String> = (0..n).map(|i| format!("{field} == \"v{i}\"")).collect();
    format!(
        "event Port:\n    {field}: str\n\nstream S = Port\n    .where({})\n    .emit(v: {field})\n",
        alternatives.join(" or ")
    )
}

#[test]
fn long_filters_on_keyword_like_names_parse_fast() {
    for field in [
        "ifName",
        "ifIndex",
        "ifInOctets",
        "order_id",
        "inbound",
        "isUp",
    ] {
        let source = filter(field, 30);
        let started = Instant::now();
        let result = parse(&source);
        let elapsed = started.elapsed();
        assert!(result.is_ok(), "{field}: {:?}", result.err());
        // Debug builds included; 25 `ifName` alternatives took 10 s before.
        assert!(elapsed < Duration::from_millis(100), "{field}: {elapsed:?}");
    }
}

/// `if`, `then` and `else` are not names (H42). In a function, `if c then
/// return true` was read as names and statements, the last a `return`, and
/// `x if c else y` returned `x`: both are refused, with the two forms an
/// `if` takes. A field so named is read between backticks.
#[test]
fn if_then_and_else_are_not_names() {
    for line in [
        "if amount > 10000.0 then return true",
        "return amount if amount > 0.0 else 0.0",
    ] {
        let source = format!("fn f(amount: float) -> float:\n    {line}\n    return 0.0\n");
        let refused = parse(&source).expect_err(line);
        let hint = match &refused {
            varpulis_parser::ParseError::Located { hint, .. } => hint.clone(),
            other => panic!("{line}: {other:?}"),
        };
        assert!(
            hint.as_deref()
                .is_some_and(|h| h.contains("`if c:`") && h.contains("`if c then x else y`")),
            "{line}: {hint:?}"
        );
    }
    for name in ["if", "then", "else"] {
        assert!(value(name).is_err(), "{name} was read as a name");
        assert_eq!(value(&format!("`{name}`")), Ok(ident(name)));
    }
    let statement = parse("fn f(x: int) -> int:\n    if x > 0 then 1 else 2\n");
    assert!(statement.is_ok(), "{statement:?}");
}

/// Every word literal of a non-atomic rule in the grammar is guarded by its
/// `kw_*` rule, unless a punctuation literal must follow it. A new keyword
/// written bare would match the head of a longer name again.
#[test]
fn the_grammar_guards_every_keyword() {
    let grammar = include_str!("../src/varpulis.pest");
    let mut atomic = false;
    let mut bare = Vec::new();
    for line in grammar.lines() {
        let mut code = line.split("//").next().unwrap_or("");
        // A rule starts with `name = {`; atomic ones (`@{`, `${`) read
        // characters, not words.
        if let Some((name, body)) = code.split_once(" = ") {
            if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                let body = body.trim_start();
                atomic = body.starts_with('@') || body.starts_with('$');
                code = body;
            }
        }
        if atomic {
            continue;
        }
        let mut at = 0;
        while let Some(open) = code[at..].find('"').map(|i| at + i) {
            let Some(close) = code[open + 1..].find('"').map(|i| open + 1 + i) else {
                break;
            };
            let literal = &code[open + 1..close];
            at = close + 1;
            let is_word = literal.starts_with(|c: char| c.is_ascii_alphabetic())
                && literal
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !is_word {
                continue;
            }
            let guarded = code[..open]
                .trim_end()
                .ends_with(&format!("&kw_{literal} ~"));
            let punctuation_follows = code[at..]
                .trim_start()
                .strip_prefix('~')
                .map(str::trim_start)
                .and_then(|t| t.strip_prefix('"'))
                .and_then(|t| t.chars().next())
                .is_some_and(|c| c != '"' && !c.is_ascii_alphanumeric() && c != '_');
            if !guarded && !punctuation_follows {
                bare.push(format!("{literal:?} in: {}", line.trim()));
            }
        }
    }
    assert!(bare.is_empty(), "unguarded keywords:\n{}", bare.join("\n"));
}
