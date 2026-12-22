//! Integration tests for VPL LSP coverage
//!
//! Targets: hover, semantic tokens, diagnostics, completion

use tower_lsp::lsp_types::*;
use varpulis_lsp::completion::get_completions;
use varpulis_lsp::diagnostics::get_diagnostics;
use varpulis_lsp::hover::get_hover;
use varpulis_lsp::semantic::{get_document_symbols, get_semantic_tokens};

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

const fn pos(line: u32, character: u32) -> Position {
    Position { line, character }
}

/// Returns the hover markdown content at the given position, or None.
fn hover_text(source: &str, line: u32, col: u32) -> Option<String> {
    get_hover(source, pos(line, col)).map(|h| match h.contents {
        HoverContents::Markup(m) => m.value,
        _ => String::new(),
    })
}

// ===========================================================================
// 1. HOVER PROVIDER (target: hover.rs)
// ===========================================================================

#[test]
fn hover_keyword_stream() {
    let text = "stream SensorData from \"mqtt://localhost\"";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("stream"));
    assert!(h.contains("Declares a stream"));
}

#[test]
fn hover_keyword_event() {
    let text = "event TempReading { value: float }";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("event"));
    assert!(h.contains("Declares an event type"));
}

#[test]
fn hover_keyword_pattern() {
    let text = "pattern Alert = Warning as a -> Error as b within 5m";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("pattern"));
    assert!(h.contains("named sequence"));
}

#[test]
fn hover_keyword_from() {
    let text = "from connector";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("from"));
}

#[test]
fn hover_keyword_if() {
    let text = "if condition then expr";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("if"));
    assert!(h.contains("if condition then a else b"));
}

/// The language has no `match`: the hover documented one.
#[test]
fn hover_keyword_match() {
    assert!(hover_text("match value { }", 0, 0).is_none());
}

#[test]
fn hover_keyword_let() {
    let text = "let x = 5";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("let"));
    assert!(h.contains("not reassigned"));
}

#[test]
fn hover_keyword_var() {
    let text = "var count = 0";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("var"));
    assert!(h.contains("`:=` can reassign"));
}

#[test]
fn hover_keyword_const() {
    let text = "const MAX = 100";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("const"));
    assert!(h.contains("known when the program loads"));
}

#[test]
fn hover_keyword_fn() {
    let text = "fn process(x: int) -> int { x }";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("fn"));
    assert!(h.contains("Declares a function"));
}

#[test]
fn hover_stream_ops_where() {
    let text = "where condition";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("where"));
    assert!(h.contains("Keeps the events"));
}

#[test]
fn hover_stream_ops_select() {
    let text = "select expr";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("select"));
    assert!(h.contains("new shape"));
}

#[test]
fn hover_stream_ops_aggregate() {
    let text = "aggregate something";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("aggregate"));
    assert!(h.contains("over each window"));
}

#[test]
fn hover_stream_ops_window() {
    let text = "window something";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("window"));
    assert!(h.contains("sliding: 1m"));
}

#[test]
fn hover_stream_ops_emit() {
    let text = "emit something";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("emit"));
    assert!(h.contains("outputs"));
}

#[test]
fn hover_stream_ops_to() {
    let text = "to sink";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("to"));
    assert!(h.contains("to a connector"));
}

#[test]
fn hover_stream_ops_forecast() {
    let text = "forecast params";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("forecast"));
    assert!(h.contains("Predicts"));
}

#[test]
fn hover_stream_ops_enrich() {
    let text = "enrich connector";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("enrich"));
    assert!(h.contains("E103"));
}

#[test]
fn hover_stream_ops_partition_by() {
    let text = "partition_by key";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("partition_by"));
    assert!(h.contains("Splits the stream by a key"));
}

/// The load refuses `.trend_aggregate()` (E090), and `.distinct()`,
/// `.limit()` and `.first()` are gone: no hover documents them as working.
#[test]
fn hover_documents_no_refused_operator() {
    assert!(hover_text("trend_aggregate x", 0, 0).is_none());
    let h = hover_text("distinct x", 0, 0).unwrap_or_default();
    assert!(!h.contains(".distinct()"), "{h}");
    for name in ["limit", "first"] {
        let h = hover_text(&format!("{name} x"), 0, 0).unwrap_or_default();
        assert!(!h.contains(&format!(".{name}(")), "{h}");
    }
}

#[test]
fn hover_stream_ops_join() {
    let text = "join other";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("join"));
    assert!(h.contains("Inner join"));
}

/// The programs of a join's hover check: the join it shows, the sequence it
/// gives for what a join does not do, and the join of an outer join's result
/// with a third source.
#[test]
fn what_the_hover_of_a_join_shows_checks() {
    let shown = |hover: &str, starts: &str| -> String {
        let quoted = hover.split('`').skip(1).step_by(2);
        let of: Vec<&str> = quoted.filter(|q| q.starts_with(starts)).collect();
        assert_eq!(of.len(), 1, "{starts} in {hover}");
        of[0].to_string()
    };
    for join in ["join", "left_join", "right_join", "full_join"] {
        let hover = hover_text(&format!("{join} other"), 0, 0).unwrap();
        let mut programs = vec![format!(
            "stream Paid = {}\n    .emit(order_id: order_id)\n",
            shown(&hover, &format!("{join}(Order"))
        )];
        if join == "join" {
            let sequence = shown(&hover, "Order as o");
            programs.push(format!(
                "stream S = {sequence}\n    .emit(id: o.order_id)\n"
            ));
        } else {
            programs.push(format!(
                "{}stream Sent = {}\n    .on(Paid.order_id == Shipment.order_id)\n    \
                 .window(5m)\n    .emit(id: Paid.order_id)\n",
                programs[0],
                shown(&hover, &format!("{join}(Paid"))
            ));
        }
        for program in programs {
            let errors: Vec<String> = get_diagnostics(&program)
                .into_iter()
                .filter(|d| d.severity == Some(DiagnosticSeverity::ERROR))
                .map(|d| d.message)
                .collect();
            assert!(errors.is_empty(), "{program}\n{errors:?}");
        }
    }
}

#[test]
fn hover_sase_not() {
    let text = "NOT(EventB)";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("NOT"));
    assert!(h.contains("must not occur"));
}

#[test]
fn hover_within() {
    let text = "within 5m";
    let h = hover_text(text, 0, 0).unwrap();
    assert!(h.contains("within"));
    assert!(h.contains("Bounds the time"));
}

#[test]
fn hover_agg_functions() {
    for (name, expected) in [
        ("sum", "sum"),
        ("avg", "mean"),
        ("count", "count"),
        ("min", "least"),
        ("max", "greatest"),
        ("stddev", "standard deviation"),
        ("variance", "variance"),
        ("first", "first"),
        ("last", "last"),
        ("collect", "closure"),
        ("count_distinct", "distinct"),
    ] {
        let text = format!("{name} something");
        let h =
            hover_text(&text, 0, 0).unwrap_or_else(|| panic!("hover should exist for '{name}'"));
        assert!(
            h.to_lowercase().contains(expected),
            "hover for '{name}' should contain '{expected}', got: {h}"
        );
    }
}

#[test]
fn hover_window_types() {
    // `tumbling(5m)` and `session_window(30s)` are refused (E061): the
    // forms are `.window(5m)` and `.window(session: 30s)`.
    assert!(hover_text("tumbling something", 0, 0).is_none());
    assert!(hover_text("session_window something", 0, 0).is_none());
    for (name, expected) in [("sliding", "every minute"), ("session", "gap")] {
        let text = format!("{name} something");
        let h =
            hover_text(&text, 0, 0).unwrap_or_else(|| panic!("hover should exist for '{name}'"));
        assert!(
            h.to_lowercase().contains(expected),
            "hover for '{name}' should contain '{expected}', got: {h}"
        );
    }
}

#[test]
fn hover_builtin_functions() {
    for (name, expected) in [
        ("len", "characters"),
        ("abs", "absolute"),
        ("sqrt", "square root"),
        ("pow", "exponent"),
        ("floor", "Rounds down"),
        ("ceil", "Rounds up"),
        ("round", "Rounds"),
    ] {
        let text = format!("{name} something");
        let h =
            hover_text(&text, 0, 0).unwrap_or_else(|| panic!("hover should exist for '{name}'"));
        assert!(
            h.to_lowercase().contains(&expected.to_lowercase()),
            "hover for '{name}' should contain '{expected}', got: {h}"
        );
    }
}

#[test]
fn hover_types() {
    for (name, expected) in [
        ("int", "integer"),
        ("float", "floating-point"),
        ("bool", "`true` or `false`"),
        ("str", "string"),
        ("timestamp", "point in time"),
        ("duration", "length of time"),
    ] {
        let text = format!("{name} something");
        let h =
            hover_text(&text, 0, 0).unwrap_or_else(|| panic!("hover should exist for '{name}'"));
        assert!(
            h.contains(expected),
            "hover for '{name}' should contain '{expected}', got: {h}"
        );
    }
}

/// `now()`, `map()`, `filter()` and `reduce()` are no functions (E050),
/// and `list`, `map` and `Stream<T>` are no types a program can use: the
/// hovers documented them.
#[test]
fn hover_stream_type() {
    for name in ["now", "Stream", "list", "map", "filter", "reduce"] {
        assert!(
            hover_text(&format!("{name} something"), 0, 0).is_none(),
            "{name}"
        );
    }
}

#[test]
fn hover_logical_operators() {
    for (name, expected) in [
        ("and", "Logical and"),
        ("or", "Logical or"),
        ("not", "Logical not"),
    ] {
        let text = format!("{name} something");
        let h =
            hover_text(&text, 0, 0).unwrap_or_else(|| panic!("hover should exist for '{name}'"));
        assert!(
            h.contains(expected),
            "hover for '{name}' should contain '{expected}', got: {h}"
        );
    }
}

#[test]
fn hover_literals() {
    assert!(hover_text("true", 0, 0).unwrap().contains("true"));
    assert!(hover_text("false", 0, 0).unwrap().contains("false"));
    assert!(hover_text("null", 0, 0).unwrap().contains("No value"));
}

#[test]
fn hover_no_result_for_unknown_word() {
    let text = "foobar something";
    assert!(hover_text(text, 0, 0).is_none());
}

#[test]
fn hover_no_result_past_end_of_line() {
    let text = "stream X";
    // column past end of line
    assert!(hover_text(text, 0, 100).is_none());
}

#[test]
fn hover_no_result_on_empty_line() {
    let text = "   ";
    assert!(hover_text(text, 0, 0).is_none());
}

#[test]
fn hover_on_second_line() {
    let text = "# comment\nstream X";
    let h = hover_text(text, 1, 0).unwrap();
    assert!(h.contains("stream"));
}

#[test]
fn hover_word_in_middle_of_line() {
    let text = "let x = stream Y";
    // Position on "stream"
    let h = hover_text(text, 0, 9).unwrap();
    assert!(h.contains("stream"));
}

#[test]
fn hover_word_boundary_at_space_returns_previous_word() {
    let text = "stream X";
    // Position 6 is the space, but get_word_at_position scans backwards
    // and finds "stream" (chars[0..6]). This is expected behavior.
    let h = hover_text(text, 0, 6);
    assert!(h.is_some());
    assert!(h.unwrap().contains("stream"));
}

#[test]
fn hover_multiline_at_various_positions() {
    let text = "event Foo {\n    let bar = 5\n    var baz = 10\n}";
    assert!(hover_text(text, 0, 0).unwrap().contains("event"));
    assert!(hover_text(text, 1, 4).unwrap().contains("let"));
    assert!(hover_text(text, 2, 4).unwrap().contains("var"));
}

// ===========================================================================
// 2. SEMANTIC TOKENS (target: semantic.rs)
// ===========================================================================

#[test]
fn semantic_tokens_keyword() {
    let tokens = get_semantic_tokens("stream X");
    assert!(!tokens.is_empty());
    // "stream" should be token type 0 (KEYWORD)
    assert_eq!(tokens[0].token_type, 0);
    assert_eq!(tokens[0].length, 6);
}

#[test]
fn semantic_tokens_comment() {
    let tokens = get_semantic_tokens("# this is a comment");
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].token_type, 7); // TOKEN_COMMENT
}

#[test]
fn semantic_tokens_string_double_quote() {
    let tokens = get_semantic_tokens("let x = \"hello\"");
    // Should contain a string token (type 4)
    let string_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 4).collect();
    assert!(!string_tokens.is_empty());
}

#[test]
fn semantic_tokens_string_single_quote() {
    let tokens = get_semantic_tokens("let x = 'hello'");
    let string_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 4).collect();
    assert!(!string_tokens.is_empty());
}

#[test]
fn semantic_tokens_number_integer() {
    let tokens = get_semantic_tokens("let x = 42");
    let num_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 5).collect();
    assert!(!num_tokens.is_empty());
    assert_eq!(num_tokens[0].length, 2); // "42"
}

#[test]
fn semantic_tokens_number_float() {
    let tokens = get_semantic_tokens("let x = 3.14");
    let num_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 5).collect();
    assert!(!num_tokens.is_empty());
    assert_eq!(num_tokens[0].length, 4); // "3.14"
}

#[test]
fn semantic_tokens_duration() {
    let tokens = get_semantic_tokens("let x = 5m");
    let num_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 5).collect();
    assert!(!num_tokens.is_empty());
    assert_eq!(num_tokens[0].length, 2); // "5m"
}

#[test]
fn semantic_tokens_duration_ms() {
    let tokens = get_semantic_tokens("let x = 100ms");
    let num_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 5).collect();
    assert!(!num_tokens.is_empty());
    assert_eq!(num_tokens[0].length, 5); // "100ms"
}

#[test]
fn semantic_tokens_timestamp_literal() {
    let tokens = get_semantic_tokens("let x = @2024-01-01T12:00:00Z");
    let num_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 5).collect();
    assert!(!num_tokens.is_empty());
}

#[test]
fn semantic_tokens_type_names() {
    for ty in [
        "int",
        "float",
        "bool",
        "str",
        "timestamp",
        "duration",
        "list",
        "map",
        "any",
    ] {
        let text = format!("let x: {ty} = 0");
        let tokens = get_semantic_tokens(&text);
        let type_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 1).collect();
        assert!(!type_tokens.is_empty(), "type token expected for '{ty}'");
    }
}

#[test]
fn semantic_tokens_builtin_function_call() {
    let tokens = get_semantic_tokens("let x = sum(y)");
    let func_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 2).collect();
    assert!(
        !func_tokens.is_empty(),
        "expected function token for sum(y)"
    );
}

#[test]
fn semantic_tokens_function_needs_paren() {
    // "sum" without parens should NOT be a function token
    let tokens = get_semantic_tokens("let x = sum");
    let func_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 2).collect();
    assert!(
        func_tokens.is_empty(),
        "sum without parens should not be a function token"
    );
}

#[test]
fn semantic_tokens_operator() {
    let tokens = get_semantic_tokens("let x = a => b");
    let op_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 6).collect();
    assert!(!op_tokens.is_empty());
}

#[test]
fn semantic_tokens_pascal_case_class() {
    let tokens = get_semantic_tokens("let x = SensorReading");
    // PascalCase should be token type 8 (TOKEN_CLASS)
    let class_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 8).collect();
    assert!(!class_tokens.is_empty());
}

#[test]
fn semantic_tokens_identifier_variable() {
    let tokens = get_semantic_tokens("let my_var = 5");
    // "my_var" should be token type 3 (TOKEN_VARIABLE)
    let var_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 3).collect();
    assert!(!var_tokens.is_empty());
}

#[test]
fn semantic_tokens_multiline() {
    let text = "stream X\nlet y = 5\n# comment";
    let tokens = get_semantic_tokens(text);
    // Should have tokens across multiple lines
    assert!(tokens.len() >= 3);
    // Check delta_line for tokens on different lines
    let mut total_line = 0u32;
    for t in &tokens {
        total_line += t.delta_line;
    }
    assert!(total_line >= 2, "should span at least 3 lines");
}

#[test]
fn semantic_tokens_empty_input() {
    let tokens = get_semantic_tokens("");
    assert!(tokens.is_empty());
}

#[test]
fn semantic_tokens_whitespace_only() {
    let tokens = get_semantic_tokens("   \n   \n   ");
    assert!(tokens.is_empty());
}

#[test]
fn semantic_tokens_all_keywords() {
    for kw in [
        "stream",
        "event",
        "connector",
        "context",
        "pattern",
        "from",
        "as",
        "let",
        "var",
        "const",
        "fn",
        "import",
        "extends",
        "type",
        "if",
        "elif",
        "else",
        "then",
        "match",
        "for",
        "while",
        "in",
        "is",
        "on",
        "break",
        "continue",
        "return",
        "and",
        "or",
        "not",
        "true",
        "false",
        "null",
        "within",
        "NOT",
    ] {
        let text = format!("{kw} something");
        let tokens = get_semantic_tokens(&text);
        assert!(!tokens.is_empty(), "should have tokens for keyword '{kw}'");
        assert_eq!(
            tokens[0].token_type, 0,
            "keyword '{kw}' should be token type 0 (KEYWORD)"
        );
    }
}

#[test]
fn semantic_tokens_multiple_operators() {
    let text = "a == b != c <= d >= e";
    let tokens = get_semantic_tokens(text);
    let op_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 6).collect();
    assert_eq!(
        op_tokens.len(),
        4,
        "should have 4 operator tokens (==, !=, <=, >=)"
    );
}

#[test]
fn semantic_tokens_arrow_operators() {
    let text = "a => b -> c";
    let tokens = get_semantic_tokens(text);
    let op_tokens: Vec<_> = tokens.iter().filter(|t| t.token_type == 6).collect();
    assert_eq!(op_tokens.len(), 2, "should have 2 operator tokens (=>, ->)");
}

// -- Document symbols -------------------------------------------------------

#[test]
fn document_symbols_stream() {
    let text = "stream SensorData = X.emit()";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].name, "SensorData");
    assert_eq!(symbols[0].kind, SymbolKind::VARIABLE);
}

#[test]
fn document_symbols_event() {
    let text = "event TempReading { value: float }";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].name, "TempReading");
    assert_eq!(symbols[0].kind, SymbolKind::CLASS);
}

#[test]
fn document_symbols_pattern() {
    let text = "pattern Alert = Warning as a within 5m";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].name, "Alert");
    assert_eq!(symbols[0].kind, SymbolKind::FUNCTION);
}

#[test]
fn document_symbols_function() {
    let text = "fn process(x: int) -> int { x }";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].name, "process");
    assert_eq!(symbols[0].kind, SymbolKind::FUNCTION);
}

#[test]
fn document_symbols_let_var_const() {
    let text = "let x = 1\nvar y = 2\nconst Z = 3";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 3);
    assert_eq!(symbols[0].name, "x");
    assert_eq!(symbols[1].name, "y");
    assert_eq!(symbols[2].name, "Z");
    for s in &symbols {
        assert_eq!(s.kind, SymbolKind::VARIABLE);
    }
}

#[test]
fn document_symbols_empty() {
    let symbols = get_document_symbols("");
    assert!(symbols.is_empty());
}

#[test]
fn document_symbols_ignores_comments() {
    let text = "# stream NotAStream\nstream RealStream = X";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 1);
    assert_eq!(symbols[0].name, "RealStream");
}

#[test]
fn document_symbols_multiple_declarations() {
    let text = r"
event SensorReading:
    temperature: int

stream SensorData = SensorReading
    .emit()

pattern Alert = SensorReading as a within 5m

fn process(x: int) -> int { x * 2 }

let threshold = 25
";
    let symbols = get_document_symbols(text);
    assert_eq!(symbols.len(), 5);
}

// ===========================================================================
// 3. DIAGNOSTICS (target: diagnostics.rs)
// ===========================================================================

#[test]
fn diagnostics_valid_program_no_errors() {
    let code = r"
event SensorReading:
    temperature: int

stream SensorData = SensorReading
    .where(temperature > 25)
    .emit()
";
    let diags = get_diagnostics(code);
    assert!(
        diags.is_empty(),
        "valid code should have no diagnostics, got: {diags:?}"
    );
}

#[test]
fn diagnostics_syntax_error() {
    let code = "stream x = y.where(";
    let diags = get_diagnostics(code);
    assert!(!diags.is_empty());
    assert_eq!(diags[0].severity, Some(DiagnosticSeverity::ERROR));
}

#[test]
fn diagnostics_source_is_varpulis() {
    let code = "stream x = y.where(";
    let diags = get_diagnostics(code);
    assert!(!diags.is_empty());
    assert_eq!(diags[0].source, Some("varpulis".to_string()));
}

#[test]
fn diagnostics_has_range() {
    let code = "stream x = y.where(";
    let diags = get_diagnostics(code);
    assert!(!diags.is_empty());
    // Diagnostic should have a valid range (non-default)
    let range = diags[0].range;
    // The range should be set (line could be 0 or 1 depending on parser error recovery)
    assert!(
        range.start.line <= 1,
        "error line should be within the source"
    );
}

#[test]
fn diagnostics_empty_input() {
    let diags = get_diagnostics("");
    // Empty input may parse as empty program or give an error
    // Either way, it shouldn't panic
    let _ = diags;
}

#[test]
fn diagnostics_comment_only() {
    let diags = get_diagnostics("# just a comment");
    // Comments alone should be valid
    assert!(
        diags.is_empty(),
        "comment-only should be valid, got: {diags:?}"
    );
}

#[test]
fn diagnostics_multiple_valid_statements() {
    let code = r"
event A:
    x: int

event B:
    y: float

stream S1 = A
    .emit()

stream S2 = B
    .emit()
";
    let diags = get_diagnostics(code);
    assert!(
        diags.is_empty(),
        "multiple valid statements should have no diagnostics, got: {diags:?}"
    );
}

#[test]
fn diagnostics_semantic_undefined_event() {
    // Use an undefined event type in a stream
    let code = r"
stream S = UndefinedEvent
    .emit()
";
    let diags = get_diagnostics(code);
    // Should have a semantic warning/error about undefined event
    // (depends on the validator's behavior)
    // The important thing is it doesn't panic
    let _ = diags;
}

// ===========================================================================
// 4. COMPLETION (target: completion.rs)
// ===========================================================================

#[test]
fn completion_top_level_empty() {
    let items = get_completions("", pos(0, 0));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"stream"));
    assert!(labels.contains(&"event"));
    assert!(labels.contains(&"pattern"));
    assert!(labels.contains(&"let"));
    assert!(labels.contains(&"var"));
    assert!(labels.contains(&"const"));
    assert!(labels.contains(&"fn"));
    assert!(labels.contains(&"connector"));
}

#[test]
fn completion_after_dot() {
    let text = "stream X = Y.";
    let items = get_completions(text, pos(0, 13));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"where"));
    assert!(labels.contains(&"select"));
    assert!(labels.contains(&"aggregate"));
    assert!(labels.contains(&"window"));
    assert!(labels.contains(&"emit"));
    assert!(labels.contains(&"to"));
    assert!(labels.contains(&"partition_by"));
    assert!(labels.contains(&"forecast"));
    // `.tap()` and `.merge()` are no operators the engine runs, and it
    // refuses `.enrich()` (E103).
    for refused in ["tap", "merge", "enrich"] {
        assert!(!labels.contains(&refused), "offers `.{refused}()`");
    }
    // The load refuses these (E090): the editor does not offer them. Nor
    // the joins, which are a stream's source and do not parse as methods.
    for refused in [
        "distinct",
        "limit",
        "first",
        "trend_aggregate",
        "order_by",
        "join",
        "left_join",
        "right_join",
        "full_join",
    ] {
        assert!(!labels.contains(&refused), "offers `.{refused}()`");
    }
}

#[test]
fn completion_after_at() {
    let text = "let x = @";
    let items = get_completions(text, pos(0, 9));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"timestamp"));
    assert!(labels.contains(&"date"));
}

#[test]
fn completion_in_window() {
    let text = "stream X = Y.window(";
    let items = get_completions(text, pos(0, 20));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"tumbling"));
    assert!(labels.contains(&"sliding"));
    assert!(labels.contains(&"session"));
}

/// A snippet as the editor inserts it when each placeholder keeps its
/// default: `${1:5m}` is `5m`, and `$1` is nothing.
fn with_defaults(snippet: &str) -> String {
    let mut out = String::new();
    let mut rest = snippet;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        rest = &rest[at + 1..];
        if let Some(inner) = rest.strip_prefix('{') {
            let close = inner.find('}').expect("a closed placeholder");
            let placeholder = &inner[..close];
            out.push_str(
                placeholder
                    .split_once(':')
                    .map_or("", |(_, default)| default),
            );
            rest = &inner[close + 1..];
        } else {
            rest = rest.trim_start_matches(|c: char| c.is_ascii_digit());
        }
    }
    out.push_str(rest);
    out
}

/// What the editor offers for a window and an aggregate, inserted with its
/// defaults, is what `check` accepts: no error in the editor's own
/// diagnostics. It offered `.window(tumbling(5m))`, `.aggregate({ ... })`
/// and joins with no time window, all refused.
#[test]
fn the_window_aggregate_and_join_completions_check() {
    const EVENTS: &str =
        "event Y:\n    x: int\nevent EventA:\n    id: str\nevent EventB:\n    id: str\n";
    let inserted =
        |item: &CompletionItem| with_defaults(item.insert_text.as_deref().unwrap_or(&item.label));
    let errors = |program: &str| -> Vec<String> {
        get_diagnostics(program)
            .into_iter()
            .filter(|d| d.severity == Some(DiagnosticSeverity::ERROR))
            .map(|d| d.message)
            .collect()
    };
    let mut programs = Vec::new();
    for item in get_completions("stream X = Y.window(", pos(0, 20)) {
        programs.push(format!(
            "{EVENTS}stream X = Y\n    .window({})\n    .aggregate(n: count())\n    .emit(n: n)\n",
            inserted(&item)
        ));
    }
    let methods = get_completions("stream X = Y.", pos(0, 13));
    for label in ["window", "aggregate"] {
        let item = methods.iter().find(|i| i.label == label).expect(label);
        let (window, aggregate) = if label == "window" {
            (inserted(item), "aggregate(n: count())".to_string())
        } else {
            ("window(5m)".to_string(), inserted(item))
        };
        programs.push(format!(
            "{EVENTS}stream X = Y\n    .{window}\n    .{aggregate}\n    .emit(n: n)\n"
        ));
    }
    let top = get_completions("", pos(0, 0));
    let join = top.iter().find(|i| i.label == "stream (join)").unwrap();
    programs.push(format!("{EVENTS}{}\n", inserted(join)));
    for program in programs {
        assert_eq!(errors(&program), Vec::<String>::new(), "{program}");
    }
}

#[test]
fn completion_in_aggregate() {
    let text = "stream X = Y.aggregate(";
    let items = get_completions(text, pos(0, 23));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    for func in [
        "sum",
        "avg",
        "count",
        "min",
        "max",
        "stddev",
        "first",
        "last",
        "count_distinct",
        "ema",
    ] {
        assert!(
            labels.contains(&func),
            "aggregate completions should contain '{func}'"
        );
    }
    // Not aggregate functions: refused in `.aggregate()` (E070).
    for func in ["variance", "collect", "distinct"] {
        assert!(!labels.contains(&func), "offers {func}()");
    }
}

#[test]
fn completion_in_pattern() {
    let text = "pattern X = ";
    let items = get_completions(text, pos(0, 12));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"->"));
    assert!(labels.contains(&"all"));
    assert!(labels.contains(&"NOT"));
    assert!(labels.contains(&"within"));
}

#[test]
fn completion_type_after_colon() {
    let text = "let x:";
    let items = get_completions(text, pos(0, 6));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    for ty in [
        "int",
        "float",
        "bool",
        "str",
        "timestamp",
        "duration",
        "list",
        "map",
        "any",
        "Stream",
    ] {
        assert!(
            labels.contains(&ty),
            "type completions should contain '{ty}'"
        );
    }
}

#[test]
fn completion_expression_context() {
    // Indented line that isn't after a dot/colon/special context
    let text = "event X:\n    something";
    let items = get_completions(text, pos(1, 13));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"if"));
    assert!(labels.contains(&"true"));
    assert!(labels.contains(&"false"));
    assert!(labels.contains(&"null"));
    assert!(labels.contains(&"len"));
    // No `match` in the language, and no `now()`: they do not parse or are
    // unknown functions (E050).
    for gone in ["match", "now", "map", "filter", "reduce"] {
        assert!(!labels.contains(&gone), "offers {gone}");
    }
}

#[test]
fn completion_snippet_format() {
    let items = get_completions("", pos(0, 0));
    for item in &items {
        assert_eq!(
            item.insert_text_format,
            Some(InsertTextFormat::SNIPPET),
            "all completion items should use snippet format"
        );
    }
}

#[test]
fn completion_from_params_mqtt() {
    let text = "connector MyMqtt = mqtt(url: \"localhost\")\nstream X = Event.from(MyMqtt, ";
    let items = get_completions(text, pos(1, 30));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"topic"));
    assert!(labels.contains(&"client_id"));
    assert!(labels.contains(&"qos"));
}

#[test]
fn completion_to_params_kafka() {
    let text = "connector K = kafka(url: \"localhost\")\nstream X = Event\n    .to(K, ";
    let items = get_completions(text, pos(2, 10));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    assert!(labels.contains(&"topic"));
    assert!(labels.contains(&"group_id"));
}

#[test]
fn completion_unknown_connector_type_empty() {
    let text = "connector C = unknown_type(url: \"x\")\nstream X = Event.from(C, ";
    let items = get_completions(text, pos(1, 25));
    assert!(
        items.is_empty(),
        "unknown connector type should yield no param completions"
    );
}

#[test]
fn completion_from_with_just_connector_name() {
    // Cursor right at the end of connector name (no comma yet).
    // The LSP still provides param completions since the connector is recognized.
    let text = "connector MyMqtt = mqtt(url: \"localhost\")\nstream X = Event.from(MyMqtt";
    let items = get_completions(text, pos(1, 28));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    // The context-aware completion still resolves the connector type
    assert!(labels.contains(&"topic"));
}

#[test]
fn completion_from_closed_paren_no_params() {
    // .from() is closed, cursor after it
    let text = "connector M = mqtt(url: \"x\")\nstream X = Event.from(M).";
    let items = get_completions(text, pos(1, 25));
    let labels: Vec<&str> = items.iter().map(|c| c.label.as_str()).collect();
    // Should be stream operations, not connector params
    assert!(labels.contains(&"where") || labels.contains(&"emit"));
}

// ===========================================================================
// 5. SEMANTIC TOKEN LEGEND (target: semantic.rs statics)
// ===========================================================================

#[test]
fn semantic_legend_has_all_token_types() {
    use varpulis_lsp::semantic::SEMANTIC_TOKEN_TYPES;
    assert!(SEMANTIC_TOKEN_TYPES.len() >= 12);
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::KEYWORD));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::TYPE));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::FUNCTION));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::VARIABLE));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::STRING));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::NUMBER));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::OPERATOR));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::COMMENT));
    assert!(SEMANTIC_TOKEN_TYPES.contains(&SemanticTokenType::CLASS));
}

#[test]
fn semantic_legend_modifiers_empty() {
    use varpulis_lsp::semantic::SEMANTIC_TOKEN_MODIFIERS;
    assert!(SEMANTIC_TOKEN_MODIFIERS.is_empty());
}

#[test]
fn semantic_legend_struct() {
    use varpulis_lsp::semantic::SEMANTIC_TOKEN_LEGEND;
    assert!(!SEMANTIC_TOKEN_LEGEND.token_types.is_empty());
    assert!(SEMANTIC_TOKEN_LEGEND.token_modifiers.is_empty());
}

// ===========================================================================
// 6. NAVIGATION: GO-TO-DEFINITION (target: navigation.rs)
// ===========================================================================

fn test_uri() -> Url {
    Url::parse("file:///test.vpl").unwrap()
}

#[test]
fn goto_definition_event_type() {
    // Cursor on "Trade" in the stream source should jump to `event Trade`
    let code = "event Trade:\n    price: float\n\nstream Filtered = Trade\n    .where(price > 100)\n    .emit()";
    // "Trade" in "stream Filtered = Trade" is on line 3, col 18
    let loc = varpulis_lsp::navigation::get_definition(code, pos(3, 18), &test_uri());
    assert!(loc.is_some(), "should find definition for event Trade");
    let loc = loc.unwrap();
    // Definition should point to line 0 (where `event Trade:` is)
    assert_eq!(loc.range.start.line, 0, "event Trade is on line 0");
}

#[test]
fn goto_definition_stream_name() {
    // Cursor on "SensorData" used as source in another stream
    let code = "event Sensor:\n    temp: int\n\nstream SensorData = Sensor\n    .emit()\n\nstream Alerts = SensorData\n    .where(temp > 100)\n    .emit()";
    // "SensorData" in "stream Alerts = SensorData" is on line 6, col 16
    let loc = varpulis_lsp::navigation::get_definition(code, pos(6, 16), &test_uri());
    assert!(
        loc.is_some(),
        "should find definition for stream SensorData"
    );
    let loc = loc.unwrap();
    // "stream SensorData = ..." is on line 3
    assert_eq!(loc.range.start.line, 3, "stream SensorData is on line 3");
}

#[test]
fn goto_definition_connector() {
    let code = "connector MyMqtt = mqtt(url: \"localhost\")\n\nevent Sensor:\n    temp: int\n\nstream S = Sensor\n    .to(MyMqtt, topic: \"out\")";
    // "MyMqtt" in ".to(MyMqtt, ...)" is on line 6
    let loc = varpulis_lsp::navigation::get_definition(code, pos(6, 8), &test_uri());
    assert!(loc.is_some(), "should find definition for connector MyMqtt");
    let loc = loc.unwrap();
    assert_eq!(loc.range.start.line, 0, "connector MyMqtt is on line 0");
}

#[test]
fn goto_definition_function() {
    let code = "fn double(x: int) -> int:\n    return x * 2\n\nlet result = double(5)";
    // "double" in "let result = double(5)" is on line 3, col 13
    let loc = varpulis_lsp::navigation::get_definition(code, pos(3, 13), &test_uri());
    assert!(loc.is_some(), "should find definition for function double");
    let loc = loc.unwrap();
    assert_eq!(loc.range.start.line, 0, "fn double is on line 0");
}

#[test]
fn goto_definition_variable() {
    let code = "let threshold = 25\nlet x = threshold";
    // "threshold" on line 1, col 8
    let loc = varpulis_lsp::navigation::get_definition(code, pos(1, 8), &test_uri());
    assert!(
        loc.is_some(),
        "should find definition for variable threshold"
    );
    let loc = loc.unwrap();
    assert_eq!(loc.range.start.line, 0, "let threshold is on line 0");
}

#[test]
fn goto_definition_unknown_returns_none() {
    let code = "event Trade:\n    price: float";
    // "price" is a field, not a symbol; or put cursor on unknown word
    let loc = varpulis_lsp::navigation::get_definition(code, pos(0, 6), &test_uri());
    // "Trade" IS defined, so that finds it. Let's try an unknown word.
    let code2 = "let x = unknown_symbol";
    let loc2 = varpulis_lsp::navigation::get_definition(code2, pos(0, 10), &test_uri());
    assert!(loc2.is_none(), "unknown symbol should return None");
    let _ = loc; // suppress unused warning
}

#[test]
fn goto_definition_on_definition_itself() {
    // Cursor on the name in the declaration itself should still find it
    let code = "event Trade:\n    price: float";
    let loc = varpulis_lsp::navigation::get_definition(code, pos(0, 7), &test_uri());
    assert!(
        loc.is_some(),
        "definition should resolve even at declaration site"
    );
}

#[test]
fn goto_definition_pattern_event_ref() {
    // Cursor on "Warning" in a pattern should jump to the event declaration
    let code = "event Warning:\n    level: int\n\nevent Error:\n    msg: str\n\npattern Alert = Warning -> Error within 5m";
    // "Warning" in pattern body on line 6, col 16
    let loc = varpulis_lsp::navigation::get_definition(code, pos(6, 16), &test_uri());
    assert!(
        loc.is_some(),
        "should find definition for Warning event in pattern"
    );
    let loc = loc.unwrap();
    assert_eq!(loc.range.start.line, 0, "event Warning is on line 0");
}

#[test]
fn goto_definition_empty_document() {
    let code = "";
    let loc = varpulis_lsp::navigation::get_definition(code, pos(0, 0), &test_uri());
    assert!(loc.is_none(), "empty document should return None");
}

#[test]
fn goto_definition_parse_error_returns_none() {
    let code = "stream x = y.where(";
    let loc = varpulis_lsp::navigation::get_definition(code, pos(0, 0), &test_uri());
    assert!(loc.is_none(), "parse errors should return None gracefully");
}

// ===========================================================================
// 7. NAVIGATION: FIND REFERENCES (target: navigation.rs)
// ===========================================================================

#[test]
fn references_event_type_in_stream_source() {
    let code = "event Trade:\n    price: float\n\nstream Filtered = Trade\n    .where(price > 100)\n    .emit()";
    // Cursor on "Trade" in "event Trade:" (line 0, col 6)
    let refs = varpulis_lsp::navigation::get_references(code, pos(0, 6), &test_uri());
    assert!(refs.is_some(), "should find references for Trade");
    let refs = refs.unwrap();
    // Should have at least 2: the definition + the use in stream source
    assert!(
        refs.len() >= 2,
        "expected at least 2 references for Trade, got {}",
        refs.len()
    );
}

#[test]
fn references_connector_in_to() {
    let code = "connector MyMqtt = mqtt(url: \"localhost\")\n\nevent Sensor:\n    temp: int\n\nstream S = Sensor\n    .to(MyMqtt, topic: \"out\")";
    // Cursor on "MyMqtt" in connector declaration
    let refs = varpulis_lsp::navigation::get_references(code, pos(0, 10), &test_uri());
    assert!(refs.is_some(), "should find references for MyMqtt");
    let refs = refs.unwrap();
    assert!(
        refs.len() >= 2,
        "expected at least 2 references for MyMqtt, got {}",
        refs.len()
    );
}

#[test]
fn references_stream_used_as_source() {
    let code = "event Sensor:\n    temp: int\n\nstream SensorData = Sensor\n    .emit()\n\nstream Alerts = SensorData\n    .where(temp > 100)\n    .emit()";
    // Cursor on "SensorData" in its declaration (line 3, col 7)
    let refs = varpulis_lsp::navigation::get_references(code, pos(3, 7), &test_uri());
    assert!(refs.is_some(), "should find references for SensorData");
    let refs = refs.unwrap();
    assert!(
        refs.len() >= 2,
        "expected at least 2 references for SensorData (definition + use), got {}",
        refs.len()
    );
}

#[test]
fn references_unknown_symbol_returns_none() {
    let code = "let x = totally_unknown";
    let refs = varpulis_lsp::navigation::get_references(code, pos(0, 10), &test_uri());
    assert!(
        refs.is_none(),
        "unknown symbol should return None for references"
    );
}

#[test]
fn references_empty_document() {
    let code = "";
    let refs = varpulis_lsp::navigation::get_references(code, pos(0, 0), &test_uri());
    assert!(refs.is_none(), "empty document should return None");
}

#[test]
fn references_event_in_pattern() {
    let code = "event Warning:\n    level: int\n\nevent Error:\n    msg: str\n\npattern Alert = Warning -> Error within 5m";
    // Cursor on "Warning" in event declaration (line 0, col 6)
    let refs = varpulis_lsp::navigation::get_references(code, pos(0, 6), &test_uri());
    assert!(refs.is_some(), "should find references for Warning");
    let refs = refs.unwrap();
    // Should include: declaration + pattern usage
    assert!(
        refs.len() >= 2,
        "expected at least 2 references for Warning, got {}",
        refs.len()
    );
}

#[test]
fn references_event_in_followed_by() {
    let code = "event A:\n    val: int\n\nevent B:\n    val: int\n\nstream S = A as a -> B as b .within(5m)\n    .emit()";
    // Cursor on "B" in "-> B as b"
    let refs = varpulis_lsp::navigation::get_references(code, pos(6, 21), &test_uri());
    assert!(refs.is_some(), "should find references for event B");
    let refs = refs.unwrap();
    assert!(
        refs.len() >= 2,
        "expected at least 2 references for B (declaration + followed_by), got {}",
        refs.len()
    );
}
