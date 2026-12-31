//! Integration tests for semantic validation checks (validate/checks.rs).
//!
//! Each test constructs a VPL program string, parses it, and runs validation
//! to verify that the correct diagnostic codes are emitted.

use varpulis_core::span::Span;
use varpulis_core::validate::support::check_sync_engine_support;
use varpulis_core::validate::{
    diagnostic_position, validate, validate_to_load, Diagnostic, HostFunctions, Severity,
    ValidationResult,
};
use varpulis_parser::parse;

// =============================================================================
// Helpers
// =============================================================================

/// Parse and validate a VPL source, returning (severity, code, message) triples.
fn validate_vpl(code: &str) -> Vec<(Severity, Option<&'static str>, String)> {
    let program = parse(code).unwrap_or_else(|e| panic!("Parse failed for:\n{code}\nError: {e}"));
    let result = validate(code, &program);
    result
        .diagnostics
        .iter()
        .map(|d| (d.severity, d.code, d.message.clone()))
        .collect()
}

fn has_code(diagnostics: &[(Severity, Option<&'static str>, String)], code: &str) -> bool {
    diagnostics.iter().any(|(_, c, _)| *c == Some(code))
}

fn has_error(diagnostics: &[(Severity, Option<&'static str>, String)], code: &str) -> bool {
    diagnostics
        .iter()
        .any(|(sev, c, _)| *sev == Severity::Error && *c == Some(code))
}

fn has_warning(diagnostics: &[(Severity, Option<&'static str>, String)], code: &str) -> bool {
    diagnostics
        .iter()
        .any(|(sev, c, _)| *sev == Severity::Warning && *c == Some(code))
}

fn has_no_errors(diagnostics: &[(Severity, Option<&'static str>, String)]) -> bool {
    !diagnostics
        .iter()
        .any(|(sev, _, _)| *sev == Severity::Error)
}

fn error_count(diagnostics: &[(Severity, Option<&'static str>, String)], code: &str) -> usize {
    diagnostics
        .iter()
        .filter(|(sev, c, _)| *sev == Severity::Error && *c == Some(code))
        .count()
}

// =============================================================================
// E001: Duplicate event declarations
// =============================================================================

#[test]
fn e001_duplicate_event_same_fields() {
    let diags = validate_vpl("event Temp: x: int\nevent Temp: x: int");
    assert!(has_error(&diags, "E001"), "Expected E001: {diags:?}");
}

#[test]
fn e001_duplicate_event_different_fields() {
    let diags = validate_vpl("event Sensor: id: str\nevent Sensor: value: float");
    assert!(has_error(&diags, "E001"), "Expected E001: {diags:?}");
}

#[test]
fn e001_no_error_distinct_events() {
    let diags = validate_vpl("event Alpha: x: int\nevent Beta: y: float");
    assert!(!has_code(&diags, "E001"), "Should have no E001: {diags:?}");
}

// =============================================================================
// E002: Duplicate stream declarations
// =============================================================================

#[test]
fn e002_duplicate_stream() {
    let diags = validate_vpl("stream Output = A\nstream Output = B");
    assert!(has_error(&diags, "E002"), "Expected E002: {diags:?}");
}

#[test]
fn e002_no_error_distinct_streams() {
    let diags = validate_vpl("stream First = A\nstream Second = B");
    assert!(!has_code(&diags, "E002"), "Should have no E002: {diags:?}");
}

// =============================================================================
// E003: Duplicate function declarations
// =============================================================================

#[test]
fn e003_duplicate_function() {
    let diags = validate_vpl(
        "fn calc(a: int) -> int:\n    return a\nfn calc(b: int) -> int:\n    return b\n",
    );
    assert!(has_error(&diags, "E003"), "Expected E003: {diags:?}");
}

#[test]
fn e003_no_error_distinct_functions() {
    let diags = validate_vpl(
        "fn add(a: int) -> int:\n    return a\nfn sub(b: int) -> int:\n    return b\n",
    );
    assert!(!has_code(&diags, "E003"), "Should have no E003: {diags:?}");
}

// =============================================================================
// E004: Duplicate connector declarations
// =============================================================================

#[test]
fn e004_duplicate_connector() {
    let diags =
        validate_vpl("connector Out = mqtt(topic: \"a\")\nconnector Out = kafka(topic: \"b\")");
    assert!(has_error(&diags, "E004"), "Expected E004: {diags:?}");
}

#[test]
fn e004_no_error_distinct_connectors() {
    let diags = validate_vpl(
        "connector MqttOut = mqtt(topic: \"a\")\nconnector KafkaOut = kafka(topic: \"b\")",
    );
    assert!(!has_code(&diags, "E004"), "Should have no E004: {diags:?}");
}

// =============================================================================
// E005: Duplicate context declarations
// =============================================================================

#[test]
fn e005_duplicate_context() {
    let diags =
        validate_vpl("context ingestion (cores: [0, 1])\ncontext ingestion (cores: [2, 3])");
    assert!(has_error(&diags, "E005"), "Expected E005: {diags:?}");
}

#[test]
fn e005_no_error_distinct_contexts() {
    let diags = validate_vpl("context ingest (cores: [0])\ncontext process (cores: [1])");
    assert!(!has_code(&diags, "E005"), "Should have no E005: {diags:?}");
}

// =============================================================================
// E006: Duplicate pattern declarations
// =============================================================================

#[test]
fn e006_duplicate_pattern() {
    let diags = validate_vpl("pattern P = A -> B\npattern P = C -> D");
    assert!(has_error(&diags, "E006"), "Expected E006: {diags:?}");
}

#[test]
fn e006_no_error_distinct_patterns() {
    let diags = validate_vpl("pattern P1 = A -> B\npattern P2 = C -> D");
    assert!(!has_code(&diags, "E006"), "Should have no E006: {diags:?}");
}

// =============================================================================
// E007: Duplicate type alias declarations
// =============================================================================

#[test]
fn e007_duplicate_type_alias() {
    let diags = validate_vpl("type Temp = int\ntype Temp = float");
    assert!(has_error(&diags, "E007"), "Expected E007: {diags:?}");
}

#[test]
fn e007_no_error_distinct_types() {
    let diags = validate_vpl("type Temp = int\ntype Humidity = float");
    assert!(!has_code(&diags, "E007"), "Should have no E007: {diags:?}");
}

// =============================================================================
// E010: Having without prior aggregate
// =============================================================================

#[test]
fn e010_having_without_aggregate() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .having(total > 100)
    ",
    );
    assert!(has_error(&diags, "E010"), "Expected E010: {diags:?}");
}

#[test]
fn e010_having_after_aggregate_ok() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .window(5)
            .aggregate(total: sum(amount))
            .having(total > 100)
    ",
    );
    assert!(!has_code(&diags, "E010"), "Should have no E010: {diags:?}");
}

// =============================================================================
// E011: Duplicate aggregate
// =============================================================================

#[test]
fn e011_duplicate_aggregate() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .window(5)
            .aggregate(c: count())
            .aggregate(s: sum(val))
    ",
    );
    assert!(has_error(&diags, "E011"), "Expected E011: {diags:?}");
}

// =============================================================================
// E014: .pattern() body that is not a condition
// =============================================================================

#[test]
fn e014_pattern_body_that_is_a_sequence() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .pattern(p: A -> B)
    ",
    );
    assert!(has_error(&diags, "E014"), "Expected E014: {diags:?}");
}

#[test]
fn e014_not_raised_for_a_condition() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .window(5)
            .pattern(p: events => len(events) > 3)
    ",
    );
    assert!(!has_code(&diags, "E014"), "Should have no E014: {diags:?}");
}

// =============================================================================
// E012: Duplicate window
// =============================================================================

#[test]
fn e012_duplicate_window() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .window(5)
            .window(10)
    ",
    );
    assert!(has_error(&diags, "E012"), "Expected E012: {diags:?}");
}

// =============================================================================
// E020: Within outside sequence context
// =============================================================================

#[test]
fn e020_within_outside_sequence() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .where(x > 0)
            .within(10s)
    ",
    );
    assert!(has_error(&diags, "E020"), "Expected E020: {diags:?}");
}

#[test]
fn e020_within_after_followed_by_ok() {
    let diags = validate_vpl(
        r"
        stream S = A as a
            -> B as b
            .within(10s)
    ",
    );
    assert!(!has_code(&diags, "E020"), "Should have no E020: {diags:?}");
}

// =============================================================================
// E030: Undefined connector reference
// =============================================================================

#[test]
fn e030_undefined_connector_in_to() {
    let diags = validate_vpl(
        r#"
        stream S = Events
            .to(MissingConnector, topic: "out")
    "#,
    );
    assert!(has_error(&diags, "E030"), "Expected E030: {diags:?}");
}

#[test]
fn e030_undefined_connector_in_from() {
    let diags = validate_vpl(
        r#"
        stream S = SensorEvent.from(MissingConnector, topic: "in")
    "#,
    );
    assert!(has_error(&diags, "E030"), "Expected E030: {diags:?}");
}

#[test]
fn e030_valid_connector_reference_no_error() {
    let diags = validate_vpl(
        r#"
        connector MqttOut = mqtt(topic: "default")
        stream S = Events
            .to(MqttOut, topic: "output")
    "#,
    );
    assert!(!has_error(&diags, "E030"), "Should have no E030: {diags:?}");
}

/// The hint names each type of connector that the program declares once, in
/// the order of the alphabet.
#[test]
fn e030_names_each_type_once() {
    let code = r#"
connector B = nats(servers: "nats://localhost:4222")
connector A = mqtt(host: "localhost")
connector C = nats(servers: "nats://localhost:4222")
connector D = kafka(brokers: "localhost:9092")
stream S = Events
    .to(Missing, topic: "out")
"#;
    let said = validate(code, &parse(code).unwrap()).diagnostics;
    let mut hints = said.iter().filter(|d| d.code == Some("E030"));
    let hint = hints.next().and_then(|d| d.hint.as_deref()).unwrap();
    assert!(
        hint.ends_with("(declared connector types: kafka, mqtt, nats)"),
        "{hint}"
    );
}

// =============================================================================
// E031: Undefined context reference
// =============================================================================

#[test]
fn e031_undefined_context() {
    let diags = validate_vpl(
        r"
        stream S = Events
            .context(missing_ctx)
    ",
    );
    assert!(has_error(&diags, "E031"), "Expected E031: {diags:?}");
}

#[test]
fn e031_valid_context_reference_no_error() {
    let diags = validate_vpl(
        r"
        context my_ctx (cores: [0, 1])
        stream S = Events
            .context(my_ctx)
    ",
    );
    assert!(!has_error(&diags, "E031"), "Should have no E031: {diags:?}");
}

// =============================================================================
// E040: Assignment to immutable variable
// =============================================================================

#[test]
fn e040_assign_to_let_variable() {
    let diags = validate_vpl("let x = 10\nx := 20");
    assert!(has_error(&diags, "E040"), "Expected E040: {diags:?}");
}

#[test]
fn e040_assign_to_const() {
    let diags = validate_vpl("const LIMIT = 100\nLIMIT := 200");
    assert!(has_error(&diags, "E040"), "Expected E040: {diags:?}");
}

#[test]
fn e040_mutable_var_assignment_ok() {
    let diags = validate_vpl("var counter = 0\ncounter := counter + 1");
    assert!(!has_code(&diags, "E040"), "Should have no E040: {diags:?}");
}

// =============================================================================
// E050: Unknown function
// =============================================================================

#[test]
fn e050_unknown_function_in_let() {
    let diags = validate_vpl("let x = totally_fake_fn(42)");
    assert!(has_error(&diags, "E050"), "Expected E050: {diags:?}");
}

/// A name that is no function is said once: the operations on what it would
/// give are not judged.
#[test]
fn e050_is_said_alone() {
    for condition in [
        "timestamp > now() - 1h",
        "-now() > 5",
        "now() == \"a\" or x > 1",
        "len(xs) + now() < 1h",
    ] {
        let code = format!("stream S = Events\n    .where({condition})\n    .emit(a: 1)\n");
        let codes: Vec<_> = validate_vpl(&code).into_iter().map(|(_, c, _)| c).collect();
        assert_eq!(codes, [Some("E050")], "{condition}");
    }
}

#[test]
fn e050_builtin_function_ok() {
    let diags = validate_vpl("let x = abs(-5)");
    assert!(!has_code(&diags, "E050"), "Should have no E050: {diags:?}");
}

#[test]
fn e050_user_declared_function_ok() {
    let diags = validate_vpl("fn double(x: int) -> int:\n    return x * 2\nlet y = double(3)");
    assert!(!has_code(&diags, "E050"), "Should have no E050: {diags:?}");
}

// =============================================================================
// E051: Function arity mismatch
// =============================================================================

#[test]
fn e051_too_few_arguments() {
    let diags = validate_vpl("fn add(a: int, b: int) -> int:\n    return a + b\nlet x = add(1)");
    assert!(has_error(&diags, "E051"), "Expected E051: {diags:?}");
}

#[test]
fn e051_too_many_arguments() {
    let diags = validate_vpl("fn inc(a: int) -> int:\n    return a + 1\nlet x = inc(1, 2)");
    assert!(has_error(&diags, "E051"), "Expected E051: {diags:?}");
}

#[test]
fn e051_correct_arity_ok() {
    let diags = validate_vpl("fn add(a: int, b: int) -> int:\n    return a + b\nlet x = add(1, 2)");
    assert!(!has_code(&diags, "E051"), "Should have no E051: {diags:?}");
}

// =============================================================================
// E060: Non-boolean expression in boolean context
// =============================================================================

#[test]
fn e060_where_with_integer() {
    let diags = validate_vpl("stream S = A\n    .where(42)");
    assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
}

#[test]
fn e060_where_with_string() {
    let diags = validate_vpl("stream S = A\n    .where(\"hello\")");
    assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
}

#[test]
fn e060_where_with_float() {
    let diags = validate_vpl("stream S = A\n    .where(3.14)");
    assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
}

#[test]
fn e060_where_with_null() {
    let diags = validate_vpl("stream S = A\n    .where(null)");
    assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
}

#[test]
fn e060_having_with_integer() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(c: count())
            .having(99)
    ",
    );
    assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
}

#[test]
fn e060_where_with_comparison_ok() {
    let diags = validate_vpl("stream S = A\n    .where(value > 10)");
    assert!(!has_code(&diags, "E060"), "Should have no E060: {diags:?}");
}

#[test]
fn e060_where_with_bool_literal_ok() {
    let diags = validate_vpl("stream S = A\n    .where(true)");
    assert!(!has_code(&diags, "E060"), "Should have no E060: {diags:?}");
}

// =============================================================================
// E061: Invalid duration in duration context
// =============================================================================

#[test]
fn e061_within_with_string() {
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(\"bad\")",
    );
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

#[test]
fn e061_within_with_boolean() {
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(true)",
    );
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

#[test]
fn e061_within_with_float() {
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(3.14)",
    );
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

#[test]
fn e061_within_with_null() {
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(null)",
    );
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

#[test]
fn e061_within_with_duration_ok() {
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(10s)",
    );
    assert!(!has_code(&diags, "E061"), "Should have no E061: {diags:?}");
}

#[test]
fn e061_within_with_integer() {
    // A number has no unit: the engine read it as five minutes.
    let diags = validate_vpl(
        "event A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(5)",
    );
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

#[test]
fn e061_within_with_constant_arithmetic_ok() {
    let diags = validate_vpl(
        "const W = 5s\nevent A: x: int\nevent B: y: int\nstream S = A as a\n    -> B as b\n    .within(2 * W)",
    );
    assert!(!has_code(&diags, "E061"), "Should have no E061: {diags:?}");
}

#[test]
fn e061_allowed_lateness_with_string() {
    let diags = validate_vpl("stream S = A\n    .allowed_lateness(\"bad\")");
    assert!(has_error(&diags, "E061"), "Expected E061: {diags:?}");
}

// =============================================================================
// E070: Unknown aggregate function
// =============================================================================

#[test]
fn e070_unknown_aggregate_function() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(x: bogus_agg(value))
    ",
    );
    assert!(has_error(&diags, "E070"), "Expected E070: {diags:?}");
}

#[test]
fn e070_valid_aggregate_functions_ok() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(
                c: count(),
                s: sum(value),
                a: avg(value),
                mn: min(value),
                mx: max(value),
                sd: stddev(value),
                f: first(value),
                l: last(value)
            )
    ",
    );
    assert!(!has_code(&diags, "E070"), "Should have no E070: {diags:?}");
}

// =============================================================================
// E071: Aggregate function missing required field argument
// =============================================================================

#[test]
fn e071_sum_without_field() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(s: sum())
    ",
    );
    assert!(has_error(&diags, "E071"), "Expected E071: {diags:?}");
}

#[test]
fn e071_avg_without_field() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(a: avg())
    ",
    );
    assert!(has_error(&diags, "E071"), "Expected E071: {diags:?}");
}

#[test]
fn e071_min_without_field() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(m: min())
    ",
    );
    assert!(has_error(&diags, "E071"), "Expected E071: {diags:?}");
}

#[test]
fn e071_max_without_field() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(m: max())
    ",
    );
    assert!(has_error(&diags, "E071"), "Expected E071: {diags:?}");
}

#[test]
fn e071_stddev_without_field() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(s: stddev())
    ",
    );
    assert!(has_error(&diags, "E071"), "Expected E071: {diags:?}");
}

#[test]
fn e071_sum_with_field_ok() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(s: sum(amount))
    ",
    );
    assert!(!has_code(&diags, "E071"), "Should have no E071: {diags:?}");
}

// =============================================================================
// E072: Aggregate function requiring two arguments (ema)
// =============================================================================

#[test]
fn e072_ema_no_arguments() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(e: ema())
    ",
    );
    assert!(has_error(&diags, "E072"), "Expected E072: {diags:?}");
}

#[test]
fn e072_ema_one_argument() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(e: ema(value))
    ",
    );
    assert!(has_error(&diags, "E072"), "Expected E072: {diags:?}");
}

#[test]
fn e072_ema_two_arguments_ok() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(e: ema(value, 10))
    ",
    );
    assert!(!has_code(&diags, "E072"), "Should have no E072: {diags:?}");
}

// =============================================================================
// E073: Bare field reference in aggregate
// =============================================================================

#[test]
fn e073_bare_field_in_aggregate() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(v: value)
    ",
    );
    assert!(has_error(&diags, "E073"), "Expected E073: {diags:?}");
}

// =============================================================================
// E080: Unknown named parameter
// =============================================================================

#[test]
fn e080_unknown_log_parameter() {
    let diags = validate_vpl(
        r#"
        stream S = A
            .log(severity: "info")
    "#,
    );
    assert!(has_error(&diags, "E080"), "Expected E080: {diags:?}");
}

#[test]
fn e080_valid_log_parameters_ok() {
    let diags = validate_vpl(
        r#"
        stream S = A
            .log(level: "info", message: "hello")
    "#,
    );
    assert!(!has_code(&diags, "E080"), "Should have no E080: {diags:?}");
}

// =============================================================================
// E090: Unimplemented operations
// =============================================================================

#[test]
fn e090_map_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .map(x => x + 1)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for map: {diags:?}"
    );
}

#[test]
fn e090_filter_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .filter(x => x > 0)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for filter: {diags:?}"
    );
}

#[test]
fn e090_collect_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .collect()");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for collect: {diags:?}"
    );
}

#[test]
fn e090_distinct_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .distinct()");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for distinct: {diags:?}"
    );
}

#[test]
fn e090_order_by_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .order_by(ts)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for order_by: {diags:?}"
    );
}

#[test]
fn e090_limit_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .limit(100)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for limit: {diags:?}"
    );
}

#[test]
fn e090_first_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .first()");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for first: {diags:?}"
    );
}

#[test]
fn e090_all_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .all()");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for all: {diags:?}"
    );
}

/// Programs whose operators are written one a line, between them every
/// operator that runs: on a stream that filters and windows, on a sequence,
/// on a named pattern, on a join, on a merge, on a timer, after a
/// `.process()` and after a matcher.
const ONE_OPERATOR_A_LINE: [&str; 8] = [
    r#"connector Out = console()

stream S = A
    .watermark(out_of_order: 1s)
    .allowed_lateness(1s)
    .partition_by(k)
    .where(x > 0)
    .print(x)
    .log(message: "read")
    .window(1m)
    .aggregate(k: last(k), n: count(), s: sum(x))
    .having(n > 1)
    .where(s > 2)
    .select(k: k, n: n)
    .emit(k: k, n: n)
    .print("sent", n)
    .log(message: "sent")
    .alert(message: "{k}: {n}")
    .to(Out)
"#,
    r"stream S = A as a
    -> B where k == a.k as b
    -> all C where k == a.k as c
    .within(10m)
    .not(D where k == a.k)
    .partition_by(k)
    .stnm()
    .longest()
    .where(b.x > a.x)
    .emit(k: a.k, n: count(c))
",
    r"pattern P = A as a -> B where k == a.k as b within 10m

stream S = P
    .where(b.x > 1)
    .emit(k: a.k)
",
    r"stream J = join(A, B)
    .on(A.k == B.k)
    .window(1m)
    .where(A.x > 0)
    .select(k: A.k, x: B.x)
    .emit(k: k, x: x)
",
    r"stream M = merge(stream M1 = A, stream M2 = B)
    .where(x > 0)
    .emit(k: k)
",
    r#"stream T = timer(5s)
    .emit(kind: "beat")
"#,
    r"fn tag(k: str, x: int):
    emit Tagged(k: k, x: x)

stream S = A
    .process(tag(k, x))
    .where(x > 0)
    .emit(k: k)
",
    r"stream S = A
    .window(5)
    .pattern(burst: events => len(events) > 2)
    .emit(k: k)
",
];

/// `.forecast()` is refused at its line (E090), after each operator and
/// before each, and that is all that is said of it: the rest of the program
/// is checked as if it were not there.
#[test]
fn e090_forecast_is_refused_alone_wherever_it_stands() {
    // Each diagnostic: its line, its code and what it says.
    let said = |vpl: &str| -> Vec<(usize, Option<&'static str>, String)> {
        let program = parse(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        validate(vpl, &program)
            .diagnostics
            .iter()
            .map(|d| {
                let (line, _) = diagnostic_position(vpl, d.span.start);
                (line, d.code, d.message.clone())
            })
            .collect()
    };
    let types = ["A", "B", "C", "D"]
        .map(|name| format!("event {name}:\n    k: str\n    x: int\n\n"))
        .concat();
    let mut places = 0;
    let mut failures = Vec::new();
    for body in ONE_OPERATOR_A_LINE {
        let vpl = format!("{types}{body}");
        let without = said(&vpl);
        assert!(
            without.iter().all(|(_, code, _)| *code == Some("W003")),
            "{without:?}\n{vpl}"
        );
        let lines: Vec<&str> = vpl.lines().collect();
        let stream = lines
            .iter()
            .rposition(|line| line.starts_with("stream "))
            .unwrap();
        for after in stream + 1..=lines.len() {
            let mut with = lines.clone();
            with.insert(after, "    .forecast(confidence: 0.7, horizon: 2m)");
            let with = with.join("\n");
            let at = after + 1;
            let (forecast, rest): (Vec<_>, Vec<_>) =
                said(&with).into_iter().partition(|(line, ..)| *line == at);
            let moved: Vec<_> = without
                .iter()
                .cloned()
                .map(|(line, code, message)| (line + usize::from(line >= at), code, message))
                .collect();
            let refused = matches!(
                forecast.as_slice(),
                [(_, Some("E090"), message)] if message.starts_with(".forecast() is not available")
            );
            if !refused || rest != moved {
                failures.push(format!("{forecast:?}, {rest:?} for {moved:?}\n{with}"));
            }
            places += 1;
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n---\n"));
    assert_eq!(places, 49);
}

/// A name that nothing declares is not called unknown (W035) after a
/// `.forecast()`, which would have given it; it is before one.
#[test]
fn what_follows_a_forecast_may_read_its_fields() {
    let read = |before: &str, after: &str| {
        validate_vpl(&format!(
            "event A:\n    x: int\n\nstream S = A\n{before}    .forecast(confidence: 0.7)\n{after}    \
             .emit(x: x)\n"
        ))
    };
    let filter = "    .where(forecast_probability > 0.8)\n";
    let diags = read("", filter);
    assert_eq!(diags.len(), 1, "{diags:?}");
    assert!(has_error(&diags, "E090"), "{diags:?}");
    let diags = read(filter, "");
    assert!(has_warning(&diags, "W035"), "{diags:?}");
}

/// Below a `merge()`, a name is called unknown (W035) where none of its events
/// has it, those that another `merge()` gives included; not where an operator
/// added fields to one of them, a match or not.
#[test]
fn what_an_operator_adds_is_not_called_unknown_below_a_merge() {
    let types = "event A:\n    k: str\nevent B:\n    k: str\nevent C:\n    k: str\n\
                 connector H = http (\n    url: \"http://127.0.0.1:9/\"\n)\n";
    let join = "join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n";
    for stream in [
        "stream N = A\n".to_string(),
        format!("stream N = {join}"),
        format!("stream J = {join}stream N = merge(J, B)\n"),
        "stream M = A as a -> B as b\n    .within(1m)\nstream N = merge(M, B)\n".to_string(),
        "stream F = A\n    .select(k: k)\nstream N = merge(F, B)\n".to_string(),
    ] {
        let read = |added: &str| {
            validate_vpl(&format!(
                "{types}{stream}{added}stream S = merge(N, C)\n    .where(tier == \"gold\")\n    \
                 .emit(k: k)\n"
            ))
        };
        let diags = read("    .enrich(H, key: k, fields: [tier])\n");
        assert!(!has_code(&diags, "W035"), "{stream}{diags:?}");
        let diags = read("");
        assert!(has_warning(&diags, "W035"), "{stream}{diags:?}");
    }
}

#[test]
fn e091_concurrent_unknown_param() {
    let diags = validate_vpl("event A:\n    x: int\n\nstream S = A\n    .concurrent(bogus: 4)");
    assert!(
        has_error(&diags, "E091"),
        "Expected E091 for unknown concurrent param: {diags:?}"
    );
}

#[test]
fn e090_concurrent_not_implemented() {
    // The engine refuses `.concurrent()`, so `varpulis check` refuses it too:
    // a program that passes check and then fails to load is worse than either.
    let diags = validate_vpl(
        "event A:\n    x: int\n\nstream S = A\n    .concurrent(workers: 4)\n    .where(x > 0)",
    );
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for concurrent: {diags:?}"
    );
    // The parameter checks still apply, so a valid `workers:` is not *also*
    // reported as a bad parameter.
    assert!(
        !has_error(&diags, "E091"),
        "Expected no E091 for a well-formed concurrent parameter: {diags:?}"
    );
}

/// `varpulis check` and the engine both refuse `.filter()`: the operator is
/// `.where()`.
#[test]
fn e090_filter_is_not_a_stream_operation() {
    let diags = validate_vpl("event A:\n    x: int\n\nstream S = A\n    .filter(x > 0)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for .filter(): {diags:?}"
    );
}

#[test]
fn e092_partition_by_computed_expression() {
    // A computed partition key is refused: the key is a field name.
    let diags = validate_vpl(
        "event A:\n    a: str\n    b: str\n\nstream S = A\n    .partition_by(a + b)\n    \
         .window(2)\n    .aggregate(n: count())",
    );
    assert!(
        has_error(&diags, "E092"),
        "Expected E092 for a computed partition key: {diags:?}"
    );
}

#[test]
fn e092_not_raised_for_a_plain_or_alias_qualified_field() {
    let plain = validate_vpl(
        "event A:\n    a: str\n\nstream S = A\n    .partition_by(a)\n    .window(2)\n    \
         .aggregate(n: count())",
    );
    assert!(
        !has_error(&plain, "E092"),
        "a bare field is the canonical form: {plain:?}"
    );

    let qualified = validate_vpl(
        "event Login:\n    user_id: str\n\nevent Transfer:\n    user_id: str\n\n\
         stream S = Login as login\n    -> Transfer as xfer\n    .within(5m)\n    \
         .partition_by(login.user_id)\n    .emit(u: login.user_id)",
    );
    assert!(
        !has_error(&qualified, "E092"),
        "alias-qualified fields are published in our own docs: {qualified:?}"
    );
}

#[test]
fn w003_unbounded_kleene_reports_its_cap() {
    // What reads the list of a closure is a floor past MAX_KLEENE_EVENTS, in a
    // stream's own sequence and in a named pattern.
    for sequence in [
        "stream S = A as a\n    -> all B as bs\n    -> C as c\n    .within(5m)",
        "pattern P = A as a -> all B as bs -> C as c\n    within 5m\n\nstream S = P",
    ] {
        let diags = validate_vpl(&format!(
            "event A:\n    x: int\n\nevent B:\n    x: int\n\nevent C:\n    x: int\n\n\
             {sequence}\n    .emit(n: count(bs))"
        ));
        assert!(
            has_warning(&diags, "W003"),
            "Expected W003 naming the Kleene cap: {diags:?}\n{sequence}"
        );
        assert!(
            diags
                .iter()
                .any(|(_, c, m)| *c == Some("W003") && m.contains("20")),
            "W003 must name the actual cap: {diags:?}\n{sequence}"
        );
    }
    // Its hint names what stops at the list, and what counts the whole closure.
    let vpl =
        "stream S = A as a -> all B as b -> C as c\n    .within(5m)\n    .emit(n: count(b))\n";
    let found = validate(vpl, &parse(vpl).unwrap()).diagnostics;
    let of_the_list = found.iter().find(|d| d.code == Some("W003"));
    let hint = of_the_list.and_then(|d| d.hint.as_deref()).unwrap();
    for part in [
        "`b.x` reads the last event",
        "`count(b)`, `collect(b.x)` and the aggregates over it stop",
        "under .longest(), `match_count` counts every event of the match",
        "`_kleene_truncated`",
    ] {
        assert!(hint.contains(part), "{part}: {hint}");
    }
}

#[test]
fn w003_not_raised_for_a_single_step() {
    let diags = validate_vpl(
        "event A:\n    x: int\n\nevent B:\n    x: int\n\nstream S = A as a\n    -> B as b\n    \
         .within(5m)\n    .emit(x: b.x)",
    );
    assert!(
        !has_warning(&diags, "W003"),
        "a non-Kleene step accumulates nothing: {diags:?}"
    );
}

#[test]
fn e090_on_error_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .on_error(x => x)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for on_error: {diags:?}"
    );
}

// =============================================================================
// E093: Aggregate without window
// =============================================================================

#[test]
fn e093_aggregate_without_window() {
    let diags = validate_vpl(
        r"
        stream S = A
            .aggregate(c: count())
    ",
    );
    assert!(has_error(&diags, "E093"), "Expected E093: {diags:?}");
}

/// An `.aggregate()` before its stream's window: the hint says where it goes.
#[test]
fn e093_says_to_write_the_aggregate_after_the_window() {
    let vpl = "stream S = A\n    .aggregate(c: count())\n    .window(5m)\n";
    let program = parse(vpl).expect("parses");
    let hints: Vec<_> = validate(vpl, &program)
        .diagnostics
        .into_iter()
        .filter(|d| d.code == Some("E093"))
        .map(|d| d.hint)
        .collect();
    assert_eq!(hints, [Some("write it after the window".to_string())]);
}

#[test]
fn an_aggregate_after_a_window_loads() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(c: count())
    ",
    );
    assert!(!has_code(&diags, "E093"), "Should have no E093: {diags:?}");
}

// =============================================================================
// W002: Partition after window
// =============================================================================

#[test]
fn w002_partition_after_window() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .partition_by(region)
    ",
    );
    assert!(has_warning(&diags, "W002"), "Expected W002: {diags:?}");
}

#[test]
fn w002_partition_before_window_ok() {
    let diags = validate_vpl(
        r"
        stream S = A
            .partition_by(region)
            .window(5)
            .aggregate(c: count())
    ",
    );
    assert!(!has_code(&diags, "W002"), "Should have no W002: {diags:?}");
}

// =============================================================================
// E033: Undefined event type or stream reference (was W030)
// =============================================================================

#[test]
fn e033_undeclared_event_type() {
    // Declaring one event type closes the program: other names are checked.
    let diags = validate_vpl(
        "event Declared:\n    x: int\n\nstream S = UndeclaredEvent\n    .where(x > 0)",
    );
    assert!(has_error(&diags, "E033"), "Expected E033: {diags:?}");
}

#[test]
fn e033_a_program_that_declares_no_event_type_is_open() {
    // The engine takes any name it does not know as an event type, and a
    // program with no declarations (a converted Sigma rule, a rule over
    // whatever a bus carries) has nothing to check the name against.
    let diags = validate_vpl(
        "stream S = SysmonProcessCreate\n    .where(Image == 'x')\n    .emit(i: Image)",
    );
    assert!(!has_code(&diags, "E033"), "{diags:?}");
    let diags = validate_vpl(
        "stream S = A as a\n    -> B where k == a.k as b\n    .within(1m)\n    .emit(k: a.k)",
    );
    assert!(!has_code(&diags, "E033"), "{diags:?}");
}

#[test]
fn e033_declared_event_no_error() {
    let diags = validate_vpl(
        "event SensorReading: value: float\nstream S = SensorReading\n    .where(value > 0.0)",
    );
    assert!(!has_code(&diags, "E033"), "Should have no E033: {diags:?}");
}

#[test]
fn e033_reference_to_declared_stream_no_error() {
    let diags =
        validate_vpl("event A: x: int\nstream Base = A\nstream Filtered = Base\n    .where(x > 0)");
    // Base is declared, so Filtered referencing Base should not produce E033 for 'Base'
    let e033_for_base = diags
        .iter()
        .any(|(sev, c, msg)| *sev == Severity::Error && *c == Some("E033") && msg.contains("Base"));
    assert!(
        !e033_for_base,
        "Should not error for declared stream Base: {diags:?}"
    );
}

// =============================================================================
// E034: Emit as undeclared type (was W031)
// =============================================================================

#[test]
fn e034_emit_as_undeclared_type() {
    let diags = validate_vpl(
        r"
        event A: x: int
        stream S = A
            .emit as UnknownType (x: 1)
    ",
    );
    assert!(has_error(&diags, "E034"), "Expected E034: {diags:?}");
}

#[test]
fn e034_emit_as_declared_event_no_error() {
    let diags = validate_vpl(
        "event A: x: int\nevent Alert: msg: str\nstream S = A\n    .emit as Alert (msg: \"hi\")",
    );
    assert!(!has_code(&diags, "E034"), "Should have no E034: {diags:?}");
}

// =============================================================================
// W060: `not` of a value that is neither true nor false
// =============================================================================

#[test]
fn w060_not_of_a_length() {
    let diags = validate_vpl("stream S = A\n    .where(not len(xs))");
    assert!(has_warning(&diags, "W060"), "Expected W060: {diags:?}");
    assert!(!has_code(&diags, "E060"), "Should have no E060: {diags:?}");
}

#[test]
fn e060_arithmetic_in_where() {
    for condition in ["x + 1", "x * 2", "x - 1", "-x"] {
        let diags = validate_vpl(&format!("stream S = A\n    .where({condition})"));
        assert!(has_error(&diags, "E060"), "Expected E060: {diags:?}");
    }
}

// =============================================================================
// Combined / edge-case tests
// =============================================================================

#[test]
fn multiple_errors_in_single_stream() {
    // Stream with both unknown aggregate and duplicate window
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .window(10)
            .aggregate(x: bogus(val))
    ",
    );
    assert!(has_error(&diags, "E012"), "Expected E012: {diags:?}");
    assert!(has_error(&diags, "E070"), "Expected E070: {diags:?}");
}

#[test]
fn sequence_with_within_valid() {
    let diags = validate_vpl(
        "event Start: id: int\nevent End: id: int\nstream S = Start as s\n    -> End as e\n    .within(30s)",
    );
    assert!(has_no_errors(&diags), "Should have no errors: {diags:?}");
}

#[test]
fn complex_valid_program() {
    let diags = validate_vpl(
        r#"
        event SensorReading: sensor_id: str value: float
        connector MqttIn = mqtt(topic: "sensors/#")
        context ingest (cores: [0, 1])
        stream Filtered = SensorReading.from(MqttIn, topic: "sensors/temp")
            .context(ingest)
            .where(value > 0.0)
            .partition_by(sensor_id)
            .window(60s)
            .aggregate(avg_val: avg(value), cnt: count())
            .having(cnt > 5)
            .emit(sensor: sensor_id, average: avg_val)
    "#,
    );
    assert!(
        has_no_errors(&diags),
        "Valid complex program should have no errors: {diags:?}"
    );
}

#[test]
fn valid_empty_program() {
    let diags = validate_vpl("");
    assert!(has_no_errors(&diags), "Empty program: {diags:?}");
}

#[test]
fn e040_const_cannot_be_reassigned() {
    let diags = validate_vpl("const MAX = 50\nMAX := 100");
    assert!(has_error(&diags, "E040"), "Expected E040: {diags:?}");
}

#[test]
fn valid_count_distinct_aggregate() {
    let diags = validate_vpl(
        r"
        stream S = A
            .window(5)
            .aggregate(cd: count_distinct(user_id))
    ",
    );
    assert!(
        !has_code(&diags, "E070"),
        "count_distinct should be recognized: {diags:?}"
    );
}

#[test]
fn e050_nested_unknown_function() {
    // Unknown function nested in an expression
    let diags = validate_vpl("let x = abs(fake_func(1))");
    assert!(
        has_error(&diags, "E050"),
        "Expected E050 for nested call: {diags:?}"
    );
}

#[test]
fn pattern_with_undeclared_event_refs() {
    let diags =
        validate_vpl("event Declared:\n    x: int\n\npattern P = UndeclaredA -> UndeclaredB");
    // E033 should be emitted for undeclared event types in patterns
    assert!(
        has_error(&diags, "E033"),
        "Expected E033 for pattern refs: {diags:?}"
    );
}

#[test]
fn pattern_with_declared_event_refs_no_error() {
    let diags = validate_vpl(
        "event Login: user: str\nevent Purchase: user: str\npattern P = Login -> Purchase",
    );
    let e033_for_login = diags.iter().any(|(sev, c, msg)| {
        *sev == Severity::Error && *c == Some("E033") && msg.contains("Login")
    });
    let e033_for_purchase = diags.iter().any(|(sev, c, msg)| {
        *sev == Severity::Error && *c == Some("E033") && msg.contains("Purchase")
    });
    assert!(
        !e033_for_login && !e033_for_purchase,
        "Declared events should not produce E033: {diags:?}"
    );
}

#[test]
fn validation_result_format_includes_codes() {
    let code = "event Dup: x: int\nevent Dup: y: float";
    let program = parse(code).expect("Parse failed");
    let result = validate(code, &program);
    let formatted = result.format(code);
    assert!(
        formatted.contains("E001"),
        "Formatted output should contain E001: {formatted}"
    );
    assert!(
        formatted.contains("duplicate"),
        "Formatted output should contain 'duplicate': {formatted}"
    );
}

#[test]
fn each_diagnostic_is_written_at_its_place_whatever_comes_before_it() {
    let source = "\u{feff}\u{e9} = 1\n\nb\u{1d11e} = 2\r\nc";
    let ends = source.char_indices().map(|(at, _)| at);
    let places: Vec<usize> = ends.chain([source.len()]).collect();
    let warning = |at: usize| Diagnostic {
        severity: Severity::Warning,
        span: Span { start: at, end: at },
        message: String::new(),
        code: None,
        hint: None,
        related: Vec::new(),
    };
    for first in &places {
        for second in &places {
            let diagnostics = vec![warning(*first), warning(*second)];
            let written = [first, second].map(|at| {
                let (line, column) = diagnostic_position(source, *at);
                format!("{line}:{column}: warning\n")
            });
            let result = ValidationResult { diagnostics };
            assert_eq!(result.format(source), written.concat());
        }
    }
    assert_eq!(diagnostic_position(source, source.len()), (4, 2));
}

#[test]
fn validation_result_has_errors_method() {
    let code = "event X: a: int\nevent X: b: int";
    let program = parse(code).expect("Parse failed");
    let result = validate(code, &program);
    assert!(
        result.has_errors(),
        "Program with E001 should have_errors()"
    );
}

#[test]
fn validation_result_no_errors_for_valid() {
    let code = "event X: a: int";
    let program = parse(code).expect("Parse failed");
    let result = validate(code, &program);
    assert!(
        !result.has_errors(),
        "Valid program should not have_errors()"
    );
}

#[test]
fn three_duplicate_events_produce_two_e001() {
    let diags = validate_vpl("event E: x: int\nevent E: y: float\nevent E: z: str");
    assert_eq!(
        error_count(&diags, "E001"),
        2,
        "Three duplicate events should produce exactly two E001 errors: {diags:?}"
    );
}

// =============================================================================
// E090: fork, any, to(expr) — previously untested
// =============================================================================

#[test]
fn e090_fork_not_implemented() {
    let diags =
        validate_vpl("stream S = A\n    .fork(branch1: .where(x > 0), branch2: .where(x < 0))");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for fork: {diags:?}"
    );
}

#[test]
fn e090_any_not_implemented() {
    let diags = validate_vpl("stream S = A\n    .any(3)");
    assert!(
        has_error(&diags, "E090"),
        "Expected E090 for any: {diags:?}"
    );
}

// =============================================================================
// Stream operations that should NOT produce errors
// =============================================================================

#[test]
fn no_error_for_select() {
    let diags = validate_vpl("stream S = A\n    .select(x, y)");
    assert!(
        !has_error(&diags, "E090"),
        "select should not produce E090: {diags:?}"
    );
}

#[test]
fn no_error_for_print() {
    let diags = validate_vpl("stream S = A\n    .print()");
    assert!(
        !has_error(&diags, "E090"),
        "print should not produce E090: {diags:?}"
    );
}

#[test]
fn no_error_for_emit() {
    let diags = validate_vpl("event A: x: int\nstream S = A\n    .emit()");
    assert!(
        has_no_errors(&diags),
        "emit should not produce errors: {diags:?}"
    );
}

#[test]
fn no_error_for_where() {
    let diags = validate_vpl("stream S = A\n    .where(x > 0)");
    assert!(
        !has_error(&diags, "E090"),
        "where should not produce E090: {diags:?}"
    );
}

// =============================================================================
// E010: multiple having without aggregate
// =============================================================================

#[test]
fn e010_multiple_having_without_aggregate() {
    let diags = validate_vpl("stream S = A\n    .having(x > 1)\n    .having(y > 2)");
    assert!(
        error_count(&diags, "E010") >= 1,
        "Expected at least one E010 for having without aggregate: {diags:?}"
    );
}

// =============================================================================
// Scope: SymbolTable helper methods
// =============================================================================

#[test]
fn scope_all_names_collects_all_declaration_types() {
    let code = r#"
event MyEvent:
    x: int

connector MyConn = mqtt(host: "localhost")

stream MyStream = MyEvent
    .emit()

fn myFunc(a: int) -> int:
    return a
"#;
    let program = parse(code).expect("Parse failed");
    let result = validate(code, &program);
    // If valid, symbols were collected correctly
    assert!(
        !result.has_errors(),
        "Should have no errors: {:?}",
        result.diagnostics
    );
}

// =============================================================================
// E033: Undeclared event/stream reference (was W030)
// =============================================================================

#[test]
fn e033_undeclared_source_produces_error() {
    let diags =
        validate_vpl("event Declared:\n    x: int\n\nstream S = UndeclaredEvent\n    .emit()");
    assert!(
        has_error(&diags, "E033"),
        "Expected E033 for undeclared source: {diags:?}"
    );
}

#[test]
fn e033_no_error_when_event_declared() {
    let diags = validate_vpl("event Used:\n    x: int\nstream S = Used\n    .emit()");
    assert!(
        !has_code(&diags, "E033"),
        "Declared event should not produce E033: {diags:?}"
    );
}

// =============================================================================
// E050: Undefined function calls
// =============================================================================

#[test]
fn e050_undefined_function_in_var_decl() {
    let diags = validate_vpl("var x = nonexistent_func(42)");
    assert!(
        has_error(&diags, "E050"),
        "Expected E050 for undefined function: {diags:?}"
    );
}

// =============================================================================
// E011: Duplicate aggregate
// =============================================================================

#[test]
fn e011_duplicate_aggregate_on_same_stream() {
    let diags = validate_vpl(
        "stream S = A\n    .window(5)\n    .aggregate(c: count())\n    .aggregate(s: sum(x))",
    );
    assert!(
        has_error(&diags, "E011"),
        "Expected E011 for duplicate aggregate: {diags:?}"
    );
}

// =============================================================================
// E012: Duplicate window
// =============================================================================

#[test]
fn e012_duplicate_window_on_same_stream() {
    let diags = validate_vpl("stream S = A\n    .window(5)\n    .window(10)");
    assert!(
        has_error(&diags, "E012"),
        "Expected E012 for duplicate window: {diags:?}"
    );
}

// =============================================================================
// E060/E061: Aggregate function checks
// =============================================================================

#[test]
fn e071_aggregate_without_field_for_sum() {
    let diags = validate_vpl("stream S = A\n    .window(5)\n    .aggregate(s: sum())");
    assert!(
        has_error(&diags, "E071"),
        "Expected E071 for sum() without field: {diags:?}"
    );
}

#[test]
fn e070_aggregate_unknown_function() {
    let diags = validate_vpl("stream S = A\n    .window(5)\n    .aggregate(m: bogus_agg(x))");
    assert!(
        has_error(&diags, "E070"),
        "Expected E070 for unknown aggregate function: {diags:?}"
    );
}

// =============================================================================
// Connector parameter validation
// =============================================================================

#[test]
fn valid_mqtt_connector_with_required_params() {
    let diags = validate_vpl("connector mqtt_in = mqtt(topic: \"sensors/#\", qos: 1)");
    assert!(
        !has_code(&diags, "W080"),
        "Valid MQTT should not produce W080: {diags:?}"
    );
}

// =============================================================================
// E061: A parameter that holds nothing the load can read
// =============================================================================

/// The constants the parameters of these programs name. Those from `JOINED` on
/// have a value a parameter holds.
const CONSTANTS: &str = "\
const NOPE = null
const AT = @2026-12-01T09:00:00Z
const HOLES = [1, null]
const PORTS = 1..1024
const HOURS = {\"day\": 8..18, \"all\": [8..18, 0], \"from\": @2026-12-01T09:00:00Z}
const SITE = upper(\"eu\")
var last = \"eu\"
const JOINED = \"in.\" + \"eu\"
const N = 3
const WAIT = 5s
const PAIR = [\"a\", 1]
const BOTH = {\"a\": 1}
const SITES = {\"eu\": \"par\", \"in\": {\"us\": \"nyc\"}, \"no\": null, \"n\": 4}
let REGION = \"eu\"

";

/// Programs whose `param` is `value`: in a `connector` whose type has a list
/// of parameters and in one whose type has none, in a `.from()` and in the
/// `.to()`s of both.
fn with_parameter(param: &str, value: &str) -> [String; 5] {
    let bus = "connector Bus = nats(url: \"nats://h\")\n";
    let file = "connector File = file(path: \"f\")\n";
    [
        format!("connector Own = nats(url: \"nats://h\", {param}: {value})\n"),
        format!("connector Own = file(path: \"f\", {param}: {value})\n"),
        format!("{bus}stream S = T.from(Bus, {param}: {value})\n    .emit(n: n)\n"),
        format!(
            "{bus}stream S = T\n    .emit(n: n, region: region)\n    .to(Bus, {param}: {value})\n"
        ),
        format!("{file}stream S = T\n    .to(File, {param}: {value})\n    .emit(n: n)\n"),
    ]
    .map(|program| format!("{CONSTANTS}{program}"))
}

/// A parameter, its value, and what the load says of it.
const REFUSED: &str = r#"
topic | null | `topic: null`: null is not a topic
topic | 5s | `topic: 5s`: a duration is not a topic
topic | WAIT | `topic: WAIT`: a duration is not a topic
topic | ["a"] | `topic: ["a"]`: a list is not a topic
topic | PAIR | `topic: PAIR`: a list is not a topic
topic | BOTH | `topic: BOTH`: a map is not a topic
topic | "x-" + N | `topic: "x-" + N`: `+` joins strings, and `N` is not one
topic | "x-" + null | `topic: "x-" + null`: `+` joins strings, and `null` is not one
topic | "x-" + PAIR | `topic: "x-" + PAIR`: `+` joins strings, and `PAIR` is not one
topic | NOPE | `topic: NOPE`: the constant `NOPE` is not a literal a parameter can hold
topic | AT | `topic: AT`: the constant `AT` is not a literal a parameter can hold
topic | HOLES | `topic: HOLES`: the constant `HOLES` is not a literal a parameter can hold
topic | @2026-12-01T09:00:00Z | `topic: @2026-12-01T09:00:00Z`: a timestamp is not a topic
topic | {"a": null} | `topic: {"a": null}`: a map is not a topic
topic | {"a": region} | `topic: {"a": region}`: a map is not a topic
topic | {"a": "x-" + region} | `topic: {"a": "x-" + region}`: a map is not a topic
topic | [{"a": REGION, "b": [region]}] | `topic: [{"a": REGION, "b": [region]}]`: a list is not a topic
topic | ["a", upper(region)] | `topic: ["a", upper(region)]`: a list is not a topic
topic | upper(region) | `topic: upper(region)`: a topic reads names, and does not compute `upper(region)`
topic | "x-" + upper(region) | `topic: "x-" + upper(region)`: a topic reads names, and does not compute `upper(region)`
topic | region + ("-" + n * 2) | `topic: region + ("-" + n * 2)`: a topic reads names, and does not compute `n * 2`
topic | meta["site"] | `topic: meta["site"]`: a topic reads names, and does not compute `meta["site"]`
topic | "x-" + 5 | `topic: "x-" + 5`: `+` joins strings, and `5` is not one
topic | "x-" + true | `topic: "x-" + true`: `+` joins strings, and `true` is not one
topic | false + region | `topic: false + region`: `+` joins strings, and `false` is not one
topic | SITES | `topic: SITES`: the constant `SITES` is not a literal a parameter can hold
topic | SITES.in | topic: SITES.`in`: a map is not a topic
topic | SITES.xx | `topic: SITES.xx`: the constant `SITES` has no value under `xx`
topic | SITES.no | `topic: SITES.no`: the constant `SITES` has no value under `no`
topic | SITES.eu.x | `topic: SITES.eu.x`: the constant `SITES` has no value under `eu.x`
topic | REGION.x | `topic: REGION.x`: the constant `REGION` has no value under `x`
topic | "x-" + SITES.n | `topic: "x-" + SITES.n`: `+` joins strings, and `SITES.n` is not one
topic | "x-" + SITES.xx + region | `topic: "x-" + SITES.xx + region`: the constant `SITES` has no value under `xx`
topic | [SITES.eu, SITES.xx] | `topic: [SITES.eu, SITES.xx]`: a list is not a topic
topic | upper(REGION) | `topic: upper(REGION)`: a topic reads names, and does not compute `upper(REGION)`
topic | SITES["xx"] | `topic: SITES["xx"]`: a topic reads names, and does not compute `SITES["xx"]`
topic | N + 2 + "-x" | `topic: N + 2 + "-x"`: `+` joins strings, and `N + 2` is not one
topic | PORTS | `topic: PORTS`: the constant `PORTS` is not a literal a parameter can hold
qos | T.region | `qos`: a parameter is worked out when the program loads: it calls no function and reads no event
qos | upper(SITE) | `qos`: a parameter is worked out when the program loads: it calls no function and reads no event
qos | 1 / 0 | `qos`: it has no value: an operation does not take what it is given, or a map or a list has no such entry
qos | 3 - N / (N - 3) | `qos`: it has no value: an operation does not take what it is given, or a map or a list has no such entry
qos | 5s + N | `qos`: it has no value: an operation does not take what it is given, or a map or a list has no such entry
qos | [SITES.eu * 2] | `qos`: it has no value: an operation does not take what it is given, or a map or a list has no such entry
qos | 1..4 | `qos`: a parameter cannot hold a range
qos | [N..4] | `qos`: a parameter cannot hold a range
qos | @2026-12-01T09:00:00Z | `qos`: a parameter cannot hold a timestamp
qos | {"a": [1, null]} | `qos`: a parameter cannot hold null
qos | {"a": AT} | `qos`: the constant `AT` is not a literal a parameter can hold
qos | ["a", T.n + 2] | `qos`: a parameter is worked out when the program loads: it calls no function and reads no event
qos | SITES["xx"] | `qos`: the constant `SITES` has no value under `xx`
qos | SITES.in["xx"] | `qos`: the constant `SITES` has no value under `in.xx`
qos | PAIR[9] | `qos`: the constant `PAIR` has no value under `9`
qos | HOURS["day"] | `qos`: the constant `HOURS` holds a range under `day`, which no parameter takes
qos | HOURS.all[0] | `qos`: the constant `HOURS` holds a range under `all.0`, which no parameter takes
qos | HOURS.from | `qos`: the constant `HOURS` holds a timestamp under `from`, which no parameter takes
qos | SITES.xx | `qos`: the constant `SITES` has no value under `xx`
qos | {"a": SITES.in.xx} | `qos`: the constant `SITES` has no value under `in.xx`
qos | null | `qos`: a parameter cannot hold null
qos | NOPE | `qos`: the constant `NOPE` is not a literal a parameter can hold
tags | ["a", null] | `tags`: a parameter cannot hold null
tags | ["a", AT] | `tags`: the constant `AT` is not a literal a parameter can hold
tags | [REGION, null] | `tags`: a parameter cannot hold null
tags | [SITES.eu, SITES.no] | `tags`: the constant `SITES` has no value under `no`
tags | [SITES.eu, upper(REGION)] | `tags`: a parameter is worked out when the program loads: it calls no function and reads no event
tags | PAIR + ["b"] | `tags`: a `+` adds two numbers or two durations, or makes one text of its sides, and takes no list
tags | [REGION, ["a"] + "b"] | `tags`: a `+` adds two numbers or two durations, or makes one text of its sides, and takes no list
base | "https://h/" + BOTH | `base`: a `+` adds two numbers or two durations, or makes one text of its sides, and takes no map
base | "https://h/" + SITES.xx | `base`: the constant `SITES` has no value under `xx`
host | last | `host`: `last` is a `var`, whose value can change
host | last.eu | `host`: `last` is a `var`, whose value can change
host | [fast, last] | `host`: `last` is a `var`, whose value can change
tags | ["a", last] | `tags`: `last` is a `var`, whose value can change
base | "https://h/" + last | `base`: `last` is a `var`, whose value can change
"#;

/// Whether `value` is a name that nothing declares, or holds one.
fn holds_a_free_name(value: &str) -> bool {
    let is_free = |word: &str| matches!(word, "region" | "fast");
    value.split(|c: char| !c.is_alphanumeric()).any(is_free)
}

/// A topic that is the topic of no event, a null, a constant that is no
/// literal and the path from one to no value are refused, whatever the
/// connector's type: once, at the parameter, with what is wrong. Of a parameter
/// that is no topic, the value is not said: it may be a credential.
#[test]
fn e061_a_parameter_that_holds_nothing_to_read_is_refused_where_it_is() {
    let mut wrong = Vec::new();
    for case in REFUSED.trim().lines() {
        let mut parts = case.splitn(3, " | ");
        let [param, value, why] = [(); 3].map(|()| parts.next().unwrap());
        for vpl in with_parameter(param, value) {
            let program = parse(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
            let errors: Vec<_> = validate(&vpl, &program)
                .diagnostics
                .into_iter()
                .filter(|d| d.severity == Severity::Error)
                .map(|d| (d.code, d.span.start, d.message))
                .collect();
            let at = vpl.rfind(&format!("{param}: ")).unwrap();
            if errors != [(Some("E061"), at, why.to_string())] {
                wrong.push(format!("{vpl}at {at}, {why}\nfound: {errors:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// A constant whose value is computed is refused where it is declared, once,
/// and the error says where the parameter reads it.
#[test]
fn e055_a_parameter_that_reads_a_computed_constant_is_refused_at_its_declaration() {
    for (param, value) in [
        ("topic", "SITE"),
        ("topic", "SITE.x"),
        ("topic", "\"x-\" + SITE"),
        ("topic", "\"x-\" + region + SITE.x"),
        ("base", "\"https://h/\" + SITE"),
        ("base", "SITE.x"),
        ("tags", "[\"a\", SITE]"),
        ("tags", "[fast, {\"a\": \"x\" + SITE}]"),
    ] {
        for vpl in with_parameter(param, value) {
            let program = parse(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
            let mut found = validate(&vpl, &program).diagnostics;
            found.retain(|d| d.severity == Severity::Error);
            let [error] = &found[..] else {
                panic!("{vpl}{found:?}");
            };
            assert_eq!(error.code, Some("E055"), "{vpl}{found:?}");
            let at = vpl.find("const SITE").unwrap();
            assert_eq!(error.span.start, at, "{vpl}{found:?}");
            let read = vpl.rfind(&format!("{param}: ")).unwrap();
            assert_eq!(error.related[0].span.start, read, "{vpl}{found:?}");
        }
    }
}

/// What a topic can be raises nothing: a string, a number or a boolean, a
/// field of the event, strings and fields joined, each written there or in a
/// constant. There is no event to read a field of but in a `.to()`: a name that
/// nothing declares is its own text elsewhere, and is warned about.
#[test]
fn a_topic_that_has_a_text_raises_nothing() {
    for value in [
        "\"a.b\"",
        "3",
        "-3",
        "2.5",
        "true",
        "N",
        "REGION",
        "JOINED",
        "region",
        "`region`",
        "(region)",
        "\"in.\" + REGION",
        "\"in.\" + JOINED + \".x\"",
        "\"in.\" + region + \".x\"",
        "\"in.\" + (`region` + \".x\")",
        "SITES.eu",
        "SITES.in.us",
        "SITES?.eu",
        "SITES[\"eu\"]",
        "{\"a\": \"b\"}.a",
        "SITES.n",
        "N * 2",
        "N + SITES.n",
        "\"in.\" + SITES.eu + region + SITES.in.us",
    ] {
        for (i, vpl) in with_parameter("topic", value).into_iter().enumerate() {
            let found = validate_vpl(&vpl);
            let expected = usize::from(i < 3 && holds_a_free_name(value));
            assert_eq!(found.len(), expected, "{vpl}{found:?}");
            assert_eq!(has_warning(&found, "W082"), expected == 1, "{vpl}{found:?}");
        }
    }
}

/// The path to a value of the event is a topic in a `.to()`, alone or joined.
/// In a `connector` and a `.from()`, which have no event, it is refused.
#[test]
fn a_path_is_a_topic_where_there_is_an_event() {
    for (value, path) in [
        ("T.region", "T.region"),
        ("meta.site.code", "meta.site.code"),
        ("\"in.\" + region + \".\" + T.site", "T.site"),
    ] {
        let [connector, untyped, from, after_an_emit, to] = with_parameter("topic", value);
        for vpl in [connector, untyped, from] {
            let found = validate_vpl(&vpl);
            let why =
                format!("`topic: {value}`: `{path}` is read on an event, and there is none here");
            let said: Vec<_> = found
                .iter()
                .map(|(_, code, m)| (*code, m.as_str()))
                .collect();
            assert_eq!(said, [(Some("E061"), why.as_str())], "{vpl}");
        }
        assert!(validate_vpl(&to).is_empty(), "{to}");
        // What an `.emit()` before it leaves is what it reads.
        let found = validate_vpl(&after_an_emit);
        assert!(has_error(&found, "E055"), "{after_an_emit}{found:?}");
    }
}

/// One mistake is said once: where an operator gives a name to what is refused
/// there, a topic that reads the name adds nothing.
#[test]
fn a_topic_adds_nothing_to_what_is_refused_above_it() {
    for (value, code) in [
        ("nofn(id)", "E050"),
        ("upper(id, 2, 3)", "E051"),
        ("-\"a\"", "E062"),
        ("1 + \"a\"", "E062"),
        ("id * \"x\"", "E062"),
        ("nofn(id) + \"a\"", "E050"),
    ] {
        for topic in ["w", "\"t-\" + w", "w + \"-t\"", "id + w"] {
            let vpl = format!(
                "connector Bus = nats(url: \"nats://h\")\n\n\
                 stream S = Order\n    .select(id: id, w: {value})\n    .to(Bus, topic: {topic})\n"
            );
            let found = validate_vpl(&vpl);
            let codes: Vec<_> = found.iter().map(|(_, code, _)| *code).collect();
            assert_eq!(codes, [Some(code)], "{vpl}{found:?}");
        }
    }
}

/// Any other parameter may hold a duration, a list or a map, and a name that
/// is no constant is its own text, which a warning says: none is refused.
#[test]
fn a_parameter_that_holds_a_value_is_not_refused() {
    for value in [
        "fast",
        "3",
        "N",
        "5s",
        "WAIT",
        "[\"a\", 1]",
        "PAIR",
        "BOTH",
        "\"x\" + REGION",
        "\"x\" + true",
        "-3",
        "(3)",
        "SITES.n",
        "SITES.in",
        "{\"a\": [1, 5s]}",
        "[SITES.eu, REGION, fast]",
        "\"x\" + SITES.eu",
        "(\"x\" + REGION)",
        "[\"x\" + SITES.eu + (\"/\" + REGION)]",
        "{\"a\": SITES.in.us, \"b\": fast}",
        "{\"a\": REGION, \"b\": [fast, \"x\" + REGION]}",
        "-N",
        "1 + 2",
        "N + SITES.n",
        "2 * WAIT + 1m",
        "[\"a\", 1 + 2]",
        "SITES[\"eu\"]",
        "PAIR[1]",
        "\"https://h/\" + SITES.n",
        "if N > 2 then REGION else \"us\"",
        "SITES.no ?? 3",
    ] {
        for vpl in with_parameter("qos", value) {
            let found = validate_vpl(&vpl);
            assert!(has_no_errors(&found), "{vpl}{found:?}");
            let said = has_warning(&found, "W082");
            assert_eq!(said, holds_a_free_name(value), "{vpl}{found:?}");
        }
    }
}

/// The warning on a name that is its own text is at the parameter. It gives the
/// text of a topic between quotes, and says no other name, which may be a
/// credential, but for the constant it is near to.
#[test]
fn w082_a_name_that_is_its_own_text_is_said_with_what_to_write() {
    let topic = |text: &str| {
        let why = format!("nothing declares `{text}`, and the topic is the text `{text}`");
        let hint = format!("write it between quotes, `\"{text}\"`");
        (format!("`topic: {text}`: {why}"), hint)
    };
    let other = |name: &str| {
        let why = "it holds a name that nothing declares, which is its own text";
        let hint = "write the name between quotes".to_string();
        (format!("`{name}`: {why}"), hint)
    };
    let near = "; did you mean 'REGION'?";
    // The topic of a `.to()` is read on the event.
    for (param, value, programs, (message, hint), near) in [
        ("host", "localhost", 5, other("host"), ""),
        ("host", "REGIO", 5, other("host"), near),
        ("tags", "[\"a\", low]", 5, other("tags"), ""),
        ("topic", "localhost", 3, topic("localhost"), ""),
        ("topic", "REGIO", 3, topic("REGIO"), near),
    ] {
        for vpl in &with_parameter(param, value)[..programs] {
            let program = parse(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
            let found = validate(vpl, &program).diagnostics;
            let own: Vec<_> = found.iter().filter(|d| d.code == Some("W082")).collect();
            let [own] = own[..] else {
                panic!("{vpl}{found:?}");
            };
            let at = vpl.rfind(&format!("{param}: ")).unwrap();
            assert_eq!(own.span.start, at, "{vpl}");
            assert_eq!(own.message, message, "{vpl}");
            assert_eq!(own.hint, Some(format!("{hint}{near}")), "{vpl}");
        }
    }
}

// =============================================================================
// Complex expression validation
// =============================================================================

#[test]
fn valid_nested_expressions_in_where() {
    let diags = validate_vpl("stream S = A\n    .where(x > 0 and y < 100 or z == \"active\")");
    // No E090 or other errors for valid where clause
    assert!(
        !has_error(&diags, "E090"),
        "Valid where should not produce E090: {diags:?}"
    );
}

// =============================================================================
// E052: a regex_match pattern the engine cannot compile
// =============================================================================

#[test]
fn e052_a_pattern_with_look_around_is_reported_where_it_is_written() {
    // PCRE look-ahead, as in many Sigma rules: Rust's regex refuses it, and at
    // run time the call would answer nothing, so the rule would never fire.
    for src in [
        "stream R = T\n    .where(regex_match(CommandLine, '(?i)powershell(?!.*-nop)'))\n    .emit(c: CommandLine)\n",
        "stream R = T\n    .where(CommandLine.regex_match('(a)\\1'))\n    .emit(c: CommandLine)\n",
        "stream R = Start as s\n    -> T where regex_match(CommandLine, '(?<=x)y') as t\n    .within(1m)\n    .emit(c: t.CommandLine)\n",
        "stream R = T\n    .where(Image == 'x')\n    .emit(hit: regex_match(CommandLine, '[unclosed'))\n",
    ] {
        let d = validate_vpl(src);
        assert!(has_error(&d, "E052"), "no E052 for:\n{src}\n{d:?}");
    }
}

#[test]
fn e052_a_pattern_the_engine_compiles_is_not_reported() {
    let src = "stream R = T\n    .where(regex_match(Image, '(?i)^.*\\\\svc[a-z]+\\.exe$') and not regex_match(CommandLine, '-nop'))\n    .emit(i: Image)\n";
    let d = validate_vpl(src);
    assert!(!has_code(&d, "E052"), "{d:?}");
}

/// The places of the E052 of a program, `line:column`, and their messages.
fn bad_patterns(src: &str) -> Vec<(String, String)> {
    let program = parse(src).unwrap_or_else(|e| panic!("{src}\n{e}"));
    let found = validate(src, &program).diagnostics.into_iter();
    found
        .filter(|d| d.code == Some("E052"))
        .map(|d| {
            let (line, column) = diagnostic_position(src, d.span.start);
            (format!("{line}:{column}"), d.message)
        })
        .collect()
}

#[test]
fn e052_a_pattern_is_compiled_wherever_it_is_written() {
    // `BAD` is a call whose pattern does not compile, `5:1` its place.
    let function =
        |body: &str| format!("fn f(s: str) -> any:\n{body}\nstream S = T\n    .emit(v: f(s))\n");
    for (src, place) in [
        ("let x = BAD\n".into(), "1:1"),
        ("const X = BAD\n".into(), "1:1"),
        ("var x = 1\nx := BAD\n".into(), "2:1"),
        (function("    return BAD\n"), "2:5"),
        (function("    let x = BAD\n    return x\n"), "2:5"),
        (function("    if BAD:\n        return 1\n    return 2\n"), "2:5"),
        (function("    if s == 'a':\n        return BAD\n    return 2\n"), "3:9"),
        (function("    if s == 'a':\n        return 1\n    elif BAD:\n        return 2\n    return 3\n"), "2:5"),
        (function("    if s == 'a':\n        return 1\n    elif s == 'b':\n        return BAD\n    return 3\n"), "5:9"),
        (function("    if s == 'a':\n        return 1\n    else:\n        return BAD\n"), "5:9"),
        (function("    while BAD:\n        return 1\n    return 2\n"), "2:5"),
        (function("    while true:\n        return BAD\n    return 2\n"), "3:9"),
        (function("    for x in [BAD]:\n        return x\n    return 2\n"), "2:5"),
        (function("    for x in [s]:\n        return BAD\n    return 2\n"), "3:9"),
        ("fn f(s: str):\n    emit Out(v: BAD)\nstream S = T\n    .process(f(s))\n".into(), "2:5"),
        ("stream S = T\n    .where(BAD)\n    .emit(v: 1)\n".into(), "2:5"),
        ("stream S = T\n    .select(v: BAD)\n    .emit(v: v)\n".into(), "2:5"),
        ("stream S = T\n    .emit(v: 1)\n    .print(BAD)\n".into(), "3:5"),
        ("stream S = T where BAD\n    .emit(v: 1)\n".into(), "1:1"),
        ("stream S = A as a\n    -> T where BAD as t\n    .within(1m)\n    .emit(v: 1)\n".into(), "2:5"),
        ("stream S = T\n    .window(1m)\n    .aggregate(n: count(), m: max(to_int(BAD)))\n    .emit(n: n)\n".into(), "3:5"),
        ("pattern P = A as a -> T where BAD as t within 1m\n".into(), "1:1"),
        ("stream S = T\n    .where({k: [1, BAD]} == {})\n    .emit(v: 1)\n".into(), "2:5"),
    ] {
        let src: String = src;
        for call in ["regex_match(s, '(?=a)')", "s.regex_match('(?=a)')", "lower(s).regex_match('(?=a)')"] {
            let src = src.replace("BAD", call);
            let found = bad_patterns(&src);
            assert_eq!(found.len(), 1, "{src}\n{found:?}");
            assert_eq!(found[0].0, place, "{src}");
            assert_eq!(
                found[0].1,
                "regex_match pattern does not compile: look-around, including look-ahead and \
                 look-behind, is not supported"
            );
        }
    }
}

#[test]
fn e052_is_said_of_each_call_and_of_literals_alone() {
    // Two calls of one bad pattern, then a good one; a field, a text the
    // program builds and the texts of a list may hold anything.
    let src = "stream S = T\n    .where(regex_match(s, '(a') or s.regex_match('(a)'))\n    \
               .where(s.regex_match('(a'))\n    .where(regex_match(s, p) or regex_match(s, '(' + p))\n    \
               .where(['(a', '['].filter(p => regex_match(s, p)).len() == 0)\n    .emit(v: '(')\n";
    let places: Vec<_> = bad_patterns(src)
        .into_iter()
        .map(|(place, _)| place)
        .collect();
    assert_eq!(places, ["2:5", "3:5"]);

    // Several calls in one expression: one mistake for each pattern.
    for (second, said) in [("[a", 2), ("(a", 1)] {
        let calls =
            format!("regex_match(s, '(a') or s.regex_match('{second}') or regex_match(s, '(a')");
        let src = format!("stream S = T\n    .where({calls})\n    .emit(v: 1)\n");
        assert_eq!(bad_patterns(&src).len(), said, "{second}");
    }

    // A constant is its value, and so are an entry of one and what `+` joins.
    for (value, read) in [
        ("'(a'", "P"),
        ("'(' + 'a'", "P"),
        ("'('", "P + 'a'"),
        ("{bad: '(a'}", "P.bad"),
        ("['a', '(a']", "P[1]"),
    ] {
        let src = format!(
            "const P = {value}\n\nstream S = T\n    .where(regex_match(s, {read}))\n    .emit(v: 1)\n"
        );
        let found = bad_patterns(&src);
        assert_eq!(found.len(), 1, "{src}\n{found:?}");
        assert_eq!(found[0].0, "4:5", "{src}");
    }

    // A declaration in a body is refused, and does not run.
    let src = "fn f(s: str) -> bool:\n    fn g(t: str) -> bool:\n        return regex_match(t, '(a')\n    \
               return true\n\nstream S = T\n    .where(f(s))\n    .emit(v: 1)\n";
    assert_eq!(bad_patterns(src), []);
}

/// It comes where the program has it, among the errors of the other checks.
#[test]
fn e052_is_said_in_the_order_of_the_program() {
    let src = "stream A = T\n    .where(nope(k))\n    .where(regex_match(s, '(?=a)'))\n    .emit(k: k)\n\n\
               stream B = T\n    .where(regex_match(s, '(a'))\n    .where(nope(k))\n    .emit(k: k)\n";
    let found = validate_vpl(src);
    let codes: Vec<_> = found.iter().filter_map(|(_, code, _)| *code).collect();
    assert_eq!(codes, ["E050", "E052", "E052", "E050"], "{found:?}");
}

/// Any text of a program may be the pattern of a call that takes it from a
/// value; without such a call, none is.
#[test]
fn the_texts_of_a_program_are_read_for_a_call_that_takes_its_pattern_from_a_value() {
    use varpulis_core::regexes::Literals;

    let texts = |first: &str, second: &str| {
        let src = format!(
            "stream S = T\n    .where(regex_match(s, {first}))\n    \
             .where(s.regex_match({second}))\n    .emit(v: 'c')\n"
        );
        let program = parse(&src).unwrap();
        let texts = Literals::of(&program).texts;
        texts
            .iter()
            .map(|text| text.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(texts("p", "q"), ["c"]);
    assert_eq!(texts("'a'", "q"), ["a", "c"]);
    assert_eq!(texts("'a'", "'b'"), [""; 0]);
}

#[test]
fn e052_a_pattern_past_a_limit_is_refused_with_the_limit() {
    let why = |pattern: &str| {
        let src =
            format!("stream S = T\n    .where(regex_match(s, '{pattern}'))\n    .emit(v: 1)\n");
        let found = bad_patterns(&src);
        found
            .first()
            .map(|(_, message)| message.clone())
            .unwrap_or_default()
    };
    let nested = |levels| format!("{}a{}", "(".repeat(levels), ")".repeat(levels));
    for pattern in ["a".repeat(300_000), nested(240), r"\w{100}".into()] {
        assert_eq!(why(&pattern), "", "{} bytes", pattern.len());
    }
    for (pattern, limit) in [
        (
            "a".repeat(500_000),
            "its compiled form takes more than 10485760 bytes",
        ),
        (
            nested(260),
            "exceed the maximum number of nested parentheses/brackets (250)",
        ),
        (
            r"\w{1000}".into(),
            "its compiled form takes more than 10485760 bytes",
        ),
        (
            "(?:(?:(?:a{1000}){1000}){1000})".into(),
            "its compiled form takes more than 10485760 bytes",
        ),
    ] {
        assert_eq!(
            why(&pattern),
            format!("regex_match pattern does not compile: {limit}")
        );
    }
}

#[test]
fn e052_leaves_a_call_of_the_programs_own_function_alone() {
    let own = "fn regex_match(a: str, b: str) -> bool:\n    return a == b\n\n";
    let by_name = "stream S = T\n    .where(regex_match(s, '('))\n    .emit(v: 1)\n";
    let as_a_method = "stream S = T\n    .where(s.regex_match('('))\n    .emit(v: 1)\n";
    assert_eq!(bad_patterns(&format!("{own}{by_name}")), []);
    assert_eq!(bad_patterns(by_name).len(), 1);
    assert_eq!(bad_patterns(&format!("{own}{as_a_method}")).len(), 1);
}

#[test]
fn a_backticked_field_name_is_a_field_like_any_other() {
    let src = "stream WebShell = Proxy\n    .where(`cs-method` == 'POST' and contains(lower(`cs-uri-query`), 'cmd='))\n    .emit(query: `cs-uri-query`)\n\nstream Seq = Login as l\n    -> Proxy where `c-ip` == l.ip as p\n    .within(1m)\n    .emit(q: p.`cs-uri-query`)\n";
    let d = validate_vpl(src);
    assert!(has_no_errors(&d), "{d:?}");
}

// =============================================================================
// E050 in the expressions a stream evaluates
// =============================================================================

#[test]
fn e050_an_unknown_function_is_reported_where_rules_are_written() {
    // A misspelled function answers nothing at run time: the rule loads,
    // runs and never fires. The check reads every expression of a rule.
    for src in [
        "stream R = T\n    .where(ends_wiht(lower(Image), '\\\\x.exe'))\n    .emit(i: Image)\n",
        "stream R = T\n    .where(Image == 'x')\n    .emit(i: to_lower(Image))\n",
        "stream R = S as s\n    -> T where regexp_match(Image, 'x') as t\n    .within(1m)\n    .emit(i: t.Image)\n",
        "stream R = T\n    .window(5)\n    .aggregate(n: count())\n    .having(countt() > 3)\n    .emit(n: n)\n",
    ] {
        let d = validate_vpl(src);
        assert!(has_error(&d, "E050"), "no E050 for:\n{src}\n{d:?}");
    }
}

#[test]
fn e050_every_function_the_engine_evaluates_is_known() {
    let src = "fn twice(x: int) -> int:\n    return x * 2\n\nstream R = T\n    .where(ends_with(lower(Image), '\\\\x.exe') and not is_null(User) and regex_match(CommandLine, 'a+') and contains(upper(Image), 'X'))\n    .emit(i: coalesce(Image, 'none'), n: len(split(CommandLine, ' ')), t: twice(to_int(Pid)), s: substring(Image, 0, 3), r: round(abs(to_float(Pid))))\n";
    let d = validate_vpl(src);
    assert!(!has_code(&d, "E050"), "{d:?}");
    let src = "stream R = T\n    .window(5)\n    .aggregate(n: count(), u: count_distinct(User), a: avg(Size))\n    .having(n > 3)\n    .emit(n: n, u: u)\n";
    let d = validate_vpl(src);
    assert!(!has_code(&d, "E050"), "{d:?}");
}

// =============================================================================
// `and` / `or` in patterns (E035-E037, W037-W038)
// =============================================================================

const AND_OR_EVENTS: &str = "event A:\n    id: int\n\nevent B:\n    id: int\n\n\
                             event C:\n    id: int\n\nevent D:\n    id: int\n\n";

fn validate_pattern(pattern: &str) -> Vec<(Severity, Option<&'static str>, String)> {
    validate_vpl(&format!("{AND_OR_EVENTS}{pattern}\n"))
}

#[test]
fn and_or_patterns_that_run_check_clean() {
    for pattern in [
        "pattern P = A as a and B where id == a.id as b within 5m",
        "pattern P = A as a -> (B as b or C as c) -> D",
        "pattern P = (A or B) and C within 5m",
        "pattern P = A as a -> (B and C) -> NOT D where id == a.id within 5m",
        "pattern P = all A as xs -> B or C",
        "pattern P = A as a -> (B as e or C as e) -> D where id == e.id",
        "pattern P = (A as e or B as e) and C where id == e.id as c within 5m",
        "pattern P = D -> ((A -> B) or (A -> C))",
        "pattern P = (A or B) and (C or D) and (A or C) and (B or D) and A and B and C",
    ] {
        let diags = validate_pattern(pattern);
        assert!(has_no_errors(&diags), "{pattern}: {diags:?}");
        assert!(
            !diags
                .iter()
                .any(|(_, c, _)| matches!(c, Some("W037" | "W038"))),
            "{pattern}: {diags:?}"
        );
    }
}

#[test]
fn e035_not_inside_and_or() {
    // `A and NOT A`: both an A and no A.
    let diags = validate_pattern("pattern P = A and NOT A within 5m");
    assert!(has_error(&diags, "E035"), "{diags:?}");
    let diags = validate_pattern("pattern P = A -> (B or NOT C) within 5m");
    assert!(has_error(&diags, "E035"), "{diags:?}");
}

#[test]
fn e038_a_pattern_that_starts_with_an_absence() {
    for pattern in [
        "pattern P = NOT A -> B within 5m",
        "pattern P = NOT A within 5m",
        "pattern P = NOT A -> (B or C) within 5m",
    ] {
        let diags = validate_pattern(pattern);
        assert!(has_error(&diags, "E038"), "{pattern}: {diags:?}");
    }
}

#[test]
fn e038_a_repeated_absence() {
    let diags = validate_pattern("pattern P = A -> all NOT B -> C within 5m");
    assert!(has_error(&diags, "E038"), "{diags:?}");
}

#[test]
fn absences_after_a_step_check_clean() {
    for pattern in [
        "pattern P = A as a -> NOT B where id == a.id within 5m",
        "pattern P = A as a -> NOT B where id == a.id -> C within 5m",
        "pattern P = A as a -> NOT B -> NOT C -> D within 5m",
        "pattern P = all A as xs -> NOT B -> C within 5m",
        "pattern P = (A and B) -> NOT C -> D within 5m",
        "pattern P = A -> NOT B -> (C or D) within 5m",
    ] {
        let diags = validate_pattern(pattern);
        assert!(!has_code(&diags, "E038"), "{pattern}: {diags:?}");
        assert!(!has_code(&diags, "E035"), "{pattern}: {diags:?}");
    }
}

#[test]
fn e035_closure_or_sequence_inside_and() {
    let diags = validate_pattern("pattern P = all A as xs and B");
    assert!(has_error(&diags, "E035"), "{diags:?}");
    let diags = validate_pattern("pattern P = (A -> B) and C");
    assert!(has_error(&diags, "E035"), "{diags:?}");
}

#[test]
fn e035_an_or_operand_of_an_and_with_more_than_single_events() {
    // What `varpulis check` passed and the engine then could not compile.
    let diags = validate_pattern("pattern P = ((A as a -> B as b) or C as c) and D as d within 1m");
    assert!(has_error(&diags, "E035"), "{diags:?}");
    let diags = validate_pattern("pattern P = ((A and B) or C) and D");
    assert!(has_error(&diags, "E035"), "{diags:?}");
}

#[test]
fn a_wide_and_over_ors_is_no_error() {
    // One state, whatever the number of `or` operands.
    let ors = ["(A or B)"; 7].join(" and ");
    let diags = validate_pattern(&format!("pattern P = {ors}"));
    assert!(!has_code(&diags, "E035"), "{diags:?}");
}

#[test]
fn e036_one_alias_on_two_operands_of_an_and() {
    let diags = validate_pattern("pattern P = A as x and B as x");
    assert!(has_error(&diags, "E036"), "{diags:?}");
    // Alternatives of an `or` may share one, inside an `and` too.
    let diags = validate_pattern("pattern P = A as x or B as x");
    assert!(!has_code(&diags, "E036"), "{diags:?}");
    let diags = validate_pattern("pattern P = (A as x or B as x) and C as c");
    assert!(!has_code(&diags, "E036"), "{diags:?}");
    // Not with another operand.
    let diags = validate_pattern("pattern P = (A as x or B as y) and C as x");
    assert!(has_error(&diags, "E036"), "{diags:?}");
}

#[test]
fn e037_operands_that_read_each_other() {
    let diags = validate_pattern("pattern P = A where id == b.id as a and B where id == a.id as b");
    assert!(has_error(&diags, "E037"), "{diags:?}");
    // Through an option of an `or` operand.
    let diags = validate_pattern(
        "pattern P = (A where id == c.id as e or B as e) and C where id == e.id as c",
    );
    assert!(has_error(&diags, "E037"), "{diags:?}");
}

#[test]
fn w037_an_alias_only_one_alternative_binds() {
    let diags = validate_pattern("pattern P = (A as a or B as b) -> C where id == a.id");
    assert!(has_warning(&diags, "W037"), "{diags:?}");
}

#[test]
fn w038_a_where_that_swallowed_the_next_step() {
    let diags = validate_pattern("pattern P = A where id > 1 and B");
    assert!(has_warning(&diags, "W038"), "{diags:?}");
    let diags = validate_pattern("pattern P = A where id > 1 as a and B");
    assert!(!has_warning(&diags, "W038"), "{diags:?}");
}

/// A `.where()` after a pattern that ends with an `and` or an `or` filters
/// the match: a run in flight ends with the first events that complete the
/// group. After a sequence it picks the event of the last step, and an event
/// that starts its run loses nothing.
#[test]
fn w039_a_where_on_the_group_that_ends_a_pattern() {
    let stream = |pattern: &str, condition: &str| {
        validate_pattern(&format!(
            "{pattern} within 1m\nstream S = P\n    .where({condition})\n    .emit(n: 1)"
        ))
    };
    for (pattern, condition) in [
        ("pattern P = D as d -> (A as a or B as b)", "a.id == d.id"),
        ("pattern P = D as d -> (A as a or B as b)", "a.id > 1"),
        ("pattern P = A as a and B as b", "b.id == a.id"),
        ("pattern P = (A as a -> B as b) or C as c", "b.id == a.id"),
        ("pattern P = D as d -> (A as a and B as b)", "a.id == d.id"),
    ] {
        let diags = stream(pattern, condition);
        assert!(
            has_warning(&diags, "W039"),
            "{pattern} .where({condition}): {diags:?}"
        );
    }
    for (pattern, condition) in [
        ("pattern P = D as d -> A as a", "a.id == d.id"),
        ("pattern P = (A as a or B as b) -> D as d", "d.id == a.id"),
        ("pattern P = A as a or B as b", "a.id > 1"),
        ("pattern P = (A as a -> B as b) or C as c", "a.id > 1"),
        ("pattern P = D as d -> (A as a or B as b)", "d.id > 1"),
    ] {
        let diags = stream(pattern, condition);
        assert!(
            !has_code(&diags, "W039"),
            "{pattern} .where({condition}): {diags:?}"
        );
    }
}

// =============================================================================
// Values (PR 5)
// =============================================================================

/// E062: an operation on literals that has no value is refused, with why.
/// It wrapped (`9223372036854775807 + 1`), or had no value on every event.
#[test]
fn an_operation_on_literals_without_value_is_refused() {
    // Every case runs, and every failing one is listed.
    let mut failures = Vec::new();
    for (expr, why) in [
        ("9223372036854775807 + 1", "past the 64-bit integers"),
        ("2 ** 70", "past the 64-bit integers"),
        ("1 / 0", "a division by zero"),
        ("1.5 % 0.0", "a division by zero"),
        ("1 << 64", "shifts by 0 to 63 places"),
        ("1 >> -1", "shifts by 0 to 63 places"),
        ("0 ** -1", "zero to a power below zero"),
        ("1.5 & 1", "the bit operators take two integers"),
        ("5s + 1", "the number has no unit"),
        ("5s + true", "a duration adds to a duration"),
        ("1s - 2s", "not below zero"),
        (
            "\"a\" + 1",
            "`+` takes two numbers, two durations or two strings",
        ),
        ("\"a\" * 2", "the operator takes two numbers"),
        ("\"a\" * \"b\"", "the operator takes two numbers"),
        ("~1.5", "`~` takes an integer"),
        // `<<` is exact: a bit past the top has no value.
        ("3 << 62", "past the 64-bit integers"),
        ("1 << 63", "past the 64-bit integers"),
        // Inside an array literal.
        ("[1, 1 / 0]", "a division by zero"),
    ] {
        let d = validate_vpl(&format!("stream S = A\n    .emit(v: {expr})\n"));
        let found = d.iter().find(|(_, c, _)| *c == Some("E062"));
        if !found.is_some_and(|(s, _, m)| *s == Severity::Error && m.contains(why)) {
            failures.push(format!("{expr}: {d:?}"));
        }
    }
    // On a field it has no value on some events, which is not refused; on
    // literals that have one, it is folded.
    for expr in [
        "x + 9223372036854775807",
        "1 + 2",
        "\"a\" + \"b\"",
        "1s + 500ms",
        "@2026-01-01T00:00:00Z + 1s",
        "7 / 2",
        "2 ** -1",
        "-7 >> 1",
        "1 << 62",
        "-1 << 63",
    ] {
        let d = validate_vpl(&format!("stream S = A\n    .emit(v: {expr})\n"));
        if has_code(&d, "E062") {
            failures.push(format!("{expr} is refused: {d:?}"));
        }
    }
    // In a function's body and in a named pattern's step.
    for vpl in [
        "fn f() -> int:\n    return 1 / 0\n\nstream S = A\n    .emit(v: f())\n",
        "pattern P = A where x > 1 / 0 -> B within 1m\n",
    ] {
        let d = validate_vpl(vpl);
        if !has_error(&d, "E062") {
            failures.push(format!("{vpl}: {d:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A refusal quotes the expression as it reads, and gives the cause that
/// applies.
#[test]
fn a_refusal_quotes_the_expression_as_it_reads() {
    // Every case runs, and every failing one is listed.
    let mut failures = Vec::new();
    for (expr, quoted, why) in [
        (
            "-(-9223372036854775807 - 1)",
            "`-(-9223372036854775807 - 1)`",
            "the least integer has no negation",
        ),
        ("10s / 0s", "`10s / 0s`", "a division by zero"),
        ("10s / 0", "`10s / 0`", "a division by zero"),
        (
            "@2026-01-01T00:00:00Z * 2",
            "`@2026-01-01T00:00:00Z * 2`",
            "a duration is added to a timestamp or taken from it",
        ),
    ] {
        let d = validate_vpl(&format!("stream S = A\n    .emit(v: {expr})\n"));
        let found = d.iter().find(|(_, c, _)| *c == Some("E062"));
        if !found.is_some_and(|(_, _, m)| m.contains(quoted) && m.contains(why)) {
            failures.push(format!("{expr}: {d:?}"));
        }
    }
    // Once, quoted whole.
    let d = validate_vpl("stream S = A\n    .where(x is not 3)\n    .emit(x: x)\n");
    let e063: Vec<_> = d.iter().filter(|(_, c, _)| *c == Some("E063")).collect();
    if e063.len() != 1 || !e063[0].2.contains("`x is not 3`") {
        failures.push(format!("x is not 3: {d:?}"));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// E063: `is` compares with `null` only.
#[test]
fn is_takes_null_only() {
    let d = validate_vpl("stream S = A\n    .where(x is 3)\n    .emit(x: x)\n");
    assert!(has_error(&d, "E063"), "{d:?}");
    for ok in ["x is null", "x is not null", "not (x is null)"] {
        let d = validate_vpl(&format!(
            "stream S = A\n    .where({ok})\n    .emit(x: x)\n"
        ));
        assert!(!has_code(&d, "E063"), "{ok}: {d:?}");
    }
}

/// E047: two aliases one of which is the other followed by `_` share the
/// names of the match's fields.
#[test]
fn aliases_whose_fields_collide_are_refused() {
    for vpl in [
        "stream M = A as a -> B as a_b\n    .within(10s)\n    .emit(v: a_b.x)\n",
        "stream M = A as a_b -> B as a\n    .within(10s)\n    .emit(v: a.x)\n",
        "pattern P = A as k -> B as k_2 within 10s\nstream S = P\n    .emit(v: k.x)\n",
    ] {
        assert!(has_error(&validate_vpl(vpl), "E047"), "{vpl}");
    }
    let d = validate_vpl("stream M = A as a -> B as ab\n    .within(10s)\n    .emit(v: ab.x)\n");
    assert!(!has_code(&d, "E047"), "{d:?}");
}

/// E048: an output field named `timestamp`, which the output left out for
/// the event's time (H43), in each list where a name becomes an output
/// field, bare or between backticks. `event_type` sets the output's type
/// and stays.
#[test]
fn an_output_field_named_timestamp_is_refused() {
    for vpl in [
        "stream S = A\n    .emit(timestamp: x, y: x)\n",
        "stream S = A\n    .emit(`timestamp`: x)\n",
        "event Alert:\n    y: int\n\nstream S = A\n    .emit as Alert(y: x, timestamp: 1)\n",
        "fn f(x: int) -> int:\n    emit Alert(timestamp: x)\n    return x\n",
        "stream S = A\n    .select(timestamp, y: x)\n",
        "stream S = A\n    .select(y: x, timestamp: x)\n",
        "stream S = A\n    .window(1m)\n    .aggregate(timestamp: last(ts), n: count())\n    .emit(n: n)\n",
    ] {
        assert!(has_error(&validate_vpl(vpl), "E048"), "{vpl}");
    }
    for vpl in [
        "stream S = A\n    .emit(event_type: \"Z\", y: x)\n",
        "stream S = A\n    .emit(event_time: timestamp, y: x)\n",
        "stream S = A\n    .where(timestamp > @2026-01-01)\n    .emit(y: x)\n",
    ] {
        assert!(!has_code(&validate_vpl(vpl), "E048"), "{vpl}");
    }
    let code = "stream S = A\n    .emit(y: x, timestamp: x)\n";
    let result = validate(code, &parse(code).unwrap());
    let text = result.format(code);
    assert!(
        text.contains("2:17: error[E048]")
            && text.contains("hint: an output's `timestamp` is the event's time")
            && text.contains("`event_time`"),
        "{text}"
    );
}

/// E048's hint for `.select(timestamp)`, which reads the event's time into
/// the field: the output carries it already, so the field is left out. A
/// field that gives `timestamp` another value is named otherwise.
#[test]
fn the_hint_for_a_selected_timestamp_is_to_leave_it_out() {
    let hint = |code: &str| {
        validate(code, &parse(code).unwrap())
            .diagnostics
            .iter()
            .find(|d| d.code == Some("E048"))
            .and_then(|d| d.hint.clone())
            .unwrap_or_default()
    };
    for code in [
        "stream S = A\n    .select(timestamp, y: x)\n",
        "stream S = A\n    .select(y: x, timestamp: timestamp)\n",
    ] {
        assert_eq!(
            hint(code),
            "the output always carries the event's time: leave `timestamp` out of the list",
            "{code}"
        );
    }
    for code in [
        "stream S = A\n    .select(y: x, timestamp: x)\n",
        "stream S = A\n    .emit(timestamp: timestamp)\n",
    ] {
        assert!(hint(code).contains("name the field otherwise"), "{code}");
    }
}

/// E049: two output fields of one list with one name, of which the output
/// kept the last (M39), in each list where a name becomes an output field.
/// The hint gives both places, and the second points at the first.
#[test]
fn two_output_fields_with_one_name_are_refused() {
    for vpl in [
        "stream S = A\n    .emit(y: x, y: 7)\n",
        "stream S = A\n    .emit(y: x, `y`: 7)\n",
        "event Alert:\n    y: int\n\nstream S = A\n    .emit as Alert(y: x, y: 7)\n",
        "fn f(x: int) -> int:\n    emit Alert(y: x, y: 7)\n    return x\n",
        "stream S = A\n    .select(y, y: x)\n",
        "stream S = A\n    .window(1m)\n    .aggregate(n: count(), n: sum(x))\n    .emit(n: n)\n",
    ] {
        assert!(has_error(&validate_vpl(vpl), "E049"), "{vpl}");
    }
    let ok = validate_vpl(
        "stream S = A\n    .window(1m)\n    .aggregate(n: count(), y: sum(x))\n    .emit(n: n, y: y)\n",
    );
    assert!(!has_code(&ok, "E049"), "{ok:?}");
    let code = "stream S = A\n    .emit(y: x,\n          z: 1,\n          y: 7)\n";
    let result = validate(code, &parse(code).unwrap());
    let text = result.format(code);
    assert!(
        text.contains("4:11: error[E049] `.emit()` names two fields `y`")
            && text.contains("hint: `y` is its 1st field and its 3rd")
            && text.contains("  2:11: the first `y` is here"),
        "{text}"
    );
}

/// A closure is a step of a sequence: with no `->` it is refused (E020).
/// The hint offers a named pattern of the closure alone, which runs, and
/// gives it the alias written (the review of #333, B2).
#[test]
fn a_closure_with_no_sequence_is_refused() {
    let code = "stream T = all A as b\n    .emit(n: count(b))\n";
    let d = validate_vpl(code);
    assert!(has_error(&d, "E020"), "{d:?}");
    let result = validate(code, &parse(code).unwrap());
    let hint = result
        .diagnostics
        .iter()
        .find(|d| d.code == Some("E020"))
        .and_then(|d| d.hint.clone());
    assert!(
        hint.as_deref()
            .is_some_and(|h| h.contains("`pattern P = all A as b within 1m`, then `stream T = P`")),
        "{hint:?}"
    );
    let d =
        validate_vpl("pattern P = all A as b within 1m\nstream T = P\n    .emit(n: count(b))\n");
    assert!(d.iter().all(|(s, _, _)| *s != Severity::Error), "{d:?}");
    let d = validate_vpl(
        "stream T = X as x -> all A as b -> C as c\n    .within(1m)\n    .emit(n: count(b))\n",
    );
    assert!(!has_code(&d, "E020"), "{d:?}");
}

/// E024 reads every input of the stream: its source, the steps of its
/// sequence or of the named pattern it reads, its `.not()`s. A step that
/// names a stream which only filters reads the events of that stream's
/// source, wherever the stream is declared: over an event type, the lateness
/// applies.
#[test]
fn lateness_is_refused_on_a_stream_that_reads_what_a_stream_emits() {
    let filters = "stream W = A\n    .where(x > 0)\n";
    let emits = "stream W = A\n    .where(x > 0)\n    .emit(x: x)\n";
    let twice = "stream W = A\n    .where(x > 0)\n    .where(x < 9)\n";
    let over_a_filter = "stream V = A\n    .where(x > 0)\nstream W = V\n    .where(x < 9)\n";
    let over_results =
        "stream V = A\n    .where(x > 0)\n    .emit(x: x)\nstream W = V\n    .where(x < 9)\n";
    let later = "stream S = B as b -> W as w\n    .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n";
    let first = "stream S = W as w -> B as b\n    .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: b.x)\n";
    let not = "stream S = B as b -> C as c\n    .not(W)\n    .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: c.x)\n";
    let pattern = "pattern P = B as b -> W as w within 10s\nstream S = P\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n";
    let plain = "stream S = W\n    .allowed_lateness(1s)\n    .emit(x: x)\n";
    let mut failures = Vec::new();
    for (case, vpl, refused) in [
        ("a later step that filters", format!("{filters}{later}"), false),
        ("a first step that filters", format!("{filters}{first}"), false),
        ("a .not() that filters", format!("{filters}{not}"), false),
        ("a named pattern's step", format!("{filters}{pattern}"), false),
        ("a named pattern's step that emits", format!("{emits}{pattern}"), true),
        ("a plain stream", format!("{filters}{plain}"), true),
        ("a later step that emits", format!("{emits}{later}"), true),
        ("a first step that emits", format!("{emits}{first}"), true),
        ("a .not() that emits", format!("{emits}{not}"), true),
        ("a step that filters twice", format!("{twice}{later}"), false),
        (
            "a step whose stream filters in its source",
            format!("stream W = A where x > 0 as a\n{later}"),
            false,
        ),
        (
            "a step whose stream filters in its source and a .where()",
            format!("stream W = A where x > 0 as a\n    .where(x < 9)\n{later}"),
            false,
        ),
        ("a step over a filter of a filter", format!("{over_a_filter}{later}"), false),
        ("a step over a filter of results", format!("{over_results}{later}"), true),
        ("a step declared below", format!("{later}{filters}"), false),
        ("a step that emits, declared below", format!("{later}{emits}"), true),
        (
            "a step that filters and passes its events on",
            format!(
                "connector C = console()\nstream W = A\n    .print(x)\n    .where(x > 0)\n    \
                 .log(level: \"debug\")\n    .alert(message: \"hot\")\n    .to(C)\n{later}"
            ),
            false,
        ),
        // Settings compile to no operator of `W`, and a connector's stream
        // reads its event type.
        (
            "a step that filters, with settings",
            format!(
                "stream W = A\n    .where(x > 0)\n    .watermark(out_of_order: 1s)\n    \
                 .allowed_lateness(2s)\n{later}"
            ),
            false,
        ),
        (
            "a step that filters, in a context",
            format!("context c1\nstream W = A\n    .context(c1)\n    .where(x > 0)\n{later}"),
            false,
        ),
        // With nothing after it that reads its key, `.partition_by()` is a
        // setting too (N1 of the recheck of #333); a window after it reads
        // the key, and the step then reads what `W` emits.
        (
            "a step that partitions",
            format!("stream W = A\n    .partition_by(k)\n{later}"),
            false,
        ),
        (
            "a step that partitions and filters",
            format!("stream W = A\n    .partition_by(k)\n    .where(x > 0)\n{later}"),
            false,
        ),
        (
            "a step that partitions a window",
            format!("stream W = A\n    .partition_by(k)\n    .window(5s)\n{later}"),
            true,
        ),
        (
            "a step through a connector's stream",
            format!(
                "connector C = http(url: \"https://example.com/in\")\nstream W = A.from(C, path: \"/in\")\n    \
                 .where(x > 0)\n{later}"
            ),
            false,
        ),
        (
            "a sequence() step",
            format!("{filters}stream S = sequence(b: B, w: W)\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n"),
            false,
        ),
        (
            "a sequence() step that emits",
            format!("{emits}stream S = sequence(b: B, w: W)\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n"),
            true,
        ),
        // A branch of a merge reads the results of `W`, whatever it does.
        (
            "a merge branch",
            format!("{filters}stream S = merge(W, B)\n    .allowed_lateness(1s)\n    .emit(x: x)\n"),
            true,
        ),
        // On a join, it is how far behind the join reads the clocks of its
        // sources, whatever they are.
        (
            "a join branch",
            format!(
                "{filters}stream S = join(W, B)\n    .on(W.x == B.x)\n    .window(1m)\n    \
                 .allowed_lateness(1s)\n    .emit(x: W.x)\n"
            ),
            false,
        ),
        (
            "a join branch that emits",
            format!(
                "{emits}stream S = join(W, B)\n    .on(W.x == B.x)\n    .window(1m)\n    \
                 .allowed_lateness(1s)\n    .emit(x: W.x)\n"
            ),
            false,
        ),
        (
            "a join branch with no operator",
            "stream W = A\nstream S = join(W, B)\n    .on(W.x == B.x)\n    .window(1m)\n    \
             .allowed_lateness(1s)\n    .emit(x: W.x)\n"
                .to_string(),
            false,
        ),
        (
            "a join branch that only partitions",
            "stream W = A\n    .partition_by(k)\nstream S = join(W, B)\n    .on(W.x == B.x)\n    \
             .window(1m)\n    .allowed_lateness(1s)\n    .emit(x: W.x)\n"
                .to_string(),
            false,
        ),
        (
            "a join branch with no operator, declared below",
            "stream S = join(W, B)\n    .on(W.x == B.x)\n    .window(1m)\n    \
             .allowed_lateness(1s)\n    .emit(x: W.x)\nstream W = A\n"
                .to_string(),
            false,
        ),
        (
            "no stream",
            "stream S = B as b -> C as c\n    .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: c.x)\n".to_string(),
            false,
        ),
        (
            "a named pattern of event types",
            "pattern P = B as b -> C as c within 10s\nstream S = P\n    .allowed_lateness(1s)\n    .emit(x: c.x)\n".to_string(),
            false,
        ),
    ] {
        let d = validate_vpl(&vpl);
        if has_error(&d, "E024") != refused {
            failures.push(format!("{case}: {d:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// H33, H34, H35: a join is keyed as the engine reads it, or refused
/// (E016): equalities between a field of two sources, joined by `and`, each
/// source with one field and every source linked, and each event read by one
/// source. The refusal says what the join would lack.
#[test]
fn a_join_is_keyed_as_the_engine_reads_it_or_refused() {
    const STREAMS: &str = "stream L = LeftEvent\nstream R = RightEvent\nstream C = ThirdEvent\n\
                           stream D = FourthEvent\n";
    let join = |sources: &str, on: &str| {
        format!("{STREAMS}stream J = join({sources})\n{on}    .window(1m)\n    .emit(n: L.n)\n")
    };
    let refused = [
        // H33's four probes.
        (
            join("L, R", "    .on(L.symbol == R.symbol and L.n > R.n)\n"),
            "`L.n > R.n` in `.on()` is not an equality between a field of two sources",
        ),
        (
            join("L, R", "    .on(L.n == R.n + 1)\n"),
            "`L.n == R.n + 1` in `.on()` is not an equality",
        ),
        (
            join("L, R", "    .on(L.a == R.a and L.b == R.b)\n"),
            "`L` is keyed by two fields, `a` and `b`",
        ),
        (
            join("L, R", "    .on(L.a == R.a or L.b == R.b)\n"),
            "in `.on()` is not an equality",
        ),
        // H15: a constant.
        (
            join("L, R", "    .on(L.k == \"x\")\n"),
            "`L.k == \"x\"` in `.on()` is not an equality",
        ),
        (join("L, R", ""), "a join with no `.on()`"),
        (
            join("L, R", "    .on(L.k == Q.k)\n"),
            "`Q` in `.on()` is not a source of this join",
        ),
        (
            join("L, R", "    .on(L.k == L.j)\n"),
            "both sides are fields of `L`",
        ),
        (join("L, R, C", "    .on(L.k == R.k)\n"), "`C` has no key"),
        (
            join("L, R, C, D", "    .on(L.k == R.k and C.k == D.k)\n"),
            "links `L`, `R` on one side and `C`, `D` on the other",
        ),
        // H34: an inline clause's name, a clause's own `.on()`, a bare field.
        (
            "stream J = join(\n    stream Left = LeftEvent,\n    \
             stream Right = RightEvent.on(Left.key == Right.key)\n)\n    .window(1m)\n"
                .to_string(),
            "`stream Left = LeftEvent` inside a join",
        ),
        (
            "stream J = join(\n    LeftEvent,\n    \
             stream RightEvent = RightEvent.on(LeftEvent.key == RightEvent.key)\n)\n    \
             .window(1m)\n"
                .to_string(),
            "`RightEvent.on(LeftEvent.key == RightEvent.key)` inside a join: one `.on()`, after \
             the join, keys all its sources",
        ),
        (
            "stream J = join(\n    stream LeftEvent = LeftEvent.on(order_id),\n    \
             stream RightEvent = RightEvent.on(order_id)\n)\n    .window(1m)\n"
                .to_string(),
            "`LeftEvent.on(order_id)` inside a join: one `.on()`",
        ),
        // H35: two plain sources of one type.
        (
            "stream A = Order\nstream B = Order\nstream J = join(A, B)\n    .on(A.id == B.id)\n    \
             .window(1m)\n"
                .to_string(),
            "`A` and `B` both read `Order` events with no operator",
        ),
        (
            "stream A = Order\nstream J = join(A, Order)\n    .on(A.id == Order.id)\n    \
             .window(1m)\n"
                .to_string(),
            "`A` and `Order` both read `Order` events",
        ),
        // Declared below the join, both of them or one.
        (
            "stream J = join(A, B)\n    .on(A.id == B.id)\n    .window(1m)\n\
             stream A = Order\nstream B = Order\n"
                .to_string(),
            "`A` and `B` both read `Order` events with no operator",
        ),
        (
            "stream J = join(Order, A)\n    .on(A.id == Order.id)\n    .window(1m)\n\
             stream A = Order\n"
                .to_string(),
            "`Order` and `A` both read `Order` events",
        ),
        // Through another stream with no operator: from the type, or from a
        // stream with one.
        (
            "stream A = Order\nstream B = A\nstream J = join(A, B)\n    .on(A.id == B.id)\n    \
             .window(1m)\n"
                .to_string(),
            "`A` and `B` both read `Order` events with no operator",
        ),
        (
            "stream J = join(Order, C)\n    .on(Order.id == C.id)\n    .window(1m)\n\
             stream C = B\nstream B = A\nstream A = Order\n"
                .to_string(),
            "`Order` and `C` both read `Order` events",
        ),
        (
            "stream O = Order.where(n > 0)\nstream A = O\nstream B = A\n\
             stream J = join(B, A)\n    .on(A.id == B.id)\n    .window(1m)\n"
                .to_string(),
            "`B` and `A` both read `O` events with no operator",
        ),
        // Two sources read `Order`: which one `Order.id` keys is not said.
        (
            "stream A = Order.where(x > 0)\nstream B = Order.where(x < 0)\nstream J = join(A, B)\n    \
             .on(Order.id == B.id)\n    .window(1m)\n"
                .to_string(),
            "`Order` in `.on()` could be `A` or `B`",
        ),
        // A path inside a field.
        (
            join("L, R", "    .on(L.source.ip == R.source.ip)\n"),
            "`L.source.ip == R.source.ip` in `.on()` is not an equality between a field of two \
             sources",
        ),
        // `.on()` keys nothing outside a join.
        (
            "stream S = LeftEvent\n    .on(LeftEvent.k == RightEvent.k)\n    .emit(x: 1)\n"
                .to_string(),
            "`.on()` keys a join, and this stream reads none",
        ),
        // H36: an operator a join does not run on its matches.
        (
            join("L, R", "    .on(L.k == R.k)\n    .aggregate(n: count())\n")
                .replace(".emit(n: L.n)", ".emit(n: n)"),
            "`.aggregate()` on a join: it would aggregate each match alone",
        ),
        (
            join("L, R", "    .on(L.k == R.k)\n    .print(L.n)\n"),
            "`.print()` on a join: a join does not run it",
        ),
        (
            join("L, R", "    .on(L.k == R.k)\n    .log(message: \"x\")\n"),
            "`.log()` on a join",
        ),
        (
            join("L, R", "    .on(L.k == R.k)\n    .partition_by(k)\n"),
            "`.partition_by()` on a join",
        ),
        (
            join(
                "L, R",
                "    .on(L.k == R.k)\n    .pattern(p: events => len(events) > 1)\n",
            ),
            "`.pattern()` on a join",
        ),
    ];
    // Every case is checked, and the failures listed together.
    let mut failures = Vec::new();
    for (vpl, says) in &refused {
        let d = validate_vpl(vpl);
        if !d.iter().any(|(severity, code, message)| {
            *severity == Severity::Error && *code == Some("E016") && message.contains(says)
        }) {
            failures.push(format!("{vpl}\nshould say: {says}\n{d:#?}"));
        }
    }
    // The hint of a refusal, as `check` gives it.
    let hint_of = |program: &str| {
        let parsed = varpulis_parser::parse(program).unwrap();
        varpulis_core::validate::validate(program, &parsed)
            .diagnostics
            .iter()
            .find(|d| d.code == Some("E016"))
            .map(|d| (d.message.clone(), d.hint.clone().unwrap_or_default()))
            .unwrap_or_default()
    };
    // The hint of H35 names the sequence that correlates two events of one
    // type, and it is a program the validator accepts.
    let (message, hint) =
        hint_of("stream J = join(Order, Order)\n    .on(Order.id == Order.id)\n    .window(1m)\n");
    if !message.contains("`Order` is joined with itself")
        || !hint.contains("`Order as a -> Order as b .where(a.k == b.k).within(10m)`")
    {
        failures.push(format!("join(Order, Order): {message}; {hint}"));
    }
    let sequence = "stream S = Order as a -> Order as b .where(a.k == b.k).within(10m)\n    \
                    .emit(k: a.k)\n";
    if !has_no_errors(&validate_vpl(sequence)) {
        failures.push(format!("{sequence}\nshould be accepted"));
    }
    // The hint of `.aggregate()` on a join reads the join from a window,
    // which the validator accepts.
    let (message, hint) = hint_of(
        "stream Matches = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
         .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n",
    );
    if !hint.contains("`stream Totals = Matches.window(5m).aggregate(n: count())`") {
        failures.push(format!("aggregate on a join: {message}; {hint}"));
    }
    let windowed = "stream Matches = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                    .window(1m)\n    .emit(id: Order.id)\n\
                    stream Totals = Matches.window(5m).aggregate(n: count())\n    .emit(n: n)\n";
    if has_code(&validate_vpl(windowed), "E016") {
        failures.push(format!("{windowed}\nshould be accepted"));
    }
    // Each names the operators a join runs, all six.
    let (_, hint) = hint_of(&join("L, R", "    .on(L.k == R.k)\n    .print(L.n)\n"));
    let six = "a join runs `.where()`, `.select()`, `.emit()`, `.to()`, `.process()` and \
               `.alert()` on each match; for another operator, read the join from another stream";
    if hint != six {
        failures.push(format!("print on a join: {hint}"));
    }
    // The hint on a path inside a field writes the streams that emit it
    // under a name, and the join of them, which the validator accepts.
    let path = "stream J = join(Auth, Flow)\n    .on(Auth.source.ip == Flow.source.ip)\n    \
                .window(1m)\n    .emit(user: Auth.user)\n";
    let (_, hint) = hint_of(path);
    for write in [
        "`stream AuthIp = Auth.emit(ip: source.ip, ...)`",
        "`stream FlowIp = Flow.emit(ip: source.ip, ...)`",
        "join `AuthIp` and `FlowIp` in place of `Auth` and `Flow`: `.on(AuthIp.ip == FlowIp.ip)`",
    ] {
        if !hint.contains(write) {
            failures.push(format!("{path}\nshould say {write}: {hint}"));
        }
    }
    let written = "stream AuthIp = Auth.emit(ip: source.ip, user: user)\n\
                   stream FlowIp = Flow.emit(ip: source.ip)\n\
                   stream J = join(AuthIp, FlowIp)\n    .on(AuthIp.ip == FlowIp.ip)\n    \
                   .window(1m)\n    .emit(user: AuthIp.user)\n";
    if !has_no_errors(&validate_vpl(written)) {
        failures.push(format!("{written}\nshould be accepted"));
    }
    // A name the program has is not given again.
    let (_, hint) = hint_of(&format!("event AuthIp:\n    ip: str\n\n{path}"));
    if !hint.contains("`stream AuthIp2 = Auth.emit(ip: source.ip, ...)`") {
        failures.push(format!("AuthIp is taken: {hint}"));
    }
    let accepted = [
        join("L, R", "    .on(L.k == R.k)\n"),
        join("L, R", "    .on(R.k == L.k)\n"),
        join("L, R", "    .on(L.k == R.zone)\n"),
        // The event types the streams read, as the engine maps them.
        join("L, R", "    .on(LeftEvent.k == RightEvent.k)\n"),
        join("L, R", "    .on(L.k == R.k and R.k == L.k)\n"),
        join("L, R", "    .on(L.k == R.k)\n    .on(LeftEvent.k == R.k)\n"),
        join("L, R, C", "    .on(L.k == R.k and R.k == C.k)\n"),
        join(
            "L, R, C, D",
            "    .on(L.k == R.k and C.k == D.k and R.k == D.k)\n",
        ),
        "stream J = join(LeftEvent, RightEvent)\n    .on(LeftEvent.k == RightEvent.k)\n    \
         .window(1m)\n    .emit(n: LeftEvent.n)\n"
            .to_string(),
        // A stream declared below, named as `join(...)` names it, or as the
        // event type it reads.
        "stream J = join(L, R)\n    .on(L.k == R.k)\n    .window(1m)\n    .emit(n: L.n)\n\
         stream L = LeftEvent\nstream R = RightEvent\n"
            .to_string(),
        "stream J = join(L, R)\n    .on(LeftEvent.k == R.k)\n    .window(1m)\n    \
         .emit(n: LeftEvent.n)\nstream L = LeftEvent\nstream R = RightEvent\n"
            .to_string(),
        // Two sources of one type through operators: routed by their names.
        "stream A = Order.where(x > 0)\nstream B = Order.where(x < 0)\nstream J = join(A, B)\n    \
         .on(A.id == B.id)\n    .window(1m)\n    .emit(n: A.x)\n"
            .to_string(),
        "stream A = Order where x > 0\nstream B = Order where x < 0\nstream J = join(A, B)\n    \
         .on(A.id == B.id)\n    .window(1m)\n    .emit(n: A.x)\n"
            .to_string(),
    ];
    for vpl in &accepted {
        let d = validate_vpl(vpl);
        if has_code(&d, "E016") {
            failures.push(format!("{vpl}\nshould be accepted\n{d:#?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// An outer join has two sources, a side it keeps and the other: one of more
/// is refused (E016), and the hint writes the streams that join each source
/// after the second to the result before it. An inner join takes any number.
#[test]
fn an_outer_join_has_two_sources() {
    let refusal = |vpl: &str| {
        let program = parse(vpl).unwrap_or_else(|e| panic!("{vpl}: {e}"));
        validate(vpl, &program)
            .diagnostics
            .into_iter()
            .filter(|d| d.severity == Severity::Error)
            .map(|d| {
                assert_eq!(d.code, Some("E016"), "{vpl}: {}", d.message);
                (d.message, d.hint.unwrap_or_default())
            })
            .collect::<Vec<(String, String)>>()
    };
    let three = |kind: &str| {
        format!(
            "stream Shipped = {kind}(Order, Payment, Shipment)\n    \
             .on(Order.id == Payment.id and Payment.id == Shipment.id)\n    .window(1h)\n    \
             .emit(id: Order.id)\n"
        )
    };
    let two = "an outer join has two sources: join the third to the result";
    for kind in ["left_join", "right_join", "full_join"] {
        assert_eq!(
            refusal(&three(kind)),
            [(
                two.to_string(),
                format!(
                    "write `stream OrderPayment = {kind}(Order, Payment)...`, then `stream \
                     Shipped = {kind}(OrderPayment, Shipment)...`"
                )
            )],
            "{kind}"
        );
        // What the hint says to write, whole.
        let chained = format!(
            "stream OrderPayment = {kind}(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
             .window(1h)\n    .emit(id: id, paid: Payment.paid)\n\
             stream Shipped = {kind}(OrderPayment, Shipment)\n    \
             .on(OrderPayment.id == Shipment.id)\n    .window(1h)\n    \
             .emit(id: id, paid: OrderPayment.paid, carrier: Shipment.carrier)\n"
        );
        assert!(refusal(&chained).is_empty(), "{kind}");
    }
    assert!(refusal(&three("join")).is_empty());
    // A name the program has is not given again, whether it declares it or
    // reads it.
    let declared = ["Order", "Payment", "Shipment", "OrderPayment"]
        .map(|name| format!("event {name}:\n    id: str\n\n"));
    for taken in [
        declared.concat(),
        "stream Others = OrderPayment.emit(id: id)\n".to_string(),
    ] {
        let hint = &refusal(&format!("{taken}{}", three("left_join")))[0].1;
        assert_eq!(
            hint,
            "write `stream OrderPayment2 = left_join(Order, Payment)...`, then `stream Shipped = \
             left_join(OrderPayment2, Shipment)...`",
            "{taken}"
        );
    }
    // A `full_join` keyed by two names has its key on one side or on the
    // other: the first join gives one from both.
    let two_names = |kind: &str| three(kind).replace("Payment.id", "Payment.order");
    assert_eq!(
        refusal(&two_names("full_join")),
        [(
            two.to_string(),
            "write `stream OrderPayment = full_join(Order, Payment)...`, then `stream Shipped = \
             full_join(OrderPayment, Shipment)...`; the key of the first is on one side or on the \
             other: end it with `.emit(id: coalesce(Order.id, Payment.order), ...)`"
                .to_string()
        )]
    );
    assert!(!refusal(&two_names("left_join"))[0].1.contains("coalesce"));
    let chained = "stream OrderPayment = full_join(Order, Payment)\n    \
                   .on(Order.id == Payment.order)\n    .window(1h)\n    \
                   .emit(id: coalesce(Order.id, Payment.order), paid: Payment.paid)\n\
                   stream Shipped = full_join(OrderPayment, Shipment)\n    \
                   .on(OrderPayment.id == Shipment.id)\n    .window(1h)\n    \
                   .emit(id: coalesce(OrderPayment.id, Shipment.id))\n";
    assert!(refusal(chained).is_empty(), "{chained}");
    let four = "stream J = left_join(A, B, C, D)\n    \
                .on(A.k == B.k and B.k == C.k and C.k == D.k)\n    .window(1m)\n    \
                .emit(k: A.k)\n";
    assert_eq!(
        refusal(four),
        [(
            two.to_string(),
            "write `stream AB = left_join(A, B)...`, then `stream ABC = left_join(AB, C)...`, \
             then join `D` to that result in turn"
                .to_string()
        )]
    );
}

/// A key that the declared type of a source's events does not have gets the
/// warning it gets in `.partition_by()` (W035), at the `.on()`: the source is
/// that type, or a stream that only filters it, by either name. `timestamp`
/// is the time of the event, which every event has; and what an undeclared
/// type or another stream has is not known.
#[test]
fn a_key_its_source_does_not_declare_gets_a_warning() {
    let types = "event Order:\n    id: int\n    amount: float\n\n\
                 event Payment:\n    order: int\n\n";
    let warned = |vpl: &str| -> Vec<(String, String)> {
        let vpl = format!("{types}{vpl}");
        let program = parse(&vpl).unwrap_or_else(|e| panic!("{vpl}: {e}"));
        let result = validate(&vpl, &program);
        let at = vpl.find(".on(").unwrap_or(0);
        let found = result.diagnostics.into_iter();
        found
            .map(|d| {
                assert_eq!(d.code, Some("W035"), "{vpl}: {}", d.message);
                assert_eq!(d.severity, Severity::Warning, "{vpl}");
                assert!(
                    d.span.start <= at + 1 && d.span.end > at,
                    "{vpl}: {:?}",
                    d.span
                );
                (d.message, d.hint.unwrap_or_default())
            })
            .collect()
    };
    let join = |above: &str, source: &str, on: &str| {
        format!(
            "{above}stream J = join({source}, Payment)\n    .on({on} == Payment.order)\n    \
             .window(1m)\n    .emit(amount: {source}.amount)\n"
        )
    };
    let big = "stream Big = Order.where(amount > 5.0)\n";
    let expected = [(
        "unknown field 'idd' in .on()".to_string(),
        "available fields of 'Order': id, amount; did you mean 'id'?".to_string(),
    )];
    assert_eq!(warned(&join("", "Order", "Order.idd")), expected);
    assert_eq!(warned(&join(big, "Big", "Big.idd")), expected);
    assert_eq!(warned(&join(big, "Big", "Order.idd")), expected);
    assert_eq!(warned(&(join("", "Big", "Big.idd") + big)), expected);
    for known in [
        join("", "Order", "Order.id"),
        join("", "Order", "Order.timestamp"),
        join(big, "Big", "Order.id"),
        join(
            "stream Named = Order.emit(idd: id, amount: amount)\n",
            "Named",
            "Named.idd",
        ),
    ] {
        assert!(warned(&known).is_empty(), "{known}");
    }
}

/// `Order.timestamp` is the time of the event the join read, as
/// `a.timestamp` is in a sequence: an event type that does not declare the
/// field has it all the same.
#[test]
fn the_time_of_an_event_is_no_undeclared_field() {
    let types = "event Order:\n    id: int\n\nevent Payment:\n    id: int\n\n";
    let join = "stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
                .window(1m)\n    .where(Payment.timestamp > Order.timestamp)\n    \
                .emit(ms: Payment.timestamp - Order.timestamp)\n";
    let sequence =
        "stream S = Order as a -> Payment as b\n    .where(b.timestamp > a.timestamp)\n    \
                    .within(1m)\n    .emit(ms: b.timestamp - a.timestamp)\n";
    for read in [join, sequence] {
        let d = validate_vpl(&format!("{types}{read}"));
        assert!(d.is_empty(), "{read}: {d:?}");
        let other = format!("{types}{}", read.replace(".timestamp", ".stamp"));
        assert!(has_warning(&validate_vpl(&other), "W034"), "{other}");
    }
}

/// A field that the source of a join is not declared with is said once, in the
/// topic of a `.to()` as in an `.emit()`, whatever is said of another stream.
#[test]
fn an_undeclared_field_of_a_match_is_said_once() {
    for reads in [
        ".to(Bus, topic: Order.nope)",
        ".to(Bus, topic: \"in.\" + Order.nope.x)",
        ".emit(x: Order.nope)",
    ] {
        let vpl = format!(
            "connector Bus = nats(url: \"nats://h:4222\")\n\n\
             event Order:\n    id: int\n\nevent Payment:\n    id: int\n\n\
             stream J = join(Order, Payment)\n    .on(Order.id == Payment.id)\n    \
             .window(1m)\n    {reads}\n\nstream Unread = Order\n"
        );
        let found = validate_vpl(&vpl);
        let said = found.iter().filter(|(_, code, _)| *code == Some("W034"));
        assert_eq!(said.count(), 1, "{vpl}{found:?}");
    }
}

/// sase-patterns.md, "Steps That Name Streams": a step reads a stream that
/// only filters at its source. So what is said of the fields it reads, a field
/// that its type does not declare (W034) and a partition key it lacks (W035),
/// is what is said of the filter written in the step, in the same words but
/// for the name of the step.
#[test]
fn the_fields_of_a_step_are_those_of_the_source_of_its_filter() {
    let types = "event Login:\n    user: str\n    ok: bool\n\n\
                 event Reset:\n    account: str\n    done: bool\n\n";
    let filters = [
        "stream Failed = Login\n    .where(ok == false)\n",
        "stream Failed = Login as l\n    .where(l.ok == false)\n    .log(level: \"debug\")\n",
        "stream All = Login\nstream Failed = All\n    .where(ok == false)\n",
    ];
    let inline = |operators: &str| {
        format!("stream S = {{failed}} as f\n    -> Reset as r\n    .within(5m)\n{operators}")
    };
    let named = |key: &str| {
        format!(
            "pattern P = {{failed}} as f -> Reset where l.ok == f.ok as r within 5m{key}\n\
             stream S = P\n    .emit(user: f.user)\n"
        )
    };
    let read = [
        inline("    .emit(user: f.usr)\n"),
        inline("    .emit(user: f_usr)\n"),
        inline("    .where(f.usr == r.account)\n    .emit(user: f.user)\n"),
        inline("    .partition_by(account)\n    .emit(user: f.user)\n"),
        inline("    .partition_by(user)\n    .emit(user: f.usr)\n"),
        "stream S = sequence(r: Reset, f: {failed})\n    .within(5m)\n    .emit(user: f.usr)\n"
            .to_string(),
        "stream S = Reset as r\n    -> {failed}{and}l.x == r.account as f\n    .within(5m)\n    \
         .emit(user: f.user)\n"
            .to_string(),
        named(""),
        named(" partition by account"),
    ];
    for rule in read {
        let and = |inline| if inline { " and " } else { " where " };
        let of = |failed, inline| {
            rule.replace("{failed}", failed)
                .replace("{and}", and(inline))
        };
        let said = |vpl: String| {
            let said = validate_vpl(&format!("{types}{vpl}")).into_iter();
            // What nothing reads is a stream of its own (W004).
            let said = said.filter(|(_, code, _)| *code != Some("W004"));
            let said = said
                .map(|(_, code, message)| (code, message.replace("step 'Failed'", "step 'Login'")));
            said.collect::<Vec<_>>()
        };
        let in_the_step = said(of("Login where ok == false", true));
        assert!(!in_the_step.is_empty(), "{rule}");
        for filter in filters {
            let rule = of("Failed", false);
            assert_eq!(
                said(format!("{filter}{rule}")),
                in_the_step,
                "{filter}{rule}"
            );
            assert_eq!(
                said(format!("{rule}{filter}")),
                in_the_step,
                "{rule}{filter}"
            );
        }
    }
}

/// The type of the event that a step takes is that of its source: a comparison
/// with another, the name of the stream that only filters it first, is never
/// true, and is warned about (W065). Not with a type it can have, nor where a
/// stream makes the event, or a field may have the name `event_type`.
#[test]
fn a_type_that_the_event_of_a_step_never_has_is_said() {
    let types = "event A:\n    v: int\n\nevent B:\n    v: int\n\nevent C:\n    event_type: str\n\n";
    let streams = "stream Big = B\n    .where(v > 4)\nstream Made = B\n    .select(v)\n";
    let said = |types: &str, rule: &str| {
        let vpl = format!("{types}{rule}{streams}");
        let found = validate_vpl(&vpl).into_iter();
        let said = found.filter(|(_, code, _)| *code == Some("W065"));
        let said: Vec<String> = said.map(|(_, _, message)| message).collect();
        assert!(said.len() < 2, "{vpl}{said:?}");
        said.into_iter().next()
    };
    let after = |condition: &str| {
        format!(
            "stream S = A as a\n    -> Big as p\n    -> Made as m\n    -> C as c\n    .within(1h)\n    \
             .where({condition})\n    .emit(v: p.v)\n"
        )
    };
    let of_b = "`p.event_type` is never \"Big\": the step takes events of type \"B\"";
    for (condition, wanted) in [
        ("p.event_type == \"Big\"", Some(of_b)),
        ("p.v > 5 and not (\"Big\" != p.event_type)", Some(of_b)),
        ("p.event_type == \"B\"", None),
        ("p.event_type == \"b\"", Some(&*of_b.replace("Big", "b"))),
        ("m.event_type == \"Big\"", None),
        ("c.event_type == \"Big2\"", None),
        ("p.v == a.v", None),
    ] {
        let rule = after(condition);
        assert_eq!(said(types, &rule).as_deref(), wanted, "{rule}");
    }
    // An event that nothing declares may carry a field `event_type`, but none
    // is told from the others by the name of a stream that only filters.
    assert_eq!(
        said("", &after("p.event_type == \"Big\"")).as_deref(),
        Some(of_b)
    );
    assert_eq!(said("", &after("p.event_type == \"b\"")), None);
    // The event at hand, in the condition of its step.
    for rule in [
        "stream S = A as a\n    -> Big where event_type == \"Big\" as p\n    .within(1h)\n    \
         .emit(v: p.v)\n",
        "pattern P = A as a -> Big where event_type == \"Big\" as p within 1h\n\
         stream S = P\n    .emit(v: p.v)\n",
        "pattern P = A as a -> Big as p -> A where p.event_type == \"Big\" as b within 1h\n\
         stream S = P\n    .emit(v: p.v)\n",
    ] {
        let said = said(types, rule).unwrap_or_else(|| panic!("nothing said: {rule}"));
        assert!(
            said.ends_with("the step takes events of type \"B\""),
            "{said}"
        );
    }
}

/// `x == null`, `null == x` and `x != null` are refused (E064): for an
/// event that does not carry `x` they have no value, and a `.where()`
/// drops it. `is null` holds for it. A source of a join has no value on its
/// own: the hint names its key, which is null where the match has no event
/// of it.
#[test]
fn comparing_with_null_is_refused() {
    for (vpl, hint) in [
        (
            "stream S = A\n    .where(x == null)\n    .emit(x: x)\n",
            "write `x is null`",
        ),
        (
            "stream S = A\n    .where(null == x)\n    .emit(x: x)\n",
            "write `x is null`",
        ),
        (
            "stream S = A\n    .where(x != null)\n    .emit(x: x)\n",
            "write `x is not null`",
        ),
        (
            "stream S = A\n    .emit(missing: a.b == null)\n",
            "write `a.b is null`",
        ),
        (
            "stream S = A\n    .emit(v: if x != null then x else 0)\n",
            "write `x is not null`",
        ),
        (
            "stream S = left_join(Order, Payment)\n    .on(Order.id == Payment.order)\n    \
             .window(1m)\n    .where(Payment == null)\n    .emit(id: Order.id)\n",
            "write `Payment.order is null`: `Payment` is a source of the join, and its key is \
             null where the match has no event of it",
        ),
        (
            "stream Paid = Payment.where(ok)\nstream S = left_join(Order, Paid)\n    \
             .on(Order.id == Payment.order)\n    .window(1m)\n    \
             .emit(id: Order.id, paid: null != Payment)\n",
            "write `Payment.order is not null`",
        ),
        (
            "stream S = left_join(Order, Payment)\n    .on(Order.id == Payment.order)\n    \
             .window(1m)\n    .where(amount == null)\n    .emit(id: Order.id)\n",
            "write `amount is null`",
        ),
        (
            "fn f(x: int) -> bool:\n    return x == null\n",
            "write `x is null`",
        ),
    ] {
        let program = parse(vpl).unwrap_or_else(|e| panic!("{vpl}: {e}"));
        let result = validate(vpl, &program);
        let refused = result.diagnostics.iter().find(|d| d.code == Some("E064"));
        assert!(
            refused.is_some_and(|d| d.severity == Severity::Error
                && d.hint.as_deref().is_some_and(|h| h.contains(hint))),
            "{vpl}\n{:#?}",
            result.diagnostics
        );
    }
    for vpl in [
        "stream S = A\n    .where(x is null or y is not null)\n    .emit(x: x)\n",
        "stream S = A\n    .where(x == 0 and y != \"null\")\n    .emit(x: x)\n",
    ] {
        assert!(!has_code(&validate_vpl(vpl), "E064"), "{vpl}");
    }
}

/// The second name of a join's source, which the result reads as its own,
/// is the event type or stream its stream reads, where `.on()` takes that
/// name for this source alone (J1). A stream that reads several events, a
/// sequence in each way to write it, has none; one of a single step has one.
#[test]
fn a_join_source_has_a_second_name_where_on_takes_it_for_it_alone() {
    use varpulis_core::ast::{Stmt, StreamSource};
    use varpulis_core::validate::join::{second_names, Reads};
    let names = |vpl: &str| -> Vec<Option<String>> {
        let program = parse(vpl).expect(vpl);
        let join = program.statements.last().expect(vpl);
        let Stmt::StreamDecl {
            source: StreamSource::Join(clauses),
            ..
        } = &join.node
        else {
            panic!("no join last: {vpl}");
        };
        let reads = Reads::of(&program);
        second_names(clauses, &|name| reads.get(name))
    };
    let some = |name: &str| Some(name.to_string());
    for (vpl, expected) in [
        (
            "stream Payments = Payment.where(amount > 0)\n\
             stream J = join(Order, Payments)\n    .on(Order.id == Payment.order_id)\n    \
             .window(1m)\n",
            vec![None, some("Payment")],
        ),
        (
            "stream Trades = Trade\nstream Quotes = Quote.where(bid > 0)\n\
             stream J = join(Trades, Quotes)\n    .on(Trades.s == Quotes.s)\n    .window(1m)\n",
            vec![some("Trade"), some("Quote")],
        ),
        (
            "stream P1 = Payment.where(amount > 0)\nstream P2 = P1.where(amount < 9)\n\
             stream J = join(Order, P2)\n    .on(Order.id == P2.order_id)\n    .window(1m)\n",
            vec![None, some("P1")],
        ),
        // Of a chain of streams with no operator, the one it reads itself.
        (
            "stream P1 = Payment\nstream P2 = P1\n\
             stream J = join(Order, P2)\n    .on(Order.id == P2.order_id)\n    .window(1m)\n",
            vec![None, some("P1")],
        ),
        // Two sources read `Order`: `Order.id` in `.on()` could be either.
        (
            "stream Buy = Order.where(side == \"buy\")\n\
             stream Sell = Order.where(side == \"sell\")\n\
             stream J = join(Buy, Sell)\n    .on(Buy.id == Sell.id)\n    .window(1m)\n",
            vec![None, None],
        ),
        // `Payment` is the first source's own name.
        (
            "stream Big = Payment.where(amount > 5)\n\
             stream J = join(Payment, Big)\n    .on(Payment.id == Big.id)\n    .window(1m)\n",
            vec![None, None],
        ),
    ] {
        assert_eq!(names(vpl), expected, "{vpl}");
    }
    let join = "stream J = join(Paid, Shipment)\n    .on(Paid.id == Shipment.id)\n    \
                .window(1m)\n";
    let one_step = format!("stream Paid = Payment as p\n    .where(p.amount > 5)\n{join}");
    assert_eq!(names(&one_step), [some("Payment"), None]);
    for sequence in [
        "Order as o -> Payment as p",
        "Order -> Payment",
        "Order where amount > 1 as o -> Payment as p",
        "all Order as os -> Payment as p",
        "sequence(o: Order, p: Payment)",
    ] {
        let paid = format!("stream Paid = {sequence}\n    .within(1h)\n{join}");
        assert_eq!(names(&paid), [None, None], "{paid}");
    }
}

/// The names a join asks of each of its sources: those the events of a
/// stream that gives matches as they are have fields under. A stream that
/// makes events of its own gives none.
#[test]
fn a_stream_that_gives_matches_as_they_are_carries_their_names() {
    let program = "pattern P = Login as l -> Badge as b within 1m\n\
                   stream Big = Order.where(amount > 5)\n\
                   stream Raw = join(Big, Payment)\n    .on(Big.id == Payment.id)\n    \
                   .window(1m)\n    .where(Payment.ok)\n\
                   stream Kept = Raw.where(amount > 7)\n\
                   stream Seq = Card as c -> Raw as m\n    .within(1m)\n\
                   stream Named = P\n\
                   stream All = merge(Kept, Seq, Visit)\n    .window(5m)\n\
                   stream Sent = Raw.where(amount > 9).emit()\n\
                   stream Given = Raw.emit(id: id)\n\
                   stream Counted = Raw.window(1m).aggregate(n: count())\n\
                   stream Twice = join(All, Named)\n    .on(All.id == Named.l_id)\n    \
                   .window(1m)\n    .emit(id: id)\n";
    let parsed = parse(program).unwrap();
    let carried = varpulis_core::validate::join::carried_names(&parsed);
    for (stream, names) in [
        ("Raw", &["Big", "Order", "Payment"][..]),
        ("Kept", &["Big", "Order", "Payment"]),
        ("Sent", &["Big", "Order", "Payment"]),
        ("Seq", &["c", "m"]),
        ("Named", &["b", "l"]),
        ("All", &["Big", "Order", "Payment", "c", "m"]),
        ("Big", &[]),
        ("Given", &[]),
        ("Counted", &[]),
        ("Twice", &[]),
        ("Order", &[]),
    ] {
        let carried: Vec<String> = carried(stream).into_iter().collect();
        assert_eq!(carried, names, "{stream}");
    }
}

/// The aliases a step's condition reads as the pattern's, whatever its event
/// carries: all of them, but one a condition reads before a step binds it,
/// which `check` takes there for a field its event declares (E039).
#[test]
fn a_step_reads_an_alias_as_the_patterns_but_where_check_takes_it_for_a_field() {
    use varpulis_core::ast::Stmt;
    let types = "event Order:\n    k: str\n    payment: map\n\n\
                 event Refund:\n    k: str\n    payment: map\n\n\
                 event Payment:\n    k: str\n\n";
    let aliases = |stream: &str| -> Vec<String> {
        let vpl = format!("{types}{stream}");
        let program = parse(&vpl).unwrap_or_else(|e| panic!("{vpl}: {e}"));
        assert!(has_no_errors(&validate_vpl(&vpl)), "{vpl}");
        let Some(Stmt::StreamDecl { source, ops, .. }) = program.statements.last().map(|s| &s.node)
        else {
            panic!("no stream last: {vpl}");
        };
        varpulis_core::validate::names::step_aliases(&program, source, ops)
            .into_iter()
            .map(str::to_string)
            .collect()
    };
    for stream in [
        "stream S = Order as order -> Payment where k == order.k as payment\n    .within(1m)\n",
        "stream S = Order as order -> Payment as payment\n    .not(Refund where k == order.k)\n    \
         .within(1m)\n",
        "pattern P = Order as order -> Payment where k == order.k as payment within 1m\n\
         stream S = P\n    .emit(k: order.k)\n",
        "stream S = sequence(order: Order, payment: Payment)\n    .within(1m)\n",
    ] {
        assert_eq!(aliases(stream), ["order", "payment"], "{stream}");
    }
    // `payment.k` where no step has bound `payment` yet, in the first step
    // and in a `.not()`: the field of the order's or the refund's own event.
    for stream in [
        "stream S = Order where payment.k == \"x\" as order -> Payment as payment\n    \
         .within(1m)\n",
        "stream S = Order as order -> Payment as payment\n    \
         .not(Refund where payment.k == order.k)\n    .within(1m)\n",
        "pattern P = Order where payment.k == \"x\" as order -> Payment as payment within 1m\n\
         stream S = P\n    .emit(k: order.k)\n",
    ] {
        assert_eq!(aliases(stream), ["order"], "{stream}");
    }
    assert!(aliases("stream S = Order.where(amount > 5)\n").is_empty());
}

/// R1 of the recheck of #334: the result of a join gives a source's fields
/// under the names `.on()` takes for it, and a name `.on()` refuses as
/// ambiguous is refused after the join too (E016): with `Pp = Payment` next
/// to `Pd = Payment.where(...)`, or with two derived readings, no field is
/// `Payment.amount`.
#[test]
fn a_name_the_on_refuses_is_refused_in_the_result_too() {
    let join = |above: &str, emit: &str| {
        format!(
            "{above}stream J = join(Pp, Pd)\n    .on(Pp.order_id == Pd.order_id)\n    \
             .window(1m)\n    .emit({emit})\n"
        )
    };
    let plain_and_derived = "stream Pp = Payment\nstream Pd = Payment.where(amount > 5)\n";
    let two_derived =
        "stream Pp = Payment.where(amount < 9)\nstream Pd = Payment.where(amount > 5)\n";
    let mut failures = Vec::new();
    for (case, vpl, refused) in [
        (
            "a plain and a derived reading",
            join(plain_and_derived, "t: Payment.amount"),
            true,
        ),
        (
            "two derived readings",
            join(two_derived, "t: Payment.amount"),
            true,
        ),
        (
            "in a .where()",
            join(plain_and_derived, "t: Pp.amount")
                .replace("    .emit(", "    .where(Payment.amount > 1)\n    .emit("),
            true,
        ),
        (
            "each source by its name",
            join(plain_and_derived, "t: Pp.amount, u: Pd.amount"),
            false,
        ),
        (
            "one reading of the type",
            "stream Payments = Payment.where(amount > 0)\nstream J = join(Order, Payments)\n    \
             .on(Order.id == Payment.order_id)\n    .window(1m)\n    .emit(t: Payment.amount)\n"
                .to_string(),
            false,
        ),
    ] {
        let d = validate_vpl(&vpl);
        let ambiguous = d.iter().any(|(sev, code, message)| {
            *sev == Severity::Error
                && *code == Some("E016")
                && message.contains("`Payment` could be `Pp` or `Pd`")
        });
        if ambiguous != refused {
            failures.push(format!("{case}: {d:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// L11: a source with no operator gives the join the events it reads as they
/// come, so its own `.watermark()` and `.allowed_lateness()` would say nothing
/// of the join. Each is refused (E024), whether the source is declared above
/// the join or below it; on the join, or on a source with an operator, they
/// apply.
#[test]
fn a_setting_of_a_join_source_with_no_operator_is_refused() {
    let join = |source: &str, settings: &str| {
        format!(
            "{source}stream J = join(O, Payment)\n    .on(O.id == Payment.id)\n    \
             .window(1m)\n{settings}    .emit(n: O.n)\n"
        )
    };
    let mut failures = Vec::new();
    for (case, vpl, refused) in [
        (
            "a watermark on a plain source",
            join("stream O = Order\n    .watermark(out_of_order: 10s)\n", ""),
            Some("`.watermark()` on `O` would not apply to this join"),
        ),
        (
            "a lateness on a plain source",
            join("stream O = Order\n    .allowed_lateness(5s)\n", ""),
            Some("`.allowed_lateness()` on `O` would not apply to this join"),
        ),
        (
            "a watermark on a plain source declared below",
            format!(
                "{}stream O = Order\n    .watermark(out_of_order: 10s)\n",
                join("", "")
            ),
            Some(
                "`.watermark()` on `O` would not apply to this join: `O` has no operator, so the \
                 join takes `Order` events as they come",
            ),
        ),
        (
            "a lateness on a plain stream that a plain source reads",
            join(
                "stream First = Order\n    .allowed_lateness(5s)\nstream O = First\n",
                "",
            ),
            Some(
                "`.allowed_lateness()` on `First` would not apply to this join: `First` has no \
                 operator, so the join takes `Order` events as they come",
            ),
        ),
        (
            "a watermark above a stream with an operator, which a plain source reads",
            join(
                "stream First = Order\n    .watermark(out_of_order: 10s)\n\
                 stream Big = First.where(n > 0)\nstream O = Big\n",
                "",
            ),
            None,
        ),
        (
            "a watermark on a source with an operator",
            join(
                "stream O = Order\n    .where(n > 0)\n    .watermark(out_of_order: 10s)\n",
                "",
            ),
            None,
        ),
        (
            "both on the join",
            join(
                "stream O = Order\n",
                "    .watermark(out_of_order: 10s)\n    .allowed_lateness(5s)\n",
            ),
            None,
        ),
    ] {
        let d = validate_vpl(&vpl);
        let e024: Vec<&String> = d
            .iter()
            .filter(|(sev, code, _)| *sev == Severity::Error && *code == Some("E024"))
            .map(|(_, _, message)| message)
            .collect();
        let ok = match refused {
            Some(message) => e024.iter().any(|m| m.contains(message)),
            None => e024.is_empty(),
        };
        if !ok {
            failures.push(format!("{case}: {d:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A join's `.window()` reads `lag:`, a duration of zero or more: how far a
/// source may run behind the newest. Every other window refuses it as a
/// join's argument (E080). On a join, a lag below zero, one with no unit,
/// one past what the engine holds and one load cannot evaluate are refused
/// (E061), with E062 for an expression that has no value.
#[test]
fn lag_is_read_on_a_join_and_refused_on_every_other_window() {
    let join = |lag: &str| {
        format!(
            "const LAG = 2 * 150s\nstream J = join(A, B)\n    .on(A.k == B.k)\n    \
             .window(1m, lag: {lag})\n    .emit(k: A.k)\n"
        )
    };
    let window =
        |ops: &str| format!("stream S = A\n{ops}    .aggregate(n: count())\n    .emit(n: n)\n");
    let errors = |vpl: &str| -> Vec<(Option<&'static str>, String)> {
        validate_vpl(vpl)
            .into_iter()
            .filter(|(sev, ..)| *sev == Severity::Error)
            .map(|(_, code, message)| (code, message))
            .collect()
    };
    let mut failures = Vec::new();
    for lag in ["5m", "0s", "LAG", "9223372036854775807ns"] {
        let found = errors(&join(lag));
        if !found.is_empty() {
            failures.push(format!("lag: {lag} on a join: {found:?}"));
        }
    }
    for (case, ops) in [
        ("a time window", "    .window(5m, lag: 1m)\n"),
        (
            "a sliding window",
            "    .window(5m, sliding: 1m, lag: 1m)\n",
        ),
        ("a count window", "    .window(100, lag: 1m)\n"),
        (
            "a sliding count window",
            "    .window(100, sliding: 10, lag: 1m)\n",
        ),
        ("a session window", "    .window(session: 5m, lag: 1m)\n"),
        (
            "a partitioned window",
            "    .partition_by(k)\n    .window(5m, lag: 1m)\n",
        ),
        (
            "a partitioned session window",
            "    .partition_by(k)\n    .window(session: 5m, lag: 1m)\n",
        ),
    ] {
        let found = errors(&window(ops));
        let refused = found.len() == 1
            && found[0].0 == Some("E080")
            && found[0].1.contains("`lag: 1m` is a join's argument");
        if !refused {
            failures.push(format!("{case}: {found:?}"));
        }
    }
    for (lag, why) in [
        ("-1m", "below zero"),
        ("1s - 2s", "below zero"),
        ("5", "no unit"),
        ("k", "a field has a value per event"),
        (
            "9223372036854775807ns + 1ns",
            "longer than the engine holds",
        ),
    ] {
        let found = errors(&join(lag));
        let refused = found.iter().any(|(code, message)| {
            *code == Some("E061")
                && message.contains(&format!("`.window(N, lag: {lag})`"))
                && message.contains(why)
        }) && found
            .iter()
            .all(|(code, _)| matches!(code, Some("E061" | "E062")));
        if !refused {
            failures.push(format!("lag: {lag} on a join: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A lag without a value, `1m * 1m`: the load cannot evaluate it, so E061
/// refuses it, and E062 says the product has no value. No other error.
#[test]
fn a_lag_without_a_value_gives_e061_and_e062() {
    let vpl = "stream J = join(A, B)\n    .on(A.k == B.k)\n    \
               .window(1m, lag: 1m * 1m)\n    .emit(k: A.k)\n";
    let found: Vec<(Option<&'static str>, String)> = validate_vpl(vpl)
        .into_iter()
        .filter(|(sev, ..)| *sev == Severity::Error)
        .map(|(_, code, message)| (code, message))
        .collect();
    let e061 = found.iter().any(|(code, message)| {
        *code == Some("E061") && message.contains("`.window(N, lag: 1m * 1m)`")
    });
    let e062 = found.iter().any(|(code, _)| *code == Some("E062"));
    let only = found
        .iter()
        .all(|(code, _)| matches!(code, Some("E061" | "E062")));
    assert!(e061 && e062 && only, "{found:?}");
}

/// E045 names the bound that applies. A sequence written in a stream is
/// bounded by the stream's `.within()`, and a named pattern by the `within`
/// of its declaration: the message and the hint about a named pattern name
/// no `.within()`, which on the stream that reads it is not read (E020).
#[test]
fn e045_names_the_bound_that_applies() {
    let written = ("with no `.within()`", "add `.within(...)`");
    let named = (
        "with no `within` in `pattern P = ...`",
        "add `within ...` to `pattern P = ...`",
    );
    for (vpl, (bound, add)) in [
        (
            "stream S = A as a -> all B as b\n    .emit(n: count(b))\n",
            written,
        ),
        (
            "stream S = A as a -> all B as b\n    .longest()\n    .emit(n: count(b))\n",
            written,
        ),
        (
            "pattern P = A as a -> all B as b\nstream S = P\n    .emit(x: a.x)\n",
            named,
        ),
        (
            "pattern P = A as a -> all B as b\nstream S = P\n    .longest()\n    .emit(x: a.x)\n",
            named,
        ),
        (
            "pattern P = B as a -> all B as b\nstream S = P\n    .strict()\n    .emit(x: a.x)\n",
            named,
        ),
        (
            "pattern P = A as a -> all B as b\nstream S = P\n    .within(1m)\n    .emit(x: a.x)\n",
            named,
        ),
    ] {
        let program = parse(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
        let result = validate(vpl, &program);
        let e045 = result
            .diagnostics
            .iter()
            .find(|d| d.code == Some("E045"))
            .unwrap_or_else(|| panic!("no E045: {:?}\n{vpl}", result.diagnostics));
        let hint = e045.hint.as_deref().unwrap_or_default();
        assert!(
            e045.message.contains(bound) && hint.contains(add),
            "{e045:?}\n{vpl}"
        );
        if bound == named.0 {
            assert!(
                !e045.message.contains(".within(") && !hint.contains(".within("),
                "{e045:?}\n{vpl}"
            );
        }
    }
}

/// Under `.strict()`, a closure refuses an event of another type. Through a
/// stream that only filters, the type of the closure is that of the stream's
/// source: E045 says that the pattern reads no other, and which it is.
#[test]
fn e045_names_the_type_that_a_closure_reads_through_a_filter() {
    let rule = "pattern P = B as a -> all F as b\nstream S = P\n    .strict()\n    .emit(x: a.x)\n";
    let filters = "stream E = B\nstream F = E\n";
    for vpl in [format!("{filters}{rule}"), format!("{rule}{filters}")] {
        let found = validate_vpl(&vpl).into_iter();
        let e045: Vec<_> = found.filter(|(_, code, _)| *code == Some("E045")).collect();
        let [(_, _, message)] = &e045[..] else {
            panic!("{e045:?}\n{vpl}");
        };
        assert!(message.contains("`all F`"), "{message}");
        assert!(
            message.contains("the pattern reads no type but `B`"),
            "{message}"
        );
    }
}

/// A closure with `strict` after its `all` ends at the first event that it
/// refuses, as every closure does under `.strict()`: with no bound in time, E045
/// refuses the one that refuses none, and says why. `strict` before the `all`
/// is said of its first event alone.
#[test]
fn e045_is_said_of_a_strict_closure_that_refuses_no_event() {
    let written = |steps: &str| format!("stream S = {steps}\n    .emit(x: a.x)\n");
    let named = |steps: &str| {
        format!("pattern P = {steps}\nstream S = P\n    .longest()\n    .emit(x: a.x)\n")
    };
    let none = "the closure ends at the first event it refuses, and it refuses none: it has no \
                condition and the pattern reads no type but `B`";
    for (vpl, says) in [
        // An `A`, which the pattern reads, ends it.
        (written("A as a -> all strict B as b"), None),
        (written("A as a -> strict all strict B as b"), None),
        (named("A as a -> all strict B as b"), None),
        (
            written("B as a -> all strict B as b"),
            Some([
                "`all strict B`, which ends the pattern, with no `.within()`",
                none,
            ]),
        ),
        (
            named("B as a -> strict all strict B as b"),
            Some([
                "`.longest()` on `all strict B`, which ends the pattern",
                none,
            ]),
        ),
        (named("all strict B as a"), Some(["`all strict B`", none])),
        // Its condition refuses some.
        (written("B as a -> all strict B where x > 1 as b"), None),
        (
            written("A as a -> strict all B as b"),
            Some([
                "`all B`, which ends the pattern",
                "nothing ends the closure",
            ]),
        ),
    ] {
        let found = validate_vpl(&vpl).into_iter();
        let e045: Vec<_> = found.filter(|(_, code, _)| *code == Some("E045")).collect();
        match says {
            None => assert!(e045.is_empty(), "{e045:?}\n{vpl}"),
            Some(says) => {
                let [(_, _, message)] = &e045[..] else {
                    panic!("{e045:?}\n{vpl}");
                };
                for text in says {
                    assert!(message.contains(text), "{message}\n{vpl}");
                }
            }
        }
    }
}

/// What is said of a closure names it as the program writes it.
#[test]
fn a_strict_closure_is_named_as_it_is_written() {
    for (vpl, code, says) in [
        (
            "stream S = all strict A as a\n    .emit(n: count(a))\n",
            "E020",
            "`all strict A` on a stream with no `->` has no meaning",
        ),
        (
            "pattern P = A as a -> (all strict B or C) within 1m\nstream S = P\n    .emit(x: a.x)\n",
            "E035",
            "`all strict B` inside `and` / `or`",
        ),
        (
            "stream S = A as a -> strict all strict B as b\n    .within(1m)\n    .emit(x: a.x)\n",
            "W003",
            "`all strict B` lists at most 20 events",
        ),
        (
            "pattern P = A as a -> all strict B within 1m\nstream S = P\n    .emit(x: a.x)\n",
            "W003",
            "`all strict B` lists at most 20 events",
        ),
        (
            "stream S = A as a -> all strict B as b\n    .within(1m)\n    .longest()\n    .latest()\n    \
             .emit(x: a.x)\n",
            "E094",
            "a pattern that ends with `all strict B`",
        ),
        (
            "stream S = all strict A as a -> B as b\n    .within(1m)\n    .latest()\n    .emit(x: b.x)\n",
            "E094",
            "starts with `all strict A` would keep the last `A` alone",
        ),
    ] {
        let found = validate_vpl(vpl);
        let said = found.iter().filter(|(_, c, _)| *c == Some(code));
        let said: Vec<_> = said.map(|(_, _, message)| message.as_str()).collect();
        let [message] = said[..] else {
            panic!("{found:?}\n{vpl}");
        };
        assert!(message.contains(says), "{message}\n{vpl}");
    }
    // Under `.stnm()`, a run whose closure has ended leaves the next event to open one of its own.
    let vpl = "stream S = all strict A as a -> B as b\n    .within(1m)\n    .latest()\n    \
               .emit(x: b.x)\n";
    let result = validate(vpl, &parse(vpl).unwrap());
    let e094 = result.diagnostics.iter().find(|d| d.code == Some("E094"));
    let hint = e094.and_then(|d| d.hint.as_deref()).unwrap_or_default();
    assert!(
        hint.contains("an event that a match holds begins no other"),
        "{hint}"
    );
    // The hint writes the pattern of the closure alone, with its word.
    let vpl = "stream S = all strict A as a\n    .emit(n: count(a))\n";
    let result = validate(vpl, &parse(vpl).unwrap());
    let e020 = result.diagnostics.iter().find(|d| d.code == Some("E020"));
    let hint = e020.and_then(|d| d.hint.as_deref()).unwrap_or_default();
    for written in [
        "`pattern P = all strict A as a within 1m`",
        "`X as x -> all strict A as a`",
    ] {
        assert!(hint.contains(written), "{hint}");
    }
}

/// A stream that closes on the clock, a time window, a pattern that time
/// completes or an outer join, reads no session window whose events go on,
/// through any chain of streams (E017). The message names both streams and
/// asks for an `.aggregate()` after the session window. A session window with
/// one is read as any window; an inner join, a count window and a stream that
/// only emits read one whose events go on.
#[test]
fn a_stream_that_closes_on_the_clock_reads_no_session_window_whose_events_go_on() {
    const VISITS: &str = "stream Visits = Click\n    .window(session: 5m)\n";
    const KEYED: &str = "stream Visits = Click\n    .partition_by(u)\n    .window(session: 5m)\n";
    const COUNTED: &str =
        "stream Visits = Click\n    .window(session: 5m)\n    .aggregate(n: count())\n    .emit(n: n)\n";
    let refused = [
        (
            format!("{VISITS}stream W = Visits\n    .window(1m)\n    .aggregate(n: count())\n"),
            "W",
        ),
        (
            format!("{KEYED}stream W = Visits\n    .window(1m, sliding: 30s)\n    .aggregate(n: count())\n"),
            "W",
        ),
        // Through a stream that only emits, and a count window.
        (
            format!(
                "{VISITS}stream F = Visits\n    .where(u != \"bot\")\n    .emit(u: u)\n\
                 stream C = F\n    .window(10)\n    .aggregate(n: count())\n\
                 stream W = C\n    .window(session: 1m)\n    .aggregate(m: count())\n"
            ),
            "W",
        ),
        // An outer join, which gives an event alone once nothing can match it.
        (
            format!(
                "{VISITS}stream J = left_join(Buy, Visits)\n    .on(Buy.u == Visits.u)\n    \
                 .window(1m)\n    .emit(u: Buy.u)\n"
            ),
            "J",
        ),
        // Through a join.
        (
            format!(
                "{VISITS}stream J = join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    \
                 .window(1m)\n    .emit(u: Visits.u)\n\
                 stream W = J\n    .window(5m)\n    .aggregate(n: count())\n"
            ),
            "W",
        ),
        // Through a type a stream emits.
        (
            format!(
                "event Click:\n    u: str\nevent Seen:\n    u: str\n{VISITS}stream T = Visits\n    .emit as Seen(u: u)\n\
                 stream W = Seen\n    .window(5m)\n    .aggregate(n: count())\n"
            ),
            "W",
        ),
        // A pattern that time completes: an absence.
        (
            format!(
                "{VISITS}pattern Quiet = Visits as v -> NOT Buy where u == v.u within 10m\n\
                 stream Q = Quiet\n    .emit(u: v.u)\n"
            ),
            "Q",
        ),
        // A closure that ends the pattern under `.longest()`.
        (
            format!(
                "{VISITS}stream R = Visits as first\n    -> all Visits as v\n    .within(10m)\n    \
                 .longest()\n    .emit(u: first.u)\n"
            ),
            "R",
        ),
        // The same after an `or`, and as a trend with no mode written, which
        // takes `.longest()`.
        (
            format!(
                "{VISITS}pattern P = (Visits as s or Nope as n) -> Visits as x -> all Visits as b \
                 within 10m\nstream R = P\n    .longest()\n    .emit(s: s.x, x: x.x, nb: count(b))\n"
            ),
            "R",
        ),
        (
            format!(
                "{VISITS}pattern P = (Visits as s or Nope as n) -> Visits as x -> all Visits \
                 where x > b.x as b within 10m\nstream R = P\n    .emit(s: s.x, x: x.x)\n"
            ),
            "R",
        ),
        // A trend operator makes a closure of a step with no `all`.
        (
            format!(
                "{VISITS}stream R = Visits as first\n    -> Visits.increasing(x) as v\n    \
                 .within(10m)\n    .emit(u: first.u)\n"
            ),
            "R",
        ),
    ];
    let mut failures = Vec::new();
    for (vpl, reader) in &refused {
        // E017 alone: each program is valid but for it.
        let errors: Vec<_> = validate_vpl(vpl)
            .into_iter()
            .filter(|(sev, ..)| *sev == Severity::Error)
            .collect();
        if errors.iter().any(|(_, code, _)| *code != Some("E017")) {
            failures.push(format!("another error:\n{vpl}\nfound: {errors:?}"));
        }
        let found: Vec<String> = errors.into_iter().map(|(.., message)| message).collect();
        let named = format!(
            "stream '{reader}' closes on the clock and reads the session window of stream \
             'Visits', whose events go on: add an `.aggregate()` after that session window"
        );
        if !found.contains(&named) {
            failures.push(format!("not refused as {reader}:\n{vpl}\nfound: {found:?}"));
        }
    }
    let accepted = [
        format!("{COUNTED}stream W = Visits\n    .window(1m)\n    .aggregate(n: count())\n"),
        format!(
            "{VISITS}stream J = join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    .window(1m)\n    \
             .emit(u: Visits.u)\n"
        ),
        format!("{VISITS}stream C = Visits\n    .window(10)\n    .aggregate(n: count())\n"),
        format!("{KEYED}stream E = Visits\n    .where(u != \"bot\")\n    .emit(u: u)\n"),
        // A sequence that its events complete.
        format!(
            "{VISITS}stream S = Visits as v\n    -> Buy where u == v.u as b\n    .within(10m)\n    \
             .emit(u: v.u)\n"
        ),
        // A closure whose condition reads a field named like its alias, `b`:
        // no trend, so `.each()`, written or not, which time does not
        // complete.
        format!(
            "{VISITS}pattern P = Visits as s -> all Visits where b > 3 as b within 10m\n\
             stream R = P\n    .emit(s: s.x, nb: count(b))\n"
        ),
        format!(
            "{VISITS}pattern P = Visits as s -> all Visits where b > 3 as b within 10m\n\
             stream R = P\n    .each()\n    .emit(s: s.x, nb: count(b))\n"
        ),
        VISITS.to_string(),
    ];
    for vpl in &accepted {
        let found = validate_vpl(vpl);
        if !has_no_errors(&found) {
            failures.push(format!("refused:\n{vpl}\nfound: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `session_reads` gives the reads of session windows alone, each with the
/// first session window above the reader by name, and its message is the
/// error's; `unbounded_reads` gives the count windows' too.
#[test]
fn session_reads_gives_the_session_windows_alone() {
    use varpulis_core::validate::session_reads::{
        session_read_message, session_reads, unbounded_reads, Unbounded, UnboundedRead,
    };
    let vpl = "stream A = Click\n    .window(3)\n\
               stream B = Click\n    .window(session: 5m)\n\
               stream W = A\n    .window(1m)\n    .aggregate(n: count())\n\
               stream V = B\n    .window(1m)\n    .aggregate(n: count())\n\
               stream U = A\n    .emit()\n\
               stream T = U\n    .window(1m)\n    .aggregate(n: count())\n\
               stream X = V\n    .window(1m)\n    .aggregate(n: sum(n))\n";
    let program = parse(vpl).expect("parses");
    let read = |reader: &str, window: &str, kind| UnboundedRead {
        reader: reader.to_string(),
        window: window.to_string(),
        kind,
    };
    assert_eq!(
        unbounded_reads(&program),
        [
            read("T", "A", Unbounded::Count),
            read("V", "B", Unbounded::Session),
            read("W", "A", Unbounded::Count),
            read("X", "B", Unbounded::Session),
        ]
    );
    let sessions = session_reads(&program);
    assert_eq!(
        sessions,
        [
            ("V".to_string(), "B".to_string()),
            ("X".to_string(), "B".to_string()),
        ]
    );
    let found = validate_vpl(vpl);
    for (reader, session) in &sessions {
        let message = session_read_message(reader, session);
        assert!(
            found
                .iter()
                .any(|(_, code, text)| *code == Some("E017") && *text == message),
            "{message}: {found:?}"
        );
    }
}

/// A stream on a circle of streams, which the load refuses (E042), reads
/// the others and itself. For a stream on the clock, E017 names the first
/// other stream by name above it whose window's events go on, never the
/// stream itself, and `unbounded_reads` and `session_reads` say the same:
/// circles of two and of three streams, one a merge closes, with the window
/// on the circle or above it.
#[test]
fn a_stream_on_a_circle_is_not_the_window_above_itself() {
    use varpulis_core::validate::session_reads::{session_reads, unbounded_reads};
    // Each circle, the reads E017 refuses (reader, window), and those of a
    // session window.
    type Reads = &'static [(&'static str, &'static str)];
    let circles: [(&str, Reads, Reads); 6] = [
        (
            "stream A = B\n    .window(session: 5m)\nstream B = A\n    .where(x > 0)\n",
            &[],
            &[],
        ),
        (
            "stream A = C\n    .window(session: 5m)\nstream B = A\n    .where(x > 0)\n\
             stream C = B\n    .emit(u: u, x: x)\n",
            &[],
            &[],
        ),
        (
            "stream A = B\n    .window(session: 5m)\nstream B = A\n    .window(session: 1m)\n",
            &[("A", "B"), ("B", "A")],
            &[("A", "B"), ("B", "A")],
        ),
        (
            "stream A = B\n    .window(3)\nstream B = A\n    .window(10s)\n    \
             .aggregate(x: count())\n",
            &[("B", "A")],
            &[],
        ),
        (
            "stream A = C\n    .window(3)\nstream B = A\n    .where(x > 0)\n\
             stream C = B\n    .window(10s)\n    .aggregate(x: count())\n",
            &[("C", "A")],
            &[],
        ),
        (
            "stream S0 = merge(S1, S2)\n    .window(session: 5m)\nstream S1 = S0\n    \
             .where(x > 0)\nstream S2 = Click\n    .window(3)\n",
            &[("S0", "S2")],
            &[],
        ),
    ];
    let pairs = |reads: Reads| -> Vec<(String, String)> {
        reads
            .iter()
            .map(|(reader, window)| (reader.to_string(), window.to_string()))
            .collect()
    };
    for (circle, refused, sessions) in circles {
        let vpl = format!("event Click:\n    u: str\n    x: int\n{circle}");
        let program = parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let reads: Vec<(String, String)> = unbounded_reads(&program)
            .into_iter()
            .map(|read| (read.reader, read.window))
            .collect();
        assert_eq!(reads, pairs(refused), "{vpl}");
        assert_eq!(session_reads(&program), pairs(sessions), "{vpl}");
        let found = validate_vpl(&vpl);
        assert!(has_error(&found, "E042"), "{vpl}: {found:?}");
        assert_eq!(
            error_count(&found, "E017"),
            refused.len(),
            "{vpl}: {found:?}"
        );
        for (reader, window) in refused {
            let named = format!("stream '{reader}' closes on the clock and reads the ");
            let window = format!(" of stream '{window}', whose events go on");
            assert!(
                found
                    .iter()
                    .any(|(_, _, text)| text.starts_with(&named) && text.contains(&window)),
                "{vpl}: {found:?}"
            );
        }
    }
}

/// Over generated programs of two to seven streams that read each other,
/// circles among them, each stream that closes on the clock is named with
/// the first stream by name above it, through any chain of streams, whose
/// window's events go on, the stream itself left out: what a walk up from
/// that stream finds.
#[test]
fn each_reader_is_named_with_the_first_window_a_walk_up_from_it_finds() {
    use varpulis_core::validate::session_reads::{unbounded_reads, Unbounded};
    // What each stream holds after its source: the window whose events go
    // on, if any, and whether it closes on the clock.
    const KINDS: [(&str, Option<Unbounded>, bool); 6] = [
        ("    .window(session: 5m)\n", Some(Unbounded::Session), true),
        ("    .window(3)\n", Some(Unbounded::Count), false),
        (
            "    .window(3, sliding: 1)\n",
            Some(Unbounded::SlidingCount),
            false,
        ),
        ("    .window(3)\n    .aggregate(x: count())\n", None, false),
        ("    .window(10s)\n    .aggregate(x: count())\n", None, true),
        ("    .where(x > 0)\n", None, false),
    ];
    let mut state: u64 = 0x5EED_0364;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let (mut readers, mut on_circles, mut named) = (0, 0, 0);
    for _ in 0..500 {
        let n = 2 + below(6);
        let mut vpl = String::from("event Click:\n    u: str\n    x: int\n");
        let (mut parents, mut kinds) = (Vec::new(), Vec::new());
        for i in 0..n {
            let from: Vec<usize> = match below(4) {
                0 => Vec::new(),
                1 | 2 => vec![below(n)],
                _ => {
                    let (a, b) = (below(n), below(n));
                    if a == b {
                        vec![a]
                    } else {
                        vec![a, b]
                    }
                }
            };
            let source = match from.as_slice() {
                [] => "Click".to_string(),
                [a] => format!("S{a}"),
                [a, b, ..] => format!("merge(S{a}, S{b})"),
            };
            let kind = below(KINDS.len());
            vpl += &format!("stream S{i} = {source}\n{}", KINDS[kind].0);
            parents.push(from);
            kinds.push(kind);
        }
        let mut want = Vec::new();
        for reader in (0..n).filter(|&r| KINDS[kinds[r]].2) {
            readers += 1;
            let mut above = vec![false; n];
            let mut todo = parents[reader].clone();
            while let Some(stream) = todo.pop() {
                if !above[stream] {
                    above[stream] = true;
                    todo.extend(&parents[stream]);
                }
            }
            on_circles += usize::from(above[reader]);
            let first = (0..n).find(|&w| w != reader && above[w] && KINDS[kinds[w]].1.is_some());
            if let Some(window) = first {
                named += 1;
                want.push((
                    format!("S{reader}"),
                    format!("S{window}"),
                    KINDS[kinds[window]].1,
                ));
            }
        }
        let program = parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let got: Vec<_> = unbounded_reads(&program)
            .into_iter()
            .map(|read| (read.reader, read.window, Some(read.kind)))
            .collect();
        assert_eq!(got, want, "{vpl}");
    }
    assert!(
        readers > 600 && on_circles > 200 && named > 250,
        "{readers} readers, {on_circles} on circles, {named} named"
    );
}

/// E017 asks for an `.aggregate()` after the window: with one there, the
/// program loads. The hint names the streams that may read a count window
/// as it is; one of those between the window and the reader is no way out:
/// the check follows the chain through it.
#[test]
fn e017_asks_for_what_loads() {
    const DECL: &str = "event V:\n    n: int\n    tag: int\n";
    const READER: &str = "stream W = H\n    .window(10s)\n    .aggregate(c: count())\n";
    for (window, kind) in [
        ("    .window(3)\n", "count window"),
        ("    .window(3, sliding: 1)\n", "sliding count window"),
        ("    .partition_by(tag)\n    .window(3)\n", "count window"),
        ("    .window(session: 5m)\n", "session window"),
    ] {
        let holder =
            |after: &str| format!("stream H = V\n{window}{after}    .emit(n: n, tag: tag)\n");
        let vpl = format!("{DECL}{}{READER}", holder(""));
        let program = parse(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
        let refused: Vec<_> = validate(&vpl, &program)
            .diagnostics
            .into_iter()
            .filter(|d| d.code == Some("E017"))
            .collect();
        assert_eq!(refused.len(), 1, "{vpl}: {refused:?}");
        let message = &refused[0].message;
        assert_eq!(
            message,
            &format!(
                "stream 'W' closes on the clock and reads the {kind} of stream 'H', \
                 whose events go on: add an `.aggregate()` after that {kind}"
            )
        );
        let hint = refused[0].hint.clone().unwrap_or_default();
        assert!(
            hint.contains("ith an `.aggregate()`") && hint.contains("a stream that only emits"),
            "{vpl}: {hint}"
        );
        let fixed = holder("    .aggregate(n: sum(n), tag: last(tag))\n");
        let errors: Vec<_> = validate_vpl(&format!("{DECL}{fixed}{READER}"))
            .into_iter()
            .filter(|(severity, ..)| *severity == Severity::Error)
            .collect();
        assert!(errors.is_empty(), "{fixed}: {errors:?}");
        let between = format!(
            "{DECL}{}stream E = H\n    .emit(n: n, tag: tag)\n{}",
            holder(""),
            READER.replace("= H", "= E")
        );
        assert!(has_error(&validate_vpl(&between), "E017"), "{between}");
    }
}

/// A count window of one event, sliding or not, by key or not, gives an
/// event on only as it comes and holds none: every stream that closes on
/// the clock reads it, by the name of its stream and by the type of its
/// `.emit as`.
#[test]
fn a_count_window_of_one_event_is_read_by_every_stream() {
    let mut read = 0;
    for window in [
        "    .window(1)\n",
        "    .window(1, sliding: 1)\n",
        "    .partition_by(u)\n    .window(1)\n",
        "    .partition_by(u)\n    .window(1, sliding: 1)\n",
    ] {
        let count = format!("stream Visits = Click\n{window}");
        let emit_as = format!("{count}    .emit as Hit(u: u, x: x)\n");
        for (above, name) in [(count, "Visits"), (emit_as, "Hit")] {
            for (reader, _) in CLOCK_READERS {
                let vpl = format!(
                    "event Click:\n    u: str\n    x: int\nevent Buy:\n    u: str\n\
                     event Seen:\n    u: str\nevent Hit:\n    u: str\n    x: int\n\
                     {above}{}",
                    reader.replace("Visits", name)
                );
                let errors: Vec<_> = validate_vpl(&vpl)
                    .into_iter()
                    .filter(|(severity, ..)| *severity == Severity::Error)
                    .collect();
                assert!(errors.is_empty(), "{vpl}: {errors:?}");
                read += 1;
            }
        }
    }
    assert_eq!(read, 4 * 2 * CLOCK_READERS.len());
}

/// A stream that reads its own events is refused as a circle (E042), and
/// E017 does not name it as the window above itself.
#[test]
fn a_stream_that_reads_itself_is_not_the_window_above_it() {
    for vpl in [
        "stream S = S\n    .window(session: 5m)\n    .window(1m)\n",
        "stream S = S\n    .window(3)\n    .window(1m)\n",
    ] {
        let found = validate_vpl(vpl);
        assert!(has_code(&found, "E042"), "{vpl}: {found:?}");
        assert!(!has_code(&found, "E017"), "{vpl}: {found:?}");
    }
}

/// A stream whose source is a `timer()` reads the type of the timer's
/// events, `Timer_` and its name: a stream that gives this type is in a
/// circle with it (E042), whether `.emit as` or a function names the type,
/// and whatever lies between the two. The type of no timer of the program
/// is a type as any other.
#[test]
fn a_stream_that_gives_the_type_of_a_timer_is_in_a_circle_with_it() {
    const TIMER: &str = "stream X = timer(1s)\n";
    let gives = "fn again(n: int):\n    emit Timer_X(n: n + 1)\n";
    let refused = [
        (
            format!("{TIMER}    .emit as Timer_X(n: 1)\n"),
            "stream 'X' reads `Timer_X`, the type it emits",
        ),
        (
            format!("{gives}{TIMER}    .process(again(1))\n"),
            "stream 'X' reads `Timer_X`, which function 'again' emits",
        ),
        (
            format!("{TIMER}    .emit(n: 1)\nstream S = X\n    .emit as Timer_X(n: n + 1)\n"),
            "a circle: S -> X -> S",
        ),
        (
            format!("{gives}{TIMER}    .emit(n: 1)\nstream S = X\n    .process(again(n))\n"),
            "a circle: S -> X -> S",
        ),
        (
            format!(
                "event Timer_X:\n    n: int\n{TIMER}    .window(2s)\n    .aggregate(n: count())\n\
                 stream S = X\n    .where(n > 1)\n    .emit(n: n)\n\
                 stream T = S\n    .emit as Timer_X(n: n + 1)\n"
            ),
            "a circle: S -> T -> X -> S",
        ),
    ];
    for (vpl, says) in &refused {
        let found = validate_vpl(vpl);
        let circle = found.iter().find(|(_, code, _)| *code == Some("E042"));
        let (_, _, message) = circle.unwrap_or_else(|| panic!("{vpl}: {found:?}"));
        assert!(message.contains(says), "{vpl}: {message}");
    }
    for vpl in [
        format!("{TIMER}    .emit(n: 1)\nstream S = X\n    .emit as Timer_Y(n: n + 1)\n"),
        "stream X = A\n    .emit(n: 1)\nstream S = X\n    .emit as Timer_X(n: n + 1)\n".to_string(),
    ] {
        let found = validate_vpl(&vpl);
        assert!(!has_code(&found, "E042"), "{vpl}: {found:?}");
    }
}

/// The events a `.process()` makes keep the type their `emit` names, and
/// E017 follows them: a count window whose events go on, made into other
/// events by its own `.process()` or by the `.process()` of a stream below
/// it, is read by no stream that closes on the clock through those types.
/// With an `.aggregate()` after the count window, the program loads.
#[test]
fn a_count_window_whose_events_go_on_is_read_through_a_process_by_no_stream_on_the_clock() {
    const DECL: &str = "event T:\n    n: int\n    tag: int\nevent V:\n    n: int\n    tag: int\n\
                        event X:\n    n: int\n    tag: int\n\
                        fn f(n: int, tag: int):\n    if n % 3 == 0:\n        emit V(n: n, tag: tag)\n\
                        fn q(n: int, tag: int):\n    emit X(n: n, tag: tag)\n\
                        stream S1 = T\n    .process(f(n, tag))\n";
    const SESSION: &str = "stream SS = X\n    .partition_by(tag)\n    .window(session: 4s)\n    \
                           .aggregate(c: count(), s: sum(n))\n    .emit(c: c, s: s)\n";
    let refused = [
        // The program of the review: the count window's own `.process()`.
        (
            format!("{DECL}stream S2 = V\n    .window(2)\n    .process(q(n, tag))\n{SESSION}"),
            "SS",
            "S2",
            "count window",
        ),
        // A `.process()` below the count window, read by a time window.
        (
            format!(
                "{DECL}stream S2 = V\n    .partition_by(tag)\n    .window(2, sliding: 1)\n\
                 stream P = S2\n    .process(q(n, tag))\n\
                 stream W = X\n    .window(1m)\n    .aggregate(c: count())\n"
            ),
            "W",
            "S2",
            "sliding count window",
        ),
        // An absence of the events made.
        (
            format!(
                "{DECL}stream S2 = V\n    .window(2)\n    .process(q(n, tag))\n\
                 pattern Gap = T as t -> NOT X within 5s\nstream Q = Gap\n    .emit(n: t.n)\n"
            ),
            "Q",
            "S2",
            "count window",
        ),
    ];
    let mut failures = Vec::new();
    for (vpl, reader, window, kind) in &refused {
        let errors: Vec<_> = validate_vpl(vpl)
            .into_iter()
            .filter(|(sev, ..)| *sev == Severity::Error)
            .collect();
        if errors.iter().any(|(_, code, _)| *code != Some("E017")) {
            failures.push(format!("another error:\n{vpl}\nfound: {errors:?}"));
        }
        let named = format!(
            "stream '{reader}' closes on the clock and reads the {kind} of stream '{window}', \
             whose events go on: add an `.aggregate()` after that {kind}"
        );
        if !errors.iter().any(|(.., message)| *message == named) {
            failures.push(format!(
                "not refused as {reader}:\n{vpl}\nfound: {errors:?}"
            ));
        }
    }
    let accepted = [
        format!(
            "{DECL}stream S2 = V\n    .window(2)\n    .aggregate(n: sum(n), tag: last(tag))\n    \
             .process(q(n, tag))\n{SESSION}"
        ),
        // A join and a sequence read the events made as they arrive.
        format!(
            "{DECL}stream S2 = V\n    .window(2)\n    .process(q(n, tag))\n\
             stream J = join(X, T)\n    .on(X.tag == T.tag)\n    .window(5s)\n    .emit(n: X.n)\n\
             stream R = T as t\n    -> X where tag == t.tag as x\n    .within(5s)\n    .emit(n: x.n)\n"
        ),
    ];
    for vpl in &accepted {
        let found = validate_vpl(vpl);
        if !has_no_errors(&found) {
            failures.push(format!("refused:\n{vpl}\nfound: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Streams that close on the clock, each reading `Visits` and named in
/// E017 as the second item: windows of time, by key or not, a session by
/// key, a window held back by a watermark, through a stream that only
/// emits and a count window, through a join, through a type a stream emits,
/// both absences, a trend under `.longest()` and a trend operator, and the
/// three outer joins, the one that keeps the other side too.
const CLOCK_READERS: [(&str, &str); 14] = [
    ("stream W = Visits\n    .window(1m)\n    .aggregate(n: count())\n", "W"),
    (
        "stream W = Visits\n    .partition_by(u)\n    .window(1m, sliding: 30s)\n    .aggregate(n: count())\n",
        "W",
    ),
    (
        "stream W = Visits\n    .partition_by(u)\n    .window(session: 1m)\n    .aggregate(n: count())\n",
        "W",
    ),
    (
        "stream W = Visits\n    .watermark(out_of_order: 1h)\n    .window(1m)\n    .aggregate(n: count())\n",
        "W",
    ),
    // Through a stream that only emits, and a count window.
    (
        "stream F = Visits\n    .where(u != \"bot\")\n    .emit(u: u)\n\
         stream C = F\n    .window(3)\n    .aggregate(n: count())\n\
         stream W = C\n    .window(session: 1m)\n    .aggregate(m: count())\n",
        "W",
    ),
    // Through a join.
    (
        "stream J = join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    .window(1m)\n    \
         .emit(u: Visits.u)\n\
         stream W = J\n    .window(5m)\n    .aggregate(n: count())\n",
        "W",
    ),
    // Through a type a stream emits.
    (
        "stream T = Visits\n    .emit as Seen(u: u)\n\
         stream W = Seen\n    .window(5m)\n    .aggregate(n: count())\n",
        "W",
    ),
    // Patterns that time completes: an absence of the window's events,
    // an absence after them, and closures that end the pattern.
    (
        "pattern Quiet = Buy as b -> NOT Visits where u == b.u within 10m\n\
         stream Q = Quiet\n    .emit(u: b.u)\n",
        "Q",
    ),
    (
        "pattern Quiet = Visits as v -> NOT Buy where u == v.u within 10m\n\
         stream Q = Quiet\n    .emit(u: v.u)\n",
        "Q",
    ),
    (
        "stream R = Visits as first\n    -> all Visits as v\n    .within(10m)\n    \
         .longest()\n    .emit(u: first.u)\n",
        "R",
    ),
    (
        "stream R = Visits as first\n    -> Visits.increasing(x) as v\n    \
         .within(10m)\n    .emit(u: first.u)\n",
        "R",
    ),
    // Outer joins, which give an event alone once nothing can match it.
    (
        "stream J = left_join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    .window(1m)\n    \
         .emit(u: Visits.u)\n",
        "J",
    ),
    (
        "stream J = right_join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    .window(1m)\n    \
         .emit(u: Buy.u)\n",
        "J",
    ),
    (
        "stream F = Visits\n    .where(u != \"bot\")\n    .emit(u: u)\n\
         stream J = full_join(Buy, F)\n    .on(Buy.u == F.u)\n    .window(1m)\n    \
         .emit(u: Buy.u)\n",
        "J",
    ),
];

/// A count window whose events go on, with no `.aggregate()` after it,
/// sliding or not, by key or not, is read by no stream that closes on the
/// clock, a time window, a pattern that time completes or an outer join,
/// through any chain of streams (E017), as a session window whose events go
/// on is not. The message names both streams and the window, and asks for an
/// `.aggregate()` after it. With one, the window is read as any window; an
/// inner join, a pattern that time does not complete, a count window and a
/// stream that only emits read one whose events go on.
#[test]
fn a_stream_that_closes_on_the_clock_reads_no_count_window_whose_events_go_on() {
    const COUNTS: [(&str, &str); 4] = [
        ("stream Visits = Click\n    .window(10)\n", "count window"),
        (
            "stream Visits = Click\n    .window(10, sliding: 2)\n",
            "sliding count window",
        ),
        (
            "stream Visits = Click\n    .partition_by(u)\n    .window(10)\n",
            "count window",
        ),
        (
            "stream Visits = Click\n    .partition_by(u)\n    .window(10, sliding: 2)\n",
            "sliding count window",
        ),
    ];
    let mut failures = Vec::new();
    let mut refused = 0;
    for (count, window) in COUNTS {
        // Read by the name of its stream, and through the type of its own
        // `.emit as`.
        let emit_as = format!("{count}    .emit as Hit(u: u, x: x)\n");
        for (above, read) in [(count.to_string(), "Visits"), (emit_as, "Hit")] {
            for (reader, name) in CLOCK_READERS {
                let vpl = format!(
                    "event Click:\n    u: str\n    x: int\nevent Buy:\n    u: str\n\
                     event Seen:\n    u: str\nevent Hit:\n    u: str\n    x: int\n\
                     {above}{}",
                    reader.replace("Visits", read)
                );
                refused += 1;
                let errors: Vec<_> = validate_vpl(&vpl)
                    .into_iter()
                    .filter(|(sev, ..)| *sev == Severity::Error)
                    .collect();
                if errors.iter().any(|(_, code, _)| *code != Some("E017")) {
                    failures.push(format!("another error:\n{vpl}\nfound: {errors:?}"));
                }
                let found: Vec<String> = errors.into_iter().map(|(.., message)| message).collect();
                let named = format!(
                    "stream '{name}' closes on the clock and reads the {window} of stream \
                     'Visits', whose events go on: add an `.aggregate()` after that {window}"
                );
                if !found.contains(&named) {
                    failures.push(format!("not refused as {name}:\n{vpl}\nfound: {found:?}"));
                }
            }
        }
    }
    assert_eq!(refused, 4 * 2 * CLOCK_READERS.len());
    let (count, keyed) = (COUNTS[0].0, COUNTS[2].0);
    let accepted = [
        "stream Visits = Click\n    .window(10)\n    .aggregate(n: count())\n    .emit(n: n)\n\
         stream W = Visits\n    .window(1m)\n    .aggregate(m: sum(n))\n"
            .to_string(),
        format!(
            "{count}stream J = join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    .window(1m)\n    \
             .emit(u: Visits.u)\n"
        ),
        format!(
            "{count}stream J = join(Visits, Buy)\n    .on(Visits.u == Buy.u)\n    \
             .window(1m, lag: 1h)\n    .emit(u: Visits.u)\n"
        ),
        format!("{count}stream C = Visits\n    .window(3)\n    .aggregate(n: count())\n"),
        format!("{keyed}stream E = Visits\n    .where(u != \"bot\")\n    .emit(u: u)\n"),
        // Sequences that their events complete.
        format!(
            "{count}stream S = Visits as v\n    -> Buy where u == v.u as b\n    .within(10m)\n    \
             .emit(u: v.u)\n"
        ),
        format!(
            "{keyed}stream S = Buy as b\n    -> Visits where u == b.u as v\n    .within(10m)\n    \
             .emit(u: v.u)\n"
        ),
        // A closure whose condition reads a field named like its alias, `b`:
        // no trend, so `.each()`, which time does not complete.
        format!(
            "{count}pattern P = Visits as s -> all Visits where b > 3 as b within 10m\n\
             stream R = P\n    .emit(s: s.x, nb: count(b))\n"
        ),
        count.to_string(),
    ];
    for vpl in &accepted {
        let vpl = format!(
            "event Click:\n    u: str\n    x: int\n    b: int\nevent Buy:\n    u: str\n{vpl}"
        );
        let found = validate_vpl(&vpl);
        if !has_no_errors(&found) {
            failures.push(format!("refused:\n{vpl}\nfound: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// After an operator that adds fields to an event, or makes other events of
/// it, a name is not looked at, whatever the event held before: `p` is an
/// output of the model of a `.score()`, or a field that a `.process()` gives.
/// Another operator passes the event on with the names it holds.
#[test]
fn a_name_is_not_looked_at_after_an_operator_that_adds_fields() {
    for source in [
        "stream S = A\n    .select(v)\n",
        "stream S = A as a\n    -> B as b\n    .within(1m)\n",
    ] {
        for (operator, looked_at) in [
            (".where(1 < 2)", true),
            (".print()", true),
            (".process(again(1))", false),
            (
                r#".score(model: "m.onnx", inputs: [v], outputs: [p])"#,
                false,
            ),
        ] {
            let vpl = format!(
                "fn again(v: int):\n    emit Note(p: v)\n{source}    {operator}\n    \
                 .where(p > 1)\n    .emit(x: p)\n"
            );
            let found = validate_vpl(&vpl);
            assert_eq!(has_error(&found, "E055"), looked_at, "{vpl}{found:?}");
            assert_eq!(has_no_errors(&found), !looked_at, "{vpl}{found:?}");
        }
    }
}

// =============================================================================
// A constant with the name of a field, the type of a stream, what a body
// assigns to, and the parent of an event
// =============================================================================

/// What the checker says of `vpl`: each diagnostic with its place, its code, its
/// message and its hint.
fn told(vpl: &str) -> Vec<String> {
    let program = parse(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let told = validate(vpl, &program).diagnostics.into_iter().map(|d| {
        let (line, column) = diagnostic_position(vpl, d.span.start);
        let hint = d.hint.unwrap_or_default();
        format!("{line}:{column} {} {}; {hint}", d.code.unwrap(), d.message)
    });
    told.collect()
}

/// A stream that reads a name reads the constant, whatever field has it. Where
/// the event it reads declares such a field, that is said, once, at the constant.
#[test]
fn w018_a_constant_read_in_the_place_of_a_declared_field_is_said() {
    let stream = "stream S = E\n    .where(limit > 3)\n    .emit(x: limit)\n";
    let events = "event E:\n    limit: int\n    name: str\nevent F:\n    limit: int\n";
    let said = "W018 `limit` is a constant and a field of `event E`: a stream that reads `limit` \
                reads the constant; rename one of them; `.select(limit)` gives the field, and so \
                does `e.limit` where `e` is the alias of the event";
    for (declared, at) in [
        ("const limit = 5\n", "1:1"),
        ("let limit = 2 + 3\n", "1:1"),
        ("\nlet limit: int = 5\n", "2:1"),
    ] {
        let vpl = format!("{declared}{events}{stream}");
        assert_eq!(told(&vpl), [format!("{at} {said}")], "{vpl}");
        let vpl = format!("{events}{stream}{declared}{}", stream.replace("S =", "T ="));
        assert_eq!(told(&vpl).len(), 1, "{vpl}");
    }
    // One that no event declares, a `var` and a name of a body.
    for declared in [
        "const other = 5\n",
        "var count = 5\n",
        "fn f() -> int:\n    let limit = 5\n    return limit\n",
    ] {
        let vpl = format!("{declared}{events}{stream}");
        assert_eq!(told(&vpl), Vec::<String>::new(), "{vpl}");
    }
    // Wherever a stream reads the event.
    let bus = "connector Bus = nats(url: \"nats://h\", limit: limit)\n";
    let reads = |stream: &str| told(&format!("const limit = 5\n{events}{bus}{stream}"));
    for stream in [
        "stream S = E where limit > 3\n    .emit(x: 1)\n",
        "stream S = E as e -> F where limit > 3 as f\n    .within(1m)\n    .emit(x: 1)\n",
        "stream S = E as e\n    .where(e.limit > limit)\n    .emit(x: 1)\n",
        "stream S = E\n    .select(limit, more: limit + 1)\n    .emit(x: 1)\n",
        "stream S = E\n    .emit(x: [name, limit])\n",
        "stream S = E\n    .where(name != \"a # b\" and limit > 3)\n    .emit(x: 1)\n",
        "stream T = E\n    .emit(x: 1)\nstream S = merge(T, F)\n    .where(limit > 3)\n    .emit(x: 1)\n",
    ] {
        let told = reads(stream);
        assert!(
            told.iter().any(|d| d.contains(" W018 ")),
            "{stream}{told:?}"
        );
    }
    // The match of a join holds the field of each source, and its name says whose.
    let joined = reads(
        "stream S = join(E, F)\n    .on(E.limit == F.limit)\n    .window(1m)\n    \
         .where(limit > 3)\n    .emit(x: 1)\n",
    );
    let says =
        "1:1 W018 `limit` is a constant and a field of `event E`: a stream that reads `limit` \
                reads the constant; rename one of them; `E.limit` gives the field";
    assert!(joined.iter().any(|d| d == says), "{joined:?}");
    // The match of a pattern holds the field of each step, under the name of the step.
    let steps = |field: &str, first: &str, reader: &str| {
        told(&format!(
            "const e_{field} = 5\n{events}stream M = {first} as e -> F as f\n    .within(1m)\n\
             {reader}.where(e_{field} > 3)\n    .emit(x: 1)\n"
        ))
    };
    for reader in ["    ", "stream S = M\n    "] {
        // Every event has its time and its type.
        for (field, first) in [("limit", "E"), ("timestamp", "G"), ("event_type", "G")] {
            let says = format!(
                "1:1 W018 `e_{field}` is a constant and the field `{field}` of the step `e`: a \
                 stream that reads `e_{field}` reads the constant; rename one of them; \
                 `e.{field}` gives the field"
            );
            let told = steps(field, first, reader);
            assert!(told.contains(&says), "{told:?}");
        }
        let told = steps("limit", "G", reader);
        assert!(!told.iter().any(|d| d.contains(" W018 ")), "{told:?}");
    }
    // So does the event that an `.emit as T()` gives on, from one to the next.
    let given_on = |stream: &str, reads: &str| {
        told(&format!(
            "const {reads} = 5\n{events}event On:\n    name: str\nevent Last:\n    name: str\n\
             {stream}    .emit as On()\nstream T = On\n    .emit as Last()\nstream U = Last\n    \
             .where({reads} > 3)\n    .emit(x: 1)\n"
        ))
    };
    let of_a_pattern = "stream S = E as e -> F as f\n    .within(1m)\n";
    let of_a_join = "stream S = join(E, F)\n    .on(E.limit == F.limit)\n    .window(1m)\n";
    for (stream, reads, field) in [
        (
            "stream S = E\n    .where(name != \"a\")\n",
            "limit",
            "a field of `event E`",
        ),
        (of_a_join, "limit", "a field of `event E`"),
        (of_a_pattern, "f_limit", "the field `limit` of the step `f`"),
        (
            of_a_pattern,
            "e_timestamp",
            "the field `timestamp` of the step `e`",
        ),
    ] {
        let says = format!(
            "1:1 W018 `{reads}` is a constant and {field}: a stream that reads `{reads}` reads \
             the constant; rename one of them"
        );
        let told = given_on(stream, reads);
        assert!(told.contains(&says), "{told:?}");
    }
    let told = given_on("stream S = E\n    .emit(name: name)\n", "limit");
    assert!(!told.iter().any(|d| d.contains(" W018 ")), "{told:?}");
    // Nothing reads the constant where the event has the field.
    for stream in [
        "",
        "stream S = E as e\n    .where(e.limit > 3)\n    .emit(limit: e.limit)\n",
        "stream S = E\n    .select(limit)\n    .emit(x: 1)\n",
        "stream S = E\n    .select(limit: name)\n    .emit(x: 1)\n",
        "stream S = E\n    .where(name == \"limit\")\n    .emit(limit: 1)\n",
        "stream S = E  # no limit\n    .where(name == \"a\")  # the limit\n    .emit(x: 1)\n",
        "stream S = G\n    .where(limit > 3)\n    .emit(x: 1)\n",
        "stream S = E\n    .emit(x: 1)\n    .to(Bus, topic: \"t\", limit: limit)\n",
    ] {
        let told = reads(stream);
        assert!(
            !told.iter().any(|d| d.contains(" W018 ")),
            "{stream}{told:?}"
        );
    }
}

/// Nothing reads the type a stream is declared with: one that is not that of
/// its events, its results or what it reads, by way of other streams or not, is
/// said, and the program loads.
#[test]
fn w019_the_type_of_a_stream_that_none_of_its_events_has_is_said() {
    let events = "event Trade:\n    price: float\nevent Alert:\n    price: float\n";
    for fine in [
        "stream S: Stream<Trade> = Trade\n",
        "stream S: Trade = Trade\n    .where(price > 1)\n",
        "stream S: Stream<S> = Trade\n",
        "stream S: Stream<any> = Trade\n",
        "stream S: Stream<Alert> = Trade\n    .emit as Alert(price: price)\n",
        "stream S: Stream<Trade> = R\nstream R = Trade\n    .where(price > 1)\n",
        "stream S: Stream<Alert> = merge(Trade, Alert)\n",
        "stream S: Stream<Alert> = Trade as a -> Alert as b\n    .within(1m)\n",
        "pattern P = Trade as a -> Alert as b within 1m\nstream S: Stream<Alert> = P\n",
        "fn f(p: float):\n    emit Alert(price: p)\n\
         stream S: Stream<Alert> = Trade\n    .process(f(price))\n",
    ] {
        let vpl = format!("{events}{fine}");
        let told = told(&vpl);
        assert!(
            !told.iter().any(|said| said.contains("W019")),
            "{vpl}{told:?}"
        );
    }
    for (stream, message, hint) in [
        (
            "stream S: Stream<Alert> = Trade\n",
            "stream 'S' is declared `Stream<Alert>`, a type that none of its events has and that \
             nothing reads",
            "write `Stream<Trade>`, what it reads, or take the type out; `.emit as Alert(...)` \
             gives its results that type",
        ),
        (
            "stream S: Stream<Aler> = R\nstream R = Trade\n",
            "stream 'S' is declared `Stream<Aler>`, a type",
            "write `Stream<R>`, what it reads",
        ),
        (
            "stream S: int = Trade\n",
            "stream 'S' is declared `int`, a type",
            "or take the type out",
        ),
        (
            "stream S: Stream<Quote> = merge(Trade, Alert)\n",
            "stream 'S' is declared `Stream<Quote>`, a type",
            "take the type out; `.emit as Quote(...)`",
        ),
    ] {
        let vpl = format!("{events}{stream}");
        let mut told = told(&vpl);
        told.retain(|said| said.contains("W019"));
        let [said] = &told[..] else {
            panic!("{vpl}{told:?}");
        };
        assert!(said.starts_with(&format!("5:1 W019 {message}")), "{said}");
        assert!(said.contains(hint), "{said}");
    }
}

/// `:=` changes a `var`, and a parameter. One on a name that a `let` or a
/// `const` of the body declares, or that nothing there does, is said, once for
/// each name: the program loads, and the name has its new value.
#[test]
fn w040_an_assignment_in_a_body_is_to_a_var() {
    let of = |body: &str| {
        let vpl = format!(
            "var total = 0\nfn f(x: int, count: int) -> int:\n{body}    return x\n\
             stream S = E\n    .emit(x: f(1, 2))\n"
        );
        told(&vpl)
    };
    for fine in [
        "    var n = 0\n    n := n + 1\n    n := n + 2\n",
        "    x := x + 1\n",
        "    var n = 0\n    for i in 0..x:\n        n := i\n        i := 2\n",
        "    let n = 0\n    var n = 1\n    n := 2\n",
    ] {
        assert_eq!(of(fine), Vec::<String>::new(), "{fine}");
    }
    for (body, said) in [
        (
            "    let n = 0\n    n := n + 1\n    n := n + 2\n",
            "4:5 W040 `n` is declared with `let`, which says it does not change; declare it with \
             `var`: `var n = ...`",
        ),
        (
            "    const n = 0\n    if x > 1:\n        n := 1\n",
            "5:9 W040 `n` is declared with `const`, which says it does not change; declare it with \
             `var`: `var n = ...`",
        ),
        (
            "    n := 1\n    n := 2\n",
            "3:5 W040 nothing in the function declares `n`; write `var n = ...`",
        ),
        // Its first value is that of what is made on it.
        (
            "    for i in 0..x:\n        n := n + i\n",
            "4:9 W040 nothing in the function declares `n`; write `var n = 0`, its first value, \
             above the loop",
        ),
        (
            "    if x > 1:\n        n := n * 2\n",
            "4:9 W040 nothing in the function declares `n`; write `var n = 1`, its first value, \
             above it",
        ),
        (
            "    while x > 1:\n        out := push(out, x)\n        x := x - 1\n",
            "4:9 W040 nothing in the function declares `out`; write `var out = []`, its first \
             value, above the loop",
        ),
        (
            "    cuont := 1\n",
            "3:5 W040 nothing in the function declares `cuont`; write `var cuont = ...`; did you \
             mean 'count'?",
        ),
        (
            "    total := 1\n",
            "3:5 W040 nothing in the function declares `total`; write `var total = ...`; the \
             `total` of the program keeps its value",
        ),
    ] {
        assert_eq!(of(body), [said], "{body}");
    }
    // A near name is one that is declared.
    let both = of("    first := 1\n    firsts := 2\n");
    assert_eq!(both.len(), 2, "{both:?}");
    assert!(both[1].ends_with("; write `var firsts = ...`"), "{both:?}");
    // At the top level, `:=` changes a `var` alone, and may give a name its
    // first value.
    assert_eq!(told("var a = 1\na := 2\nb := 3\n"), Vec::<String>::new());
    assert!(told("let a = 1\na := 2\n")[0].contains("E040"));
}

/// An event has the fields of the `event` it extends. The name of anything else
/// gives it none.
#[test]
fn e021_an_event_extends_an_event() {
    let base = "event Base:\n    at: str\n";
    let stream = "stream S = Order\n    .where(at == \"x\")\n    .emit(x: 1)\n";
    let order = "event Order extends Base:\n    id: int\n";
    for vpl in [
        format!("{base}{order}{stream}"),
        format!("{order}{stream}{base}"),
    ] {
        assert_eq!(told(&vpl), Vec::<String>::new(), "{vpl}");
    }
    for (declared, said) in [
        (
            "event Bases:\n    at: str\n",
            "1:1 E021 event 'Order' extends `Base`, which no `event` declares; declare `event \
             Base:`, or take the `extends` out; did you mean 'Bases'?",
        ),
        (
            "type Base:\n    at: str\n",
            "1:1 E021 event 'Order' extends `Base`, a `type`, and has no field of it; declare it \
             `event Base:`, or write its fields in 'Order'",
        ),
        (
            "event Trade:\n    at: str\nstream Base = Trade\n    .emit(at: at)\n",
            "1:1 E021 event 'Order' extends `Base`, which no `event` declares",
        ),
    ] {
        let vpl = format!("{order}{declared}");
        let told = told(&vpl);
        assert_eq!(told.len(), 1, "{vpl}{told:?}");
        assert!(told[0].starts_with(said), "{told:?}");
    }
}

/// A pattern that is made of texts joined, or of a constant, is judged when the
/// program is read as one that is written whole.
#[test]
fn e052_a_pattern_made_of_constants_is_judged() {
    for pattern in ["P + \"c\"", "\"(a\" + \"b\"", "P", "\"a\" + P"] {
        let vpl = format!(
            "const P = \"(b\"\nstream S = E\n    .where(regex_match(s, {pattern}))\n    \
             .emit(x: 1)\n"
        );
        let told = told(&vpl);
        assert_eq!(told.len(), 1, "{vpl}{told:?}");
        assert!(told[0].starts_with("3:5 E052"), "{told:?}");
        let fine = vpl.replace("(b", "[b]").replace("(a", "a");
        assert_eq!(self::told(&fine), Vec::<String>::new(), "{fine}");
    }
}

/// The fraction that a division leaves out is said of a duration. A period with no
/// unit is refused with what the engine does not run, which says what to write.
#[test]
fn w063_is_said_of_a_timer_that_has_a_duration() {
    for timer in ["timer({})", "timer(1m, initial_delay: {})"] {
        let vpl = format!("stream S = {timer}\n    .emit(x: 1)\n");
        let said = told(&vpl.replace("{}", "3 / 2 * 10s"));
        assert!(
            said.len() == 1 && said[0].starts_with("1:1 W063"),
            "{said:?}"
        );
        assert_eq!(told(&vpl.replace("{}", "3 / 2")), Vec::<String>::new());
    }
}

/// What the engine does not run is said with its value cut, as the rest is.
#[test]
fn e102_a_message_on_a_timer_cuts_a_long_value() {
    let list = format!("[{}]", vec!["12345"; 500].join(", "));
    for timer in ["timer(@)", "timer(1m, initial_delay: @)"] {
        let vpl = format!(
            "stream S = {}\n    .emit(x: 1)\n",
            timer.replace('@', &list)
        );
        let said = check_sync_engine_support(&parse(&vpl).unwrap()).diagnostics;
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].code, Some("E102"));
        let message = &said[0].message;
        assert!(message.contains("...`"), "{message}");
        let longest = message.split('`').map(|part| part.chars().count()).max();
        assert!(longest <= Some(163), "{message}");
    }
}

/// `a["id"]` is `a.id` in the program that the engine loads, for all that looks
/// for the field of a step: the index of the runs, a `.where()` that is the
/// condition of the last step, the groups of a trend.
#[test]
fn a_field_of_a_step_by_its_key_is_loaded_as_the_one_after_a_dot() {
    // Each condition takes the same room: what follows it is at one place.
    let loaded = |condition: &str| {
        let code = format!(
            "event A:\n    id: int\n    LEN: int\n\nevent B:\n    of: int\n\n\
             stream S = A as a -> B where {condition:<20} as b\n    .within(1h)\n    \
             .emit(x: b.of)\n"
        );
        let (said, program) =
            validate_to_load(&code, &parse(&code).unwrap(), &HostFunctions::default());
        assert!(said.diagnostics.is_empty(), "{:?}", said.diagnostics);
        format!("{program:?}")
    };
    assert_eq!(loaded("of == a[\"id\"]"), loaded("of == a.id"));
    // `a.LEN` is how many events the step took.
    assert_ne!(loaded("of == a[\"LEN\"]"), loaded("of == a.LEN"));
    // On the event at hand, a name alone may be a constant or a parameter.
    assert_ne!(loaded("B[\"of\"] == 1"), loaded("of == 1"));
}

/// The program that a check gives to load is checked again as it stands: an
/// operation beside a field declared a duration or a date is written as one on
/// times once, one inside another too, and so is an equality of the keys of a join.
#[test]
fn a_checked_program_is_checked_again_as_it_is() {
    let code = "event A:\n    at: timestamp\n    took: duration\n    of: int\n\n\
                event B:\n    at: timestamp\n\n\
                fn late(at: timestamp) -> bool:\n    return at > @2026-01-01\n\n\
                stream S = A as a -> A where at > a.at - took and of == a.of as b\n    .within(1h)\n    \
                .where(b.at - a.at < 5s or b.took in [a.took, 1])\n    .emit(x: b.took + 1)\n\n\
                stream C = A\n    .where(contains([5s, 1], took) or [\"5s\"].contains(took))\n    \
                .emit(x: contains(\"5s\", took), y: contains(took, \"5\"), z: contains([1], of))\n\n\
                stream T = B as a -> all A.increasing(at) as b\n    .within(1h)\n    .emit(x: b.of)\n\n\
                pattern P = B as a -> all A.decreasing(took) as b within 1h\n\n\
                stream J = join(A, B)\n    .on(A.at == B.at)\n    .window(1m)\n    .emit(x: A.of)\n";
    let load = |program: &varpulis_core::ast::Program| {
        let (said, program) = validate_to_load(code, program, &HostFunctions::default());
        assert!(!said.has_errors(), "{:?}", said.diagnostics);
        program
    };
    let once = load(&parse(code).unwrap());
    assert_eq!(format!("{once:?}").matches("OfTimes").count(), 11);
    assert_eq!(load(&once), once);
}
