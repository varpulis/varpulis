//! What the parser, the validator and the load read of an `.enrich()`: its
//! arguments, the connector it names, its durations.

use varpulis_core::ast::*;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;

// ============================================================================
// Parser tests
// ============================================================================

#[test]
fn test_enrich_parses_full_params() {
    let code = r#"
        connector WeatherAPI = http(url: "https://api.weather.com/v1")
        stream Enriched = Temperature as t
            .enrich(WeatherAPI, key: t.city, fields: [forecast, humidity], cache_ttl: 5m, timeout: 2s, fallback: "unknown")
            .emit(city: t.city)
    "#;

    let program = parse(code).expect("parse should succeed");
    let stmts = &program.statements;
    assert!(stmts.len() >= 2, "Expected at least 2 statements");

    // Find the stream declaration
    let stream_stmt = stmts
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { .. }))
        .expect("stream decl");

    if let Stmt::StreamDecl { ops, .. } = &stream_stmt.node {
        let enrich_op = ops
            .iter()
            .find(|op| matches!(op, StreamOp::Enrich(_)))
            .expect("should have Enrich op");

        if let StreamOp::Enrich(spec) = enrich_op {
            assert_eq!(spec.connector_name, "WeatherAPI");
            assert_eq!(spec.fields, vec!["forecast", "humidity"]);
            assert!(spec.cache_ttl.is_some());
            assert!(spec.timeout.is_some());
            // The literal as written: it was read as an identifier, and
            // the fallback was null.
            assert_eq!(spec.fallback, Some(Expr::Str("unknown".into())));
        }
    } else {
        panic!("Expected StreamDecl");
    }
}

#[test]
fn test_enrich_parses_minimal_params() {
    let code = r#"
        connector MyAPI = http(url: "https://example.com")
        stream Enriched = Event as e
            .enrich(MyAPI, key: e.id, fields: [name])
            .emit()
    "#;

    let program = parse(code).expect("parse should succeed");
    let stream_stmt = program
        .statements
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { .. }))
        .expect("stream decl");

    if let Stmt::StreamDecl { ops, .. } = &stream_stmt.node {
        let enrich_op = ops
            .iter()
            .find(|op| matches!(op, StreamOp::Enrich(_)))
            .expect("should have Enrich op");

        if let StreamOp::Enrich(spec) = enrich_op {
            assert_eq!(spec.connector_name, "MyAPI");
            assert_eq!(spec.fields, vec!["name"]);
            assert!(spec.cache_ttl.is_none());
            assert!(spec.timeout.is_none());
            assert!(spec.fallback.is_none());
        }
    }
}

#[test]
fn test_enrich_parses_multiple_fields() {
    let code = r#"
        connector DB = database(url: "postgres://localhost/test", query: "SELECT * FROM users WHERE id = $1")
        stream WithUser = Order as o
            .enrich(DB, key: o.user_id, fields: [name, email, tier, country])
            .emit()
    "#;

    let program = parse(code).expect("parse should succeed");
    let stream_stmt = program
        .statements
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { .. }))
        .expect("stream decl");

    if let Stmt::StreamDecl { ops, .. } = &stream_stmt.node {
        let enrich_op = ops
            .iter()
            .find(|op| matches!(op, StreamOp::Enrich(_)))
            .expect("should have Enrich op");

        if let StreamOp::Enrich(spec) = enrich_op {
            assert_eq!(spec.fields, vec!["name", "email", "tier", "country"]);
        }
    }
}

#[test]
fn test_enrich_chained_with_where_emit() {
    let code = r#"
        connector Redis = redis(url: "redis://localhost:6379")
        stream Premium = Click as c
            .enrich(Redis, key: c.user_id, fields: [user_tier, prefs], cache_ttl: 10m)
            .where(user_tier == "premium")
            .emit(user: c.user_id, tier: user_tier)
    "#;

    let program = parse(code).expect("parse should succeed");
    let stream_stmt = program
        .statements
        .iter()
        .find(|s| matches!(&s.node, Stmt::StreamDecl { .. }))
        .expect("stream decl");

    if let Stmt::StreamDecl { ops, .. } = &stream_stmt.node {
        let op_types: Vec<&str> = ops
            .iter()
            .map(|op| match op {
                StreamOp::Enrich(_) => "enrich",
                StreamOp::Where(_) => "where",
                StreamOp::Emit { .. } => "emit",
                _ => "other",
            })
            .collect();
        assert_eq!(op_types, vec!["enrich", "where", "emit"]);
    }
}

// ============================================================================
// Engine load tests
// ============================================================================

#[test]
fn test_enrich_engine_loads() {
    let code = r#"
        connector API = http(url: "https://example.com/api")
        stream Enriched = Event as e
            .enrich(API, key: e.id, fields: [name, category], cache_ttl: 5m)
            .emit()
    "#;

    let program = parse(code).expect("parse");
    let mut engine = Engine::new_sync();
    let result = engine.load(&program);

    assert!(
        result.is_ok(),
        "Engine should load .enrich() program successfully, got: {:?}",
        result.err()
    );

    assert!(
        engine.stream_names().contains(&"Enriched"),
        "Stream 'Enriched' should be registered"
    );
}

/// `.enrich()` reads its timeout and its cache's time to live once, at
/// load, as every duration argument is read. A timeout that was not a
/// duration literal was 5 seconds, and such a time to live turned the cache
/// off: they are refused, and a constant that holds a duration is read.
#[test]
fn an_enrich_duration_is_read_as_written_or_refused() {
    let load = |args: &str| {
        let code = format!(
            "const T = 2s\nconnector API = http(url: \"https://example.com/api\")\n\
             stream Enriched = Event\n    .enrich(API, key: id, fields: [name], {args})\n    .emit()\n"
        );
        let program = parse(&code).expect("parse");
        let mut engine = Engine::new_sync();
        engine.load(&program).map_err(|e| e.to_string())
    };
    for (args, written) in [
        ("timeout: 5", "`.enrich(..., timeout: 5)`"),
        ("timeout: \"2s\"", "`.enrich(..., timeout: \"2s\")`"),
        ("cache_ttl: 300", "`.enrich(..., cache_ttl: 300)`"),
    ] {
        let refused = load(args).expect_err(args);
        assert!(refused.contains(written), "{args}: {refused}");
    }
    load("timeout: T, cache_ttl: 2 * T").expect("a constant and a duration expression");
}

/// The validator refuses what the load would: an `.enrich()` timeout of
/// zero times every lookup out.
#[test]
fn an_enrich_timeout_of_zero_is_refused() {
    let code = r#"
        connector API = http(url: "https://example.com/api")
        stream Enriched = Event
            .enrich(API, key: id, fields: [name], timeout: 0s, cache_ttl: 5)
            .emit()
    "#;
    let program = parse(code).expect("parse");
    let found = varpulis_core::validate::validate(code, &program);
    let messages: Vec<&str> = found
        .diagnostics
        .iter()
        .map(|d| d.message.as_str())
        .collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("every lookup would time out")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m.contains("`.enrich(..., cache_ttl: 5)`")),
        "{messages:?}"
    );
}

/// Each argument once: a second `timeout:` replaced the first.
#[test]
fn an_enrich_argument_given_twice_is_refused() {
    let code = "connector API = http(url: \"https://example.com/api\")\n\
                stream E = Event\n    .enrich(API, key: id, fields: [name], timeout: 1s, timeout: 2s)\n    .emit()\n";
    let refused = parse(code).expect_err("twice").to_string();
    assert!(refused.contains("is given `timeout:` twice"), "{refused}");
}

#[test]
fn test_enrich_requires_compatible_connector() {
    let code = r#"
        connector MqttSource = mqtt(url: "mqtt://localhost:1883")
        stream Bad = Event as e
            .enrich(MqttSource, key: e.id, fields: [name])
            .emit()
    "#;

    let program = parse(code).expect("parse");
    let diagnostics = varpulis_core::validate::validate(code, &program);
    // Should contain error for incompatible connector type
    let has_error = diagnostics
        .diagnostics
        .iter()
        .any(|d| d.message.contains("E032") || d.message.contains("not compatible"));
    assert!(
        has_error,
        "Should reject mqtt connector for .enrich(), got diagnostics: {:?}",
        diagnostics.diagnostics
    );
}

/// The load registers every connector before the streams, so an `.enrich()`
/// reads a connector declared below it.
#[test]
fn an_enrich_reads_a_connector_declared_below_it() {
    let stream = "stream Enriched = Event\n    \
                  .enrich(API, key: id, fields: [name], timeout: 10s, fallback: \"none\")\n    \
                  .emit(id: id, name: name, status: enrich_status)\n";
    let connector = "connector API = http(url: \"http://127.0.0.1:9/lookup\")\n";
    for code in [
        format!("{connector}{stream}"),
        format!("{stream}{connector}"),
    ] {
        let program = parse(&code).expect("parse");
        let loaded = Engine::new_sync().load(&program);
        assert!(loaded.is_ok(), "{code}: {loaded:?}");
    }
}

/// `check` names `http`, the one type `.enrich()` reads: `database` and
/// `redis` were offered, and the load then refused them (E032).
#[test]
fn an_enrich_from_a_connector_it_does_not_read_is_refused() {
    for (connector, ty) in [
        ("database(url: \"postgres://localhost/test\")", "database"),
        ("redis(url: \"redis://localhost:6379\")", "redis"),
    ] {
        let code = format!(
            "connector Store = {connector}\nstream Enriched = Event\n    \
             .enrich(Store, key: id, fields: [name])\n    .emit()\n"
        );
        let program = parse(&code).expect("parse");
        let found = varpulis_core::validate::validate(&code, &program);
        let e032: Vec<_> = found
            .diagnostics
            .iter()
            .filter(|d| d.code == Some("E032"))
            .collect();
        assert_eq!(e032.len(), 1, "{ty}: {:?}", found.diagnostics);
        assert!(
            e032[0]
                .hint
                .as_deref()
                .is_some_and(|h| h.contains("(http)")),
            "{ty}: {:?}",
            e032[0]
        );
    }
}
