//! Integration tests for .enrich() — external connector enrichment
//!
//! Tests cover:
//! 1. Parser: VPL with .enrich() parses correctly
//! 2. Validation: connector compatibility checks
//! 3. Engine: .enrich() compiles and loads
//! 4. Cache: TTL expiry, max entries eviction, hit/miss stats

use std::collections::HashMap;
use std::time::Duration;

use varpulis_core::ast::*;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::enrichment::EnrichmentCache;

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

#[tokio::test]
async fn test_enrich_engine_loads() {
    use tokio::sync::mpsc;
    use varpulis_runtime::engine::Engine;

    let code = r#"
        connector API = http(url: "https://example.com/api")
        stream Enriched = Event as e
            .enrich(API, key: e.id, fields: [name, category], cache_ttl: 5m)
            .emit()
    "#;

    let program = parse(code).expect("parse");
    let (tx, _rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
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
#[tokio::test]
async fn an_enrich_duration_is_read_as_written_or_refused() {
    use tokio::sync::mpsc;
    use varpulis_runtime::engine::Engine;

    let load = |args: &str| {
        let code = format!(
            "const T = 2s\nconnector API = http(url: \"https://example.com/api\")\n\
             stream Enriched = Event\n    .enrich(API, key: id, fields: [name], {args})\n    .emit()\n"
        );
        let program = parse(&code).expect("parse");
        let (tx, _rx) = mpsc::channel(16);
        let mut engine = Engine::new(tx);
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

#[tokio::test]
async fn test_enrich_requires_compatible_connector() {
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

// ============================================================================
// Cache unit tests
// ============================================================================

#[test]
fn test_cache_insert_and_get() {
    let cache = EnrichmentCache::new(Duration::from_mins(1));

    let mut fields = HashMap::new();
    fields.insert("name".to_string(), Value::str("Alice"));
    fields.insert("age".to_string(), Value::Int(30));

    cache.insert("user:123".to_string(), fields.clone());

    let result = cache.get("user:123");
    assert!(result.is_some());
    let retrieved = result.unwrap();
    assert_eq!(retrieved.get("name"), Some(&Value::str("Alice")));
    assert_eq!(retrieved.get("age"), Some(&Value::Int(30)));
}

#[test]
fn test_cache_miss_on_unknown_key() {
    let cache = EnrichmentCache::new(Duration::from_mins(1));
    assert!(cache.get("nonexistent").is_none());
}

#[test]
fn test_cache_ttl_expiry() {
    let cache = EnrichmentCache::new(Duration::from_millis(10));

    let mut fields = HashMap::new();
    fields.insert("name".to_string(), Value::str("Bob"));
    cache.insert("user:456".to_string(), fields);

    // Wait for TTL to expire
    std::thread::sleep(Duration::from_millis(20));

    assert!(
        cache.get("user:456").is_none(),
        "Expired entry should not be returned"
    );
}

#[test]
fn test_cache_stats() {
    let cache = EnrichmentCache::new(Duration::from_mins(1));

    let mut fields = HashMap::new();
    fields.insert("name".to_string(), Value::str("Carol"));
    cache.insert("user:789".to_string(), fields);

    // 1 hit
    cache.get("user:789");
    // 1 miss
    cache.get("nonexistent");

    let (hits, misses) = cache.stats();
    assert_eq!(hits, 1);
    assert_eq!(misses, 1);
}

#[test]
fn test_cache_eviction_at_capacity() {
    let cache = EnrichmentCache::new(Duration::from_hours(1));

    // Insert enough entries to trigger eviction
    for i in 0..100_010 {
        let mut fields = HashMap::new();
        fields.insert("value".to_string(), Value::Int(i));
        cache.insert(format!("key:{i}"), fields);
    }

    // Verify no panics and latest entry is still accessible
    let result = cache.get("key:100009");
    assert!(result.is_some(), "Latest entry should still be accessible");
}

/// The load registers every connector before the streams, so an `.enrich()`
/// reads a connector declared below it. It found none there: the stream
/// had no provider, and every event went on without its lookup, with a
/// warning per event. Here the lookup is made, and fails on a port nothing
/// listens on: the event says so, and takes the fallback as written (it
/// was null whatever the program wrote).
#[tokio::test]
async fn an_enrich_reads_a_connector_declared_below_it() {
    use tokio::sync::mpsc;
    use varpulis_runtime::engine::Engine;
    use varpulis_runtime::Event;

    let stream = "stream Enriched = Event\n    \
                  .enrich(API, key: id, fields: [name], timeout: 2s, fallback: \"none\")\n    \
                  .emit(id: id, name: name, status: enrich_status)\n";
    let connector = "connector API = http(url: \"http://127.0.0.1:9/lookup\")\n";
    for code in [
        format!("{connector}{stream}"),
        format!("{stream}{connector}"),
    ] {
        let program = parse(&code).expect("parse");
        let (tx, mut rx) = mpsc::channel(16);
        let mut engine = Engine::new(tx);
        engine.load(&program).expect("load");
        engine
            .process(Event::new("Event").with_field("id", 7i64))
            .await
            .expect("process");
        let out = rx.try_recv().expect("one event");
        assert_eq!(out.get("status"), Some(&Value::str("error")), "{code}");
        assert_eq!(out.get("name"), Some(&Value::str("none")), "{code}");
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

// ============================================================================
// A key without a value
// ============================================================================

/// A lookup service on a port the system picks, for the tests that count
/// lookups: it answers each request with `{"name": "found"}`, and keeps the
/// key each request asked for.
async fn lookup_service() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}/", listener.local_addr().expect("address"));
    let keys = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let asked = std::sync::Arc::clone(&keys);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            // The request line and its headers, at most 4 KiB.
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|end| end == b"\r\n\r\n") && request.len() < 4096 {
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => request.extend_from_slice(&chunk[..n]),
                }
            }
            // `GET /?key=<key> HTTP/1.1`
            let request = String::from_utf8_lossy(&request);
            let key = request
                .split_whitespace()
                .nth(1)
                .and_then(|target| target.split_once("key="))
                .map_or("", |(_, key)| key);
            asked.lock().unwrap().push(key.to_string());
            let body = r#"{"name": "found"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });
    (url, keys)
}

/// Events through `.enrich(Api, key: user, ...)`, numbered `n` from 1, each
/// with its `user` or without one: the keys the lookup service was asked
/// for, the `n`, `name` and `enrich_status` of each event the stream emits,
/// and the values it left out.
async fn enrich_each(
    fallback: &str,
    users: Vec<Option<Value>>,
) -> (Vec<String>, Vec<[Option<Value>; 3]>, u64) {
    use tokio::sync::mpsc;
    use varpulis_runtime::engine::Engine;
    use varpulis_runtime::Event;

    let (url, keys) = lookup_service().await;
    let code = format!(
        "connector Api = http(url: \"{url}\")\n\nstream S = Input\n    \
         .enrich(Api, key: user, fields: [name], timeout: 1s{fallback})\n    \
         .emit(n: n, name: name, status: enrich_status)\n"
    );
    let program = parse(&code).expect("parse");
    let (tx, mut rx) = mpsc::channel(16);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    let mut n = 0;
    for user in users {
        n += 1;
        let mut event = Event::new("Input").with_field("n", Value::Int(n));
        if let Some(user) = user {
            event = event.with_field("user", user);
        }
        engine.process(event).await.expect("process");
    }
    let mut emitted = Vec::new();
    while let Ok(event) = rx.try_recv() {
        emitted.push(["n", "name", "status"].map(|field| event.get(field).cloned()));
    }
    let asked = keys.lock().unwrap().clone();
    (asked, emitted, engine.loss_counters().values_left_out)
}

/// Four events, the first and the third with a `user`, `a` and `b`, the
/// second and the fourth without.
async fn enrich_four(fallback: &str) -> (Vec<String>, Vec<[Option<Value>; 3]>, u64) {
    let users = vec![Some(Value::str("a")), None, Some(Value::str("b")), None];
    enrich_each(fallback, users).await
}

/// The `n`, `name` and `enrich_status` of an event an `.enrich()` emits.
fn enriched(n: i64, name: &str, status: &str) -> [Option<Value>; 3] {
    [
        Some(Value::Int(n)),
        Some(Value::str(name)),
        Some(Value::str(status)),
    ]
}

/// A key without a value looks nothing up and caches nothing: each event
/// without a `user` goes on as after a failed lookup, with the fallback
/// and `enrich_status` "error", the second of them as the first. The
/// service is asked for `a` and `b` alone, and each key without a value
/// counts once in `values_left_out`.
#[tokio::test]
async fn a_key_without_a_value_takes_the_fallback_and_looks_nothing_up() {
    let (asked, emitted, left_out) = enrich_four(", fallback: \"none\"").await;
    assert_eq!(asked, ["a", "b"]);
    assert_eq!(
        emitted,
        [
            enriched(1, "found", "ok"),
            enriched(2, "none", "error"),
            enriched(3, "found", "ok"),
            enriched(4, "none", "error"),
        ]
    );
    assert_eq!(left_out, 2);
}

/// Without a fallback, an event whose key has no value goes no further, as
/// after a failed lookup, and nothing is looked up for it.
#[tokio::test]
async fn a_key_without_a_value_drops_its_event_without_a_fallback() {
    let (asked, emitted, left_out) = enrich_four("").await;
    assert_eq!(asked, ["a", "b"]);
    let numbers: Vec<_> = emitted.iter().map(|[n, _, _]| n.clone()).collect();
    assert_eq!(numbers, [Some(Value::Int(1)), Some(Value::Int(3))]);
    assert_eq!(left_out, 2);
}

/// A key is text, as a topic is: a string as it is, and an integer, a float
/// and a boolean as `to_string` writes them. Null, as a JSON `null`
/// decodes, a list, a map, a timestamp and a duration are a key without a
/// value: nothing is looked up or cached for them, each goes on with the
/// fallback and `enrich_status` "error", and counts once in
/// `values_left_out`. Two values with the same text are one key: the
/// string `"-7"` after the integer -7 is read from the cache.
#[tokio::test]
async fn a_key_is_text_and_another_value_looks_nothing_up() {
    let users = vec![
        Some(Value::Null),
        Some(Value::str("a")),
        Some(Value::Int(-7)),
        Some(Value::Float(2.5)),
        Some(Value::Bool(true)),
        Some(Value::array(vec![Value::str("a")])),
        Some(Value::map(
            std::iter::once((std::sync::Arc::from("a"), Value::Int(1))).collect(),
        )),
        Some(Value::Timestamp(0)),
        Some(Value::Duration(1_000_000_000)),
        Some(Value::str("-7")),
        Some(Value::Null),
    ];
    let (asked, emitted, left_out) = enrich_each(", fallback: \"none\"", users).await;
    assert_eq!(asked, ["a", "-7", "2.5", "true"]);
    assert_eq!(
        emitted,
        [
            enriched(1, "none", "error"),
            enriched(2, "found", "ok"),
            enriched(3, "found", "ok"),
            enriched(4, "found", "ok"),
            enriched(5, "found", "ok"),
            enriched(6, "none", "error"),
            enriched(7, "none", "error"),
            enriched(8, "none", "error"),
            enriched(9, "none", "error"),
            enriched(10, "found", "cached"),
            enriched(11, "none", "error"),
        ]
    );
    assert_eq!(left_out, 6);
}
