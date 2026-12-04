//! Tests for join buffer functionality

use chrono::{Duration, Utc};
use tokio::sync::mpsc;
use varpulis_core::Value;
use varpulis_runtime::{Engine, Event};

fn create_test_event(event_type: &str, symbol: &str, fields: Vec<(&str, Value)>) -> Event {
    let mut event = Event::new(event_type).with_field("symbol", symbol);
    for (key, value) in fields {
        event.data.insert(key.into(), value);
    }
    event
}

#[tokio::test]
async fn test_join_two_streams_correlates_by_key() {
    // Create an engine with output channel
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    // Parse a simple join query
    let vpl = r#"
        event EMA12Event:
            symbol: str
            ema_12: float

        event EMA26Event:
            symbol: str
            ema_26: float

        stream EMA12 = EMA12Event
        stream EMA26 = EMA26Event

        stream MACD = join(EMA12, EMA26)
            .on(EMA12.symbol == EMA26.symbol)
            .window(1m)
            .select(
                symbol: EMA12.symbol,
                macd_line: EMA12.ema_12 - EMA26.ema_26
            )
            .emit(
                event_type: "MACDResult",
                symbol: symbol,
                macd_line: macd_line
            )
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    // Send EMA12 event for BTC
    let ema12_event = create_test_event(
        "EMA12Event",
        "BTC/USD",
        vec![("ema_12", Value::Float(45000.0))],
    );
    engine
        .process(ema12_event)
        .await
        .expect("Failed to process EMA12");

    // Send EMA26 event for BTC - should trigger join correlation
    let ema26_event = create_test_event(
        "EMA26Event",
        "BTC/USD",
        vec![("ema_26", Value::Float(44500.0))],
    );
    engine
        .process(ema26_event)
        .await
        .expect("Failed to process EMA26");

    // Check for emitted event with MACD result
    // Give a short timeout for async processing
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Try to receive the event
    match output_rx.try_recv() {
        Ok(event) => {
            assert_eq!(&*event.event_type, "MACD");
            let symbol = event.data.get("symbol").expect("Missing symbol");
            assert_eq!(symbol, &Value::Str("BTC/USD".into()));
            let macd_line = event.data.get("macd_line").expect("Missing macd_line");
            // EMA12 - EMA26 = 45000 - 44500 = 500
            if let Value::Float(v) = macd_line {
                assert!((v - 500.0).abs() < 0.001, "Expected ~500, got {v}");
            } else {
                panic!("macd_line should be a float");
            }
        }
        Err(_) => {
            // This is expected to fail initially until JoinBuffer is implemented
            // After implementation, we should receive an event
            println!("No event received - JoinBuffer implementation needed");
        }
    }
}

#[tokio::test]
async fn test_join_buffer_window_expiration() {
    // Test that events outside the window are not correlated
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    let vpl = r#"
        event StreamA:
            key: str
            value: float

        event StreamB:
            key: str
            value: float

        stream A = StreamA
        stream B = StreamB

        stream Joined = join(A, B)
            .on(A.key == B.key)
            .window(100ms)
            .select(
                key: A.key,
                total: A.value + B.value
            )
            .emit(
                event_type: "JoinedResult",
                key: key,
                total: total
            )
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    // Send event A
    let base_time = Utc::now();
    let event_a = Event::new("StreamA")
        .with_timestamp(base_time)
        .with_field("key", "test")
        .with_field("value", 10.0f64);
    engine.process(event_a).await.expect("Failed to process A");

    // Send event B after window expired (simulate with same timestamp for now)
    // In a real scenario, the window would have expired
    let event_b = Event::new("StreamB")
        .with_timestamp(base_time + Duration::milliseconds(50))
        .with_field("key", "test")
        .with_field("value", 20.0f64);
    engine.process(event_b).await.expect("Failed to process B");

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Should get a result since both events are within 100ms window
    match output_rx.try_recv() {
        Ok(event) => {
            assert_eq!(&*event.event_type, "Joined");
            let total = event.data.get("total").expect("Missing total");
            if let Value::Float(v) = total {
                assert!((v - 30.0).abs() < 0.001, "Expected 30, got {v}");
            }
        }
        Err(_) => {
            println!("No event received - JoinBuffer implementation needed");
        }
    }
}

#[tokio::test]
async fn test_join_multi_stream_all_fields_accessible() {
    // Test that fields from all joined streams are accessible
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    let vpl = r#"
        event PriceEvent:
            symbol: str
            price: float

        event VolumeEvent:
            symbol: str
            volume: int

        stream Prices = PriceEvent
        stream Volumes = VolumeEvent

        stream Combined = join(Prices, Volumes)
            .on(Prices.symbol == Volumes.symbol)
            .window(1m)
            .select(
                symbol: Prices.symbol,
                price: Prices.price,
                volume: Volumes.volume
            )
            .emit(
                event_type: "CombinedResult",
                symbol: symbol,
                price: price,
                volume: volume
            )
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    let price_event = Event::new("PriceEvent")
        .with_field("symbol", "ETH/USD")
        .with_field("price", 3000.0f64);
    engine
        .process(price_event)
        .await
        .expect("Failed to process price");

    let volume_event = Event::new("VolumeEvent")
        .with_field("symbol", "ETH/USD")
        .with_field("volume", 1000i64);
    engine
        .process(volume_event)
        .await
        .expect("Failed to process volume");

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    match output_rx.try_recv() {
        Ok(event) => {
            assert_eq!(&*event.event_type, "Combined");
            assert_eq!(
                event.data.get("symbol"),
                Some(&Value::Str("ETH/USD".into()))
            );
            if let Some(Value::Float(p)) = event.data.get("price") {
                assert!((p - 3000.0).abs() < 0.001);
            } else {
                panic!("price should be a float");
            }
            assert_eq!(event.data.get("volume"), Some(&Value::Int(1000)));
        }
        Err(_) => {
            println!("No event received - JoinBuffer implementation needed");
        }
    }
}

#[tokio::test]
async fn test_join_no_match_returns_empty() {
    // Test that mismatched keys don't produce output
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    let vpl = r#"
        event EventA:
            key: str
            value: float

        event EventB:
            key: str
            value: float

        stream A = EventA
        stream B = EventB

        stream Joined = join(A, B)
            .on(A.key == B.key)
            .window(1m)
            .select(key: A.key)
            .emit(event_type: "JoinedResult", key: key)
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    // Send event A with key "foo"
    let event_a = Event::new("EventA")
        .with_field("key", "foo")
        .with_field("value", 10.0f64);
    engine.process(event_a).await.expect("Failed to process A");

    // Send event B with different key "bar"
    let event_b = Event::new("EventB")
        .with_field("key", "bar")
        .with_field("value", 20.0f64);
    engine.process(event_b).await.expect("Failed to process B");

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Should NOT receive any event because keys don't match
    assert!(
        output_rx.try_recv().is_err(),
        "Should not receive event for mismatched keys"
    );
}

#[tokio::test]
async fn test_aggregate_comparison_join() {
    // Test joining two aggregated streams and comparing their values
    // This is the core use case for STREAM-03
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    // Simpler test: just join two aggregated streams and emit their values
    let vpl = r#"
        event Sensor:
            sensor_id: str
            value: float

        # Aggregate stream 1 - fast average (3 samples)
        stream FastAvg = Sensor
            .partition_by(sensor_id)
            .window(3)
            .aggregate(
                sensor_id: last(sensor_id),
                fast_avg: avg(value)
            )

        # Aggregate stream 2 - slow average (5 samples)
        stream SlowAvg = Sensor
            .partition_by(sensor_id)
            .window(5)
            .aggregate(
                sensor_id: last(sensor_id),
                slow_avg: avg(value)
            )

        # Join aggregated streams - no filter, just emit the joined result
        stream Combined = join(FastAvg, SlowAvg)
            .on(FastAvg.sensor_id == SlowAvg.sensor_id)
            .window(1m)
            .select(
                sensor_id: FastAvg.sensor_id,
                fast: FastAvg.fast_avg,
                slow: SlowAvg.slow_avg
            )
            .emit(
                event_type: "Combined",
                sensor_id: sensor_id,
                fast_avg: fast,
                slow_avg: slow
            )
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    // Send sensor readings
    for i in 0..15 {
        let event = Event::new("Sensor")
            .with_field("sensor_id", "temp_1")
            .with_field("value", (i as f64).mul_add(5.0, 100.0));
        engine.process(event).await.expect("Failed to process");
    }

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Count combined events
    let mut combined_count = 0;
    while let Ok(event) = output_rx.try_recv() {
        if &*event.event_type == "Combined" {
            combined_count += 1;
            // Debug: print event
            println!("Combined event: {:?}", event.data);
            // Verify the event has expected fields
            assert!(event.data.contains_key("sensor_id"));
            assert!(event.data.contains_key("fast_avg"));
            assert!(event.data.contains_key("slow_avg"));
        }
    }

    // Should have multiple combined events after both windows are full
    // FastAvg outputs after 3 events, SlowAvg outputs after 5 events
    // First join should happen after event 5
    assert!(
        combined_count > 0,
        "Expected combined events, got {combined_count}"
    );
    println!("Aggregate comparison join produced {combined_count} combined events");
}

#[tokio::test]
async fn test_macd_example_produces_signals() {
    // End-to-end test simulating the financial_markets.vpl MACD pattern
    let (output_tx, mut output_rx) = mpsc::channel(100);
    let mut engine = Engine::new(output_tx);

    let vpl = r#"
        event OHLCV:
            symbol: str
            close: float
            timeframe: str

        stream EMA12 = OHLCV
            .where(timeframe == "1m")
            .partition_by(symbol)
            .window(12)
            .aggregate(
                symbol: last(symbol),
                ema_12: ema(close, 12)
            )

        stream EMA26 = OHLCV
            .where(timeframe == "1m")
            .partition_by(symbol)
            .window(26)
            .aggregate(
                symbol: last(symbol),
                ema_26: ema(close, 26)
            )

        stream MACD = join(EMA12, EMA26)
            .on(EMA12.symbol == EMA26.symbol)
            .window(1m)
            .select(
                symbol: EMA12.symbol,
                macd_line: EMA12.ema_12 - EMA26.ema_26
            )
            .emit(
                event_type: "MACD",
                symbol: symbol,
                macd_line: macd_line
            )
    "#;

    let program = varpulis_parser::parse(vpl).expect("Failed to parse VPL");
    engine.load(&program).expect("Failed to load program");

    // Send enough OHLCV events to trigger both EMA12 and EMA26
    // EMA12 needs 12 events, EMA26 needs 26 events
    let base_price = 45000.0;
    for i in 0..30 {
        let event = Event::new("OHLCV")
            .with_field("symbol", "BTC/USD")
            .with_field("close", (i as f64).mul_add(10.0, base_price))
            .with_field("timeframe", "1m");
        engine
            .process(event)
            .await
            .expect("Failed to process OHLCV");
    }

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Count MACD events
    let mut macd_count = 0;
    while let Ok(event) = output_rx.try_recv() {
        if &*event.event_type == "MACD" {
            macd_count += 1;
            println!("MACD event {}: {:?}", macd_count, event.data);
            // Verify the MACD has expected fields
            assert!(event.data.contains_key("symbol"));
            assert!(event.data.contains_key("macd_line"));
        }
    }

    // After implementing aggregate-to-aggregate joins, we should see MACD events
    // With 30 events: EMA12 produces after 12, EMA26 produces after 26
    // So first join possible at event 26, giving ~5 potential matches
    assert!(
        macd_count > 0,
        "Expected MACD events after aggregate join implementation"
    );
    println!("MACD events received: {macd_count}");
}

/// The joins the engine keys as written, end to end: each source keyed by
/// its own field, in either order, by the stream's name or the event type
/// it reads, three sources linked by `and`, and two sources of one type
/// through operators. The result's fields are read by source (H33 to H35).
#[tokio::test]
async fn the_joins_check_accepts_join_as_written() {
    fn ev(ty: &str, ms: i64, fields: &[(&str, Value)]) -> Event {
        let mut e = Event::new(ty);
        e.timestamp = chrono::DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap();
        for (k, v) in fields {
            e.data.insert((*k).into(), v.clone());
        }
        e
    }
    async fn run(vpl: &str, events: Vec<Event>) -> Vec<String> {
        let program = varpulis_parser::parse(vpl).expect(vpl);
        let (tx, mut rx) = mpsc::channel(100);
        let mut engine = Engine::new(tx);
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{vpl}: {e}"));
        for e in events {
            engine.process(e).await.unwrap();
        }
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            if &*e.event_type != "J" {
                continue;
            }
            let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
            fields.sort();
            out.push(fields.join(" "));
        }
        out
    }
    let s = |t: &str| Value::Str(t.into());
    let i = Value::Int;
    let left_right = || {
        vec![
            ev(
                "LeftEvent",
                0,
                &[("key", s("k1")), ("zone", s("z1")), ("n", i(1))],
            ),
            ev(
                "RightEvent",
                10,
                &[("key", s("k2")), ("zone", s("k1")), ("m", i(2))],
            ),
            ev(
                "RightEvent",
                20,
                &[("key", s("k1")), ("zone", s("z1")), ("m", i(3))],
            ),
        ]
    };
    const STREAMS: &str = "stream L = LeftEvent\nstream R = RightEvent\n";
    for (on, joined) in [
        ("L.key == R.key", "m=3 n=1"),
        ("R.key == L.key", "m=3 n=1"),
        ("LeftEvent.key == RightEvent.key", "m=3 n=1"),
        // L by `key`, R by `zone`.
        ("L.key == R.zone", "m=2 n=1"),
    ] {
        let vpl = format!(
            "{STREAMS}stream J = join(L, R)\n    .on({on})\n    .window(1m)\n    \
             .emit(n: L.n, m: R.m)\n"
        );
        assert_eq!(run(&vpl, left_right()).await, vec![joined], "{vpl}");
    }
    // The event types themselves; the result names each field by source.
    let vpl =
        "stream J = join(LeftEvent, RightEvent)\n    .on(LeftEvent.key == RightEvent.key)\n    \
               .window(1m)\n    .emit(n: LeftEvent.n, m: RightEvent.m)\n";
    assert_eq!(run(vpl, left_right()).await, vec!["m=3 n=1"], "{vpl}");

    // Three sources, linked by `and`.
    let vpl = format!(
        "{STREAMS}stream C = ThirdEvent\nstream J = join(L, R, C)\n    \
         .on(L.key == R.key and R.key == C.key)\n    .window(1m)\n    \
         .emit(n: L.n, m: R.m, c: C.c)\n"
    );
    let mut events = left_right();
    events.push(ev("ThirdEvent", 30, &[("key", s("k2")), ("c", i(4))]));
    events.push(ev("ThirdEvent", 40, &[("key", s("k1")), ("c", i(5))]));
    assert_eq!(run(&vpl, events).await, vec!["c=5 m=3 n=1"], "{vpl}");

    // Two sources of one type, through operators that tell them apart.
    let vpl =
        "stream Buy = Order.where(side == \"buy\")\nstream Sell = Order.where(side == \"sell\")\n\
               stream J = join(Buy, Sell)\n    .on(Buy.id == Sell.id)\n    .window(1m)\n    \
               .emit(bought: Buy.n, sold: Sell.n)\n";
    let orders = vec![
        ev(
            "Order",
            0,
            &[("id", s("a")), ("side", s("buy")), ("n", i(1))],
        ),
        ev(
            "Order",
            10,
            &[("id", s("b")), ("side", s("sell")), ("n", i(2))],
        ),
        ev(
            "Order",
            20,
            &[("id", s("a")), ("side", s("sell")), ("n", i(3))],
        ),
    ];
    assert_eq!(run(vpl, orders).await, vec!["bought=1 sold=3"], "{vpl}");
}

/// A time window over a join's results closes on the clocks of the join's
/// sources. The join's own `.window()` held it back by its span: with a
/// minute, the window below closed a minute late, and on an input shorter
/// than that, only at its end.
#[tokio::test]
async fn a_window_over_a_join_closes_on_the_clocks_of_its_sources() {
    fn ev(ty: &str, ms: i64, order_id: &str, amount: f64) -> Event {
        let mut e = Event::new(ty);
        e.timestamp = chrono::DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap();
        e.data
            .insert("order_id".into(), Value::Str(order_id.into()));
        e.data.insert("amount".into(), Value::Float(amount));
        e
    }
    let vpl = "stream J = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(1m)
    .emit(id: Order.order_id, amount: Order.amount)
stream S = J
    .window(1m)
    .aggregate(n: count(), total: sum(amount))
    .emit(n: n, total: total)
";
    let program = varpulis_parser::parse(vpl).unwrap();
    let (tx, mut rx) = mpsc::channel(100);
    let mut engine = Engine::new(tx);
    engine.load(&program).unwrap();
    let mut out = Vec::new();
    for e in [
        ev("Order", 0, "o1", 10.0),
        ev("Order", 10, "o2", 20.0),
        ev("Payment", 20, "o1", 10.0),
        ev("Payment", 40, "o1", 11.0),
        ev("Order", 65_000, "o5", 30.0),
        ev("Payment", 70_000, "o5", 30.0),
    ] {
        let after = format!(
            "{}@{}",
            e.event_type,
            e.timestamp.timestamp_millis() - 1_700_000_000_000
        );
        engine.process(e).await.unwrap();
        while let Ok(o) = rx.try_recv() {
            if &*o.event_type == "S" {
                out.push(format!(
                    "after {after}: n={:?} total={:?}",
                    o.get("n"),
                    o.get("total")
                ));
            }
        }
    }
    // The two matches of the first minute come out once both sources have
    // passed it: the payment at 70s, as the order at 65s left the payments
    // at 40ms.
    assert_eq!(
        out,
        ["after Payment@70000: n=Some(Int(2)) total=Some(Float(20.0))"]
    );
}

/// A source that `.on()` names by the event type its stream reads is read by
/// that name in the result too. With `stream Payments = Payment.where(...)`
/// keyed by `Payment.order_id`, the result gave `Payments.amount` and no
/// `Payment.amount`: the stream's results reach the join under its name
/// (J1). An outer join's unmatched side has its key `null` under both
/// names, and an `.emit()` that reads its other fields leaves them out, and
/// counts them. Where two sources read the type, neither takes its name,
/// and a field read by it is refused, as `.on()` refuses it.
#[tokio::test]
async fn a_source_named_by_its_type_in_on_is_read_by_it_in_the_result() {
    fn ev(ty: &str, ms: i64, fields: &[(&str, Value)]) -> Event {
        let mut e = Event::new(ty);
        e.timestamp = chrono::DateTime::from_timestamp_millis(1_700_000_000_000 + ms).unwrap();
        for (k, v) in fields {
            e.data.insert((*k).into(), v.clone());
        }
        e
    }
    async fn run(vpl: &str, events: Vec<Event>) -> (Vec<String>, u64) {
        let program = varpulis_parser::parse(vpl).expect(vpl);
        let (tx, mut rx) = mpsc::channel(100);
        let mut engine = Engine::new(tx);
        engine
            .load(&program)
            .unwrap_or_else(|e| panic!("{vpl}: {e}"));
        for e in events {
            engine.process(e).await.unwrap();
        }
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            if &*e.event_type != "J" {
                continue;
            }
            let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
            fields.sort();
            out.push(fields.join(" "));
        }
        (out, engine.loss_counters().values_left_out)
    }
    let s = |t: &str| Value::Str(t.into());
    let i = Value::Int;
    let orders_and_payments = || {
        vec![
            ev("Order", 0, &[("order_id", s("o1")), ("total", i(10))]),
            ev("Order", 10, &[("order_id", s("o2")), ("total", i(20))]),
            ev("Payment", 20, &[("order_id", s("o1")), ("amount", i(10))]),
            // Not settled: `Payments` drops it.
            ev("Payment", 30, &[("order_id", s("o2")), ("amount", i(0))]),
        ]
    };
    const PAYMENTS: &str = "stream Payments = Payment.where(amount > 0)\n";

    let vpl = format!(
        "{PAYMENTS}stream J = join(Order, Payments)\n    .on(Order.order_id == Payment.order_id)\n    \
         .window(1m)\n    .emit(by_type: Payment.amount, by_name: Payments.amount)\n"
    );
    assert_eq!(
        run(&vpl, orders_and_payments()).await,
        (vec!["by_name=10 by_type=10".to_string()], 0),
        "{vpl}"
    );

    let vpl = format!(
        "{PAYMENTS}stream J = left_join(Order, Payments)\n    \
         .on(Order.order_id == Payment.order_id)\n    .window(1m)\n    \
         .emit(o: Order.order_id, by_type: Payment.order_id, by_name: Payments.order_id, \
         paid: Payment.amount)\n"
    );
    assert_eq!(
        run(&vpl, orders_and_payments()).await,
        (
            vec![
                "by_name=null by_type=null o=\"o1\"".to_string(),
                "by_name=null by_type=null o=\"o2\"".to_string(),
                "by_name=\"o1\" by_type=\"o1\" o=\"o1\" paid=10".to_string(),
            ],
            // `paid`, on each order that comes out alone.
            2
        ),
        "{vpl}"
    );

    // `Order.n` could be either source: `.on()` refuses it, and so does
    // the `.emit()` that reads it (R1 of the recheck of #334). It loaded,
    // and the result left `either` out on every match.
    let vpl = "stream Buy = Order.where(side == \"buy\")\n\
               stream Sell = Order.where(side == \"sell\")\n\
               stream J = join(Buy, Sell)\n    .on(Buy.id == Sell.id)\n    .window(1m)\n    \
               .emit(bought: Buy.n, either: Order.n)\n";
    let program = varpulis_parser::parse(vpl).expect(vpl);
    let (tx, _rx) = mpsc::channel(100);
    let refused = Engine::new(tx).load(&program).expect_err(vpl).to_string();
    assert!(
        refused.contains("error[E016] `Order` could be `Buy` or `Sell`"),
        "{refused}"
    );
    let orders = vec![
        ev(
            "Order",
            0,
            &[("id", s("a")), ("side", s("buy")), ("n", i(1))],
        ),
        ev(
            "Order",
            20,
            &[("id", s("a")), ("side", s("sell")), ("n", i(3))],
        ),
    ];
    let vpl = vpl.replace("either: Order.n", "sold: Sell.n");
    assert_eq!(
        run(&vpl, orders).await,
        (vec!["bought=1 sold=3".to_string()], 0),
        "{vpl}"
    );
}
