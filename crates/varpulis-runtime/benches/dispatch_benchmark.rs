//! Pipeline dispatch benchmark — measures the per-event cost of
//! `engine.process_batch_sync` on scenario 02's shape WITHOUT Kafka.
//!
//! This isolates the engine's pipeline dispatch overhead from Kafka
//! consumer/producer I/O, network, and JSON serialization. The gap
//! between this number and the Criterion columnar-agg bench tells us
//! how much time the per-event dispatch machinery eats.
//!
//! The `session_window` group is the engine on session windows by key.
//!
//! ```sh
//! cargo bench -p varpulis-runtime --features arrow \
//!     --bench dispatch_benchmark
//! ```

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;

fn make_scenario_02_events(n: usize, n_devices: usize) -> Vec<Event> {
    let base_ms = 1_775_990_400_000i64;
    (0..n)
        .map(|i| {
            let dev = i % n_devices;
            let ts_ms = base_ms + (i as i64) * 10;
            let ts = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ts_ms).unwrap();
            Event::new("Reading")
                .with_timestamp(ts)
                .with_field("ts", Value::Int(ts_ms))
                .with_field("device_id", Value::Str(format!("dev_{dev}").into()))
                .with_field("temperature", Value::Float(20.0 + (i % 30) as f64 * 0.5))
        })
        .collect()
}

fn make_engine() -> Engine {
    let source = r"
        event Reading:
            ts: int
            device_id: str
            temperature: float

        stream DeviceAgg = Reading
            .partition_by(device_id)
            .window(1s)
            .aggregate(
                s: sum(temperature),
                a: avg(temperature),
                mn: min(temperature),
                mx: max(temperature)
            )
            .emit(device_id: device_id, s: s, a: a, mn: mn, mx: mx)
    ";
    let program = parse(source).expect("VPL parse failed");
    let mut engine = Engine::new_sync();
    engine.load(&program).expect("engine load failed");
    engine
}

fn make_engine_noop() -> Engine {
    // Minimal pipeline: event type declared but no operations at all.
    // Measures the pure dispatch loop cost: Arc::new, VecDeque, route
    // lookup, stream lookup, Vec alloc per call, etc.
    let source = r"
        event Reading:
            ts: int
            device_id: str
            temperature: float

        stream PassThrough = Reading
    ";
    let program = parse(source).expect("VPL parse failed");
    let mut engine = Engine::new_sync();
    engine.load(&program).expect("engine load failed");
    engine
}

fn make_engine_filter() -> Engine {
    // One cheap op (filter expression evaluation). Measures dispatch +
    // one expression eval per event.
    let source = r"
        event Reading:
            ts: int
            device_id: str
            temperature: float

        stream Filtered = Reading
            .where(temperature > 0.0)
    ";
    let program = parse(source).expect("VPL parse failed");
    let mut engine = Engine::new_sync();
    engine.load(&program).expect("engine load failed");
    engine
}

fn bench_dispatch(c: &mut Criterion) {
    let events_100k = make_scenario_02_events(100_000, 100);

    let mut group = c.benchmark_group("dispatch");

    // A. Pure dispatch plumbing — no ops. Baseline for the loop itself.
    group.bench_with_input(
        BenchmarkId::new("noop", "100k"),
        &events_100k,
        |b, events| {
            b.iter_batched(
                make_engine_noop,
                |mut engine| {
                    engine
                        .process_batch_sync(events.clone())
                        .expect("batch sync should not fail");
                    black_box(&engine);
                },
                criterion::BatchSize::LargeInput,
            );
        },
    );

    // B. Dispatch + one filter expression per event.
    group.bench_with_input(
        BenchmarkId::new("filter_only", "100k"),
        &events_100k,
        |b, events| {
            b.iter_batched(
                make_engine_filter,
                |mut engine| {
                    engine
                        .process_batch_sync(events.clone())
                        .expect("batch sync should not fail");
                    black_box(&engine);
                },
                criterion::BatchSize::LargeInput,
            );
        },
    );

    // C. Full scenario 02 pipeline: fused window+agg + emit.
    group.bench_with_input(
        BenchmarkId::new("scenario02", "100k"),
        &events_100k,
        |b, events| {
            b.iter_batched(
                make_engine,
                |mut engine| {
                    engine
                        .process_batch_sync(events.clone())
                        .expect("batch sync should not fail");
                    black_box(&engine);
                },
                criterion::BatchSize::LargeInput,
            );
        },
    );

    group.finish();
}

/// `count` readings of five sensors, in bursts of `burst` a second apart, `gap`
/// seconds between two bursts: past the session's gap, each burst is one
/// session per sensor.
fn make_session_events(count: usize, burst: usize, gap: i64) -> Vec<Event> {
    let mut secs = 1_775_990_400i64;
    (0..count)
        .map(|i| {
            let ts = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0).unwrap();
            secs += if (i + 1) % burst == 0 { gap } else { 1 };
            Event::new("SensorReading")
                .with_timestamp(ts)
                .with_field("sensor_id", Value::Str(format!("S{}", i % 5).into()))
                .with_field("temperature", Value::Float(50.0 + (i as f64 * 0.7) % 100.0))
        })
        .collect()
}

/// Session windows by key, one event at a time: the event after a gap closes
/// the sessions of the burst before it.
fn bench_session_window(c: &mut Criterion) {
    let program = parse(
        r"
        event SensorReading:
            sensor_id: str
            temperature: float

        stream SessionStats = SensorReading
            .partition_by(sensor_id)
            .window(session: 5s)
            .aggregate(
                sensor_id: last(sensor_id),
                avg_temp: avg(temperature),
                max_temp: max(temperature),
                reading_count: count()
            )
            .where(avg_temp > 60.0)
            .emit(sensor: sensor_id, average: avg_temp, maximum: max_temp, count: reading_count)
    ",
    )
    .expect("VPL parse failed");

    let mut group = c.benchmark_group("session_window");
    for size in [500, 2000, 10000] {
        let events = make_session_events(size, 20, 6);
        group.throughput(Throughput::Elements(size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &events, |b, events| {
            b.iter_batched(
                || {
                    let mut engine = Engine::new_sync();
                    engine.load(&program).expect("engine load failed");
                    engine
                },
                |mut engine| {
                    for event in events {
                        let out = engine.process_batch_sync_collect(vec![event.clone()]);
                        black_box(out.expect("batch sync should not fail"));
                    }
                },
                criterion::BatchSize::LargeInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_dispatch, bench_session_window);
criterion_main!(benches);
