//! What a program declares `float` holds a float (`docs/language/types.md`,
//! An Integer in a `float`), by each way into an engine, over several loads,
//! and with several engines on a thread.
//! `varpulis-engine/tests/declared_floats.rs` holds what a `Program` gives.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use chrono::{DateTime, Duration};
use varpulis_core::{Event, Type, Value};
use varpulis_runtime::udf::{Accumulator, AggregateUDF, Signature, TypeConstraint};
use varpulis_runtime::Engine;

fn load(engine: &mut Engine, vpl: &str) {
    let program = varpulis_parser::parse(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    engine
        .load_with_source(vpl, &program)
        .unwrap_or_else(|e| panic!("{vpl}\n{e}"));
}

fn engine(vpl: &str) -> Engine {
    let mut engine = Engine::new_sync();
    load(&mut engine, vpl);
    engine
}

/// An event `second` seconds after the first one, with an integer in each of
/// `fields`.
fn event(event_type: &str, second: i64, fields: &[(&str, i64)]) -> Event {
    let start = DateTime::from_timestamp(1_766_397_600, 0).unwrap();
    let event = Event::new(event_type).with_timestamp(start + Duration::seconds(second));
    let with = |event: Event, (name, n): &(&str, i64)| event.with_field(*name, *n);
    fields.iter().fold(event, with)
}

/// The field `x` of each result, with the stream that gave it.
fn xs(given: &[Event]) -> Vec<(String, Value)> {
    let x = |event: &Event| {
        let x = event.data.get("x").cloned().unwrap_or(Value::Null);
        (event.event_type.to_string(), x)
    };
    given.iter().map(x).collect()
}

fn from(stream: &str, x: impl Into<Value>) -> (String, Value) {
    (stream.to_string(), x.into())
}

/// One event, several at once, and what time or the end of the input closes.
#[test]
fn every_way_in_holds_it() {
    let half = "event Quote:\n    price: float\n\
                stream S = Quote\n    .emit(x: price / 2)\n";
    let quotes = || {
        vec![
            event("Quote", 0, &[("price", 5)]),
            event("Quote", 1, &[("price", 7)]),
        ]
    };
    let halves = [from("S", 2.5), from("S", 3.5)];
    let mut each = engine(half);
    for quote in quotes() {
        each.process_batch_sync(vec![quote]).unwrap();
    }
    assert_eq!(xs(&each.take_collected_outputs()), halves);
    let given = engine(half).process_batch_sync_collect(quotes()).unwrap();
    assert_eq!(xs(&given), halves);

    // A function reads what its `float`s are in from the engine's types.
    let half = "fn half(x: float):\n    return x / 2\n\
                fn halves(xs: [float]):\n    return xs[0] / 2\n\
                stream S = T\n    .window(1ms)\n    .aggregate(n: count())\n    \
                .emit(x: half(n) + halves([n]))\n";
    let closes: [fn(&mut Engine); 4] = [
        |engine| engine.flush_watermark_sync().unwrap(),
        |engine| engine.flush_final_watermark_sync().unwrap(),
        |engine| engine.flush_end_of_input_sync().unwrap(),
        |engine| engine.tick_sync_at(Instant::now()).unwrap(),
    ];
    for (i, close) in closes.into_iter().enumerate() {
        let mut engine = engine(half);
        engine.set_idle_grace(Some(std::time::Duration::ZERO));
        let one = vec![event("T", 0, &[("n", 1)])];
        assert!(engine.process_batch_sync_collect(one).unwrap().is_empty());
        std::thread::sleep(std::time::Duration::from_millis(5));
        close(&mut engine);
        assert_eq!(
            xs(&engine.take_collected_outputs()),
            [from("S", 1.0)],
            "{i}"
        );
    }
}

/// A load keeps the types of those before it. One that it declares again
/// takes the place of the one before, for the streams of each load.
#[test]
fn each_load_adds_its_types() {
    let quote = || vec![event("Quote", 0, &[("price", 5)])];
    let mut engine = engine(
        "type Price = float\nevent Quote:\n    price: Price\n\
         stream A = Quote\n    .emit(x: price / 2)\n",
    );
    load(&mut engine, "stream B = Quote\n    .emit(x: price / 2)\n");
    let given = engine.process_batch_sync_collect(quote()).unwrap();
    assert_eq!(xs(&given), [from("A", 2.5), from("B", 2.5)]);

    // `Quote` was declared with a `Price` that was a float.
    load(
        &mut engine,
        "type Price = int\nstream C = T\n    .emit(x: 1)\n",
    );
    let given = engine.process_batch_sync_collect(quote()).unwrap();
    assert_eq!(xs(&given), [from("A", 2.5), from("B", 2.5)]);

    load(&mut engine, "event Quote:\n    price: Price\n");
    let given = engine.process_batch_sync_collect(quote()).unwrap();
    assert_eq!(xs(&given), [from("A", 2), from("B", 2)]);

    load(
        &mut engine,
        "event Above:\n    price: float\nevent Quote extends Above:\n    n: int\n",
    );
    let given = engine.process_batch_sync_collect(quote()).unwrap();
    assert_eq!(xs(&given), [from("A", 2.5), from("B", 2.5)]);
}

/// An aggregate of the host, which runs an engine of its own.
#[derive(Clone)]
struct Inner(Arc<Mutex<Engine>>);

impl AggregateUDF for Inner {
    fn name(&self) -> &'static str {
        "inner"
    }
    fn signature(&self) -> Signature {
        Signature {
            input_types: vec![TypeConstraint::Numeric],
            return_type: Type::Float,
            variadic: None,
        }
    }
    fn init(&self) -> Box<dyn Accumulator> {
        self.clone_box()
    }
}

impl Accumulator for Inner {
    fn update(&mut self, _: &Value) {}
    fn merge(&mut self, _: &dyn Accumulator) {}
    fn finish(&self) -> Value {
        let mut engine = self.0.lock().unwrap();
        let given = engine.process_batch_sync_collect(five()).unwrap();
        given[0].data["x"].clone()
    }
    fn reset(&mut self) {}
    fn clone_box(&self) -> Box<dyn Accumulator> {
        Box::new(self.clone())
    }
}

fn five() -> Vec<Event> {
    vec![event("T", 0, &[("n", 5)])]
}

/// Each engine on a thread reads its own types, one that runs inside
/// another too.
#[test]
fn two_engines_on_a_thread_read_their_own_types() {
    let half = |rate: &str| {
        format!("type Rate = {rate}\nfn half(x: Rate):\n    return x / 2\nstream S = T\n    ")
    };
    for (outer, inner, gives) in [
        ("float", "int", [Value::Float(2.5), Value::Int(2)]),
        ("int", "float", [Value::Int(2), Value::Float(2.5)]),
    ] {
        let own = engine(&(half(inner) + ".emit(x: half(n))\n"));
        let mut engine = Engine::new_sync();
        engine.register_aggregate_udf(Arc::new(Inner(Arc::new(Mutex::new(own)))));
        let around = ".window(1)\n    .aggregate(inner: inner(n), n: last(n))\n    \
                      .emit(x: [half(n), inner, half(n)])\n";
        load(&mut engine, &(half(outer) + around));
        for _ in 0..2 {
            let given = engine.process_batch_sync_collect(five()).unwrap();
            let [own, inner] = gives.clone();
            assert_eq!(xs(&given), [from("S", vec![own.clone(), inner, own])]);
        }
    }
}
