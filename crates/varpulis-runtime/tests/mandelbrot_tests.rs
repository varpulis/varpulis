//! `.process()` and `emit`: a VPL function called per event, its arguments
//! evaluated as expressions, its result emitted with the fields the program
//! names. The programs here are inline — the shipped example that used to
//! exercise the same path was a web demo and went with the platform
//! (ADR-008); every shipped `.vpl` is still loaded by `examples_e2e`.

mod common;

use std::sync::mpsc;

use common::Engine;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::event::Event;

#[test]
fn test_mandelbrot_function_parses() {
    let code = r"
        fn mandelbrot(cx: float, cy: float, max_iter: int) -> int:
            var zr = 0.0
            var zi = 0.0
            var i = 0
            while i < max_iter:
                let r2 = zr * zr
                let i2 = zi * zi
                if r2 + i2 > 4.0:
                    return i
                zi := 2.0 * zr * zi + cy
                zr := r2 - i2 + cx
                i := i + 1
            return max_iter

        fn compute_tile(x_off: int, y_off: int, size: int, max_iter: int):
            for px in 0..size:
                for py in 0..size:
                    let cx = -2.0 + (x_off + px) * 3.0 / 1000.0
                    let cy = -1.5 + (y_off + py) * 3.0 / 1000.0
                    let iters = mandelbrot(cx, cy, max_iter)
                    emit Pixel(x: x_off + px, y: y_off + py, iterations: iters)

        stream Tile = Trigger
            .process(compute_tile(0, 0, 2, 10))
    ";

    let program = parse(code).expect("Failed to parse mandelbrot VPL");
    let (tx, _rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine
        .load(&program)
        .expect("Failed to load mandelbrot program");
}

#[test]
fn test_mandelbrot_small_tile() {
    // Compute a 5x5 tile and verify we get 25 Pixel events
    let code = r"
        fn mandelbrot(cx: float, cy: float, max_iter: int) -> int:
            var zr = 0.0
            var zi = 0.0
            var i = 0
            while i < max_iter:
                let r2 = zr * zr
                let i2 = zi * zi
                if r2 + i2 > 4.0:
                    return i
                zi := 2.0 * zr * zi + cy
                zr := r2 - i2 + cx
                i := i + 1
            return max_iter

        fn compute_tile(x_off: int, y_off: int, size: int, max_iter: int):
            for px in 0..size:
                for py in 0..size:
                    let cx = -2.0 + (x_off + px) * 3.0 / 100.0
                    let cy = -1.5 + (y_off + py) * 3.0 / 100.0
                    let iters = mandelbrot(cx, cy, max_iter)
                    emit Pixel(x: x_off + px, y: y_off + py, iterations: iters,
                               diverged: iters < max_iter)

        stream Tile = Trigger
            .process(compute_tile(0, 0, 5, 32))
    ";

    let program = parse(code).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    engine.process(Event::new("Trigger")).unwrap();

    // Collect all output events
    let mut pixel_count = 0;
    while let Ok(event) = rx.try_recv() {
        pixel_count += 1;
        // Each pixel event should have x, y, iterations, diverged
        assert!(event.data.contains_key("x"), "Missing x field");
        assert!(event.data.contains_key("y"), "Missing y field");
        assert!(
            event.data.contains_key("iterations"),
            "Missing iterations field"
        );
        assert!(
            event.data.contains_key("diverged"),
            "Missing diverged field"
        );

        // Verify iterations is a non-negative integer
        if let Some(Value::Int(iters)) = event.data.get("iterations") {
            assert!(
                *iters >= 0 && *iters <= 32,
                "iterations out of range: {iters}"
            );
        } else {
            panic!("iterations should be Int");
        }
    }

    assert_eq!(pixel_count, 25, "Expected 5x5 = 25 pixel events");
}

#[test]
fn test_emit_produces_correct_fields() {
    // Verify that emit statement creates events with correct field values
    let code = r"
        fn gen():
            emit Alpha(val: 1)
            emit Beta(val: 2)

        stream S = Trigger
            .process(gen())
    ";

    let program = parse(code).expect("Failed to parse");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    engine.process(Event::new("Trigger")).unwrap();

    let out1 = rx.try_recv().expect("Should have output 1");
    assert_eq!(out1.data.get("val"), Some(&Value::Int(1)));

    let out2 = rx.try_recv().expect("Should have output 2");
    assert_eq!(out2.data.get("val"), Some(&Value::Int(2)));
}

// =============================================================================
// Loop expansion + runtime integration tests
// =============================================================================

#[test]
fn test_expanded_process_with_arithmetic_args() {
    // Verify that .process(compute(0 * 100, 0 * 200)) — the pattern produced
    // by loop expansion — evaluates correctly at runtime.
    // Each stream gives its results under its name (`.emit()`): one type
    // comes from one stream.
    let code = r"fn compute(x_off: int, y_off: int):
    emit Result(x: x_off, y: y_off)

for i in 0..3:
    stream S{i} = Trigger{i}
        .process(compute({i} * 100, {i} * 200))
        .emit(x: x, y: y)
";

    let program = parse(code).expect("Failed to parse expanded VPL");
    let (tx, rx) = mpsc::channel();
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("Failed to load");

    // Trigger each stream
    engine.process(Event::new("Trigger0")).unwrap();
    engine.process(Event::new("Trigger1")).unwrap();
    engine.process(Event::new("Trigger2")).unwrap();

    let mut results = Vec::new();
    while let Ok(event) = rx.try_recv() {
        results.push(event);
    }

    assert_eq!(results.len(), 3, "Should emit 3 Result events");

    // Verify arithmetic was evaluated: 0*100=0, 1*100=100, 2*100=200
    assert_eq!(results[0].get_int("x"), Some(0));
    assert_eq!(results[0].get_int("y"), Some(0));
    assert_eq!(results[1].get_int("x"), Some(100));
    assert_eq!(results[1].get_int("y"), Some(200));
    assert_eq!(results[2].get_int("x"), Some(200));
    assert_eq!(results[2].get_int("y"), Some(400));
}
