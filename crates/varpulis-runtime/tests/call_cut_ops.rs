//! A user-function call cut past `MAX_CALL_DEPTH` fails what made it, in
//! the ops that evaluate outside `.where()` and `.emit()`: `.process()`
//! emits nothing it collected, and `.enrich(..., key: ...)` looks nothing
//! up. Each counts in `calls_cut` on its stream. (A `.to()` topic is a
//! config value, a name or a concatenation, and holds no call.)

use tokio::sync::mpsc;
use varpulis_core::Value;
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;

/// `f(n)` is `n`, `n + 1` calls deep: cut from `n = 256`.
const COUNT_DOWN: &str = "fn f(n: int) -> int:\n    return if n <= 0 then 0 else 1 + f(n - 1)\n\n";

fn input(n: i64) -> Event {
    Event::new("Input").with_field("n", Value::Int(n))
}

fn engine(code: &str) -> (Engine, mpsc::Receiver<Event>) {
    let program = parse(code).unwrap_or_else(|e| panic!("{e}"));
    let (tx, rx) = mpsc::channel(4096);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    (engine, rx)
}

fn drain(rx: &mut mpsc::Receiver<Event>) -> Vec<Event> {
    let mut out = Vec::new();
    while let Ok(e) = rx.try_recv() {
        out.push(e);
    }
    out
}

#[tokio::test]
async fn a_process_call_cut_emits_nothing_it_collected() {
    let code = format!(
        "{COUNT_DOWN}fn pr(n: int):\n    emit Out(a: 1)\n    let x = f(n)\n    emit Out(a: 2)\n\nstream S = Input\n    .process(pr(n))\n"
    );
    let (mut engine, mut rx) = engine(&code);
    engine.process(input(3)).await.unwrap();
    assert_eq!(drain(&mut rx).len(), 2);
    engine.process(input(300)).await.unwrap();
    let after_cut = drain(&mut rx);
    assert!(after_cut.is_empty(), "{after_cut:?}");
    assert_eq!(engine.loss_counters().calls_cut, 1);
}

#[tokio::test]
async fn a_loop_around_a_cut_call_stops() {
    let code = format!(
        "{COUNT_DOWN}fn pr(n: int):\n    var i = 0\n    while i < 3:\n        let x = f(n)\n        emit Out(a: i)\n        i := i + 1\n\nstream S = Input\n    .process(pr(n))\n"
    );
    let (mut engine, mut rx) = engine(&code);
    engine.process(input(300)).await.unwrap();
    assert!(drain(&mut rx).is_empty());
    assert_eq!(engine.loss_counters().calls_cut, 1);
}

#[tokio::test]
async fn an_enrich_key_cut_short_drops_the_event() {
    // Nothing listens there: a lookup, if one were made, would fail.
    let code = format!(
        "{COUNT_DOWN}connector Api = http(url: \"http://127.0.0.1:9\")\n\nstream S = Input\n    .enrich(Api, key: f(n), fields: [name], timeout: 1s, fallback: \"none\")\n    .emit(n: n)\n"
    );
    let (mut engine, mut rx) = engine(&code);
    engine.process(input(300)).await.unwrap();
    assert!(drain(&mut rx).is_empty());
    assert_eq!(engine.loss_counters().calls_cut, 1);
}
