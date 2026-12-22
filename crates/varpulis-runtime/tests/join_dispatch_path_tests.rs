//! A join runs as a stream does: the event goes to the join's window, and
//! the join's pipeline runs on the result it gives.

use varpulis_core::{Event, Value};
use varpulis_runtime::Engine;

const JOIN_PROGRAM: &str = r"event Trade:
    sym: str
    px: float

event Quote:
    sym: str
    bid: float

stream Matched = join(Trade, Quote)
    .on(Trade.sym == Quote.sym)
    .window(5s)
    .select(sym: Trade.sym, px: Trade.px, bid: Quote.bid)

stream Alerts = Matched
    .emit(sym: sym, px: px)
";

fn trade(sym: &str, px: f64) -> Event {
    let mut e = Event::new("Trade");
    e.data.insert("sym".into(), Value::Str(sym.into()));
    e.data.insert("px".into(), Value::Float(px));
    e
}

fn quote(sym: &str, bid: f64) -> Event {
    let mut e = Event::new("Quote");
    e.data.insert("sym".into(), Value::Str(sym.into()));
    e.data.insert("bid".into(), Value::Float(bid));
    e
}

/// Both symbols join, in one batch or one event at a time.
#[test]
fn the_sync_path_produces_join_matches() {
    let events = [
        trade("AAPL", 100.0),
        quote("AAPL", 99.5),
        trade("MSFT", 200.0),
        quote("MSFT", 199.0),
        quote("GOOG", 150.0),
    ];
    let shown = |out: Vec<Event>| -> Vec<(String, Option<Value>, Option<Value>)> {
        out.iter()
            .map(|e| {
                let field = |name: &str| e.data.get(name).cloned();
                (e.event_type.to_string(), field("sym"), field("px"))
            })
            .collect()
    };
    let alert = |sym: &str, px: f64| {
        (
            "Alerts".to_string(),
            Some(Value::Str(sym.into())),
            Some(Value::Float(px)),
        )
    };
    let matches = [alert("AAPL", 100.0), alert("MSFT", 200.0)];

    let program = varpulis_parser::parse(JOIN_PROGRAM).expect("program must parse");
    let mut batch = Engine::new_sync();
    batch.load(&program).expect("program must load");
    batch.process_batch_sync(events.to_vec()).unwrap();
    assert_eq!(shown(batch.take_collected_outputs()), matches);

    let mut each = Engine::new_sync();
    each.load(&program).expect("program must load");
    for event in events {
        each.process_batch_sync(vec![event]).unwrap();
    }
    assert_eq!(shown(each.take_collected_outputs()), matches);
}
