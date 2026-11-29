//! The mark of an event whose time fields gave no usable time stays inside
//! the engine: neither the output channel nor a sink ever receives it.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc;
use varpulis_core::event_time::{stamp, EventTime, TIME_UNREADABLE};
use varpulis_parser::parse;
use varpulis_runtime::engine::Engine;
use varpulis_runtime::event::Event;
use varpulis_runtime::sink::{Sink, SinkError};

#[derive(Debug, Default)]
struct Capture(Mutex<Vec<Event>>);

#[async_trait]
impl Sink for Capture {
    fn name(&self) -> &str {
        "capture"
    }

    async fn send(&self, event: &Event) -> Result<(), SinkError> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

#[tokio::test]
async fn the_output_channel_and_a_sink_never_receive_the_mark() {
    let program = parse(
        "
connector Out = console()

event Input:
    x: int

stream P = Input
    .where(x > 0)
    .to(Out)
",
    )
    .expect("parse");
    let (tx, mut rx) = mpsc::channel(16);
    let mut engine = Engine::new(tx);
    engine.load(&program).expect("load");
    let sink = Arc::new(Capture::default());
    engine.inject_sink("Out", sink.clone() as Arc<dyn Sink>);

    let mut event = Event::new("Input").with_field("x", 1i64);
    stamp(&mut event, EventTime::Unreadable);
    assert!(event.time_unreadable());
    engine.process(event).await.unwrap();

    let out = rx.try_recv().expect("an output");
    assert!(!out.data.contains_key(TIME_UNREADABLE), "{out:?}");
    let sent = sink.0.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert!(!sent[0].data.contains_key(TIME_UNREADABLE), "{:?}", sent[0]);
    assert_eq!(engine.loss_counters().times_unreadable, 1);
}
