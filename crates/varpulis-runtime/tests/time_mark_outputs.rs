//! An event leaving the engine says whether its time fields gave a usable
//! time: the output channel and a sink receive `@time_unreadable: true` for
//! an event that had none, only then. An event that comes in with that
//! field set to `true` has none either.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc;
use varpulis_core::event_time::{stamp, EventTime, TIME_UNREADABLE_FIELD};
use varpulis_core::Value;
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
async fn the_output_channel_and_a_sink_get_the_output_field() {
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

    // No usable time as the engine reads it; none as another engine read
    // it; and a usable one, with another value in the reserved field.
    let mut unreadable = Event::new("Input").with_field("x", 1i64);
    stamp(&mut unreadable, EventTime::Unreadable);
    let flagged = Event::new("Input")
        .with_field("x", 2i64)
        .with_field(TIME_UNREADABLE_FIELD, true);
    let readable = Event::new("Input")
        .with_field("x", 3i64)
        .with_field(TIME_UNREADABLE_FIELD, "yes");
    engine.process(unreadable).await.unwrap();
    engine.process(flagged).await.unwrap();
    engine.process(readable).await.unwrap();

    let channel = [
        rx.try_recv().expect("an output"),
        rx.try_recv().expect("an output"),
        rx.try_recv().expect("an output"),
    ];
    let sent = sink.0.lock().unwrap().clone();
    assert_eq!(sent.len(), 3);
    for outputs in [&channel[..], &sent[..]] {
        for out in &outputs[..2] {
            assert_eq!(
                out.data.get(TIME_UNREADABLE_FIELD),
                Some(&Value::Bool(true)),
                "{out:?}"
            );
        }
        assert!(
            !outputs[2].data.contains_key(TIME_UNREADABLE_FIELD),
            "{:?}",
            outputs[2]
        );
    }
    assert_eq!(engine.loss_counters().times_unreadable, 2);
}
