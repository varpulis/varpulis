//! What a rollback resets that its snapshot does not name.
//!
//! A restore onto an engine that went on past the snapshot replaces what
//! the engine holds with what the snapshot stands for. A source the
//! snapshot's watermarks do not name has seen nothing, and a stream the
//! snapshot holds nothing of starts afresh.

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::codec::{deserialize, serialize, CheckpointFormat};
use varpulis_runtime::persistence::EngineCheckpoint;
use varpulis_runtime::{Engine, Event};

const S: i64 = 1_000_000_000;

fn time(s: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(1_775_990_400 * S + s * S)
}

fn event(ty: &str, s: i64) -> Event {
    Event::new(ty).with_timestamp(time(s)).with_field("v", s)
}

struct Running {
    engine: Engine,
    rx: mpsc::Receiver<Event>,
}

impl Running {
    fn new(src: &str) -> Self {
        let (tx, rx) = mpsc::channel(1 << 10);
        let mut engine = Engine::new(tx);
        engine.load(&varpulis_parser::parse(src).unwrap()).unwrap();
        Self { engine, rx }
    }

    /// What the engine gives for `event`, each result's fields in order.
    async fn feed(&mut self, event: Event) -> Vec<String> {
        self.engine.process(event).await.unwrap();
        let mut out = Vec::new();
        while let Ok(e) = self.rx.try_recv() {
            let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
            fields.sort();
            out.push(fields.join(" "));
        }
        out
    }

    /// A snapshot of the engine, through the JSON codec.
    fn snapshot(&self) -> EngineCheckpoint {
        let bytes = serialize(&self.engine.create_checkpoint(), CheckpointFormat::Json).unwrap();
        deserialize(&bytes).unwrap()
    }
}

const WATERMARKED: &str = "
event A:
    v: int

event B:
    v: int

stream SA = A
    .watermark(out_of_order: 1s)

stream SB = B
";

/// At the snapshot A's watermark is 99 s and B has given nothing, so the
/// snapshot names no B. The engine then takes a B at 10 s, its first: the
/// effective watermark, the lowest of the sources', falls to 10 s. Rolled
/// back, B has seen nothing: after an A at 101 s the effective watermark
/// is 100 s, as in the engine that never took the B.
#[tokio::test]
async fn a_rollback_forgets_the_watermark_of_a_source_first_seen_since() {
    let mut never = Running::new(WATERMARKED);
    let mut back = Running::new(WATERMARKED);
    for run in [&mut never, &mut back] {
        run.feed(event("A", 100)).await;
    }
    let cp = back.snapshot();
    back.feed(event("B", 10)).await;
    assert_eq!(back.engine.effective_watermark(), Some(time(10)));
    back.engine.restore_checkpoint(&cp).unwrap();
    for run in [&mut never, &mut back] {
        run.feed(event("A", 101)).await;
    }
    assert_eq!(never.engine.effective_watermark(), Some(time(100)));
    assert_eq!(back.engine.effective_watermark(), Some(time(100)));
}

const COUNTED: &str = "
event A:
    v: int

stream W = A
    .window(10s)
    .aggregate(n: count())
    .emit(n: n)
";

/// A snapshot this version writes holds every stream with a window, a
/// pattern or a join, empty or not. This one has W's window taken out, as
/// a snapshot of the program before W was added has none. The engine
/// takes two more A after it, then is rolled back: W starts afresh, and
/// the A at 25 s gives what it gives in an engine just loaded and
/// restored from the same snapshot.
#[tokio::test]
async fn a_rollback_starts_afresh_a_stream_the_snapshot_holds_nothing_of() {
    let mut back = Running::new(COUNTED);
    back.feed(event("A", 1)).await;
    let mut cp = back.snapshot();
    assert!(cp.window_states.remove("W").is_some());
    for s in [2, 3] {
        back.feed(event("A", s)).await;
    }
    back.engine.restore_checkpoint(&cp).unwrap();
    let mut loaded = Running::new(COUNTED);
    loaded.engine.restore_checkpoint(&cp).unwrap();
    let want = loaded.feed(event("A", 25)).await;
    assert_eq!(back.feed(event("A", 25)).await, want);
}
