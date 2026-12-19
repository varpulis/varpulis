//! What a host gets from a stream, read or not. The events a function's
//! `emit X` makes in a stream's `.process()` are `X` events, which the host
//! gets under the stream that made them, with its `.to()`; a stream with a
//! `.to()` and no `.emit()` gives its results under its name, and so does a
//! `.process()` stream that builds its events again with `.aggregate()`. A
//! stream that reads them changes nothing of what the host gets.

use varpulis_engine::{Emit, Event, Program};

const HEAD: &str = "connector Out = console()\n\nevent T:\n    n: int\n\nfn f(n: int):\n    emit X(n: n)\n\nfn sort_out(n: int):\n    if n % 2 == 0:\n        emit Even(n: n)\n    else:\n        emit Odd(n: n)\n\n";

fn t(n: i64) -> Event {
    Event::new("T").with_field("n", n)
}

/// Each emit of `stream`, as the host gets it: the stream, the event's
/// type, the connector of its sink, its `n`.
fn shown(emits: &[Emit], stream: &str) -> Vec<String> {
    emits
        .iter()
        .filter(|e| e.stream == stream)
        .map(|e| {
            format!(
                "{} {} {} n={}",
                e.stream,
                e.event.event_type,
                e.sink
                    .as_ref()
                    .map_or("none", |s| s.connector_name.as_str()),
                e.event
                    .data
                    .get("n")
                    .map_or(String::new(), ToString::to_string)
            )
        })
        .collect()
}

/// What `vpl` gives for `T` events 1 to 4, fed one at a time to a program,
/// and as one batch to another, each with what the end of the input gives.
fn given(vpl: &str) -> [Vec<Emit>; 2] {
    let input = || (1..=4).map(t).collect::<Vec<_>>();
    let mut one = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut each = Vec::new();
    for event in input() {
        each.extend(one.feed(event).unwrap());
    }
    each.extend(one.end_of_input().unwrap());
    let mut batch = Program::compile(vpl).unwrap();
    let mut all = batch.feed_batch(input()).unwrap();
    all.extend(batch.end_of_input().unwrap());
    [each, all]
}

/// A `.process()` whose function emits `X`, and a `.where()` with no
/// `.emit()`, each with a `.to()`: the host gets their results under `S`,
/// typed `X` and `S`, with the sink, whether a stream reads them or not.
#[test]
fn a_stream_gives_its_host_the_same_whether_a_stream_reads_it_or_not() {
    for (stream, reader, ty) in [
        (
            "stream S = T\n    .process(f(n))\n    .to(Out)\n",
            "stream R = X\n    .emit(n: n)\n",
            "X",
        ),
        (
            "stream S = T\n    .where(n > 0)\n    .to(Out)\n",
            "stream R = S\n    .emit(n: n)\n",
            "S",
        ),
    ] {
        let want: Vec<String> = (1..=4).map(|n| format!("S {ty} Out n={n}")).collect();
        let unread = given(&format!("{HEAD}{stream}"));
        let read = given(&format!("{HEAD}{stream}\n{reader}"));
        for (path, (unread, read)) in ["one at a time", "as a batch"]
            .into_iter()
            .zip(unread.iter().zip(read.iter()))
        {
            assert_eq!(shown(unread, "S"), want, "{path}, unread:\n{stream}");
            assert_eq!(shown(read, "S"), want, "{path}, read:\n{stream}");
            let r: Vec<String> = (1..=4).map(|n| format!("R R none n={n}")).collect();
            assert_eq!(shown(read, "R"), r, "{path}, read:\n{stream}");
        }
    }
}

/// A `.process()` stream that builds its events again with `.aggregate()`
/// gives them under its name, typed `S`, whether a stream reads them or
/// not, with its sink when it has a `.to()`.
#[test]
fn a_process_stream_that_ends_with_an_aggregate_gives_its_name_read_or_not() {
    let stream = "stream S = T\n    .process(f(n))\n    .window(2)\n    .aggregate(n: count())\n";
    let reader = "stream R = S\n    .emit(n: n)\n";
    for (to, sink) in [("", "none"), ("    .to(Out)\n", "Out")] {
        let want = vec![format!("S S {sink} n=2"); 2];
        let unread = given(&format!("{HEAD}{stream}{to}"));
        let read = given(&format!("{HEAD}{stream}{to}\n{reader}"));
        for (path, (unread, read)) in ["one at a time", "as a batch"]
            .into_iter()
            .zip(unread.iter().zip(read.iter()))
        {
            assert_eq!(shown(unread, "S"), want, "{path}, unread:\n{stream}{to}");
            assert_eq!(shown(read, "S"), want, "{path}, read:\n{stream}{to}");
            assert_eq!(
                shown(read, "R"),
                vec!["R R none n=2"; 2],
                "{path}, read:\n{stream}{to}"
            );
        }
    }
}

/// A function that emits `Even` or `Odd`: the host gets both under `S`, and
/// the stream that reads each type gets exactly the events of that type.
#[test]
fn a_function_sorts_its_events_to_the_readers_of_each_type() {
    let vpl = format!(
        "{HEAD}stream S = T\n    .process(sort_out(n))\n    .to(Out)\n\nstream E = Even\n    .emit(n: n)\n\nstream O = Odd\n    .emit(n: n)\n"
    );
    for (path, emits) in ["one at a time", "as a batch"].into_iter().zip(given(&vpl)) {
        assert_eq!(
            shown(&emits, "S"),
            [
                "S Odd Out n=1",
                "S Even Out n=2",
                "S Odd Out n=3",
                "S Even Out n=4"
            ],
            "{path}"
        );
        assert_eq!(
            shown(&emits, "E"),
            ["E E none n=2", "E E none n=4"],
            "{path}"
        );
        assert_eq!(
            shown(&emits, "O"),
            ["O O none n=1", "O O none n=3"],
            "{path}"
        );
    }
}

/// `Emit::to_json` publishes the type the function's `emit` names.
#[test]
fn a_sink_publishes_the_type_the_function_emits() {
    let mut program = Program::compile(&format!(
        "{HEAD}stream S = T\n    .process(f(n))\n    .to(Out)\n"
    ))
    .unwrap();
    let emits = program.feed(t(7)).unwrap();
    assert_eq!(emits.len(), 1, "{emits:?}");
    let json = emits[0].to_json();
    assert_eq!(json["event_type"], "X");
    assert_eq!(json["n"], 7);
}
