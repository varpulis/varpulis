//! At the end of a bounded input, the results of one instant come in the
//! order the clock gives them: one close after another, the one due first
//! before the others, upstream first among those due together, and what a
//! close gives breadth first through the streams below it. So what the end
//! of the input closes gives the same as what a later event closes, in the
//! same order, whatever the streams are called and whatever else the program
//! holds. (The waits the end completes are in `end_of_input_waits.rs`.)

use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::mpsc;
use varpulis_runtime::{Engine, Event};

const BASE: i64 = 1_600_010_000;

fn at(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(BASE + secs, 0).unwrap()
}

fn sale(g: &str, secs: i64) -> Event {
    Event::new("A")
        .with_timestamp(at(secs))
        .with_field("g", g)
        .with_field("v", 1i64)
}

/// `A` comes from outside; `B` never does.
const TYPES: &str = "event A:
    g: str
    v: int

event B:
    g: str
    v: int

";

fn shown(e: &Event) -> String {
    let mut fields: Vec<String> = e.data.iter().map(|(k, v)| format!("{k}={v}")).collect();
    fields.sort();
    let after = e.timestamp - at(0);
    format!(
        "{}@{}ms {}",
        e.event_type,
        after.num_milliseconds(),
        fields.join(" ")
    )
}

/// The latest time anything the inputs below close is dated at, and the
/// time of the event that closes it on the clock.
const LATE: i64 = 1_000;

/// What `src` gives over `input` then the end of the input, and over
/// `input` then one event at [`LATE`], dated before it: in order, on both
/// engines, one event at a time and in one batch.
async fn ended_and_on_the_clock(src: &str, input: &[Event]) -> [Vec<Vec<String>>; 2] {
    let mut longer = input.to_vec();
    longer.push(sale("late", LATE));
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut runs = [Vec::new(), Vec::new()];
    for (runs, input) in runs.iter_mut().zip([input, &longer]) {
        for (batch, sync) in [(false, true), (true, true), (false, false), (true, false)] {
            let (tx, mut rx) = mpsc::channel(1 << 16);
            let mut engine = Engine::new(tx);
            engine
                .load_with_source(src, &program)
                .unwrap_or_else(|e| panic!("{e}\n{src}"));
            match (batch, sync) {
                (true, true) => engine.process_batch_sync(input.to_vec()).unwrap(),
                (true, false) => engine.process_batch(input.to_vec()).await.unwrap(),
                (false, true) => {
                    for e in input {
                        engine.process_batch_sync(vec![e.clone()]).unwrap();
                    }
                }
                (false, false) => {
                    for e in input {
                        engine.process(e.clone()).await.unwrap();
                    }
                }
            }
            if sync {
                engine.flush_end_of_input_sync().unwrap();
            } else {
                engine.flush_end_of_input().await.unwrap();
            }
            let mut out = Vec::new();
            while let Ok(e) = rx.try_recv() {
                if e.timestamp < at(LATE) {
                    out.push(shown(&e));
                }
            }
            runs.push(out);
        }
    }
    runs
}

/// The end of the input gives `wanted`, and so does the clock.
async fn check(src: &str, input: &[Event], wanted: &[&str]) {
    let [ended, clocked] = ended_and_on_the_clock(src, input).await;
    for got in &ended {
        assert_eq!(got, wanted, "at the end\n{src}");
    }
    for got in &clocked {
        assert_eq!(got, wanted, "on the clock\n{src}");
    }
}

fn window(name: &str, over: &str, secs: i64) -> String {
    format!(
        "stream {name} = {over}
    .partition_by(g)
    .window({secs}s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

"
    )
}

fn copy(name: &str, of: &str) -> String {
    format!("stream {name} = {of}\n    .emit(g: g, n: 1)\n\n")
}

fn pair(name: &str, first: &str, then: &str) -> String {
    format!(
        "stream {name} = {first} as x
    -> {then} as y
    .within(1m)
    .emit(x: x.g, y: y.g)

"
    )
}

/// The windows of two groups close at one instant, two streams copy each
/// batch, and a sequence pairs a copy of one with the next copy of the
/// other: each batch runs through every stream below before the next, so
/// the sequence pairs the copies of one group, then of the other.
#[tokio::test]
async fn each_group_a_window_closes_runs_through_the_streams_below_before_the_next() {
    let src = [
        TYPES,
        &window("W", "A", 10),
        &copy("X", "W"),
        &copy("Y", "W"),
        &pair("P", "X", "Y"),
    ]
    .concat();
    let input = [sale("a", 0), sale("b", 0)];
    let wanted = [
        r#"W@9999ms g="a" n=1"#,
        r#"X@9999ms g="a" n=1"#,
        r#"Y@9999ms g="a" n=1"#,
        r#"P@9999ms x="a" y="a""#,
        r#"W@9999ms g="b" n=1"#,
        r#"X@9999ms g="b" n=1"#,
        r#"Y@9999ms g="b" n=1"#,
        r#"P@9999ms x="b" y="b""#,
    ];
    check(&src, &input, &wanted).await;
}

/// `x` reads a batch and the end of a chain the batch has nothing to do
/// with, `y` a copy of a copy of the batch. A sequence takes the batch
/// through `x` first: it took one stream, and through `y` two. The names
/// of the streams have no part in it.
#[tokio::test]
async fn a_result_comes_by_the_streams_it_passed_through() {
    for [w, z1, z2, x, z, y] in [
        ["W", "Z1", "Z2", "X", "Z", "Y"],
        ["N", "Z1", "Z2", "X", "M", "Y"],
        ["Zz", "B1", "B2", "X", "M", "Y"],
        ["B1", "Zz", "Zy", "X", "M", "Y"],
        ["M", "N", "O", "Z", "C", "D"],
    ] {
        let src = [
            TYPES,
            &window(w, "A", 10),
            &copy(z1, "B"),
            &copy(z2, z1),
            &format!("stream {x} = merge({w}, {z2})\n    .emit(g: g, n: 1)\n\n"),
            &copy(z, w),
            &copy(y, z),
            &pair("P", x, y),
        ]
        .concat();
        let wanted = [
            format!(r#"{w}@9999ms g="a" n=1"#),
            format!(r#"{x}@9999ms g="a" n=1"#),
            format!(r#"{z}@9999ms g="a" n=1"#),
            format!(r#"{y}@9999ms g="a" n=1"#),
            r#"P@9999ms x="a" y="a""#.to_string(),
        ];
        let wanted: Vec<&str> = wanted.iter().map(String::as_str).collect();
        check(&src, &[sale("a", 0)], &wanted).await;
    }
}

/// A batch of the sales of `g == "a"`, which the late events it waits for
/// keep open during the input.
fn held_batch(name: &str) -> String {
    format!(
        "stream {name} = A
    .watermark(out_of_order: 500s)
    .where(g == \"a\")
    .window(10s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

"
    )
}

/// `name` gives a match of the batch `T` and of each sale of `g > "b"`, in
/// any order: dated at the sale, the later of the two.
fn with_the_batch(name: &str) -> String {
    format!(
        "pattern Both =
    (A where g > \"b\" as a and T as t)
    within 1h

stream {name} = Both
    .emit(g: a.g, n: 1)

"
    )
}

/// The batch of 0 to 10 s, held open, completes a match with the sale read
/// at 35 s, when a session ends too. The match comes from the close due at
/// 10 s: it comes before what the close due at 35 s gives, whichever of the
/// two streams comes first by name.
#[tokio::test]
async fn a_result_dated_later_than_its_close_comes_before_what_closes_at_its_time() {
    for s in ["B1", "S"] {
        let src = [
            TYPES,
            &held_batch("T"),
            &with_the_batch("M"),
            &format!(
                "stream {s} = A
    .partition_by(g)
    .window(session: 5s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

"
            ),
            &pair("P", "M", s),
        ]
        .concat();
        let wanted = [
            format!(r#"{s}@5000ms g="a" n=1"#),
            r#"T@9999ms g="a" n=1"#.to_string(),
            r#"M@35000ms g="c" n=1"#.to_string(),
            format!(r#"{s}@35000ms g="b" n=1"#),
            r#"P@35000ms x="c" y="b""#.to_string(),
            format!(r#"{s}@40000ms g="c" n=1"#),
        ];
        let wanted: Vec<&str> = wanted.iter().map(String::as_str).collect();
        let input = [sale("a", 0), sale("b", 30), sale("c", 35)];
        check(&src, &input, &wanted).await;
    }
}

/// The batch completes two matches at once, both dated at the sales they
/// hold, after it: they run through the streams below breadth first.
#[tokio::test]
async fn two_matches_of_one_read_go_breadth_first_whatever_their_time() {
    let src = [
        TYPES,
        &held_batch("T"),
        &with_the_batch("M"),
        &copy("X", "M"),
        &copy("Y", "X"),
        &pair("P", "X", "Y"),
    ]
    .concat();
    let input = [sale("a", 0), sale("c", 35), sale("d", 35)];
    let wanted = [
        r#"T@9999ms g="a" n=1"#,
        r#"M@35000ms g="c" n=1"#,
        r#"M@35000ms g="d" n=1"#,
        r#"X@35000ms g="c" n=1"#,
        r#"X@35000ms g="d" n=1"#,
        r#"Y@35000ms g="c" n=1"#,
        r#"Y@35000ms g="d" n=1"#,
        r#"P@35000ms x="c" y="c""#,
        r#"P@35000ms x="d" y="c""#,
    ];
    check(&src, &input, &wanted).await;
}

/// A window without an `.aggregate()` passes each batch on at the batch's
/// time, once it ends: after what closed at that time, whatever the names of
/// the streams.
#[tokio::test]
async fn what_a_window_passes_on_comes_after_what_closed_at_its_time() {
    for [w, c, b] in [["W", "C", "B"], ["W", "C", "Z"], ["K", "M", "L"]] {
        let src = [
            TYPES,
            &window(w, "A", 10),
            &format!("stream {c} = {w}\n    .window(100s)\n    .emit(g: g, n: n)\n\n"),
            &window(b, "A", 10),
            &pair("P", b, c),
        ]
        .concat();
        let input = [sale("a", 0), sale("b", 20)];
        for runs in ended_and_on_the_clock(&src, &input).await {
            for got in runs {
                let pairs: Vec<&String> = got.iter().filter(|r| r.contains(" x=")).collect();
                assert_eq!(
                    pairs,
                    [r#"P@9999ms x="a" y="a""#, r#"P@29999ms x="b" y="b""#],
                    "{src}"
                );
            }
        }
    }
}

/// A xorshift generator: the cases are the same on every run.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

/// A program of one to three windows over `A` or over one another, two to
/// five copies, filters, merges and count windows of them, a match of one of
/// those and a sale, and one to three sequences over any of them, under names
/// drawn at random: every length is a multiple of 10 seconds, so most of what
/// it gives falls at one instant with something else. Some of the windows
/// wait for late events, so the end closes several of their batches at once.
fn generated(rng: &mut Rng) -> String {
    let mut names: Vec<String> = ('C'..='R').map(|c| format!("S{c}")).collect();
    let mut name = |rng: &mut Rng| names.swap_remove(rng.below(names.len()));
    let mut src = TYPES.to_string();
    let mut streams: Vec<String> = Vec::new();
    let keyed = |rng: &mut Rng| match rng.below(3) {
        0 => "",
        _ => "\n    .partition_by(g)",
    };
    for i in 0..1 + rng.below(3) {
        let stream = name(rng);
        let over = match i {
            0 => "A".to_string(),
            _ if rng.below(3) == 0 => rng.pick(&streams).clone(),
            _ => "A".to_string(),
        };
        let (key, len) = (keyed(rng), *rng.pick(&[10, 20, 30]));
        let held = *rng.pick(&["", "", "\n    .watermark(out_of_order: 200s)"]);
        src += &format!(
            "stream {stream} = {over}{held}{key}
    .window({len}s)
    .aggregate(g: last(g), n: count())
    .emit(g: g, n: n)

"
        );
        streams.push(stream);
    }
    if rng.below(2) == 0 {
        // A chain nothing feeds.
        let (first, second) = (name(rng), name(rng));
        src += &copy(&first, "B");
        src += &copy(&second, &first);
        streams.push(second);
    }
    for _ in 0..2 + rng.below(4) {
        let stream = name(rng);
        let of = rng.pick(&streams).clone();
        src += &match rng.below(5) {
            0 => {
                let other = rng.pick(&streams).clone();
                if other == of {
                    copy(&stream, &of)
                } else {
                    format!("stream {stream} = merge({of}, {other})\n    .emit(g: g, n: n)\n\n")
                }
            }
            1 => format!("stream {stream} = {of}\n    .where(n > 1)\n    .emit(g: g, n: n)\n\n"),
            2 => format!(
                "stream {stream} = {of}{}
    .window(2)
    .aggregate(g: first(g), n: count())
    .emit(g: g, n: n)

",
                keyed(rng)
            ),
            _ => copy(&stream, &of),
        };
        streams.push(stream);
    }
    if rng.below(2) == 0 {
        // A match of a result and a sale, in any order: often dated later
        // than the close it comes from.
        let stream = name(rng);
        let of = rng.pick(&streams).clone();
        src += &format!(
            "pattern Both =
    (A as a and {of} as t)
    within 1h

stream {stream} = Both
    .emit(g: a.g, n: 2)

"
        );
        streams.push(stream);
    }
    for _ in 0..1 + rng.below(3) {
        let stream = name(rng);
        let (first, then) = (rng.pick(&streams).clone(), rng.pick(&streams).clone());
        src += &pair(&stream, &first, &then);
    }
    src
}

/// Over 300 generated programs and inputs, what the end of the input closes
/// gives what one later event closes: the same results in the same order.
#[tokio::test]
async fn the_end_gives_the_results_of_one_instant_in_the_order_of_the_clock() {
    let mut rng = Rng(0x5eed_a11e);
    let (mut pairs, mut tied) = (0, 0);
    for case in 0..300 {
        let src = generated(&mut rng);
        let mut secs = 0;
        let input: Vec<Event> = (0..2 + rng.below(9))
            .map(|_| {
                secs += *rng.pick(&[0, 0, 5, 10]);
                sale(["a", "b", "c"][rng.below(3)], secs)
            })
            .collect();
        let [ended, clocked] = ended_and_on_the_clock(&src, &input).await;
        let shown_input: Vec<String> = input.iter().map(shown).collect();
        for (path, got) in ended.iter().chain(&clocked).enumerate() {
            assert_eq!(
                got, &ended[0],
                "case {case}, path {path}\n{src}\n{shown_input:#?}"
            );
        }
        pairs += ended[0].iter().filter(|r| r.contains(" x=")).count();
        let instants: Vec<&str> = ended[0]
            .iter()
            .filter_map(|r| r.split(['@', ' ']).nth(1))
            .collect();
        tied += instants.windows(2).filter(|two| two[0] == two[1]).count();
    }
    // What the cases met.
    assert!(pairs > 500 && tied > 2_500, "{pairs} pairs, {tied} ties");
}
