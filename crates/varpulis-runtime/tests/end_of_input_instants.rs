//! At the end of a bounded input, the results of one instant come in the
//! order the clock gives them: one close after another, the one due first
//! before the others, among those due together upstream first, then as the
//! program declares the streams, and what a close gives breadth first through
//! the streams below it. So what the end of the input closes gives the same
//! as what a later event closes, in the same order, whatever the streams are
//! called and whatever else the program holds. (The waits the end completes
//! are in `end_of_input_waits.rs`.)

use chrono::{DateTime, TimeZone, Utc};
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

/// An event that no wait of [`wait`] forbids: it moves their clock on.
fn quiet(secs: i64) -> Event {
    Event::new("N")
        .with_timestamp(at(secs))
        .with_field("g", "quiet")
        .with_field("v", 1i64)
}

/// `A`, `N` and `T` come from outside; `B` never does.
const TYPES: &str = "event A:
    g: str
    v: int

event B:
    g: str
    v: int

event N:
    g: str
    v: int

event T:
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

/// `input` in time order with a tick every 5 seconds, and one at [`LATE`].
fn with_ticks(mut input: Vec<Event>) -> Vec<Event> {
    let ticks = (0..40).map(|tick| 5 * tick).chain([LATE]);
    input.extend(ticks.map(|secs| {
        Event::new("T")
            .with_timestamp(at(secs))
            .with_field("v", 1i64)
    }));
    input.sort_by_key(|e| e.timestamp);
    input
}

/// What `src` gives over `input` then the end of the input, and over
/// `input` then one event at [`LATE`], dated before it: in order, one
/// event at a time and in one batch.
fn ended_and_on_the_clock(src: &str, input: &[Event]) -> [Vec<Vec<String>>; 2] {
    let mut longer = input.to_vec();
    longer.push(sale("late", LATE));
    let program = varpulis_parser::parse(src).unwrap_or_else(|e| panic!("{e}\n{src}"));
    let mut runs = [Vec::new(), Vec::new()];
    for (runs, input) in runs.iter_mut().zip([input, &longer]) {
        for batch in [false, true] {
            let mut engine = Engine::new_sync();
            engine
                .load_with_source(src, &program)
                .unwrap_or_else(|e| panic!("{e}\n{src}"));
            if batch {
                engine.process_batch_sync(input.to_vec()).unwrap();
            } else {
                for e in input {
                    engine.process_batch_sync(vec![e.clone()]).unwrap();
                }
            }
            engine.flush_end_of_input_sync().unwrap();
            let out = engine.take_collected_outputs();
            runs.push(
                out.iter()
                    .filter(|e| e.timestamp < at(LATE))
                    .map(shown)
                    .collect(),
            );
        }
    }
    runs
}

/// The end of the input gives `wanted`, and so does the clock.
fn check(src: &str, input: &[Event], wanted: &[&str]) {
    let [ended, clocked] = ended_and_on_the_clock(src, input);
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

/// [`window`], kept open during the input by the late events it waits for.
fn held(name: &str, over: &str, secs: i64) -> String {
    window(name, over, secs).replace(
        "\n    .partition_by",
        "\n    .watermark(out_of_order: 500s)\n    .partition_by",
    )
}

/// `name` tells each result of `of` that no `N` of group `stop` follows
/// within `secs` seconds, `secs` seconds after it.
fn wait(name: &str, of: &str, secs: i64) -> String {
    format!(
        "pattern Quiet{name} =
    {of} as w
    -> NOT N where g == \"stop\"
    within {secs}s

stream {name} = Quiet{name}
    .emit(g: w.g, n: w.n)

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
#[test]
fn each_group_a_window_closes_runs_through_the_streams_below_before_the_next() {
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
    check(&src, &input, &wanted);
}

/// A window passes on two events of one instant, and two streams copy
/// each: the first event runs through both of them before the second.
#[test]
fn each_event_a_window_passes_on_runs_through_the_streams_below_before_the_next() {
    let src = [
        TYPES,
        "stream W = A\n    .window(10s)\n    .emit(g: g, n: v)\n\n",
        &copy("X", "W"),
        &copy("Y", "W"),
    ]
    .concat();
    let input = [sale("a", 0), sale("b", 0)];
    let wanted = [
        r#"W@0ms g="a" n=1"#,
        r#"W@0ms g="b" n=1"#,
        r#"X@0ms g="a" n=1"#,
        r#"Y@0ms g="a" n=1"#,
        r#"X@0ms g="b" n=1"#,
        r#"Y@0ms g="b" n=1"#,
    ];
    check(&src, &input, &wanted);
}

/// A stream gives two results of one event it reads, two streams copy each,
/// and one stream reads both: the first result runs through all of them
/// before the second.
#[test]
fn each_result_of_one_read_runs_through_the_streams_below_before_the_next() {
    let src = [
        TYPES,
        "fn twice(g: str):\n    emit B(g: g, v: 1)\n    emit B(g: g, v: 2)\n\n",
        &window("W", "A", 10),
        "stream Two = W\n    .process(twice(g))\n\n",
        "stream X = B\n    .emit(g: g, n: v)\n\n",
        "stream Y = B\n    .emit(g: g, n: v * 10)\n\n",
        "stream M = merge(X, Y)\n    .emit(g: g, n: n)\n\n",
    ]
    .concat();
    let wanted = [
        r#"W@9999ms g="a" n=1"#,
        r#"B@9999ms g="a" v=1"#,
        r#"B@9999ms g="a" v=2"#,
        r#"X@9999ms g="a" n=1"#,
        r#"Y@9999ms g="a" n=10"#,
        r#"X@9999ms g="a" n=2"#,
        r#"Y@9999ms g="a" n=20"#,
        r#"M@9999ms g="a" n=1"#,
        r#"M@9999ms g="a" n=10"#,
        r#"M@9999ms g="a" n=2"#,
        r#"M@9999ms g="a" n=20"#,
    ];
    check(&src, &[sale("a", 0)], &wanted);
}

/// `x` reads a batch and the end of a chain the batch has nothing to do
/// with, `y` a copy of a copy of the batch. A sequence takes the batch
/// through `x` first: it took one stream, and through `y` two. The names
/// of the streams have no part in it.
#[test]
fn a_result_comes_by_the_streams_it_passed_through() {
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
        check(&src, &[sale("a", 0)], &wanted);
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
/// any order: dated at the sale, the later of the two. The event that moves
/// the clock past everything is no such sale.
fn with_the_batch(name: &str) -> String {
    format!(
        "pattern Both =
    (A where g > \"b\" and g != \"late\" as a and T as t)
    within 1h

stream {name} = Both
    .emit(g: a.g, n: 1)

"
    )
}

/// The batch of 0 to 10 s, held open, completes a match with the sale read
/// at 35 s, when a session ends too. The match comes from the close due at
/// 10 s: it comes before what the close due at 35 s gives, whatever the
/// names of the two streams.
#[test]
fn a_result_dated_later_than_its_close_comes_before_what_closes_at_its_time() {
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
        check(&src, &input, &wanted);
    }
}

/// The batch completes two matches at once, both dated at the sales they
/// hold, after it: they run through the streams below breadth first.
#[test]
fn two_matches_of_one_read_go_breadth_first_whatever_their_time() {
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
    check(&src, &input, &wanted);
}

/// The pairs that the end of the input gives on each path, then those that
/// the clock gives.
fn pairs_of(src: &str, input: &[Event]) -> Vec<Vec<String>> {
    let mut runs = ended_and_on_the_clock(src, input).concat();
    for got in &mut runs {
        got.retain(|r| r.contains(" x="));
    }
    runs
}

/// A window without an `.aggregate()` passes each batch on at the batch's
/// time, once it ends: after what closed at that time, wherever the streams
/// are declared. A count window passes them on as it reads the batch that
/// fills it: among what closes then, the streams come as they are declared,
/// whatever their names.
#[test]
fn what_a_window_passes_on_comes_after_what_closed_at_its_time() {
    let (a, b) = (r#"P@9999ms x="a" y="a""#, r#"P@29999ms x="b" y="b""#);
    for [w, other] in [["W", "K"], ["K", "W"]] {
        for (other_first, counted) in [(false, &[a][..]), (true, &[a, b])] {
            for (size, wanted) in [("100s", &[a, b][..]), ("2", counted)] {
                let passed_on =
                    format!("stream C = {w}\n    .window({size})\n    .emit(g: g, n: n)\n\n");
                let mut windows = [window(w, "A", 10) + &passed_on, window(other, "A", 10)];
                if other_first {
                    windows.reverse();
                }
                let src = [TYPES, &windows.concat(), &pair("P", other, "C")].concat();
                for got in pairs_of(&src, &[sale("a", 0), sale("b", 20)]) {
                    assert_eq!(got, wanted, "{src}");
                }
            }
        }
    }
}

/// The batches of three groups each start a wait, whose deadline the clock
/// has passed when the pattern reads the next. The three matches come
/// together at that deadline: all before the batches that close then, or all
/// after them, as the program declares the streams, and all before what the
/// stream below makes of them.
#[test]
fn waits_that_a_read_completes_come_together_at_their_deadline() {
    for ([c, z], waits_first) in [
        (["C", "Z"], false),
        (["C", "Z"], true),
        (["Y", "B"], false),
        (["Y", "B"], true),
    ] {
        let mut closes = [wait(c, "W", 10), held(z, "A", 20)];
        if !waits_first {
            closes.reverse();
        }
        let closes = closes.concat();
        let program = [TYPES, &held("W", "A", 10), &closes, &copy("X", c)].concat();
        let input = [
            quiet(0),
            sale("a", 0),
            sale("b", 0),
            sale("c", 0),
            quiet(100),
        ];
        for (first, then, paired) in [
            (c, z, waits_first),
            (z, c, !waits_first),
            (c, "X", true),
            ("X", c, false),
        ] {
            let src = [program.as_str(), pair("P", first, then).as_str()].concat();
            for got in pairs_of(&src, &input) {
                assert_eq!(got.len(), if paired { 3 } else { 0 }, "{got:#?}\n{src}");
            }
        }
    }
}

/// `F` waits over what a window passes on once it closes, at 20 s; `G`, over
/// the same batch, read at its time. Their matches carry one deadline, 10 s:
/// `G`'s comes first, whatever the names of the two.
#[test]
fn a_wait_over_what_a_window_passes_on_comes_once_the_window_closes() {
    for [f, g] in [["C", "D"], ["D", "C"]] {
        let program = [
            TYPES,
            &held("T", "A", 5),
            "stream K = T\n    .window(20s)\n    .emit(g: g, n: n)\n\n",
            &wait(f, "K", 5),
            &wait(g, "T", 5),
        ]
        .concat();
        let input = [quiet(0), sale("a", 0), quiet(100)];
        for (first, then, wanted) in [(g, f, &[r#"P@9999ms x="a" y="a""#][..]), (f, g, &[])] {
            let src = [program.as_str(), pair("P", first, then).as_str()].concat();
            for got in pairs_of(&src, &input) {
                assert_eq!(got, wanted, "{src}");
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
/// five copies, filters, merges, count windows and waits over any of them,
/// and one to three sequences over any of them, under names drawn at random:
/// every length is a multiple of 10 seconds, so most of what it gives falls
/// at one instant with something else. Some of the windows wait for late
/// events, so the end closes several of their batches at once. A batch of
/// `Ticks1` is due every 5 seconds, one of `Ticks2` a nanosecond before, as
/// what a window over a window gives, and one of `Ticks3` a nanosecond before
/// that: on the clock, each close is of one instant.
fn generated(rng: &mut Rng) -> String {
    let mut names: Vec<String> = ('C'..='R').map(|c| format!("S{c}")).collect();
    let mut name = |rng: &mut Rng| names.swap_remove(rng.below(names.len()));
    let mut src = TYPES.to_string();
    for (stream, over) in [
        ("Ticks1", "merge(A, T)\n    .watermark(out_of_order: 500s)"),
        ("Ticks2", "Ticks1"),
        ("Ticks3", "Ticks2"),
    ] {
        src += &format!(
            "stream {stream} = {over}
    .window(5s)
    .aggregate(n: count())
    .emit(n: n)

"
        );
    }
    let mut streams: Vec<String> = Vec::new();
    let keyed = |rng: &mut Rng| match rng.below(3) {
        0 => "",
        _ => "\n    .partition_by(g)",
    };
    for i in 0..=rng.below(3) {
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
        src += &match rng.below(7) {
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
            3 | 4 => wait(&stream, &of, *rng.pick(&[10, 20, 30])),
            _ => copy(&stream, &of),
        };
        streams.push(stream);
    }
    for _ in 0..=rng.below(3) {
        let stream = name(rng);
        let (first, then) = (rng.pick(&streams).clone(), rng.pick(&streams).clone());
        src += &pair(&stream, &first, &then);
    }
    src
}

/// Over 300 generated programs and inputs, what the end of the input closes
/// gives what one later event closes: the same results in the same order.
#[test]
fn the_end_gives_the_results_of_one_instant_in_the_order_of_the_clock() {
    let mut rng = Rng(0x5eed_a11e);
    let (mut pairs, mut tied, mut waits) = (0, 0, 0);
    for case in 0..300 {
        let src = generated(&mut rng);
        let mut secs = 0;
        let mut input: Vec<Event> = (0..2 + rng.below(9))
            .map(|_| {
                secs += *rng.pick(&[0, 0, 5, 10]);
                sale(["a", "b", "c"][rng.below(3)], secs)
            })
            .collect();
        // What the waits forbid is read past every deadline of what the
        // sales make.
        input.insert(0, quiet(0));
        input.push(quiet(LATE / 2));
        let input = with_ticks(input);
        let [ended, clocked] = ended_and_on_the_clock(&src, &input);
        let shown_input: Vec<String> = input.iter().map(shown).collect();
        for (path, got) in ended.iter().chain(&clocked).enumerate() {
            assert_eq!(
                got, &ended[0],
                "case {case}, path {path}\n{src}\n{shown_input:#?}"
            );
        }
        pairs += ended[0].iter().filter(|r| r.contains(" x=")).count();
        waits += src.matches("NOT N").count();
        let instants: Vec<&str> = ended[0]
            .iter()
            .filter(|r| !r.starts_with("Ticks"))
            .filter_map(|r| r.split(['@', ' ']).nth(1))
            .collect();
        tied += instants.windows(2).filter(|two| two[0] == two[1]).count();
    }
    // What the cases met.
    assert!(
        pairs > 500 && tied > 2_500 && waits > 200,
        "{pairs} pairs, {tied} ties, {waits} waits"
    );
}
