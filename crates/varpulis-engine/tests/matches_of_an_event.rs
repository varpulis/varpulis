//! What the matches of a pattern or of a join take of the budget of the input
//! event that completes them (ADR-009). They are made one at a time, and each
//! pays its bytes for as long as something holds it, with its names and its
//! values where it goes out or stays past the event. One that finds too few
//! bytes left is not given and counts in `calls_cut`, and once the event has no
//! steps left, so does each match that it still completes. It is so whatever
//! completes them, and however the events are fed: one by one, in a batch,
//! after a restore, by the clock or at the end of the input. The tests set
//! small budgets, so that what they feed stays small.

use std::time::{Duration, Instant};

use varpulis_engine::{CompileOptions, Emit, EvalBudget, Event, Program, Value};

/// `bytes` for an input event, and all the steps it has by default.
fn bytes(bytes: u64) -> EvalBudget {
    EvalBudget::new(EvalBudget::EVENT_DEFAULT.steps(), bytes)
}

fn compile(source: &str, budget: EvalBudget) -> Program {
    let source = format!("connector Out = console()\n\n{source}");
    Program::check(&source).unwrap_or_else(|e| panic!("{e}\n{source}"));
    let options = CompileOptions::new().event_budget(budget);
    let mut program = Program::compile_with(&source, &options).unwrap();
    program.set_idle_grace(Some(Duration::from_mins(1)));
    program
}

/// `program` as a program that has just loaded `source` restores it.
fn restored(program: &Program, source: &str, budget: EvalBudget) -> Program {
    let mut next = compile(source, budget);
    next.restore(&program.snapshot().unwrap()).unwrap();
    next
}

/// An event of type `ty`, `second` seconds into an hour, with `fields`.
fn at(second: usize, ty: &str, fields: &str) -> Event {
    let (minute, second) = (second / 60, second % 60);
    let json = format!(r#"{{"@timestamp": "2026-12-24T10:{minute:02}:{second:02}Z", {fields}}}"#);
    varpulis_engine::event_from_json(ty, json.as_bytes()).unwrap()
}

/// `n` events `A`, one a second, numbered from 0, each with a text of `text`
/// bytes; then a `B`.
fn opened(n: usize, text: usize) -> Vec<Event> {
    let text = "x".repeat(text);
    let event = |i| at(i, "A", &format!(r#""n": {i}, "k": 1, "s": "{text}""#));
    (0..n).map(event).chain([at(n, "B", r#""k": 1"#)]).collect()
}

/// An `A`, `n` events `B` and a `C`: a closure of `n` events.
fn closure(n: usize) -> Vec<Event> {
    let b = |i| at(i, "B", &format!(r#""n": {i}"#));
    let events = std::iter::once(at(0, "A", r#""k": 1"#)).chain((1..=n).map(b));
    events.chain([at(n + 1, "C", r#""k": 1"#)]).collect()
}

/// How a host gives its events: one by one, all of them in a batch, or one by
/// one with a restore before each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fed {
    Alone,
    AtOnce,
    Restored,
}

const FED: [Fed; 3] = [Fed::Alone, Fed::AtOnce, Fed::Restored];

/// What `source` gives for `events`, then for the end of the input, each input
/// event under `budget`, and how many cuts it counts. A program restored counts
/// from there.
fn given(source: &str, events: &[Event], budget: EvalBudget, fed: Fed) -> (Vec<Emit>, u64) {
    let mut program = compile(source, budget);
    let calls = events.chunks(if fed == Fed::AtOnce { events.len() } else { 1 });
    let (mut all, mut cuts) = (Vec::new(), 0);
    for call in calls {
        if fed == Fed::Restored {
            cuts += program.losses().calls_cut;
            program = restored(&program, source, budget);
        }
        all.extend(program.feed_batch(call.to_vec()).unwrap());
    }
    all.extend(program.end_of_input().unwrap());
    (all, cuts + program.losses().calls_cut)
}

/// The field `name` of each event given.
fn field(given: &[Emit], name: &str) -> Vec<i64> {
    let int = |emit: &Emit| emit.event.get(name).and_then(Value::as_int);
    let ints: Option<Vec<i64>> = given.iter().map(int).collect();
    ints.unwrap_or_else(|| panic!("`{name}` in {given:?}"))
}

/// What `emit` is: its stream, the topic it goes to, and its field `n`.
fn told(emit: &Emit) -> String {
    let topic = emit.sink.as_ref().and_then(|sink| sink.topic.as_deref());
    let topic = topic.map(|topic| format!(" {topic}")).unwrap_or_default();
    let n = field(std::slice::from_ref(emit), "n")[0];
    format!("{}{topic} {n}", emit.stream)
}

const PAIRS: &str = "stream S = A as a\n    -> B as b\n    .within(1h)\n";

/// Hundreds of matches of more than a kilobyte go through what follows their
/// pattern within eight kilobytes: each has let go of its bytes when the next
/// one is made, or a few later where a window lists them.
#[test]
fn a_match_let_go_of_gives_its_bytes_back() {
    let all = "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n";
    // What follows the pattern, its events, and what comes out.
    let cases: [(&str, &str, Vec<Event>, &[i64]); 5] = [
        (
            PAIRS,
            ".where(match_duration_ms < 0)\n    .to(Out)",
            opened(400, 9),
            &[],
        ),
        (
            PAIRS,
            ".where(match_duration_ms in [2000, 300000])\n    .emit(n: a.n)",
            opened(400, 9),
            &[100, 398],
        ),
        // One for each event that the closure lists, then for each subset.
        (
            all,
            ".where(match_count == 9)\n    .emit(n: b.n)",
            closure(20),
            &[7],
        ),
        (
            all,
            ".subsets()\n    .where(match_count == 11)\n    .emit(n: count(b))",
            closure(9),
            &[9],
        ),
        // A window lets go of the matches that it has given.
        (
            PAIRS,
            ".window(2)\n    .aggregate(n: max(a_n))\n    .having(n > 397)\n    .emit(n: n)",
            opened(400, 9),
            &[399],
        ),
    ];
    for (pattern, rest, events, wanted) in cases {
        let source = format!("{pattern}    {rest}\n");
        for fed in FED {
            let (given, cuts) = given(&source, &events, bytes(8 << 10), fed);
            assert_eq!(
                (&*field(&given, "n"), cuts),
                (wanted, 0),
                "{fed:?}\n{source}"
            );
        }
    }
}

/// What holds the matches of an event past their making, the output, the runs
/// of a pattern, a window or a join, or the list of what the streams below have
/// yet to read, holds as many as the bytes of the event allow. Each other one
/// counts, once.
#[test]
fn an_event_gives_the_matches_that_its_bytes_hold() {
    let events = opened(100, 1000);
    let with_c = [events.clone(), vec![at(101, "C", r#""k": 1"#)]].concat();
    // What reads the matches, their events, how many matches it says it had, by
    // what it gives, and how many 64 KiB hold.
    type Had = fn(&[Emit]) -> usize;
    let one_each: Had = <[Emit]>::len;
    let counted: Had = |given| field(given, "n").iter().sum::<i64>() as usize;
    let readers: [(&str, &[Event], Had, usize); 9] = [
        ("    .to(Out)\n", &events, one_each, 20),
        ("    .emit(n: a.n, s: a.s)\n", &events, one_each, 37),
        (
            "\nstream T = S as s\n    -> C as c\n    .within(1h)\n    .emit(n: s.a_n)\n",
            &with_c,
            one_each,
            20,
        ),
        (
            "\nstream T = S\n    .window(1h)\n    .aggregate(n: count())\n    .emit(n: n)\n",
            &events,
            counted,
            20,
        ),
        (
            "\nstream T = S\n    .emit(n: a_n, s: a_s)\n",
            &events,
            one_each,
            36,
        ),
        (
            "\nstream T = S\n    .where(a_k == 1)\n    .to(Out)\n",
            &events,
            one_each,
            20,
        ),
        // The result of an aggregate pays as a match does.
        (
            "    .window(1)\n    .aggregate(n: max(a_n), s: last(a_s))\n    .to(Out)\n",
            &events,
            one_each,
            35,
        ),
        (
            "    .window(1)\n    .aggregate(n: max(a_n), s: last(a_s))\n\nstream T = S as s\n    -> C as c\n    .within(1h)\n    .emit(n: s.n)\n",
            &with_c,
            one_each,
            37,
        ),
        (
            "\nstream T = S\n    .partition_by(a_k)\n    .window(1)\n    .aggregate(n: max(a_n), s: last(a_s))\n    .to(Out)\n",
            &events,
            one_each,
            31,
        ),
    ];
    let (mut held, mut wanted) = (Vec::new(), Vec::new());
    for (reader, events, had, row) in readers {
        let source = format!("{PAIRS}{reader}");
        let (whole, cuts) = given(&source, events, EvalBudget::EVENT_DEFAULT, Fed::Alone);
        assert_eq!((had(&whole), cuts), (100, 0), "{source}");
        let (alone, cuts) = given(&source, events, bytes(64 << 10), Fed::Alone);
        let n = had(&alone);
        assert_eq!(n + cuts as usize, 100, "{source}");
        held.push(n);
        wanted.push(row);
        let json = |given: &[Emit]| given.iter().map(Emit::to_json).collect::<Vec<_>>();
        for fed in FED {
            let (again, same) = given(&source, events, bytes(64 << 10), fed);
            assert!(json(&again) == json(&alone), "{fed:?}\n{source}");
            assert_eq!(same, cuts, "{fed:?}\n{source}");
        }
    }
    assert_eq!(held, wanted);
}

/// The matches of an event are made one at a time, and what they give comes in
/// the order of the program all the same: by `.to()`, by deadline, and as each
/// closure grows.
#[test]
fn what_the_matches_of_an_event_give_comes_in_the_order_of_the_program() {
    let all = "stream S = A as a\n    -> all B as b\n    .within(1h)\n";
    let then_c = "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n";
    let outs = ".to(Out, topic: \"x\")\n    .to(Out, topic: \"y\")\n";
    let k = |i, ty| at(i, ty, &format!(r#""k": {i}"#));
    let two = vec![k(1, "A"), k(2, "A"), k(3, "B")];
    let of_each = (3..=22).map(|n| format!("S {n}")).collect::<Vec<_>>();
    let rows = [
        // All that goes by the first `.to()`, then all that goes by the second.
        (
            format!("{all}    .emit(n: a.k)\n    {outs}"),
            two.clone(),
            "S x 1, S x 2, S y 1, S y 2".to_string(),
        ),
        // A count window takes its events one at a time, and what comes after
        // it is done for each.
        (
            format!("{all}    .window(1)\n    .aggregate(n: last(a.k))\n    {outs}"),
            two,
            "S x 1, S y 1, S x 2, S y 2".to_string(),
        ),
        // The deadline of `S` is a second before that of `W`, which `T` reads.
        (
            "stream S = A as a\n    -> all B as b\n    .within(7s)\n    .longest()\n    .emit(n: match_count)\n\nstream W = A as a\n    -> all B as b\n    .within(8s)\n    .longest()\n\nstream T = W as w\n    -> B as d\n    .within(1h)\n    .emit(n: match_count)\n"
                .to_string(),
            vec![k(0, "A"), k(1, "B"), k(30, "B")],
            "S 2, T 2".to_string(),
        ),
        // Of 25 events a closure lists twenty: each match of `.each()` has it up
        // to one of them, and counts no other.
        (
            format!("{then_c}    .each()\n    .emit(n: match_count)\n"),
            closure(25),
            of_each.join(", "),
        ),
        // So does each match of `.subsets()`. Of the first ten thousand, fourteen
        // have one event of the closure.
        (
            format!("{then_c}    .subsets()\n    .where(count(b) < 2)\n    .emit(n: match_count)\n"),
            closure(25),
            ["S 3"; 14].join(", "),
        ),
    ];
    for (source, events, wanted) in rows {
        for fed in FED {
            let (given, cuts) = given(&source, &events, EvalBudget::EVENT_DEFAULT, fed);
            let given: Vec<_> = given.iter().map(told).collect();
            assert_eq!(
                (given.join(", "), cuts),
                (wanted.clone(), 0),
                "{fed:?}\n{source}"
            );
        }
    }
}

/// Each thing that a match takes comes off the budget of its input event,
/// wherever something holds it: these programs give as many results, and count
/// as many cuts, as their budget has room for.
#[test]
fn what_a_match_takes_is_paid_for_wherever_it_is() {
    let subsets =
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n    .subsets()\n";
    // `T` waits for the matches of `S`, which a deadline completes, and reads
    // them in its turn with the events that came meanwhile.
    let in_turns = "stream S = A as a\n    -> all B as b\n    .within(5s)\n    .subsets()\n\nstream T = B as d\n    -> all S as s\n    .within(1h)\n";
    let n = |i, ty, n| at(i, ty, &format!(r#""n": {n}"#));
    let mut waits = vec![n(0, "B", 1), n(1, "A", 1)];
    waits.extend((0..5).map(|_| n(2, "B", 1)));
    waits.extend([n(60, "A", 2), n(60, "B", 2), n(61, "B", 2)]);
    let one_key = (0..5).map(|i| at(i, "A", &format!(r#""k": 1, "i": {i}"#)));
    let one_key = one_key.chain([at(5, "B", r#""k": 1"#)]).collect();
    let steps = |steps| EvalBudget::new(steps, EvalBudget::EVENT_DEFAULT.bytes());
    let rows = [
        // What a match lists for each step, beside its event.
        (
            format!("{subsets}\nstream T = S\n    .emit(n: match_count)\n"),
            closure(8),
            bytes(100_000),
            (51, 204),
        ),
        // The names and the values of those that a window holds.
        (
            format!("{subsets}    .window(5000)\n    .aggregate(n: count())\n    .emit(n: n)\n"),
            closure(8),
            bytes(100_000),
            (0, 216),
        ),
        // Those that the window of a stream in turns let go of stay paid: a
        // snapshot can come between two turns.
        (
            format!("{in_turns}    .window(2)\n    .aggregate(n: count())\n    .emit(n: n)\n"),
            waits.clone(),
            bytes(100_000),
            (4, 111),
        ),
        // So do those that wait for the turn of another.
        (
            format!("{in_turns}\nstream U = B as e\n    -> all T as t\n    .within(1h)\n    .emit(n: match_count)\n"),
            waits,
            bytes(100_000),
            (0, 175),
        ),
        // A step for each event that the result of a join is made of.
        (
            "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1h)\n    .emit(n: A.k)\n".to_string(),
            one_key,
            steps(11),
            (0, 1),
        ),
    ];
    let (mut seen, mut wanted) = (Vec::new(), Vec::new());
    for (source, events, budget, row) in rows {
        let [alone, others @ ..] = FED.map(|fed| {
            let (given, cuts) = given(&source, &events, budget, fed);
            (given.len(), cuts)
        });
        assert_eq!(others, [alone; 2], "in a batch, then restored\n{source}");
        seen.push(alone);
        wanted.push(row);
    }
    assert_eq!(seen, wanted);
}

/// Whatever the bytes of an event are, they run out at the same match however
/// the events are fed: what the matches of an event pay does not follow those
/// of the events before it, whose names a stream still has and a restore does
/// not bring back.
#[test]
fn the_bytes_run_out_at_the_same_match_after_a_restore() {
    let long = "x".repeat(400);
    let a = |i| at(i, "A", &format!(r#""n": {i}, "{long}": 1"#));
    let b = |i| at(i, "B", r#""k": 1"#);
    let eight = (2..10).map(a).collect();
    let twice = [vec![a(0), b(1)], eight, vec![b(10), b(11)]].concat();
    for reader in [
        "    .to(Out)\n",
        "\nstream T = S as s\n    -> B as b\n    .within(1h)\n    .emit(n: s.a_n)\n",
        "\nstream T = S\n    .window(4)\n    .aggregate(n: count())\n",
    ] {
        let source = format!("{PAIRS}{reader}");
        let mut cuts_seen = Vec::new();
        for of_an_event in (4_000..12_000).step_by(700) {
            let of = |fed| {
                let (given, cuts) = given(&source, &twice, bytes(of_an_event), fed);
                (given.len(), cuts)
            };
            let alone = of(Fed::Alone);
            for fed in [Fed::AtOnce, Fed::Restored] {
                assert_eq!(of(fed), alone, "{of_an_event} bytes, {fed:?}\n{source}");
            }
            cuts_seen.push(alone.1);
        }
        cuts_seen.dedup();
        assert!(cuts_seen.len() > 2, "{cuts_seen:?}\n{source}");
    }
}

/// The matches of an event make each of their names once, and pay for it for
/// good: another may have it when the first is gone. So an event has the names
/// that its bytes hold, however few of its matches are held at once.
#[test]
fn the_names_of_the_matches_of_an_event_stay_paid() {
    let source = format!("{PAIRS}    .where(match_count < 0)\n    .to(Out)\n");
    // Forty matches let go of one after the other. The `A` of each has a name of
    // a kilobyte: that of all the others, or its own.
    let cut = |own: bool, fed| {
        let a = |i| {
            let name = if own { i } else { 0 };
            at(i, "A", &format!(r#""{name:0>1000}": 1"#))
        };
        let events = (0..40).map(a).chain([at(40, "B", r#""k": 1"#)]);
        given(&source, &events.collect::<Vec<_>>(), bytes(32_000), fed).1
    };
    for fed in FED {
        assert_eq!(cut(false, fed), 0, "{fed:?}");
        // With what finds it again, one takes 1 178 bytes.
        assert_eq!(cut(true, fed), 40 - 25, "{fed:?}");
    }
}

/// Two matches alike are both made, or neither is: a name that the first cannot
/// pay for is not made, and the next one does not find it.
#[test]
fn two_matches_alike_are_both_made_or_neither_is() {
    let names: Vec<String> = (0..40).map(|i| format!(r#""{i:0>100}": {i}"#)).collect();
    let a = |i| at(i, "A", &names.join(", "));
    let events = [a(0), a(1), at(2, "B", r#""k": 1"#)];
    let source = format!("{PAIRS}    .where(match_count < 0)\n    .to(Out)\n");
    let mut cuts_seen = Vec::new();
    for of_an_event in (1_000..20_000).step_by(500) {
        let cuts = FED.map(|fed| given(&source, &events, bytes(of_an_event), fed).1);
        assert_eq!(cuts, [cuts[0]; 3], "{of_an_event} bytes");
        cuts_seen.push(cuts[0]);
    }
    cuts_seen.dedup();
    assert_eq!(cuts_seen, [2, 0]);
}

/// Once an event has no steps left, no other match that it completes is made,
/// and each of them counts. A window brings none for the matches that fill it:
/// the event that completes them is the one that put them there.
#[test]
fn the_matches_past_the_steps_of_an_event_are_counted() {
    let events = opened(150, 1);
    let steps = EvalBudget::new(1_000, EvalBudget::EVENT_DEFAULT.bytes());
    // What follows the pattern, the field to read, and how many matches come
    // before the first result.
    for (rest, name, before) in [
        (".to(Out)", "a_n", 0),
        (
            ".window(1)\n    .aggregate(n: max(a_n))\n    .to(Out)",
            "n",
            0,
        ),
        (
            ".window(3, sliding: 1)\n    .aggregate(n: min(a_n))\n    .to(Out)",
            "n",
            2,
        ),
    ] {
        let source = format!("{PAIRS}    {rest}\n");
        let (alone, cuts) = given(&source, &events, steps, Fed::Alone);
        let n = alone.len();
        assert!((20..100).contains(&n), "{n}\n{source}");
        assert_eq!(before + n + cuts as usize, 150, "{source}");
        let first: Vec<i64> = (0..n as i64).collect();
        for fed in FED {
            let (again, same) = given(&source, &events, steps, fed);
            assert_eq!(
                (field(&again, name), same),
                (first.clone(), cuts),
                "{fed:?}\n{source}"
            );
        }
    }
}

/// The events of others in a window bring their bytes once to the event whose
/// matches make it slide, however often it gives them again.
#[test]
fn a_window_that_slides_brings_the_bytes_of_its_events_once() {
    let source = format!(
        "{PAIRS}    .window(20, sliding: 1)\n    .aggregate(n: max(a_n))\n    .emit(n: n)\n"
    );
    // The `B` that comes after `first` events `A` leaves as many matches in the
    // window; the 150 of the next one then make it slide.
    let results = |first: usize, of_an_event, fed| {
        let a = |i| at(i, "A", &format!(r#""n": {i}, "k": 1"#));
        let b = |i| at(i, "B", r#""k": 1"#);
        let (of_first, of_next) = ((0..first).map(a), (first + 1..first + 151).map(a));
        let events = of_first.chain([b(first)]).chain(of_next);
        let events: Vec<Event> = events.chain([b(first + 151)]).collect();
        let (given, cuts) = given(&source, &events, bytes(of_an_event), fed);
        // The first of them fills it with 19 before.
        assert_eq!(given.len() + cuts as usize, 150 - 19 + first, "{fed:?}");
        given.len()
    };
    let own = 64 << 10;
    let alone = |more| results(0, own + more, Fed::Alone);
    let (none, once) = (alone(0), alone(19 * (2 << 10)));
    assert!(once > 2 * none && once < 150 - 19, "{none}, {once}");
    for fed in FED {
        assert_eq!(results(19, own, fed), once, "{fed:?}");
    }
}

/// `n` streams, the first of which pairs the events of type `A`, each with the
/// next, and each other one the matches of the stream above it. A match has the
/// fields of the two that it takes, so it is larger than they are.
fn pairs(n: usize) -> String {
    chain(n, |name, above| {
        format!("stream {name} = {above} as x\n    -> {above} as y\n    .within(1h)\n")
    })
}

/// `n` joins, the first of `A` with `B`, and each other one of the join above
/// it with `B`. A match has the fields of the one that it takes, under their
/// names and under that of its join, so it is larger than that one.
fn joins(n: usize) -> String {
    chain(n, |name, above| {
        format!("stream {name} = join({above}, B)\n    .on({above}.k == B.k)\n    .window(1m)\n")
    })
}

/// Each stream on the one above, and `Out`, which says when the last one gives.
fn chain(n: usize, stream: impl Fn(&str, &str) -> String) -> String {
    let mut above = "A".to_string();
    let mut source = String::new();
    for level in 1..=n {
        let name = format!("S{level}");
        source += &format!("{}\n", stream(&name, &above));
        above = name;
    }
    source + &format!("stream Last = {above}\n    .emit(level: {n})\n")
}

/// The matches of the first streams of a chain fit in the bytes of an event, one
/// of each. The first that does not is cut, once each time it would be given,
/// and nothing comes to the streams below it, however many they are.
#[test]
fn a_chain_of_matches_ends_where_they_pass_the_bytes_of_an_event() {
    let of_a: Vec<Event> = (0..12).map(|i| at(i, "A", r#""v": 1"#)).collect();
    let both = [
        at(0, "A", r#""k": 1, "v": 1"#),
        at(1, "B", r#""k": 1, "v": 2"#),
    ];
    let shapes = [
        (pairs as fn(usize) -> String, &of_a[..]),
        (joins, &both[..]),
    ];
    for (source, events) in shapes {
        let of = |level: usize, fed| {
            let (given, cuts) = given(&source(level), events, bytes(64 << 10), fed);
            (given.len(), cuts)
        };
        let whole = |level: usize| {
            let (given, cuts) = given(
                &source(level),
                events,
                EvalBudget::EVENT_DEFAULT,
                Fed::Alone,
            );
            assert_eq!(cuts, 0);
            (given.len(), 0)
        };
        let fit = (1..9)
            .take_while(|&level| of(level, Fed::Alone).1 == 0)
            .count();
        assert!((3..8).contains(&fit), "{fit}");
        let past = of(fit + 1, Fed::Alone);
        assert_eq!(past.0, 0);
        for level in 1..=9 {
            let wanted = if level <= fit { whole(level) } else { past };
            for fed in FED {
                assert_eq!(of(level, fed), wanted, "{fed:?}\n{}", source(level));
            }
        }
    }
}

/// A match past the bytes left is lost, and nothing else: the events after the
/// one that completed it give what they give where it was given.
#[test]
fn a_match_cut_changes_nothing_of_what_the_next_events_give() {
    let sources = [
        "stream S = A as a\n    -> B as b\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)",
        "stream S = A as a\n    -> all B as b\n    -> C as c\n    .within(1h)\n    .subsets()",
        "pattern Alone = A as a -> NOT B within 2s\n\nstream S = Alone",
        "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        "stream S = left_join(A, B)\n    .on(A.k == B.k)\n    .window(1m)",
        // Two `A`s that no `B` met leave its window alone at one event.
        "stream S = left_join(A, B)\n    .on(A.k == B.k)\n    .window(1s)",
        "stream S = join(A, B, C)\n    .on(A.k == B.k and B.k == C.k)\n    .window(1m)",
    ];
    let types = [
        "A", "B", "A", "B", "B", "C", "A", "A", "C", "B", "A", "C", "C", "B",
    ];
    // An event that a join gives alone brings 2 KiB: its fields take more.
    let more = (0..30).map(|i| format!(r#", "f{i}": 0"#));
    let more = more.collect::<Vec<_>>().concat();
    let event = |(i, ty)| at(i, ty, &format!(r#""k": 1, "v": {i}{more}"#));
    let events: Vec<Event> = types.into_iter().enumerate().map(event).collect();
    // What each event gives, that at `short`, when there is one, having no
    // bytes; and how many matches are cut.
    let given = |source: &str, short: Option<usize>| {
        let mut program = compile(source, EvalBudget::EVENT_DEFAULT);
        let mut given = Vec::new();
        for (i, event) in events.iter().enumerate() {
            let none = short == Some(i);
            program.set_event_budget(if none {
                bytes(0)
            } else {
                EvalBudget::EVENT_DEFAULT
            });
            let outputs = program.feed(event.clone()).unwrap();
            given.push(outputs.iter().map(Emit::to_json).collect::<Vec<_>>());
        }
        (given, program.losses().calls_cut)
    };
    for source in sources {
        let source = format!("{source}\n    .to(Out)\n");
        let (whole, cut) = given(&source, None);
        let gives = whole.iter().filter(|given| !given.is_empty()).count();
        assert!(cut == 0 && gives > 1, "{source}{whole:?}");
        for short in 0..events.len() {
            let mut wanted = whole.clone();
            let lost = std::mem::take(&mut wanted[short]).len() as u64;
            assert_eq!(
                given(&source, Some(short)),
                (wanted, lost),
                "{short}: {source}"
            );
        }
    }
}

/// The matches that time completes at one deadline are one input event, and
/// those of the next deadline another, whatever passes them: an event of the
/// type that could cancel them, alone or with those before it in a batch, the
/// host's clock or the end of the input, after a restore too.
#[test]
fn the_matches_of_each_deadline_have_bytes_of_their_own() {
    let source = "pattern Alone = A as a -> NOT B within 10s\n\nstream S = Alone\n    .to(Out)\n";
    // A match holds a string of 10 000 bytes: 25 KiB hold two.
    let budget = bytes(25 << 10);
    let text = "x".repeat(10_000);
    let a = |(second, id)| at(second, "A", &format!(r#""id": {id}, "s": "{text}""#));
    let b = at(55, "B", r#""v": 1"#);
    // Three deadlines: 10, 15 and 60 seconds.
    let events = [(0, 1), (0, 2), (0, 3), (5, 4), (5, 5), (50, 6)].map(a);
    type Close = fn(&mut Program, &Event) -> Vec<Emit>;
    let closes: [(Close, &[i64]); 3] = [
        (|program, b| program.feed(b.clone()).unwrap(), &[1, 2, 4, 5]),
        (
            |program, _| {
                let two_minutes_and_a_half = Duration::from_secs(150);
                program
                    .tick_at(Instant::now() + two_minutes_and_a_half)
                    .unwrap()
            },
            &[1, 2, 4, 5, 6],
        ),
        (|program, _| program.end_of_input().unwrap(), &[1, 2, 4, 5]),
    ];
    for (i, (close, wanted)) in closes.into_iter().enumerate() {
        for after_a_restore in [false, true] {
            let mut program = compile(source, budget);
            assert!(program.feed_batch(events.to_vec()).unwrap().is_empty());
            if after_a_restore {
                program = restored(&program, source, budget);
            }
            let given = close(&mut program, &b);
            let given = (&*field(&given, "a_id"), program.losses().calls_cut);
            assert_eq!(given, (wanted, 1), "{i}, {after_a_restore}");
        }
    }
    let mut program = compile(source, budget);
    let all = [&events[..], &[b]].concat();
    let given = program.feed_batch(all).unwrap();
    assert_eq!(field(&given, "a_id"), [1, 2, 4, 5]);
    assert_eq!(program.losses().calls_cut, 1);
}
