//! The name of a constant that a result has too: a program reads the constant
//! there, or it does not load.
//!
//! The parser puts the value of a constant in the place of its name, and
//! leaves the name where the event read may hold a result of that name. The
//! checker refuses each name that is left (E018). The two are held together
//! here, by what comes of them: over each way to give a result the name of a
//! constant, each way to come to read it and each place that reads it, either
//! every place is refused, or the program gives what it gives once the
//! constants have names of their own.

mod common;

use common::{emitted, refused, EVENTS};

/// The constants, in each of the ways to write their values: the programs take
/// them in turn. An `@` before the name of one says that it is the constant's:
/// `@high` is `high`, or `own_high` in the program that shows what is meant.
const CONSTANTS: &[&str] = &[
    "const @high = 8\nconst @key = \"b\"\nconst @limits = {\"high\": 8}\n",
    "const @high = 2 ** 3\nlet @key = \"b\" + \"\"\nconst @limits = {\"high\": 4 + 4}\n",
    "const @high = @limits[\"high\"]\nconst @key = @keys[1]\nconst @limits = {\"high\": 8}\n\
     const @keys = [\"a\", \"b\"]\n",
    "let @high = if 1 < 2 then 8 else 0\nlet @key = if not true then \"a\" else \"b\"\n\
     let @limits = if \"a\" in \"abc\" then {\"high\": 8} else {\"high\": 0}\n",
    "const @high = null ?? 8\nconst @key = \"abc\"[1]\n\
     const @limits = [{\"high\": 0}, {\"high\": 8}][1:][0]\n",
];

/// What gives other values under those names, to the events of `T`.
const OTHERS: &[&str] = &[
    ".emit(high: v, key: k, limits: v, k: k)",
    ".select(high: v, key: k, limits: v, k: k)",
    ".window(1)\n    .aggregate(high: last(v), key: last(k), limits: last(v), k: last(k))",
];

/// What gives the constants themselves.
const CARRIED: &[&str] = &[
    ".emit(high: @high, key: @key, limits: @limits, k: k)",
    ".select(high: @high, key: @key, limits: @limits, k: k)",
    ".window(1)\n    .aggregate(high: max(@high), key: last(@key), limits: first(@limits), \
     k: last(k))",
    ".window(1)\n    .aggregate(high: min(@high), key: @key, limits: last(@limits), k: last(k))",
];

/// A second stream that gives other values under the names.
const OTHER: &str = "U = C\n    .emit(high: v, key: k, limits: v, k: k)";

/// How a stream comes to read the events of `T`: the streams between the two,
/// and what it reads.
const PATHS: &[(&[&str], &str)] = &[
    (&[], "T"),
    (&[], "T as t"),
    (&["R = T\n    .where(k != \"q\")"], "R"),
    (&["Q = T", "R = Q\n    .window(1)"], "R"),
    (&[], "merge(T, A)"),
    (&["M = merge(T, A)"], "M"),
    (&["M = merge(A, T)", "R = M"], "R"),
    (&["M = merge(T, A)"], "merge(M, C)"),
    (&[OTHER], "merge(T, U)"),
    (&[OTHER, "M = merge(T, U)"], "M"),
    (&["U = C\n    .emit(k: k)", "M = merge(T, U)"], "M"),
    (&[], "merge(stream X = T.where(k != \"q\"), A)"),
    (&["M = merge(stream X = T.where(k != \"q\"), A)"], "M"),
    (&[], "join(T, C)\n    .on(T.k == C.k)\n    .window(1h)"),
    (
        &["J = join(C, T)\n    .on(T.k == C.k)\n    .window(1h)"],
        "J",
    ),
];

/// Operators that read a constant.
const READERS: &[&str] = &[
    ".where(@high > 7.5)\n    .emit(x: 1)",
    ".where(@limits.high > 7.5)\n    .emit(x: 1)",
    ".emit(x: @high)",
    ".emit(high: @high)",
    ".emit(x: if @high > 7.5 then 1 else 0)",
    ".emit(x: [1, 60].map(y => y + @high))",
    ".emit(x: @limits[\"high\"])",
    ".select(x: @high)\n    .emit(x: x)",
    ".process(note(@high))",
    ".to(Out, topic: \"by.\" + @key)",
    ".window(2)\n    .aggregate(x: sum(@high))\n    .emit(x: x)",
];

/// The same, where a stream is read by its name, `$`.
const CONDITIONS: &[&str] = &[
    "stream S = $ where @high > 7.5 as t\n    .emit(x: 1)\n",
    "stream S = A as a -> $ where @high > 7.5 as t\n    .within(1h)\n    .emit(x: 1)\n",
    "stream S = $ where @high > 7.5 as t -> D as d\n    .within(1h)\n    .emit(x: 1)\n",
    "stream S = $ as t\n    .where(@high > 7.5)\n    -> D as d\n    .within(1h)\n    .emit(x: 1)\n",
    "stream S = A as a -> D as d\n    .within(1h)\n    .not($ where @high < 7.5)\n    .emit(x: 1)\n",
    "stream S = A as a -> all $ where @high > 7.5 as t\n    .within(1h)\n    .emit(x: count(t))\n",
    "pattern P = A as a -> $ where @high > 7.5 as t within 1h\nstream S = P\n    .emit(x: 1)\n",
    "stream S = merge(stream L = $.where(@high > 7.5), D)\n    .emit(x: 1)\n",
];

/// What a program declares beside its streams.
const AROUND: &str = "fn note(q: float):\n    emit Note(q: q)\n\
                      connector Out = nats(url: \"nats://localhost:4222\")\n";

/// The streams that read a constant and what `head` gives, each once: `S0`,
/// `S1`...
fn readers(head: &str) -> Vec<String> {
    // A join has a window already.
    let read_there = |ops: &&&str| !(head.starts_with("join(") && ops.starts_with(".window("));
    let operators = READERS.iter().filter(read_there);
    let mut all: Vec<String> = operators
        .map(|ops| format!("stream S = {head}\n    {ops}\n"))
        .collect();
    if head.len() == 1 {
        all.extend(CONDITIONS.iter().map(|stream| stream.replace('$', head)));
    }
    let numbered = |(i, reader): (usize, String)| {
        let stream = reader.replace("stream S =", &format!("stream S{i} ="));
        stream
            .replace("P =", &format!("P{i} ="))
            .replace("= P\n", &format!("= P{i}\n"))
    };
    all.into_iter().enumerate().map(numbered).collect()
}

/// What each stream of `program` gives, with the time and the topic of each
/// result.
fn gives(program: &str) -> Vec<String> {
    let (emits, losses) = emitted(program, EVENTS);
    assert!(!emits.is_empty(), "nothing:\n{program}");
    let shown = |e: &varpulis_engine::Emit| format!("{} {} {:?}", e.stream, e.to_json(), e.sink);
    let results = emits.iter().map(shown);
    results.chain([format!("{losses:?}")]).collect()
}

/// A name that a constant and a result have is the constant's, or the program
/// is refused, wherever it is read.
#[test]
fn a_program_that_loads_reads_the_constant() {
    let declared =
        ["A", "B", "C", "D"].map(|event| format!("event {event}:\n    k: str\n    v: float\n"));
    let mut constants = CONSTANTS.iter().cycle();
    let makers = OTHERS.iter().map(|ops| (ops, false));
    for (maker, carried) in makers.chain(CARRIED.iter().map(|ops| (ops, true))) {
        for (between, head) in PATHS {
            let readers = readers(head);
            let mut streams = vec![format!("stream T = B\n    {maker}\n")];
            streams.extend(between.iter().map(|stream| format!("stream {stream}\n")));
            streams.extend(readers.iter().cloned());
            // The statements in the other order, with each type declared.
            let mut next = || constants.next().unwrap();
            let written = format!("{AROUND}{}{}", next(), streams.concat());
            streams.reverse();
            let declared = declared.concat();
            let reversed = format!("{declared}{AROUND}{}{}", streams.concat(), next());
            // The fields of a match are not looked at: a name of a constant is
            // the constant's in what reads a join.
            let joined = head.starts_with("join(") || between.iter().any(|s| s.contains("join("));
            for program in [written, reversed] {
                let read = program.replace('@', "");
                if joined || (carried && !between.contains(&OTHER)) {
                    let meant = program.replace('@', "own_");
                    assert_eq!(gives(&read), gives(&meant), "{read}");
                    continue;
                }
                let error = refused(&read);
                let clash = "` says two things here: a constant, and ";
                for says in ["error[", clash] {
                    assert_eq!(
                        error.matches(says).count(),
                        readers.len(),
                        "{read}\n{error}"
                    );
                }
            }
        }
    }
}
