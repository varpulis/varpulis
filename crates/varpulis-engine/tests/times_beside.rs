//! What an operator gives beside a duration or a date, for every pair of kinds,
//! wherever a program may write it.
//!
//! The grids are written by hand from `docs/language/operators.md` ("Beside a
//! duration or a date"): beside one, a number is milliseconds, those of a date
//! since 1970, and a text is the duration or the date that it writes. Two dates
//! subtracted are a number of milliseconds.
//!
//! The same operation gives the same answer on literals, on constants, on the
//! fields of an event, in a `.where()`, in a step of a sequence, whether the
//! step engine files its runs or reads them one by one, in an `and` of steps and
//! in a `.having()`.

mod common;

use common::{refused, warnings};
use varpulis_engine::{Emit, Event, LossCounters, Program, Value};

/// The kinds of value, one of each of two seconds.
const KINDS: [&str; 9] = [
    "2000",
    "2000.0",
    "\"2s\"",
    "\"1970-01-01T00:00:02Z\"",
    "\"none\"",
    "2s",
    "@1970-01-01T00:00:02Z",
    "true",
    "[2000]",
];

/// `row == column`: true, false, or no value.
const EQUAL: [&str; 9] = [
    // 2000  2000.0  "2s"  "1970.."  "none"  2s  @1970..  true  [2000]
    "t t f f f t t f f", // 2000
    "t t f f f t t f f", // 2000.0
    "f f t f f t f f f", // "2s"
    "f f f t f f t f f", // "1970-01-01T00:00:02Z"
    "f f f f t . . f f", // "none"
    "t t t f . t f f f", // 2s
    "t t f t . f t f f", // @1970-01-01T00:00:02Z
    "f f f f f f f t f", // true
    "f f f f f f f f t", // [2000]
];

/// `row < column`. Two texts go by their characters.
const LESS: [&str; 9] = [
    // 2000  2000.0  "2s"  "1970.."  "none"  2s  @1970..  true  [2000]
    "f f . . . f f . .", // 2000
    "f f . . . f f . .", // 2000.0
    ". . f f t f . . .", // "2s"
    ". . t f t . f . .", // "1970-01-01T00:00:02Z"
    ". . f f f . . . .", // "none"
    "f f f . . f . . .", // 2s
    "f f . f . . f . .", // @1970-01-01T00:00:02Z
    ". . . . . . . . .", // true
    ". . . . . . . . .", // [2000]
];

/// `row + column`: `N` a number, `S` a text, `D` a duration, `T` a date.
const ADDED: [&str; 9] = [
    // 2000  2000.0  "2s"  "1970.."  "none"  2s  @1970..  true  [2000]
    "N N . . . N T . .", // 2000
    "N N . . . N T . .", // 2000.0
    ". . S S S D T . .", // "2s"
    ". . S S S T . . .", // "1970-01-01T00:00:02Z"
    ". . S S S . . . .", // "none"
    "N N D T . D T . .", // 2s
    "T T T . . T . . .", // @1970-01-01T00:00:02Z
    ". . . . . . . . .", // true
    ". . . . . . . . .", // [2000]
];

/// `row - column`.
const TAKEN: [&str; 9] = [
    // 2000  2000.0  "2s"  "1970.."  "none"  2s  @1970..  true  [2000]
    "N N . . . N N . .", // 2000
    "N N . . . N N . .", // 2000.0
    ". . . . . D . . .", // "2s"
    ". . . . . T N . .", // "1970-01-01T00:00:02Z"
    ". . . . . . . . .", // "none"
    "N N D . . D . . .", // 2s
    "T T T N . T N . .", // @1970-01-01T00:00:02Z
    ". . . . . . . . .", // true
    ". . . . . . . . .", // [2000]
];

const S: u64 = 1_000_000_000;

fn value(kind: usize) -> Value {
    match kind {
        0 => Value::Int(2000),
        1 => Value::Float(2000.0),
        2 => Value::str("2s"),
        3 => Value::str("1970-01-01T00:00:02Z"),
        4 => Value::str("none"),
        5 => Value::Duration(2 * S),
        6 => Value::Timestamp(2 * S as i64),
        7 => Value::Bool(true),
        _ => Value::array(vec![Value::Int(2000)]),
    }
}

fn cell(grid: &[&str; 9], row: usize, column: usize) -> char {
    let cells = grid[row].split(' ').filter_map(|cell| cell.chars().next());
    cells.collect::<Vec<_>>()[column]
}

/// What a comparison says of two values.
type Says = fn(usize, usize) -> Option<bool>;

fn says(cell: char) -> Option<bool> {
    match cell {
        't' => Some(true),
        'f' => Some(false),
        _ => None,
    }
}

fn equal(row: usize, column: usize) -> Option<bool> {
    says(cell(&EQUAL, row, column))
}

fn less(row: usize, column: usize) -> Option<bool> {
    says(cell(&LESS, row, column))
}

/// `row <= column` where `row < column` has a value: less, or equal.
fn at_most(row: usize, column: usize) -> Option<bool> {
    let less = less(row, column)?;
    Some(less || equal(row, column) == Some(true))
}

const COMPARISONS: [(&str, Says); 9] = [
    ("l == r", equal),
    ("l != r", |l, r| Some(!equal(l, r)?)),
    ("l < r", less),
    ("l <= r", at_most),
    ("l > r", |l, r| less(r, l)),
    ("l >= r", |l, r| at_most(r, l)),
    // An element beside which `==` has no value is another one.
    ("l in [r]", |l, r| Some(equal(l, r).unwrap_or(false))),
    ("l not in [r]", |l, r| Some(!equal(l, r).unwrap_or(false))),
    ("contains([null, r], l)", |l, r| {
        Some(equal(l, r).unwrap_or(false))
    }),
];

fn pairs() -> impl Iterator<Item = (usize, usize)> {
    (0..KINDS.len()).flat_map(|l| (0..KINDS.len()).map(move |r| (l, r)))
}

/// `test` with `left` and `right` in the place of `l` and `r`.
fn written(test: &str, left: &str, right: &str) -> String {
    let word = |at: usize, name: char| {
        let is_name = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
        let (before, after) = (&test[..at], &test[at + 1..]);
        test[at..].starts_with(name)
            && !is_name(before.chars().last())
            && !is_name(after.chars().next())
    };
    let mut out = String::new();
    for (at, c) in test.char_indices() {
        if word(at, 'l') {
            out.push_str(left);
        } else if word(at, 'r') {
            out.push_str(right);
        } else {
            out.push(c);
        }
    }
    out
}

fn run(program: &str, events: Vec<Event>) -> (Vec<Emit>, LossCounters) {
    let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
    let mut emits = Vec::new();
    for (second, event) in events.into_iter().enumerate() {
        let at = varpulis_engine::DateTime::from_timestamp(1_790_000_000 + second as i64, 0);
        emits.extend(loaded.feed(event.with_timestamp(at.unwrap())).unwrap());
    }
    emits.extend(loaded.end_of_input().unwrap());
    (emits, loaded.losses())
}

fn of(event_type: &str, name: &'static str, kind: usize) -> Event {
    let event = Event::new(event_type).with_field(name, value(kind));
    event.with_field("kind", kind as i64)
}

/// The kinds of `x` in the results of `S`.
fn passed(emits: &[Emit]) -> Vec<usize> {
    let kinds = emits
        .iter()
        .map(|emit| emit.event.get_int("x").unwrap() as usize);
    let mut kinds: Vec<_> = kinds.collect();
    kinds.sort_unstable();
    kinds
}

/// On the fields of an event, which can hold any value: a filter keeps the events
/// of which the test is true, and counts those of which it has no value.
#[test]
fn a_comparison_of_two_fields() {
    for (test, says) in COMPARISONS {
        let program = format!("stream S = E\n    .where({test})\n    .emit(x: 1)");
        for (l, r) in pairs() {
            let event = Event::new("E")
                .with_field("l", value(l))
                .with_field("r", value(r));
            let (emits, losses) = run(&program, vec![event]);
            let (l, r) = (KINDS[l], KINDS[r]);
            let given = (losses.filters_without_value == 0).then_some(!emits.is_empty());
            let expected = says(kind(l), kind(r));
            assert_eq!(given, expected, "{}", written(test, l, r));
        }
    }
}

fn kind(literal: &str) -> usize {
    KINDS.iter().position(|kind| *kind == literal).unwrap()
}

/// Beside a value that the program writes, and as an operation on two of them, or
/// on two constants. What is refused has a value on no event.
#[test]
fn a_comparison_with_what_the_program_writes() {
    for (test, says) in COMPARISONS {
        for (l, r) in pairs() {
            let expected = says(l, r);
            let on_left = written(test, "f", KINDS[r]);
            let on_right = written(test, KINDS[l], "f");
            for (test, kind) in [(on_left, l), (on_right, r)] {
                let program = format!("stream S = E\n    .where({test})\n    .emit(x: 1)");
                if let Err(e) = Program::compile(&program) {
                    assert_eq!(expected, None, "{program}\n{e}");
                    continue;
                }
                let (emits, losses) = run(&program, vec![of("E", "f", kind)]);
                let given = (losses.filters_without_value == 0).then_some(!emits.is_empty());
                assert_eq!(given, expected, "{test} of {}", KINDS[kind]);
            }
            let literals = written(test, KINDS[l], KINDS[r]);
            let constants = format!("const L = {}\nconst R = {}\n", KINDS[l], KINDS[r]);
            for (declared, test) in [("", &*literals), (&*constants, &*written(test, "L", "R"))] {
                let program = format!("{declared}stream S = E\n    .emit(x: {test})");
                match Program::compile(&program) {
                    Ok(_) => {
                        let (emits, _) = run(&program, vec![Event::new("E")]);
                        let given = emits[0].event.get("x").and_then(Value::as_bool);
                        assert_eq!(given, expected, "{program}");
                    }
                    Err(e) => assert_eq!(expected, None, "{program}\n{e}"),
                }
            }
        }
    }
}

/// In a step: the runs of an earlier step that hold a value of each kind, few of
/// them, which are read one by one, or many, which the engine files by their
/// values.
#[test]
fn a_comparison_in_a_step() {
    for (test, says) in COMPARISONS {
        for (left, right) in [("l", "a.r"), ("a.l", "r")] {
            let test = written(test, left, right);
            let program = format!(
                "stream S = A as a\n    -> B where {test} as b\n    .within(1h)\n    \
                 .emit(x: a.kind)"
            );
            for copies in [1, 4] {
                let (held, read) = if left == "l" { ("r", "l") } else { ("l", "r") };
                for (at_hand, its_kind) in KINDS.iter().enumerate() {
                    let kinds = (0..copies).flat_map(|_| 0..KINDS.len());
                    let mut events: Vec<_> = kinds.map(|kind| of("A", held, kind)).collect();
                    events.push(of("B", read, at_hand));
                    let (emits, losses) = run(&program, events);
                    let answers = |kind| {
                        let (l, r) = if left == "l" {
                            (at_hand, kind)
                        } else {
                            (kind, at_hand)
                        };
                        says(l, r)
                    };
                    let all = || (0..KINDS.len()).flat_map(|kind| vec![kind; copies]);
                    let expected: Vec<_> = all().filter(|k| answers(*k) == Some(true)).collect();
                    let said = format!("{test}, {its_kind} at hand, {copies} of each");
                    assert_eq!(passed(&emits), expected, "{said}");
                    let without = all().filter(|kind| answers(*kind).is_none()).count();
                    assert_eq!(losses.filters_without_value > 0, without > 0, "{said}");
                }
            }
        }
    }
}

/// `==` beside a duration does not pass from one value to the next: `2000 == 2s`
/// and `2s == "2s"`, and 2000 is not `"2s"`. The events of an `and` are taken
/// whichever comes first.
#[test]
fn an_and_of_steps_on_a_number_a_duration_and_a_text() {
    let program = "stream S = (A as a and B where k == a.k as b and C where k == b.k as c)\n    \
                   .within(1h)\n    .emit(x: 1)";
    let texts = ["2s", "2000ms"].map(Value::str);
    for text in texts {
        let held = [("A", text), ("B", value(5)), ("C", value(0))];
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        for order in orders {
            let events = order.map(|at: usize| {
                let (event_type, value) = held[at].clone();
                Event::new(event_type).with_field("k", value)
            });
            let (emits, _) = run(program, events.to_vec());
            assert_eq!(emits.len(), 1, "{order:?}");
        }
    }
}

/// In a `.having()`, on the results of a window.
#[test]
fn a_comparison_in_a_having() {
    for (test, says) in COMPARISONS {
        let program = format!(
            "stream S = E\n    .window(1)\n    .aggregate(l: last(l), r: last(r), x: count())\n    \
             .having({test})\n    .emit(x: x)"
        );
        for (l, r) in pairs() {
            let event = Event::new("E")
                .with_field("l", value(l))
                .with_field("r", value(r));
            let (emits, _) = run(&program, vec![event]);
            assert_eq!(
                !emits.is_empty(),
                says(l, r) == Some(true),
                "{program}\n{l} {r}"
            );
        }
    }
}

/// What a sum and a difference give: a value of the kind of the grid, on fields,
/// beside a literal and in a constant. Two values written out of two kinds are
/// refused, but for a duration beside a date.
#[test]
fn a_sum_and_a_difference() {
    for (op, grid) in [("+", &ADDED), ("-", &TAKEN)] {
        for (l, r) in pairs() {
            let expected = cell(grid, l, r);
            let (left, right) = (KINDS[l], KINDS[r]);
            let given = |test: &str, event: Event| {
                let program = format!("stream S = E\n    .emit(x: {test})");
                let (emits, losses) = run(&program, vec![event]);
                let x = emits[0].event.get("x").cloned();
                assert_eq!(losses.values_left_out == 0, x.is_some(), "{test}");
                match x {
                    None => '.',
                    Some(Value::Int(_) | Value::Float(_)) => 'N',
                    Some(Value::Str(_)) => 'S',
                    Some(Value::Duration(_)) => 'D',
                    Some(Value::Timestamp(_)) => 'T',
                    Some(other) => panic!("{test}: {other:?}"),
                }
            };
            let event = Event::new("E")
                .with_field("l", value(l))
                .with_field("r", value(r));
            assert_eq!(
                given(&format!("l {op} r"), event),
                expected,
                "{left} {op} {right}"
            );
            let sides = [
                (format!("f {op} {right}"), l),
                (format!("{left} {op} f"), r),
            ];
            for (test, kind) in sides {
                let program = format!("stream S = E\n    .emit(x: {test})");
                match Program::compile(&program) {
                    Ok(_) => assert_eq!(given(&test, of("E", "f", kind)), expected, "{test}"),
                    Err(e) => assert_eq!(expected, '.', "{test}\n{e}"),
                }
            }
            // Written out, both of one kind: each of these is a number, a text, a
            // duration or a date.
            let of_one_kind = |l: usize, r: usize| {
                let kinds = [0, 0, 1, 1, 1, 2, 3, 4, 5];
                kinds[l] == kinds[r]
            };
            let is_moved = (l, r) == (5, 6) || (l, r) == (6, 5);
            let has_one = expected != '.' && (of_one_kind(l, r) || is_moved);
            let literals = format!("stream S = E\n    .emit(x: {left} {op} {right})");
            let constants = format!(
                "const L = {left}\nconst R = {right}\nstream S = E\n    .emit(x: L {op} R)"
            );
            for program in [literals, constants] {
                if has_one {
                    let (emits, _) = run(&program, vec![Event::new("E")]);
                    assert!(emits[0].event.get("x").is_some(), "{program}");
                } else {
                    let error = refused(&program);
                    assert!(error.contains("E062"), "{program}\n{error}");
                }
            }
        }
    }
}

/// The three that every user writes first.
#[test]
fn the_time_of_events_beside_a_duration_and_a_date() {
    let program = "stream S = A as a\n    -> B where b.timestamp - a.timestamp < 2s as b\n    \
                   .within(1m)\n    .emit(x: 1)";
    let program = program.replace("b.timestamp", "timestamp");
    let events = |gap: usize| {
        let mut events = vec![Event::new("A")];
        events.extend((1..gap).map(|_| Event::new("Z")));
        events.push(Event::new("B"));
        events
    };
    assert_eq!(run(&program, events(1)).0.len(), 1);
    assert_eq!(run(&program, events(2)).0.len(), 0);

    let of_a_match = "stream S = A as a -> B as b\n    .within(1m)\n    \
                      .where(match_duration_ms > 1500ms)\n    .emit(x: 1)";
    assert_eq!(run(of_a_match, events(1)).0.len(), 0);
    assert_eq!(run(of_a_match, events(2)).0.len(), 1);

    // The events are of 2026-09-21.
    let since = |date: &str| {
        let program = format!("stream S = A\n    .where(timestamp >= {date})\n    .emit(x: 1)");
        assert_eq!(warnings(&program), Vec::<String>::new());
        run(&program, events(1)).0.len()
    };
    assert_eq!(since("@2026-01-01T00:00:00Z"), 1);
    assert_eq!(since("@2027-01-01T00:00:00Z"), 0);
    assert_eq!(since("@2026-01-01T00:00:00Z + 30d"), 1);
}

/// A number of seconds is not read as milliseconds: the writing that compares the
/// milliseconds is given.
#[test]
fn a_number_of_seconds_beside_a_duration() {
    let step = |test: &str| {
        format!("stream S = A as a\n    -> B where {test} as b\n    .within(1m)\n    .emit(x: 1)")
    };
    let error = refused(&step("(timestamp - a.timestamp) / 1000 < 5s"));
    assert!(
        error.contains("E062") && error.contains("a number of seconds"),
        "{error}"
    );
    assert!(error.contains("`timestamp - a.timestamp < 5s`"), "{error}");
    let error = refused(&step("5m > (timestamp - a.timestamp) / 60000"));
    assert!(error.contains("a number of minutes"), "{error}");
    assert!(error.contains("`5m > timestamp - a.timestamp`"), "{error}");
}
