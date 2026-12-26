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
use serde_json::json;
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

/// A side of an operation that is a field declared `duration` or `timestamp`, or
/// both, and what is not as in the grids then: a row and a column, and what the
/// operation gives, `==`, `<`, `+` and `-`. A field holds what comes: the operator
/// reads a text in it as the grids read it beside a duration or a date, and a
/// number beside a text as what the field is declared. One that writes no such
/// time is a text.
struct Declared {
    ty: &'static str,
    left: bool,
    right: bool,
    changes: &'static [(usize, usize, &'static str)],
}

const DECLARED: [Declared; 6] = [
    Declared {
        ty: "duration",
        left: true,
        right: false,
        changes: &[
            (0, 2, "t f D D"),
            (1, 2, "t f D D"),
            (2, 0, "t f N N"),
            (2, 1, "t f N N"),
            (2, 2, "t f D D"),
            (0, 3, "f . T ."),
            (1, 3, "f . T ."),
            (2, 3, "f . T ."),
        ],
    },
    Declared {
        ty: "duration",
        left: false,
        right: true,
        changes: &[
            (0, 2, "t f N N"),
            (1, 2, "t f N N"),
            (2, 0, "t f D D"),
            (2, 1, "t f D D"),
            (2, 2, "t f D D"),
            (3, 0, "f . T T"),
            (3, 1, "f . T T"),
            (3, 2, "f . T T"),
        ],
    },
    Declared {
        ty: "duration",
        left: true,
        right: true,
        changes: &[
            (0, 2, "t f D D"),
            (1, 2, "t f D D"),
            (2, 0, "t f D D"),
            (2, 1, "t f D D"),
            (2, 2, "t f D D"),
            (0, 3, "f . T ."),
            (1, 3, "f . T ."),
            (2, 3, "f . T ."),
            (3, 0, "f . T T"),
            (3, 1, "f . T T"),
            (3, 2, "f . T T"),
        ],
    },
    Declared {
        ty: "timestamp",
        left: true,
        right: false,
        changes: &[
            (0, 3, "t f . N"),
            (1, 3, "t f . N"),
            (3, 0, "t f T T"),
            (3, 1, "t f T T"),
            (3, 3, "t f . N"),
            (0, 2, "f . T T"),
            (1, 2, "f . T T"),
            (3, 2, "f . T T"),
        ],
    },
    Declared {
        ty: "timestamp",
        left: false,
        right: true,
        changes: &[
            (0, 3, "t f T N"),
            (1, 3, "t f T N"),
            (3, 0, "t f . N"),
            (3, 1, "t f . N"),
            (3, 3, "t f . N"),
            (2, 0, "f . T ."),
            (2, 1, "f . T ."),
            (2, 3, "f . T ."),
        ],
    },
    Declared {
        ty: "timestamp",
        left: true,
        right: true,
        changes: &[
            (0, 3, "t f . N"),
            (1, 3, "t f . N"),
            (3, 0, "t f . N"),
            (3, 1, "t f . N"),
            (3, 3, "t f . N"),
            (0, 2, "f . T T"),
            (1, 2, "f . T T"),
            (3, 2, "f . T T"),
            (2, 0, "f . T ."),
            (2, 1, "f . T ."),
            (2, 3, "f . T ."),
        ],
    },
];

impl Declared {
    /// What `test` says of `l` and `r`, one of [`COMPARISONS`].
    fn says(&self, test: &str, l: usize, r: usize) -> Option<bool> {
        let equal = |l, r| says(self.cell(0, &EQUAL, l, r));
        let less = |l, r| says(self.cell(1, &LESS, l, r));
        let at_most = |l, r| Some(less(l, r)? || equal(l, r) == Some(true));
        let more = |l, r| Some(!at_most(l, r)?);
        match test {
            "l == r" => equal(l, r),
            "l != r" => equal(l, r).map(|equal| !equal),
            "l < r" => less(l, r),
            "l <= r" => at_most(l, r),
            "l > r" => more(l, r),
            "l >= r" => less(l, r).map(|less| !less),
            // An element of a list is the value it is, whatever its field is declared.
            "l in [r]" | "l not in [r]" | "contains([null, r], l)" | "[r, null].contains(l)" => {
                let is_declared = self.left;
                let equal = if is_declared {
                    equal(l, r)
                } else {
                    self::equal(l, r)
                };
                Some(equal.unwrap_or(false) == (test != "l not in [r]"))
            }
            _ => unreachable!("{test}"),
        }
    }

    /// What the operation at `place` of a change gives, whose grid is `grid`.
    fn cell(&self, place: usize, grid: &[&str; 9], row: usize, column: usize) -> char {
        let mut changes = self.changes.iter();
        match changes.find(|(r, c, _)| (*r, *c) == (row, column)) {
            Some((_, _, gives)) => gives.split(' ').nth(place).unwrap().chars().next().unwrap(),
            None => cell(grid, row, column),
        }
    }

    /// The declarations of the events `of`, which holds `l`, and `with`, `r`.
    fn events(&self, of: &str, with: &str) -> String {
        let ty = |is: bool| if is { self.ty } else { "any" };
        let (l, r) = (ty(self.left), ty(self.right));
        if of == with {
            format!("event {of}:\n    l: {l}\n    r: {r}\n")
        } else {
            format!("event {of}:\n    l: {l}\nevent {with}:\n    r: {r}\n")
        }
    }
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

const COMPARISONS: [(&str, Says); 10] = [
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
    ("[r, null].contains(l)", |l, r| {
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
fn passed<'e>(emits: impl IntoIterator<Item = &'e Emit>) -> Vec<usize> {
    let kinds = emits
        .into_iter()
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

/// Whether each event of a closure, one of each kind that holds it in `held`, is asked
/// alone what comes after the closure: `test`, in turn with an event of each kind that
/// holds it in `read`. A step gives a match for those that it `holds` for, and an absence
/// and a `.not()` for the others.
fn each_waits(
    events: &str,
    test: &str,
    [held, read]: [&'static str; 2],
    holds: impl Fn(usize, usize) -> bool,
) {
    let declared = if events.is_empty() {
        ""
    } else {
        "event First:\n    turn: int\nevent Last:\n    turn: int\n"
    };
    // A turn is over when the next one begins.
    let within = KINDS.len() + 3;
    let program = format!(
        "{events}{declared}\
         stream Step = First as f\n    -> all A as a\n    -> B where {test}\n    \
         .within({within}s)\n    .emit(x: a.kind, turn: f.turn)\n\
         pattern Alone = First as f\n    -> all A as a\n    -> NOT B where {test}\n    \
         within {within}s\n\
         stream Absence = Alone\n    .emit(x: a.kind, turn: f.turn)\n\
         stream Not = First as f\n    -> all A as a\n    -> Last as l\n    \
         .within({within}s)\n    .not(B where {test})\n    .emit(x: a.kind, turn: f.turn)"
    );
    let first = |turn: usize| Event::new("First").with_field("turn", turn as i64);
    let kinds = || 0..KINDS.len();
    let mut fed = Vec::new();
    for turn in kinds() {
        fed.push(first(turn));
        fed.extend(kinds().map(|kind| of("A", held, kind)));
        fed.extend([of("B", read, turn), Event::new("Last"), Event::new("Last")]);
    }
    fed.push(first(KINDS.len()));
    let (emits, _) = run(&program, fed);
    for (turn, at_hand) in KINDS.iter().enumerate() {
        for (stream, fit) in [("Step", true), ("Absence", false), ("Not", false)] {
            let given = emits.iter().filter(|e| {
                *e.event.event_type == *stream && e.event.get_int("turn") == Some(turn as i64)
            });
            let expected: Vec<_> = kinds().filter(|kind| holds(*kind, turn) == fit).collect();
            assert_eq!(
                passed(given),
                expected,
                "{stream}, {at_hand} at hand\n{program}"
            );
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
            let (held, read) = if left == "l" { ("r", "l") } else { ("l", "r") };
            each_waits("", &test, [held, read], |kind, at_hand| {
                let (l, r) = if left == "l" {
                    (at_hand, kind)
                } else {
                    (kind, at_hand)
                };
                says(l, r) == Some(true)
            });
            for copies in [1, 4] {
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
    let program = "pattern P = A as a and B where k == a.k as b and C where k == b.k as c\n    \
                   within 1h\n\nstream S = P\n    .emit(x: 1)";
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
                let x = emits[0].event.get("x");
                assert_eq!(losses.values_left_out == 0, x.is_some(), "{test}");
                given_kind(x)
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

/// A constant holds what its text gives in an `.emit()`: a number beside a duration
/// or a date is refused where both are written out, and is milliseconds where one is
/// computed. A row is the text, what an `.emit()` of it gives, and what an `.emit()`
/// of the constant gives; `None` is a program that E062 refuses.
#[test]
fn a_constant_and_its_text_give_one_value() {
    let ms = |ms: i64| Some(json!(ms));
    let yes = || Some(json!(true));
    let no = || Some(json!(false));
    #[rustfmt::skip]
    let rows = [
        // text, in the constant, in the .emit()
        // Both sides written out, as they stand or once folded.
        ("5 + 2s",                        None, None),
        ("2s - 5",                        None, None),
        ("-5 + 2s",                       None, None),
        ("(1 + 1) + 2s",                  None, None),
        ("[2s][0] + 1",                   None, None),
        ("TWO + 1",                       None, None),
        ("1 + (5 + 2s)",                  None, None),
        // One side computed.
        ("1 + (2s - 1s)",                 ms(1001), ms(1001)),
        ("(2s - 1s) - 1",                 ms(999), ms(999)),
        ("1 + (TWO - 1s)",                ms(1001), ms(1001)),
        ("(1 + (2s - 1s)) ?? 0s",         ms(1001), ms(1001)),
        ("(1000 + (1m - 30s)) is null",   no(), no()),
        ("(1000 + (1m - 30s)) is not null", yes(), yes()),
        ("((-1.0) + (1d - 5s)) ?? 2s",    Some(json!(86_394_999.0)), Some(json!(86_394_999.0))),
        (
            "(@2025-01-02T00:00:00Z - @2025-01-01T00:00:00Z + @2025-01-01T00:00:00Z) ?? 0",
            ms(1_735_776_000_000), ms(1_735_776_000_000),
        ),
        (
            "true and 1000 < @2025-12-31T23:59:59Z + 1d + (2147483648 >> 1)",
            yes(), yes(),
        ),
        (
            "not (@1969-12-31T23:59:59Z >= 2s + @1969-12-31T23:59:59Z + \
             (@2024-02-29T12:00:00Z - @2026-01-01T00:00:00Z))",
            no(), no(),
        ),
        ("(1 + (2s - 1s)) == 1001",       yes(), yes()),
    ];
    let given = |program: &str| match Program::compile(program) {
        Err(error) => {
            let error = error.to_string();
            assert!(error.contains("E062"), "{program}\n{error}");
            assert!(
                error.contains("the number has no unit"),
                "{program}\n{error}"
            );
            None
        }
        Ok(_) => {
            let event = Event::new("E").with_field("k", Value::Int(1));
            let (emits, _) = run(program, vec![event]);
            let v = emits[0]
                .event
                .data
                .get("v")
                .unwrap_or_else(|| panic!("{program}"));
            Some(serde_json::to_value(v).expect("a value"))
        }
    };
    for (text, in_the_constant, in_the_emit) in rows {
        let head = "const TWO = 2s\nevent E:\n    k: int\n";
        let emit = format!("{head}stream S = E\n    .emit(v: {text})");
        assert_eq!(given(&emit), in_the_emit, "{emit}");
        let constant = format!("{head}const K = {text}\nstream S = E\n    .emit(v: K)");
        assert_eq!(given(&constant), in_the_constant, "{constant}");
    }
}

/// The operators beside a field declared `duration` or `timestamp`: on the fields of
/// an event, and beside a literal.
#[test]
fn a_field_declared_a_duration_or_a_date() {
    for declared in &DECLARED {
        let events = declared.events("E", "E");
        for (test, _) in COMPARISONS {
            let program = format!("{events}stream S = E\n    .where({test})\n    .emit(x: 1)");
            for (l, r) in pairs() {
                let event = || {
                    let event = Event::new("E").with_field("l", value(l));
                    event.with_field("r", value(r))
                };
                let expected = declared.says(test, l, r);
                let (emits, losses) = run(&program, vec![event()]);
                let given = (losses.filters_without_value == 0).then_some(!emits.is_empty());
                assert_eq!(given, expected, "{program}\n{} {}", KINDS[l], KINDS[r]);
                if declared.right || test.contains('[') {
                    continue;
                }
                let test = written(test, "l", KINDS[r]);
                let program = format!("{events}stream S = E\n    .where({test})\n    .emit(x: 1)");
                if let Err(e) = Program::compile(&program) {
                    let has_none = matches!(KINDS[r], "true" | "[2000]") || r == 4;
                    assert!(has_none || expected.is_none(), "{program}\n{e}");
                    continue;
                }
                let (emits, losses) = run(&program, vec![event()]);
                let given = (losses.filters_without_value == 0).then_some(!emits.is_empty());
                assert_eq!(given, expected, "{program}\n{}", KINDS[l]);
            }
        }
        for (op, place, grid) in [("+", 2, &ADDED), ("-", 3, &TAKEN)] {
            let program = format!("{events}stream S = E\n    .emit(x: l {op} r)");
            for (l, r) in pairs() {
                let event = Event::new("E").with_field("l", value(l));
                let (emits, _) = run(&program, vec![event.with_field("r", value(r))]);
                let expected = declared.cell(place, grid, l, r);
                let given = given_kind(emits[0].event.get("x"));
                assert_eq!(given, expected, "{program}\n{} {}", KINDS[l], KINDS[r]);
            }
        }
    }
}

/// The same in a step, whether the engine files its runs or reads them one by one:
/// texts that write one time each in its way, numbers of its milliseconds, and
/// texts that write none.
#[test]
fn a_step_on_a_field_declared_a_duration_or_a_date() {
    for declared in &DECLARED {
        for (test, _) in COMPARISONS {
            for held in ["l", "r"] {
                let (left, right) = if held == "l" {
                    ("a.l", "r")
                } else {
                    ("l", "a.r")
                };
                let test_there = written(test, left, right);
                let declaring = if held == "l" {
                    declared.events("A", "B")
                } else {
                    declared.events("B", "A")
                };
                let program = format!(
                    "{declaring}stream S = A as a\n    -> B where {test_there} as b\n    \
                     .within(1h)\n    .emit(x: a.kind)"
                );
                let read = if held == "l" { "r" } else { "l" };
                let holds = |kind: usize, at_hand: usize| {
                    let (l, r) = match held {
                        "l" => (kind, at_hand),
                        _ => (at_hand, kind),
                    };
                    declared.says(test, l, r) == Some(true)
                };
                each_waits(&declaring, &test_there, [held, read], holds);
                for copies in [1, 4] {
                    for (at_hand, its_kind) in KINDS.iter().enumerate() {
                        let kinds = (0..copies).flat_map(|_| 0..KINDS.len());
                        let mut events: Vec<_> = kinds.map(|kind| of("A", held, kind)).collect();
                        events.push(of("B", read, at_hand));
                        let (emits, _) = run(&program, events);
                        let all = (0..KINDS.len()).flat_map(|kind| vec![kind; copies]);
                        let expected: Vec<_> = all.filter(|kind| holds(*kind, at_hand)).collect();
                        assert_eq!(
                            passed(&emits),
                            expected,
                            "{program}\n{its_kind} at hand, {copies} of each"
                        );
                    }
                }
            }
        }
    }
}

/// Texts that write one date or one duration are equal beside a field declared so,
/// and in the order of what they write, in a filter and in a step.
#[test]
fn texts_that_write_one_time() {
    let dates = [
        "2026-01-01T00:00:00Z",
        "2026-01-01T00:00:00.000Z",
        "2026-01-01T01:00:00+01:00",
        "2025-12-31T23:00:00-01:00",
        "2026-01-01T00:00:00",
        "2026-01-01",
    ];
    let earlier = "2026-01-01T00:30:00+01:00";
    let durations = ["90s", "90000ms", "90000000us"];
    let longer = "2m";
    for (ty, texts, other) in [
        ("timestamp", &dates[..], earlier),
        ("When?", &dates[..], earlier),
        ("duration", &durations[..], longer),
        ("Wait", &durations[..], longer),
    ] {
        let program = format!(
            "type When = timestamp\ntype Long = duration?\ntype Wait = Long\n\
             event A:\n    v: {ty}\nevent B:\n    v: {ty}\n\
             stream Same = A as a\n    -> B where v == a.v as b\n    .within(1h)\n    .emit(x: 0)\n\
             stream Another = A as a\n    -> B where v != a.v as b\n    .within(1h)\n    .emit(x: 1)\n\
             stream Less = A as a\n    -> B where v < a.v as b\n    .within(1h)\n    .emit(x: 2)"
        );
        let event = |ty: &str, text: &str| Event::new(ty).with_field("v", Value::str(text));
        for (copies, one) in [1, 12]
            .into_iter()
            .flat_map(|n| texts.iter().map(move |t| (n, t)))
        {
            for two in texts {
                let mut events = vec![event("A", one); copies];
                events.push(event("B", two));
                let given = passed(&run(&program, events).0);
                assert_eq!(given, vec![0; copies], "{one} {two}, {copies}");
            }
            let mut events = vec![event("A", one); copies];
            events.push(event("B", other));
            // Half an hour less for the date, half a minute more for the duration.
            let kinds: &[usize] = if other == earlier { &[1, 2] } else { &[1] };
            let expected: Vec<_> = kinds.iter().flat_map(|kind| vec![*kind; copies]).collect();
            assert_eq!(passed(&run(&program, events).0), expected, "{one} {other}");
        }
    }
}

/// `.increasing(v)` and `.decreasing(v)` are the condition that they stand for, with
/// the alias of the closure or without one, in a stream and in a named pattern.
#[test]
fn a_trend_of_a_field_declared_a_duration_or_a_date() {
    // In the order of the times that they write, which their characters do not have.
    let durations = [
        Value::str("800ms"),
        Value::Int(5000),
        Value::str("9s"),
        Value::str("50s"),
        Value::Float(61_000.5),
        Value::str("2m"),
    ];
    let dates = [
        Value::str("2026-01-01T00:30:00+01:00"),
        Value::str("2026-01-01"),
        Value::str("2026-01-01T00:00:00.5Z"),
        Value::str("2026-01-01T03:00:00+02:00"),
        Value::Int(1_767_229_200_001),
        Value::str("2026-01-01T02:00:00Z"),
    ];
    for (ty, values) in [("duration", durations), ("timestamp", dates)] {
        for (trend, sign, rises) in [("increasing", '>', true), ("decreasing", '<', false)] {
            let emit = ".emit(x: match_duration_ms / 1000)";
            let program = format!(
                "event St:\n    x: int\nevent A:\n    v: {ty}\n\
                 pattern P = St as a -> all A.{trend}(v) as b within 1h\n\
                 stream Named = P\n    {emit}\n\
                 stream Trend = St as a\n    -> all A.{trend}(v) as b\n    .within(1h)\n    {emit}\n\
                 stream NoAlias = St as a\n    -> all A.{trend}(v)\n    .within(1h)\n    {emit}\n\
                 stream Condition = St as a\n    -> all A where v {sign} b.v as b\n    .within(1h)\n    \
                 .longest()\n    {emit}"
            );
            for (l, first) in values.iter().enumerate() {
                for (r, second) in values.iter().enumerate() {
                    let event = |v: &Value| Event::new("A").with_field("v", v.clone());
                    // The third is as long as the second, or as late: it ends the trend.
                    let events = [first, second, second].map(event);
                    let events = std::iter::once(Event::new("St")).chain(events);
                    let (emits, _) = run(&program, events.collect());
                    let taken = if l != r && (l < r) == rises { 2 } else { 1 };
                    assert_eq!(passed(&emits), [taken; 4], "{program}\n{first} {second}");
                }
            }
        }
    }
}

/// A key of a trend is read as its `==` reads it, on either side of it: an event that is
/// not equal is of another trend, and two trends that begin with equal values are one.
#[test]
fn a_key_declared_a_time() {
    let day = "2026-01-01";
    let midnight = "2026-01-01T00:00:00Z";
    let numbers = [
        Value::Float(5000.0),
        Value::str("5s"),
        Value::Int(1),
        Value::str("1970-01-01T00:00:05Z"),
        Value::Int(5000),
    ];
    let texts = [day, midnight, day].map(Value::str);
    let two = || vec![Value::str(day), Value::str(midnight)];
    for (held, own, firsts, keys, counts) in [
        (
            "duration",
            "timestamp",
            vec![Value::Int(5000)],
            &numbers[..],
            &[3][..],
        ),
        ("timestamp", "duration", two(), &texts, &[3]),
        ("timestamp", "timestamp", two(), &texts, &[3]),
        ("any", "timestamp", two(), &texts, &[3]),
        ("timestamp", "any", two(), &texts, &[3]),
        ("any", "any", two(), &texts, &[1, 2]),
    ] {
        for key in ["k == a.k", "a.k == k"] {
            let program = format!(
                "event A:\n    k: {held}\nevent B:\n    k: {own}\n    v: int\n\
                 stream S = A as a\n    -> all B where {key} and v > b.v as b\n    \
                 .within(1h)\n    .emit(x: count(b))"
            );
            let begin = firsts
                .iter()
                .map(|k| Event::new("A").with_field("k", k.clone()));
            let next = |(k, v): (&Value, i64)| {
                let event = Event::new("B").with_field("k", k.clone());
                event.with_field("v", v)
            };
            // The last ones go down, which ends each trend.
            let events = begin.chain(keys.iter().zip(1..).map(next));
            let ended = events.chain(keys.iter().zip([0; 5]).map(next));
            let (emits, _) = run(&program, ended.collect());
            assert_eq!(passed(&emits), counts, "{program}");
        }
    }
}

/// So is a key that is a field of a struct: two trends that begin at one date are one.
#[test]
fn a_key_that_is_a_declared_date_of_a_struct() {
    let program = "type Trip:\n    day: timestamp\nevent Open:\n    trip: Trip\n\
         event Trade:\n    trip: Trip\n    n: int\n\
         stream S = Open as o\n    -> all Trade where trip.day == o.trip.day and n > t.n as t\n    \
         .within(1h)\n    .longest()\n    .emit(x: count(t))";
    let event = |ty: &str, day: &str, n: i64| {
        let trip = Value::map(std::iter::once(("day".into(), Value::str(day))).collect());
        Event::new(ty).with_field("trip", trip).with_field("n", n)
    };
    let (day, midnight) = ("2026-01-01", "2026-01-01T00:00:00Z");
    let events = vec![
        event("Open", day, 0),
        event("Open", midnight, 0),
        event("Trade", day, 1),
        event("Trade", midnight, 2),
        event("Trade", day, 0),
    ];
    assert_eq!(passed(&run(program, events).0), [2]);
}

/// To an operator the text of a declared field is the duration or the date that it writes:
/// where the two sides have no value, there is none, and their characters are not read
/// instead. One that writes neither is a text. So in a filter, in a step, beside a field of
/// an earlier step, and beside the event before it in a closure.
#[test]
fn a_declared_text_is_its_time_and_nothing_else() {
    let events = "event Go:\n    n: int\n\
                  event E:\n    at: timestamp\n    ring: duration\n    word: any\n";
    let (day, far) = ("2026-01-01", "2262-01-01");
    for (test, [at, ring, word], says) in [
        (
            "o.at + ring != word",
            [day, "1d", "2026-01-02"],
            Some(false),
        ),
        ("o.at + ring != word", [far, "365d", "2026-01-02"], None),
        ("o.at + ring != word", [far, "365d", "soon"], None),
        (
            "o.at + ring != word",
            ["yesterday", "soon", "soon"],
            Some(true),
        ),
        (
            "o.at < word",
            [day, "1d", "2026-01-01T00:00:01Z"],
            Some(true),
        ),
        ("o.at < word", [day, "1d", "5s"], None),
        ("o.at < word", ["yesterday", "1d", "zz"], Some(true)),
        ("o.at == word", [day, "1d", "5s"], Some(false)),
        ("o.at != word", [day, "1d", "5s"], Some(true)),
        ("o.at == word", ["yesterday", "1d", "yesterday"], Some(true)),
    ] {
        let here = test.replace("o.", "");
        let step = "    .within(1h)\n";
        for (stream, before) in [
            (format!("E\n    .where({here})\n"), None),
            (format!("Go\n    -> E where {here}\n{step}"), Some("Go")),
            (format!("E as o\n    -> E where {test}\n{step}"), Some("E")),
            (
                format!("Go\n    -> all E where {test} as o\n{step}"),
                Some("E"),
            ),
        ] {
            // A trend gives its match at the event that it does not take.
            let is_a_trend = stream.contains(" all ");
            let program = format!("{events}stream S = {stream}    .emit(x: 1)");
            let e = || {
                let event = Event::new("E").with_field("at", Value::str(at));
                let event = event.with_field("ring", Value::str(ring));
                event.with_field("word", Value::str(word))
            };
            let mut all = vec![Event::new("Go").with_field("n", 1)];
            all.extend((before == Some("E")).then(e));
            all.push(e());
            let (emits, losses) = run(&program, all);
            let given = usize::from((says == Some(true)) != is_a_trend);
            assert_eq!(emits.len(), given, "{program}\n{at} {ring} {word}");
            let without = u64::from(says.is_none());
            assert_eq!(
                losses.filters_without_value, without,
                "{program}\n{at} {ring} {word}"
            );
        }
    }
}

/// A date and the part of a millisecond that a float holds: to the nearest nanosecond.
#[test]
fn a_date_and_a_part_of_a_millisecond() {
    let program = "stream S = E\n    .emit(after: to_string(@2026-01-01 + f), \
                   before: to_string(@2026-01-01 - f))";
    let (emits, _) = run(program, vec![Event::new("E").with_field("f", 1.15)]);
    let given = ["after", "before"].map(|name| emits[0].event.get(name).cloned());
    let dates = ["2026-01-01T00:00:00.001150Z", "2025-12-31T23:59:59.998850Z"];
    assert_eq!(given, dates.map(|date| Some(Value::str(date))));
}

/// The keys of a join declared a date are dates: one written in two ways is one key.
#[test]
fn a_join_on_fields_declared_dates() {
    let program = "event A:\n    at: timestamp\nevent B:\n    at: timestamp\n    n: int\n\
         stream S = join(A, B)\n    .on(A.at == B.at)\n    .window(1h)\n    .emit(x: B.n)";
    let day = |event: &str, at: &str| Event::new(event).with_field("at", Value::str(at));
    let events = vec![
        day("A", "2026-01-01"),
        day("B", "2026-01-01T00:00:00Z").with_field("n", 1),
        day("B", "2026-01-01").with_field("n", 2),
    ];
    assert_eq!(passed(&run(program, events).0), [1, 2]);
}

/// A step that gives up on a run at its `>` has read the `!=` before it, which has no value
/// for a duration beside a text that writes none: the program counts the event, however many
/// runs wait.
#[test]
fn a_duration_that_is_not_equal_to_a_text_is_counted() {
    let program = "stream Held = A.emit(k: k, wait: 1s * n, n: n)\n\
         stream S = Held as a\n    -> B where k == a.k and v != a.wait and n > a.n as b\n    \
         .within(1h)\n    .emit(x: a.n)";
    let held = |n: i64| Event::new("A").with_field("k", 1).with_field("n", n);
    let next = |v: &str, n: i64| {
        let event = Event::new("B").with_field("k", 1).with_field("n", n);
        event.with_field("v", Value::str(v))
    };
    for (v, counted) in [("soon", 1), ("7s", 0)] {
        for runs in [3, 30] {
            let events = (5..5 + runs).map(held).chain([next(v, 1)]).collect();
            let (emits, losses) = run(program, events);
            let of_the_pattern = emits.iter().filter(|emit| emit.event.get("x").is_some());
            assert_eq!(of_the_pattern.count(), 0);
            assert_eq!(losses.filters_without_value, counted, "{v}, {runs}");
        }
    }
}

/// A function reads the fields of the event that it is called for as they are
/// declared, when each event that it is called for declares them alike.
#[test]
fn a_function_that_reads_a_field_declared_a_duration_or_a_date() {
    // The first is the lesser time, and the greater text.
    let given = |ty: &str| match ty {
        "timestamp" => ["2026-01-01T09:00:00+02:00", "2026-01-01T08:00:00Z"],
        _ => ["900ms", "2s"],
    };
    let types = ["timestamp", "duration", "str", "any"];
    for of_a in types {
        for of_b in types {
            let program = format!(
                "event A:\n    l: {of_a}\n    r: {of_a}\nevent B:\n    l: {of_b}\n    r: {of_b}\n\
                 fn less() -> bool:\n    return l < r\n\
                 fn is_less() -> bool:\n    let l_there = l\n    return less() and l_there == l\n\
                 stream OfA = A\n    .where(is_less())\n    .emit(x: 0)\n\
                 stream OfB = B as b\n    -> B where is_less() as c\n    .within(1h)\n    .emit(x: 1)"
            );
            let event = |ty: &str, [l, r]: [&str; 2]| {
                let event = Event::new(ty).with_field("l", Value::str(l));
                event.with_field("r", Value::str(r))
            };
            let events = vec![
                event("A", given(of_a)),
                event("B", given(of_b)),
                event("B", given(of_b)),
            ];
            let is_read = of_a == of_b && matches!(of_a, "timestamp" | "duration");
            let expected: &[usize] = if is_read { &[0, 1] } else { &[] };
            assert_eq!(passed(&run(&program, events).0), expected, "{program}");
        }
    }
}

/// A range of integers holds the time that is one of its numbers of milliseconds:
/// one that the program makes, and one that a field declared so holds.
#[test]
fn a_time_in_a_range() {
    let program = "fn second(ms: int) -> any:\n    return 1ms * ms\n\
         event A:\n    took: duration\n    at: timestamp\n    end: int\n\
         stream S = A\n    .emit(two: second(end) in 2000..=end, took: took in 1000..=end, \
         out: took not in 1000..end, called: contains(1990..=end, took), \
         at: at in 1767225599990..=1767225600000)";
    let took = [
        (Value::str("2s"), true),
        (Value::str("2000ms"), true),
        (Value::Int(2000), true),
        (Value::Float(2000.0), true),
        (Value::Duration(2_000_000_000), true),
        (Value::str("2000500us"), false),
        (Value::Float(1999.5), false),
        (Value::str("1m"), false),
        (Value::str("none"), false),
        (Value::Bool(true), false),
    ];
    let new_year = [
        (Value::str("2026-01-01"), true),
        (Value::str("2026-01-01T01:00:00+01:00"), true),
        (Value::Int(1_767_225_600_000), true),
        (Value::str("2026-01-01T00:00:00.0005Z"), false),
        (Value::str("2026-01-02"), false),
    ];
    for ((took, is_in), (at, is_there)) in took.iter().zip(new_year.iter().cycle()) {
        let event = Event::new("A").with_field("took", took.clone());
        let event = event.with_field("at", at.clone()).with_field("end", 2000);
        let (emits, _) = run(program, vec![event]);
        let given = ["two", "took", "out", "called", "at"].map(|x| emits[0].event.get(x).cloned());
        // Two seconds are the end of the range, which `1000..end` leaves out.
        let expected = [true, *is_in, true, *is_in, *is_there].map(|x| Some(Value::Bool(x)));
        assert_eq!(given, expected, "{took} {at}");
    }
}

/// A field declared so is read so wherever a program may compare it.
#[test]
fn a_field_declared_a_date_wherever_it_is_compared() {
    let program = "event A:\n    l: timestamp\n    r: timestamp\n    k: int\n\
         stream Selected = A\n    .select(is: l < r)\n    .where(is)\n    .emit(x: 0)\n\
         stream Emitted = A\n    .emit(x: if l < r then 1 else 100)\n\
         stream Lambda = A\n    .where([l].filter(v => v < r).len() == 1)\n    .emit(x: 2)\n\
         stream Windowed = A\n    .window(1)\n    .aggregate(x: max(if l < r then 3 else 100))\n    \
         .emit(x: x)\n\
         stream Kept = A as a\n    .where(a.l < a.r and not (l >= r))\n    .emit(x: 4)\n\
         stream Of = A as a\n    -> A where a.l < r as b\n    .within(1h)\n    \
         .where(a.l < b.r and b.l < a.r)\n    .emit(x: 5)\n\
         stream Taken = A as a\n    -> all A where l < r as b\n    -> A where r > b.l as c\n    \
         .within(1h)\n    .emit(x: if count(b) == 1 then 6 else 100)\n\
         event B:\n    r: timestamp\n    k: int\n\
         stream Joined = join(A, B)\n    .on(A.k == B.k)\n    .window(1h)\n    \
         .where(A.l < B.r)\n    .emit(x: 7)";
    let of = |ty: &str, k: i64| {
        let event = Event::new(ty).with_field("k", k);
        let event = event.with_field("l", Value::str("2026-01-01T09:00:00+02:00"));
        event.with_field("r", Value::str("2026-01-01T08:00:00Z"))
    };
    let (emits, _) = run(
        program,
        vec![of("A", 0), of("A", 1), of("A", 2), of("B", 2)],
    );
    let mut places = passed(&emits);
    places.dedup();
    assert_eq!(places, [0, 1, 2, 3, 4, 5, 6, 7]);
}

/// A field is read as it is declared by each of its names: in a match, in the stream that
/// makes it and in one that reads it, in a join, in a `merge()`. As dates `l` is before
/// `r`, as texts it is after.
#[test]
fn a_field_declared_a_date_by_each_of_its_names() {
    let declared = "type Stay:\n    l: timestamp\n\
        event A:\n    k: int\n    l: timestamp\n    a_l: str\n    stay: Stay\n\
        event B:\n    k: int\n    r: timestamp\n    a_l: str\n\
        event C:\n    k: int\n\
        event D:\n    l: str\n    r: str\n\
        event E:\n    k: int\n    l: timestamp\n    r: timestamp\n\
        fn is_before() -> bool:\n    return a_l < b_r\n\
        fn is_open() -> bool:\n    return l < r\n\
        stream Never = C\n    .where(is_open())\n    .emit(x: 0)\n\
        stream Read = E\n    .where(k > 0)\n\
        stream Named = E\n    .select(k: k, l: l, r: r)\n\
        stream Pair = A as a\n    -> B as b\n    .within(1h)\n\
        stream Near = A as a\n    -> B as b\n    .within(1m)\n\
        stream Both = join(A, B)\n    .on(A.k == B.k)\n    .window(1h)\n\
        stream Last = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n";
    let pair = "A as a\n    -> B as b\n    .within(1h)";
    let after_a_pair = "Pair as p\n    -> C as c\n    .within(1h)";
    let with_a_pair = "join(Pair, C)\n    .on(Pair.a_k == C.k)\n    .window(1h)";
    let are_dates = [
        ("Read", "Read.l < Read.r"),
        ("Read as e", "e.l < e?.r"),
        // Which `Never` calls too, on an event that has none of the two.
        ("Read", "is_open()"),
        ("Read as e", "e[\"l\"] < e[\"r\"]"),
        // In a match, `a_l` is `a.l`.
        (pair, "a_l < b_r"),
        (pair, "a_l < b.r and not (b_r <= a.l)"),
        (pair, "b_r - a_l == 1h"),
        (pair, "b_r in [@2026-01-01T08:00:00Z]"),
        (pair, "a_stay.l < b_r"),
        (pair, "is_before()"),
        ("Pair", "a_l < b_r"),
        ("Pair", "a_stay.l < b.r"),
        ("Pair", "is_before()"),
        ("Pair as p", "p.a_l < p[\"b_r\"]"),
        (after_a_pair, "p.a_l < p.b_r"),
        (after_a_pair, "p_a_l < p_b_r"),
        (
            "C as c\n    -> Pair where a_l < b_r as p\n    .within(1h)",
            "c.k == 1",
        ),
        (
            "C as c\n    -> all Pair as p\n    -> C as d\n    .within(1h)",
            "first(p).a_l < p[0].b_r",
        ),
        // By the match and its step.
        (after_a_pair, "p.a.l < p.b.r"),
        (after_a_pair, "p.b.r - p.a.l == 1h"),
        (
            "Pair as p\n    -> E where p.a.l < r and p.b.r > l as e\n    .within(1h)",
            "e.k == 1",
        ),
        // In a step, by the type of its event or by the stream that it reads.
        (
            "C as c\n    -> E where E.l < E.r as e\n    .within(1h)",
            "c.k == 1",
        ),
        (
            "C as c\n    -> Read where Read.l < Read?.r and E.l < E[\"r\"] as e\n    .within(1h)",
            "c.k == 1",
        ),
        (
            "C as c\n    -> Pair where Pair.a.l < Pair.b_r as p\n    .within(1h)",
            "c.k == 1",
        ),
        // In a join.
        ("Both", "A?.l < B?.r"),
        ("Both", "Both.l < Both.r"),
        ("Both as j\n    -> C as c\n    .within(1h)", "j_l < j.B.r"),
        ("Both as j\n    -> C as c\n    .within(1h)", "j.A.l < j.B.r"),
        (with_a_pair, "Pair.a_l < Pair?.b_r"),
        (with_a_pair, "a.l < b.r"),
        (with_a_pair, "a_l < b_r"),
        // In a `merge()`, by the events that have it.
        ("merge(Read, E)", "Read.l < Read.r"),
        ("merge(E, C)", "l < r"),
        ("merge(Pair, E)", "a_l < b_r"),
        ("merge(Pair, E)", "l < r"),
        ("merge(Pair, Near)", "Near.a_l < b_r"),
        ("merge(Both, Last)", "A.l < B.r"),
        ("merge(Both, Last)", "l < r"),
    ];
    let are_as_they_came = [
        ("Named", "l < r"),
        ("merge(E, Named)", "l < r"),
        ("merge(E, D)", "l < r"),
        (
            "join(Named, C)\n    .on(Named.k == C.k)\n    .window(1h)",
            "Named.l < Named.r",
        ),
        // Both have the field, and it is the one of `Named`.
        (
            "join(Named, A)\n    .on(Named.k == A.k)\n    .window(1h)",
            "l < \"2026-01-01T07:30:00Z\"",
        ),
        // The key of a pattern has its name before a field of a step.
        (
            "A as a\n    -> B as b\n    .within(1h)\n    .partition_by(a_l)",
            "a_l < \"2026-01-01T08:00:00Z\"",
        ),
        // One step declares it, and the last does not.
        (
            "A as a\n    -> B as a\n    -> D as a\n    .within(1h)",
            "a_r > \"2026-01-01T09:00:00+02:00\"",
        ),
    ];
    let rows = are_dates.iter().chain(&are_as_they_came).enumerate();
    let streams = rows.map(|(x, (stream, test))| {
        format!("stream S{x} = {stream}\n    .where({test})\n    .emit(x: {x})\n")
    });
    let program = declared.to_string() + &streams.collect::<String>();
    let [l, r] = ["2026-01-01T09:00:00+02:00", "2026-01-01T08:00:00Z"].map(Value::str);
    let stay = Value::map(std::iter::once(("l".into(), l.clone())).collect());
    let of = |ty: &str, fields: &[(&'static str, &Value)]| {
        let event = Event::new(ty).with_field("k", 1);
        let with =
            |event: Event, (name, value): &(_, &Value)| event.with_field(*name, (*value).clone());
        fields.iter().fold(event, with)
    };
    let events = vec![
        of("C", &[]),
        of("A", &[("l", &l), ("a_l", &l), ("stay", &stay)]),
        of("B", &[("r", &r), ("a_l", &l)]),
        of("D", &[("l", &l), ("r", &r)]),
        of("C", &[]),
        of("E", &[("l", &l), ("r", &r)]),
    ];
    let mut read = passed(&run(&program, events).0);
    read.dedup();
    for (x, row) in are_dates.iter().enumerate() {
        assert!(read.contains(&x), "{row:?}");
    }
    assert_eq!(read.len(), are_dates.len(), "{read:?}");
}

/// In a step, `T.elapsed` is `elapsed`, on a type and on a stream that filters it, and
/// the numbers of a match are those of its step by either name.
#[test]
fn a_duration_by_the_type_of_a_step_and_by_a_match() {
    let declared = "event A:\n    at: timestamp\n    elapsed: duration\n\
                    event T:\n    n: int\n    at: timestamp\n    elapsed: duration\n\
                    stream F = T\n    .where(n >= 0)\n\
                    stream M = A as a\n    -> T as b\n    .within(1h)\n";
    let day = 1_767_225_600_000_i64;
    let given = [
        (Value::Int(4000), Value::Int(day)),
        (Value::Int(6000), Value::Int(day + 1000)),
        (Value::str("6s"), Value::str("2026-01-01T01:00:01+01:00")),
        (Value::str("4s"), Value::str("2026-01-01")),
        (Value::Float(5000.5), Value::Float(day as f64 + 0.5)),
        (Value::str("soon"), Value::str("never")),
    ];
    let of = |ty: &str, (n, (elapsed, at)): (usize, &(Value, Value))| {
        let event = Event::new(ty).with_field("n", n as i64);
        let event = event.with_field("elapsed", elapsed.clone());
        event.with_field("at", at.clone())
    };
    // Each `T` a second after an `A`, which no other follows within the second.
    let each = given.iter().enumerate();
    let events: Vec<Event> = each
        .flat_map(|row| [of("A", (0, &given[0])), of("T", row)])
        .collect();
    let read = |step: &str, test: &str| {
        let program = format!(
            "{declared}stream S = A as a\n    -> {step} where {test} as t\n    .within(1s)\n    \
             .emit(n: t.n)"
        );
        let (emits, _) = run(&program, events.clone());
        let each = emits.iter().map(|emit| emit.to_json()["n"].clone());
        serde_json::Value::Array(each.collect())
    };
    for (own, op, which) in [
        ("elapsed", "> 5s", json!([1, 2, 4])),
        ("elapsed", "== \"6000ms\"", json!([1, 2])),
        ("elapsed", "- a.elapsed == 2s", json!([1, 2])),
        ("at", "> a.at", json!([1, 2, 4])),
        ("at", "- a.at == 1000", json!([1, 2])),
        ("at", "in [@2026-01-01T00:00:01Z]", json!([1, 2])),
    ] {
        for (step, name) in [("T", ""), ("T", "T."), ("F", "F."), ("F", "T.")] {
            let test = format!("{name}{own} {op}");
            assert_eq!(read(step, &test), which, "a step on {step}: {test}");
        }
    }

    let of_a_match = format!(
        "{declared}stream S = M as m\n    -> T as t\n    .within(1h)\n    \
         .emit(gap: m.b.at - m.a.at, by_field: m_b_at - m_a_at, \
         sum: sum(m.b.elapsed), later: m.b.elapsed + 1s)"
    );
    let of_a_match = run(&of_a_match, [0, 3, 5].map(|at| events[at].clone()).to_vec()).0;
    let of_a_match = of_a_match[0].to_json();
    for (field, expected) in [
        ("gap", json!(1000)),
        ("by_field", json!(1000)),
        ("sum", json!(6000.0)),
        ("later", json!(7000)),
    ] {
        assert_eq!(of_a_match[field], expected, "{field}");
    }
}

/// A program stopped after any event and put back from its snapshot gives what it gives
/// when it does not stop, with a time in a run, in a window, in a key and in a field
/// declared so.
#[test]
fn a_time_in_a_snapshot() {
    let program = "event A:\n    n: int\n    at: timestamp\n    took: duration\n\
        stream Held = A\n    .select(n: n, took: 5s, part: 1500us, day: @2026-01-01 + 1s)\n\
        stream Run = Held as h\n    -> A where took < h.took and at >= h.day as a\n    \
        .within(1h)\n    .emit(n: h.n, m: a.n, left: h.took - a.took, day: h.day)\n\
        stream Each = Held as h\n    -> all A where took + 1s > h.took as b\n    \
        -> A where at == b.at as a\n    .within(1h)\n    .each()\n    .emit(n: h.n, m: b.n, l: a.n)\n\
        stream Window = Held\n    .window(3)\n    .aggregate(last: last(took), day: last(day))\n    \
        .having(last == 5000 and day > @2026-01-01)\n    .emit(last: last, day: day)\n\
        stream Key = Held\n    .partition_by(day)\n    .window(2)\n    .aggregate(n: count(), at: last(day))\n    \
        .emit(n: n, at: at)\n";
    let day = 1_767_225_600_000_i64;
    let events = (0..8_i64).map(|n| {
        let (at, took) = if n % 2 == 0 {
            (Value::str("2026-01-01T01:00:02+01:00"), Value::str("4s"))
        } else {
            (Value::Int(day + 2000), Value::Int(4500))
        };
        let at_second = varpulis_engine::DateTime::from_timestamp(1_790_000_000 + n, 0);
        let event = Event::new("A").with_timestamp(at_second.unwrap());
        event
            .with_field("n", n)
            .with_field("at", at)
            .with_field("took", took)
    });
    let events: Vec<Event> = events.collect();
    let given = |cut: usize| {
        let mut loaded = Program::compile(program).unwrap_or_else(|e| panic!("{program}\n{e}"));
        let mut emits = Vec::new();
        for (n, event) in events.iter().enumerate() {
            if n == cut {
                let snapshot = loaded.snapshot().unwrap();
                loaded = Program::compile(program).unwrap();
                loaded.restore(&snapshot).unwrap();
            }
            emits.extend(loaded.feed(event.clone()).unwrap());
        }
        emits.extend(loaded.end_of_input().unwrap());
        let each = emits.iter().map(|emit| emit.to_json().to_string());
        each.collect::<Vec<_>>()
    };
    let whole = given(events.len());
    for stream in ["Run", "Each", "Window", "Key"] {
        let is_of = |emit: &&String| emit.contains(&format!("\"{stream}\""));
        assert!(whole.iter().any(|emit| is_of(&emit)), "{stream}: {whole:?}");
    }
    for cut in 1..events.len() {
        assert_eq!(given(cut), whole, "after {cut} events");
    }
}

/// So is the field of a struct, by its name or by its key. An element of a list and
/// an entry of a map are the values that came.
#[test]
fn a_field_of_a_struct_declared_a_date() {
    let program = |test: &str| {
        format!(
            "type When = timestamp\ntype Stay:\n    l: When\n    r: timestamp?\n    took: [duration]\n\
             type Guest:\n    stay: Stay\n    l: str\n    r: str\n\
             event Room:\n    stay: Stay\nevent Suite extends Room:\n    size: int\n\
             event A:\n    stay: Stay\n    guest: Guest?\n    of: Suite\n    l: timestamp\n    r: str\n    \
             days: [timestamp]\n    seen: {{str: timestamp}}\n\
             fn is_short() -> bool:\n    return stay.l < stay.r\n\
             fn is_before(l: timestamp, r: timestamp) -> bool:\n    return l < r\n\
             stream S = A as a\n    .where({test})\n    .emit(x: 0)\n\
             stream T = A as a\n    -> A where {test} as b\n    .within(1h)\n    .emit(x: 1)"
        )
    };
    let stay = json!({"l": "2026-01-01T09:00:00+02:00", "r": "2026-01-01T08:00:00Z"});
    let fields = json!({
        "event_type": "A", "l": stay["l"], "r": stay["r"], "stay": stay, "seen": stay,
        "guest": {"stay": stay, "l": stay["l"], "r": stay["r"]},
        "of": {"stay": stay}, "days": [stay["l"], stay["r"]],
    });
    let is_true = |test: &str| {
        let program = program(test);
        let mut loaded = Program::compile(&program).unwrap_or_else(|e| panic!("{program}\n{e}"));
        let events = [0, 1].map(|_| {
            loaded
                .feed_json("A", fields.to_string().as_bytes())
                .unwrap()
        });
        let mut places = passed(&events.concat());
        places.dedup();
        assert!(matches!(places[..], [] | [0, 1]), "{program}\n{places:?}");
        !places.is_empty()
    };
    for test in [
        "stay.l < stay.r",
        "stay.l < stay?.r",
        "a.stay.l < a.stay.r",
        "guest.stay.l < a.guest.stay.r",
        "guest?.stay?.l < of.stay.r",
        "stay[\"l\"] < a[\"stay\"][\"r\"]",
        "guest[\"stay\"].l < of.stay[\"r\"]",
        "stay.l < r",
        "a[\"l\"] < r",
        "stay.l < guest.r",
        "guest.l < stay.r",
        "is_short()",
        "stay.r in [@2026-01-01T08:00:00Z] and stay.l not in [stay.r]",
    ] {
        assert!(is_true(test), "{test}");
    }
    for test in [
        "guest.l < guest.r",
        "days[0] < days[1]",
        "seen[\"l\"] < seen[\"r\"]",
        "seen.l < seen.r",
        "is_before(stay.l, stay.r)",
    ] {
        assert!(!is_true(test), "{test}");
    }
}

/// The kind of a value in the grids.
fn given_kind(value: Option<&Value>) -> char {
    match value {
        None => '.',
        Some(Value::Int(_) | Value::Float(_)) => 'N',
        Some(Value::Str(_)) => 'S',
        Some(Value::Duration(_)) => 'D',
        Some(Value::Timestamp(_)) => 'T',
        Some(other) => panic!("{other:?}"),
    }
}

/// A duration and a date leave the engine as numbers of milliseconds, at every level
/// of a list or a map, as `timestamp` is one: an integer, or a float when there is a
/// part of one. A text made of them is the one that a program writes.
#[test]
fn what_goes_out() {
    let program = r#"stream S = E
    .emit(d: 90s, t: @2020-01-01T00:00:00Z, part: 1500us, before: @1970-01-01T00:00:00Z - 1500us,
        held: [90s, {"at": @1970-01-02}], text: to_string(90s), later: timestamp + 5s,
        gap: @1970-01-02 - @1970-01-01)"#;
    let (emits, _) = run(program, vec![Event::new("E")]);
    let given = emits[0].to_json();
    for (field, expected) in [
        ("d", json!(90_000)),
        ("t", json!(1_577_836_800_000_i64)),
        ("part", json!(1.5)),
        ("before", json!(-1.5)),
        ("held", json!([90_000, {"at": 86_400_000}])),
        ("text", json!("90s")),
        ("later", json!(1_790_000_005_000_i64)),
        ("gap", json!(86_400_000)),
    ] {
        assert_eq!(given[field], expected, "{field}");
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

/// A number of seconds is not read as milliseconds, by whichever name the time is read:
/// the writing that compares the milliseconds is given.
#[test]
fn a_number_of_seconds_beside_a_duration() {
    let step = "stream S = A as a\n    -> B where {} as b\n    .within(1m)\n";
    let pair = "stream S = A as a\n    -> B as b\n    .within(1m)\n    .where({})\n";
    let below = "stream P = A as a\n    -> B as b\n    .within(1m)\nstream S = P\n    .where({})\n";
    let merged = "stream P = A as a\n    -> B as b\n    .within(1m)\nstream S = merge(P, B)\n    \
                  .where({})\n";
    let after = "stream P = A as a\n    -> B as b\n    .within(1m)\nstream S = P as p\n    \
                 -> B as c\n    .within(1h)\n    .where({})\n";
    let joined = "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(1m)\n    .where({})\n";
    let called = "fn is_short() -> bool:\n    return {}\nstream S = A\n    .where(is_short())\n";
    for (stream, test, named, hint) in [
        (
            step,
            "(timestamp - a.timestamp) / 1000 < 5s",
            "seconds",
            "timestamp - a.timestamp < 5s",
        ),
        (
            step,
            "5m > (timestamp - a.timestamp) / 60000",
            "minutes",
            "5m > timestamp - a.timestamp",
        ),
        (
            pair,
            "(b_timestamp - a_timestamp) / 1000 < 5s",
            "seconds",
            "b_timestamp - a_timestamp < 5s",
        ),
        (
            below,
            "(b_timestamp - a.timestamp) / 1000 < 5s",
            "seconds",
            "b_timestamp - a.timestamp < 5s",
        ),
        (
            merged,
            "(b_timestamp - a_timestamp) / 60000 >= 1m",
            "minutes",
            "b_timestamp - a_timestamp >= 1m",
        ),
        (
            after,
            "p_match_duration_ms / 1000 < 5s",
            "seconds",
            "p_match_duration_ms < 5s",
        ),
        // A field declared one of the two.
        (
            pair,
            "(b.at - a_at) / 1000 < 5s",
            "seconds",
            "b.at - a_at < 5s",
        ),
        (
            joined,
            "(B.at - A.at) / 1000 < 5s",
            "seconds",
            "B.at - A.at < 5s",
        ),
        (called, "ring / 1000 < 5s", "seconds", "ring < 5s"),
        (
            step,
            "a.at / 86400000 == @2026-01-01",
            "days",
            "a.at == @2026-01-01T00:00:00Z",
        ),
    ] {
        let program = format!(
            "event A:\n    k: int\n    at: timestamp\n    ring: duration\n\
             event B:\n    k: int\n    at: timestamp\n{}    .emit(x: 1)",
            stream.replace("{}", test)
        );
        let error = refused(&program);
        for says in [
            "E062",
            &format!("a number of {named}"),
            &format!("`{hint}`"),
        ] {
            assert!(error.contains(says), "{program}\n{error}");
        }
    }
    // Half of a time is a time, and a number that nothing declares may be any.
    for test in [
        "(b_timestamp - a_timestamp) / 2 < 5s",
        "b.k / 1000 < 5s",
        "a.ring / 60 < 5s",
    ] {
        let program = format!(
            "event A:\n    ring: duration\nevent B:\n    k: int\n{}    .emit(x: 1)",
            pair.replace("{}", test)
        );
        assert!(Program::compile(&program).is_ok(), "{program}");
    }
}
