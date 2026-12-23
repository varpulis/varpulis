//! What a program declares `float` holds a float: an integer that comes there
//! is one from there on, wherever the value goes (`docs/language/types.md`,
//! An Integer in a `float`).
//!
//! The tables are written by hand from the page. A row is a program, what it
//! is fed, and under each event what it gives for it:
//!
//! ```text
//! # what the row is about
//! stream S = Quote
//!     .emit(half: price / 2)
//! --
//! Quote {"price": 5#}
//!   S {"half": 2.5}
//! ```
//!
//! - `5#` is fed as `5` in one run and as `5.0` in another, and both give what
//!   is written.
//! - What comes under `end` comes at the end of the input.
//!
//! Each row runs one event at a time, one at a time with a restore into a new
//! program before each event, as one batch, and in batches of two: a value is
//! the same one wherever it was held.

mod common;

use std::time::{Duration, Instant};

use common::{check_refused, refused};
use serde_json::{json, Value};
use varpulis_engine::{event_from_json, CompileOptions, Emit, EvalBudget, Event, Program};

/// Where a number declared `float` may go.
const FLOATS: &str = r#"
# a filter, and what a `.select()` computes
event Quote:
    price: float
    last: float

stream S = Quote
    .where(price / last > 1.05)
    .select(rise: price / last, price: price)
    .emit(rise: rise, price: price)
--
Quote {"price": 110#, "last": 100#}
  S {"rise": 1.1, "price": 110.0}
Quote {"price": 105#, "last": 100#}

# the condition of a step, and what follows the sequence
event Quote:
    price: float

stream S = Quote as a
    -> Quote where price / a.price > 1.05 as b
    .emit(low: a.price, high: b.price, rise: b.price / a.price)
--
Quote {"price": 100#}
Quote {"price": 104#}
Quote {"price": 108#}
  S {"low": 100.0, "high": 108.0, "rise": 1.08}

# the events of a closure
event Quote:
    price: float
event Stop:
    n: int

stream S = Quote as a
    -> all Quote where price / a.price > 1.05 as q
    -> Stop
    .emit(mean: sum(q.price) / count(q), first: q[0].price / 100, all: collect(q.price))
--
Quote {"price": 100#}
Quote {"price": 110#}
Quote {"price": 115#}
Stop {"n": 1}
  S {"mean": 110.0, "first": 1.1, "all": [110.0]}
  S {"mean": 112.5, "first": 1.1, "all": [110.0, 115.0]}

# the aggregates of a window
event Quote:
    price: float

stream S = Quote
    .window(3)
    .aggregate(mean: sum(price) / count(), top: max(price), open: first(price))
    .having(mean > 1.5)
    .emit(mean: mean, top: top, open: open)
--
Quote {"price": 1#}
Quote {"price": 2#}
Quote {"price": 2#}
  S {"mean": 1.6666666666666667, "top": 2.0, "open": 1.0}

# the matcher of a `.pattern()`
event Quote:
    price: float

stream S = Quote
    .window(2)
    .pattern(rise: events => events[1].price / events[0].price > 1.05)
    .emit(price: price)
--
Quote {"price": 100#}
Quote {"price": 104#}
Quote {"price": 100#}
Quote {"price": 108#}
  S {"price": 100.0}
  S {"price": 108.0}

# a key
event Quote:
    price: float

stream S = Quote
    .partition_by(price)
    .window(2)
    .aggregate(n: count())
    .emit(price: price, half: price / 2, key: _partition, n: n)
--
Quote {"price": 7#}
Quote {"price": 5#}
Quote {"price": 7#}
  S {"price": 7.0, "half": 3.5, "key": 7.0, "n": 2}

# the branches of a merge
event Bid:
    price: float
event Ask:
    price: float

stream S = merge(Bid, Ask)
    .emit(half: price / 2)
--
Bid {"price": 5#}
  S {"half": 2.5}
Ask {"price": 3#}
  S {"half": 1.5}

# an event as it came
connector Log = console()
event Quote:
    price: float
    size: int

stream S = Quote
    .where(size > 0)
    .to(Log)
--
Quote {"price": 5#, "size": 5, "note": 5}
  S {"price": 5.0, "size": 5, "note": 5}

# what another type holds
type Price = float
type Rate = Price
type Line:
    product: str
    price: Rate?
    quantity: int
event Order:
    id: int
    total: float?
    lines: [Line]
    rates: {str: float}
    place: (int, float)
    best: Price

stream S = Order
    .emit(id: id, total: total, lines: lines, rates: rates, place: place, best: best)
--
Order {"id": 7, "total": 5#, "lines": [{"product": "a", "price": 3#, "quantity": 2}, {"product": "b", "price": null}], "rates": {"eu": 1#, "us": "none"}, "place": [1, 2#, 3], "best": 4#}
  S {"id": 7, "total": 5.0, "lines": [{"product": "a", "price": 3.0, "quantity": 2}, {"product": "b", "price": null}], "rates": {"eu": 1.0, "us": "none"}, "place": [1, 2.0, 3], "best": 4.0}
Order {"id": 8, "total": null, "lines": 4, "rates": [1], "place": {"a": 2}, "best": "4"}
  S {"id": 8, "total": null, "lines": 4, "rates": [1], "place": {"a": 2}, "best": "4"}

# the fields of the event it extends
event Quote extends Priced:
    size: int
event Priced extends Named:
    price: float
event Named:
    name: str
    weight: float
event Lot extends Priced:
    price: int

stream S = Quote
    .emit(half: price / 2, weight: weight, size: size / 2)

stream L = Lot
    .emit(half: price / 2, weight: weight / 2)
--
Quote {"name": "a", "price": 5#, "weight": 3#, "size": 5}
  S {"half": 2.5, "weight": 3.0, "size": 2}
Lot {"name": "a", "price": 5, "weight": 3#}
  L {"half": 2, "weight": 1.5}

# a type that names itself
type Node:
    price: float
    next: Node?
    others: [Node]
type Loop = [Loop]
event Tree:
    root: Node
    loop: Loop

stream S = Tree
    .emit(root: root, loop: loop)
--
Tree {"root": {"price": 1#, "next": {"price": 2#, "n": 3}, "others": [{"price": 4#, "others": [{"price": 5#}]}]}, "loop": [[], [6]]}
  S {"root": {"price": 1.0, "next": {"price": 2.0, "n": 3}, "others": [{"price": 4.0, "others": [{"price": 5.0}]}]}, "loop": [[], [6]]}

# the parameters and the result of a function
fn rise(a: float, b: float) -> float:
    return b / a
fn half(n: float):
    return n / 2
fn whole(n: int) -> float:
    return n
fn all(ns: [float]) -> {str: float}:
    return {"first": ns[0] / 2, "len": len(ns)}

stream S = T
    .where(rise(m, n) > 1.05)
    .emit(rise: rise(m, n), half: half(n), whole: whole(n), sum: whole(n) / 4, all: all([n, m]), n: n / 4)
--
T {"n": 110, "m": 100}
  S {"rise": 1.1, "half": 55.0, "whole": 110.0, "sum": 27.5, "all": {"first": 55.0, "len": 2.0}, "n": 27}
T {"n": 105, "m": 100}

# the variables of a function
type Pair = (float, str)
fn sums(n: int, start: float):
    let a: float = n
    const c: float = 3
    var total: float = 0
    var count = 0
    for i in 0..n:
        total := total + 1
        count := count + 1
    let mean = total / 2
    if n > 2:
        total := n
    elif n > 1:
        total := 1
    else:
        total := 0
    start := n
    var pair: Pair = [1, "a"]
    let one = pair[0] / 2
    pair := [n, "b"]
    let two = pair[0] / 2
    var again: float = 1
    var again: int = n
    again := n
    for total in 0..1:
        total := 5
        count := total / 2
    return {"a": a / 2, "c": c / 2, "mean": mean, "total": total, "start": start / 2, "one": one, "two": two, "again": again / 2, "count": count}

stream S = T
    .emit(x: sums(n, n))
--
T {"n": 3}
  S {"x": {"a": 1.5, "c": 1.5, "mean": 1.5, "total": 5, "start": 1.5, "one": 0.5, "two": 1.5, "again": 1, "count": 2}}
T {"n": 2}
  S {"x": {"a": 1.0, "c": 1.5, "mean": 1.0, "total": 5, "start": 1.0, "one": 0.5, "two": 1.0, "again": 1, "count": 2}}

# a `:=` in each block of a function
fn blocks(n: int):
    var a: float = 0
    if n > 9:
        a := 1
    elif n > 4:
        a := n
    else:
        a := n
    var b: float = 0
    for i in 0..n:
        b := i
    var c: float = 0
    var i = 0
    while i < n:
        i := i + 1
        c := i
    return [a / 2, b / 8, c / 2]

stream S = T
    .emit(x: blocks(n))
--
T {"n": 5}
  S {"x": [2.5, 0.5, 2.5]}
T {"n": 3}
  S {"x": [1.5, 0.25, 1.5]}

# the variables of a lambda
stream S = T
    .emit(x: xs.map(x => {
        let y: float = x
        y / 2
    }))
--
T {"xs": [1, 2, 3]}
  S {"x": [0.5, 1.0, 1.5]}

# the constants of the program
const LIMIT: float = 5
let STEPS: [float] = [1, 2.5]
let NAMED: {str: (int, float)} = {"a": [3, 4]}
let TEN: float = 2 * 5
const LOW: float = -5
let BELOW: [float] = [1, -3, -0]
let UNDER: {str: (int, float)} = {"a": [-3, -4]}
let WHOLE = 5
type Leg:
    price: float
    size: int
const LEG: Leg = {"price": 5, "size": 5}

fn half():
    return LIMIT / 2

stream S = T
    .where(n / LIMIT > 1.05)
    .emit(limit: LIMIT / 2, steps: STEPS, named: NAMED, ten: TEN / 4, low: LOW / 2, below: BELOW, under: UNDER, whole: WHOLE / 2, half: half(), leg: LEG, of_leg: LEG.price / 2)
--
T {"n": 5}
T {"n": 6}
  S {"limit": 2.5, "steps": [1.0, 2.5], "named": {"a": [3, 4.0]}, "ten": 2.5, "low": -2.5, "below": [1.0, -3.0, 0.0], "under": {"a": [-3, -4.0]}, "whole": 2, "half": 2.5, "leg": {"price": 5.0, "size": 5}, "of_leg": 2.5}

# an event a stream makes under its type
event T:
    n: int
event Mid:
    price: float
    size: int

stream A = T
    .emit as Mid(price: n, size: n)

stream S = Mid
    .emit(half: price / 2, size: size / 2)
--
T {"n": 5}
  A {"price": 5.0, "size": 5}
  S {"half": 2.5, "size": 2}

# an event a function makes
event T:
    n: int
event Tick:
    x: float

fn make(n: int):
    emit Tick(x: n, n: n)

stream A = T
    .process(make(n))

stream S = Tick
    .emit(half: x / 2, n: n / 2)
--
T {"n": 5}
  A {"x": 5.0, "n": 5}
  S {"half": 2.5, "n": 2}

# the results of a stream that an event has the name of
event T:
    n: int
event Spread:
    width: float

stream Spread = T
    .emit(width: n)

stream S = Spread
    .emit(half: width / 2)
--
T {"n": 5}
  Spread {"width": 5.0}
  S {"half": 2.5}

# the same, by an expression, and what a `.to()` sends before the last operator
event T:
    n: int
event Spread:
    width: float
event Sent:
    n: float
connector Log = console()

stream Spread = T
    .emit(width: n + 1)

stream Sent = T
    .to(Log)
    .select(n: n)

stream S = Spread
    .emit(half: width / 4)
--
T {"n": 5}
  Spread {"width": 6.0}
  Sent {"n": 5.0}
  Sent {"n": 5.0}
  S {"half": 1.5}

# the fields of a sequence's match, in a stream that has an event's name
event T:
    n: int
event U:
    n: int
event S:
    a_n: float
    match_count: float

stream S = T as a
    -> U as b
    .where(a_n / 4 > 1)
    .emit(field: a_n / 4, step: a.n / 4, events: match_count / 4)
--
T {"n": 7}
U {"n": 1}
  S {"field": 1.75, "step": 1, "events": 0.5}

# the match of a join, in such a stream
event Quote:
    k: int
event Trade:
    paid: int
    k: int
event Paid:
    paid: float

stream Paid = join(Quote, Trade)
    .on(Quote.k == Trade.k)
    .window(1m)
    .where(paid / 100 > 1)
    .emit(part: paid / 100, of_the_source: Trade.paid / 100)
--
Quote {"k": 7}
Trade {"paid": 150, "k": 7}
  Paid {"part": 1.5, "of_the_source": 1}

# the result of an aggregate, in such a stream, and the `.select()` after it
event T:
    n: int
event S:
    n: float
    one: float

stream S = T
    .window(2)
    .aggregate(n: count())
    .having(n / 4 == 0.5)
    .select(n: n, one: 1)
    .emit(quarter: n / 4, half: one / 2)
--
T {"n": 1}
T {"n": 2}
  S {"quarter": 0.5, "half": 0.5}

# the same by a key
event T:
    k: int
    n: int
event S:
    k: float
    n: float

stream S = T
    .partition_by(k)
    .window(2)
    .aggregate(n: count())
    .emit(half: k / 2, quarter: n / 4, key: _partition / 2)
--
T {"k": 5, "n": 1}
T {"k": 5, "n": 2}
  S {"half": 2.5, "quarter": 0.5, "key": 2}

# an event that an `.emit()` with no field passes on
event T:
    n: int
event Low:
    n: float

stream Low = T
    .where(n < 10)
    .emit()

stream S = Low
    .emit(half: n / 2)
--
T {"n": 5}
  Low {"n": 5.0}
  S {"half": 2.5}

# the sources of a join, its key, and its match as it is
event Quote:
    price: float
    k: float
event Trade:
    paid: float
    k: int

stream Rise = join(Quote, Trade)
    .on(Quote.k == Trade.k)
    .window(1m)
    .where(Trade.paid / Quote.price > 1.05)
    .emit(rise: Trade.paid / Quote.price, k: k)

stream Pair = join(Quote, Trade)
    .on(Quote.k == Trade.k)
    .window(1m)

stream S = Pair
    .where(paid / price > 1.05)
    .emit(half: paid / 4, price: Quote.price)
--
Quote {"price": 100#, "k": 7#}
Trade {"paid": 104#, "k": 7}
Trade {"paid": 110#, "k": 7}
  Rise {"rise": 1.1, "k": 7.0}
  S {"half": 27.5, "price": 100.0}

# a source of a join that an event has the name of
event Quote:
    k: int
event Trade:
    paid: int
    k: int
event Paid:
    paid: float

stream Paid = Trade
    .select(paid: paid, k: k)

stream S = join(Quote, Paid)
    .on(Quote.k == Paid.k)
    .window(1m)
    .emit(part: Paid.paid / 100)

stream U = join(Quote, Trade)
    .on(Quote.k == Trade.k)
    .window(1m)
    .emit(part: Trade.paid / 100)
--
Quote {"k": 7}
Trade {"paid": 150, "k": 7}
  U {"part": 1}
  S {"part": 1.5}

# a number no float holds as it is, and what is no number
event E:
    x: float
    id: int

stream S = E
    .emit(x: x, id: id)
--
E {"x": 100000000000000000000, "id": 100000000000000000000}
  S {"x": 100000000000000000000.0, "id": "100000000000000000000"}
E {"x": -9223372036854775809, "id": -9223372036854775808}
  S {"x": -9223372036854775808.0, "id": -9223372036854775808}
E {"x": 9007199254740993, "id": 9007199254740993}
  S {"x": 9007199254740992.0, "id": 9007199254740993}
E {"x": "100000000000000000000", "id": 1}
  S {"x": 100000000000000000000.0, "id": 1}
E {"x": "12", "id": "12"}
  S {"x": "12", "id": "12"}
E {"x": "1e30", "id": true}
  S {"x": "1e30", "id": true}
E {"x": "00000000000000000000", "id": 1}
  S {"x": "00000000000000000000", "id": 1}
E {"x": null, "id": null}
  S {"x": null, "id": null}
E {"x": false, "id": 1.5}
  S {"x": false, "id": 1.5}
E {"id": 1}
  S {"id": 1}

# a name that no declaration has, and the time
event E:
    x: float
    timestamp: float
event F:
    y: float

stream S = E
    .emit(x: x / 2, y: y / 2, time: timestamp % 1000)

stream U = F
    .emit(x: x / 2)
--
E {"x": 5, "y": 5}
  S {"x": 2.5, "y": 2, "time": 0}
F {"x": 5}
  U {"x": 2}

# what a window gives at the end of the input
fn half(n: float):
    return n / 2

stream S = T
    .window(1m)
    .aggregate(n: count())
    .emit(half: half(n))
--
T {"n": 1}
end
  S {"half": 0.5}
"#;

/// `7` and `7.0` are one key, which a result holds as the first event of its
/// window does.
const KEYS: &str = r#"
# the key of a window's events, as the first of them holds it
stream S = T
    .partition_by(k)
    .window(2)
    .aggregate(n: sum(n))
    .emit(k: k, partition: _partition, n: n)
--
T {"k": 7, "n": 1}
T {"k": 7.0, "n": 2}
  S {"k": 7, "partition": 7, "n": 3.0}
T {"k": 7.0, "n": 4}
T {"k": 7, "n": 8}
  S {"k": 7.0, "partition": 7.0, "n": 12.0}

# the key of a window that slides
stream S = T
    .partition_by(k)
    .window(2, sliding: 1)
    .aggregate(n: sum(n))
    .emit(k: k, n: n)
--
T {"k": 7, "n": 1}
T {"k": 7.0, "n": 2}
  S {"k": 7, "n": 3.0}
T {"k": 7, "n": 4}
  S {"k": 7.0, "n": 6.0}

# the keys of one window over all the events
stream S = T
    .window(5)
    .partition_by(k)
    .aggregate(n: sum(n))
    .emit(k: k, n: n)
--
T {"k": 8.0, "n": 1}
T {"k": "a", "n": 2}
T {"k": 7, "n": 4}
T {"k": 7.0, "n": 8}
T {"k": 8, "n": 16}
  S {"k": 7, "n": 12.0}
  S {"k": 8.0, "n": 17.0}
  S {"k": "a", "n": 2.0}

# the key of a time window
stream S = T
    .partition_by(k)
    .window(1m)
    .aggregate(n: sum(n))
    .emit(k: k, n: n)
--
T {"k": 7.0, "n": 1}
T {"k": 7, "n": 2}
end
  S {"k": 7.0, "n": 3.0}

# the key of a session
stream S = T
    .partition_by(k)
    .window(session: 5s)
    .aggregate(n: sum(n))
    .emit(k: k, n: n)
--
T {"k": 7.0, "n": 1}
T {"k": 7, "n": 2}
end
  S {"k": 7.0, "n": 3.0}
"#;

/// A result, `S {"half": 2.5}`: its stream and its fields.
type Given = (String, Value);

fn given(emits: &[Emit]) -> Vec<Given> {
    let fields = |emit: &Emit| {
        let mut json = emit.to_json();
        let map = json.as_object_mut().unwrap();
        map.remove("event_type");
        map.remove("timestamp");
        (emit.stream.clone(), json)
    };
    emits.iter().map(fields).collect()
}

fn compile(vpl: &str) -> Program {
    Program::compile(vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"))
}

/// The event `line` writes, `T {"n": 5}`, a second after the one before.
fn event(line: &str, second: usize) -> Event {
    let (event_type, fields) = line.split_once(" {").unwrap();
    let json = format!(r#"{{"timestamp": "2026-12-22T10:00:{second:02}Z", {fields}"#);
    event_from_json(event_type, json.as_bytes()).unwrap()
}

/// What `vpl` gives for `events`, then at the end of the input: in batches
/// of `batch`, one at a time when it is 0, each by a new program restored
/// from the snapshot of the last one when `restored`.
fn run(vpl: &str, events: &[Event], batch: usize, restored: bool) -> Vec<Given> {
    let mut program = compile(vpl);
    let mut out = Vec::new();
    for fed in events.chunks(batch.clamp(1, events.len())) {
        if restored {
            let mut next = compile(vpl);
            next.restore(&program.snapshot().unwrap()).unwrap();
            program = next;
        }
        out.extend(match fed {
            [one] if batch == 0 => program.feed(one.clone()).unwrap(),
            _ => program.feed_batch(fed.to_vec()).unwrap(),
        });
    }
    out.extend(program.end_of_input().unwrap());
    given(&out)
}

fn holds(table: &str) {
    for row in table.split("\n# ").skip(1) {
        let (vpl, script) = row
            .split_once('\n')
            .unwrap()
            .1
            .split_once("\n--\n")
            .unwrap();
        let lines = || script.lines().filter(|line| !line.is_empty());
        let wanted: Vec<Given> = lines()
            .filter_map(|line| line.strip_prefix("  ")?.split_once(' '))
            .map(|(stream, json)| (stream.to_string(), serde_json::from_str(json).unwrap()))
            .collect();
        for form in ["", ".0"] {
            let events: Vec<Event> = lines()
                .filter(|line| !line.starts_with(' ') && *line != "end")
                .enumerate()
                .map(|(second, line)| event(&line.replace('#', form), second))
                .collect();
            for (batch, restored) in [
                (0, false),
                (0, true),
                (events.len(), false),
                (2, false),
                (2, true),
            ] {
                let out = run(vpl, &events, batch, restored);
                assert_eq!(
                    out, wanted,
                    "{row}\nwith `5{form}`, by {batch}, restored: {restored}"
                );
            }
        }
    }
}

#[test]
fn an_integer_in_a_float_is_a_float_wherever_it_goes() {
    holds(FLOATS);
}

#[test]
fn the_key_of_a_result_is_as_the_first_event_of_its_window_holds_it() {
    holds(KEYS);
}

/// A window that time closes calls a function as one that an event closes.
#[test]
fn what_an_idle_source_gives_is_held_too() {
    let mut program = compile(
        "fn half(n: float):\n    return n / 2\n\n\
         stream S = T\n    .window(5s)\n    .aggregate(n: count())\n    .emit(half: half(n))\n",
    );
    program.set_idle_grace(Some(Duration::from_secs(1)));
    assert!(program.feed(event("T {\"n\": 1}", 0)).unwrap().is_empty());
    let quiet = program
        .tick_at(Instant::now() + Duration::from_mins(1))
        .unwrap();
    assert_eq!(given(&quiet), [("S".to_string(), json!({"half": 0.5}))]);
}

/// A stream that only filters gives the events of its source as they come: a
/// `float` that the `event` of its name adds is refused there. Any other
/// stream gives events of its own, up a chain of filters too.
#[test]
fn a_stream_that_only_filters_adds_no_float() {
    const FILTER: &str = "stream Low = T\n    .where(n < 10)\n";
    let adds = |ty: &str| format!("event Low:\n    n: {ty}\nevent T:\n    n: int\n");
    for (declared, stream, field) in [
        (adds("float"), FILTER, "n: float"),
        (adds("[float]"), FILTER, "n: [float]"),
        (adds("float"), "stream Low = T\n", "n: float"),
        (
            adds("float"),
            "stream Low = T as t\n    .partition_by(n)\n    .where(t.n < 10)\n",
            "n: float",
        ),
        (
            adds("float").replace("n: int", "m: float"),
            FILTER,
            "n: float",
        ),
        (
            adds("float"),
            "stream Low = Mid\n    .where(n < 10)\nstream Mid = T\n    .where(n < 100)\n",
            "n: float",
        ),
    ] {
        let says = format!(
            "`{field}` of `event Low` would not apply to the stream `Low`, which gives the \
             events of `T` as they come"
        );
        let hint = format!("declare it with the same type in `event T`: `{field}`");
        check_refused(&(declared + stream), "5:1", "E024", &[&says, &hint]);
    }
    let made =
        adds("float") + "stream Low = Mid\n    .where(n < 10)\nstream Mid = T\n    .select(n: n)\n";
    let says = "gives the events of `Mid` as they come";
    let hint = "declare it with the same type in `event Mid`: `n: float`";
    check_refused(&made, "5:1", "E024", &[says, hint]);
    // Two that read each other are refused for that alone.
    let circle = "event Low:\n    n: float\nstream Low = Mid\n    .where(n < 10)\n\
                  stream Mid = Low\n    .where(n < 100)\n";
    assert!(!refused(circle).contains("E024"), "{circle}");

    let reads = "event U:\n    n: int\nstream S = U\n    -> Low as a\n    .emit(half: a.n / 2)\n";
    let events = [event("U {\"n\": 0}", 0), event("T {\"n\": 5}", 1)];
    for (declared, stream, half) in [
        (
            "event Low:\n    n: float\nevent T:\n    n: float\n",
            FILTER,
            json!(2.5),
        ),
        (
            "event Low extends T:\n    m: int\nevent T:\n    n: float\n",
            FILTER,
            json!(2.5),
        ),
        (
            "event Low:\n    n: int\nevent T:\n    m: float\n",
            FILTER,
            json!(2),
        ),
        (
            "event Low:\n    n: float\nevent T:\n    n: float?\n",
            "stream Mid = T\n    .where(n < 100)\nstream Low = Mid\n    .where(n < 10)\n",
            json!(2.5),
        ),
        (
            "event Low:\n    n: float\nevent Mid:\n    n: float\nevent T:\n    n: int\n",
            "stream Low = Mid\n    .where(n < 10)\nstream Mid = T\n    .select(n: n)\n",
            json!(2.5),
        ),
        (
            "event Low:\n    n: float\nevent T:\n    n: int\n",
            "stream Low = T\n    .where(n < 10)\n    .select(n: n)\n",
            json!(2.5),
        ),
        (
            "event Low:\n    n: float\nevent T:\n    n: int\n",
            "stream Low = T\n    .where(n < 10)\n    .where(n > 1)\n",
            json!(2.5),
        ),
    ] {
        let program = [declared, stream, reads].concat();
        let given = run(&program, &events, 0, false);
        let expected = [("S".to_string(), json!({ "half": half }))];
        assert_eq!(given, expected, "{program}");
    }
}

/// A stream with a second condition, or an operator that passes the events on,
/// makes its results with the `float`s of its `event`. Where its source holds
/// none of them, a step that names it reads those results, in each form and
/// wherever it is declared; where its source holds them, the events of that
/// source. The value is the same.
#[test]
fn a_step_has_the_floats_of_the_stream_it_names() {
    let events = [event("U {\"n\": 0}", 0), event("T {\"n\": 5}", 1)];
    let emit = "    .emit(half: a.n / 2, of: a.event_type)\n";
    for (held, of) in [("int", "Low"), ("float", "T")] {
        let declared =
            format!("event Low:\n    n: float\nevent T:\n    n: {held}\nevent U:\n    n: int\n");
        for more in [
            ".where(n > 1)",
            ".print(n)",
            ".log(message: \"low\")",
            ".alert(message: \"low\")",
        ] {
            let low = format!("stream Low = T\n    .where(n < 10)\n    {more}\n");
            for rule in [
                "stream S = U\n    -> Low as a\n",
                "stream S = sequence(u: U, a: Low)\n",
                "pattern P = U -> Low as a\nstream S = P\n",
            ] {
                for streams in [[&low, rule, emit], [rule, emit, &low]] {
                    let program = declared.clone() + &streams.concat();
                    let given = run(&program, &events, 0, false);
                    let expected = [("S".to_string(), json!({"half": 2.5, "of": of}))];
                    assert_eq!(given, expected, "{program}");
                }
            }
        }
    }
}

/// The `event` of a filter may write the type of a field another way than
/// that of its source: with a `?`, or by an alias of it. A type inside another
/// is written alike in both.
#[test]
fn a_filter_may_write_its_floats_another_way() {
    let program = |of_t: &str, of_low: &str| {
        format!(
            "type Price = float\ntype Rate = Price?\ntype Prices = [Price]\n\
             type Line:\n    x: Price\n    y: int\n\
             type Point:\n    x: float\n    next: Point?\n\
             type Place = Point\n\
             event T:\n    v: {of_t}\n    timestamp: int\n\
             event Low:\n    v: {of_low}\n    timestamp: float\n\
             stream Low = T\n    .where(v is not null)\nstream S = Low\n    .emit(v: v)\n"
        )
    };
    for (one, other) in [
        ("float", "float?"),
        ("float", "Price"),
        ("Price", "Rate"),
        ("[float]", "[float?]?"),
        ("[Price]", "Prices"),
        ("[Price]", "[Rate]"),
        ("{str: float}", "{int: float}"),
        ("(int, float)", "(str, float)"),
        ("Point", "Place"),
        ("[Point]", "[Place?]"),
    ] {
        compile(&program(one, other));
        compile(&program(other, one));
    }
    compile(&program("float", "int"));
    for (of_t, of_low) in [
        ("float", "[float]"),
        ("[float]", "float"),
        ("[float]", "[Price]"),
        ("Point", "Prices"),
        ("Point", "Line"),
    ] {
        let says = format!("`v: {of_low}` of `event Low` would not apply");
        let hint = format!("declare it with the same type in `event T`: `v: {of_low}`");
        check_refused(&program(of_t, of_low), "17:1", "E024", &[&says, &hint]);
    }
}

/// The time of an event is an integer, whatever its type says, as a key too.
#[test]
fn the_time_of_an_event_is_an_integer() {
    let mut program = compile(
        "event T:\n    timestamp: float\n    n: float\n\nstream S = T\n    \
         .partition_by(timestamp)\n    .window(1)\n    .aggregate(n: sum(n))\n    \
         .emit(key: _partition, time: timestamp, n: n)\n",
    );
    let event = event_from_json("T", br#"{"timestamp": 1797933600000, "n": 1}"#).unwrap();
    let emits = program.feed(event).unwrap();
    let fields = json!({"key": 1797933600000_i64, "time": 1797933600000_i64, "n": 1.0});
    assert_eq!(given(&emits), [("S".to_string(), fields)]);
}

/// A list that a function is given is copied, a step for each of its
/// elements, and gone through, one for every four, when its type holds a
/// `float`.
#[test]
fn a_list_of_floats_is_paid_for_by_four_elements() {
    let options = CompileOptions::new().eval_budget(EvalBudget::new(1_100, 1 << 20));
    let xs = json!(vec![1; 1000]);
    let one = vec![("S".to_string(), json!({"x": 1}))];
    for (ty, gives, cut) in [("[int]", one, 0), ("[Rate]", Vec::new(), 1)] {
        let vpl = format!(
            "type Rate = float\nfn f(xs: {ty}):\n    return 1\n\n\
             stream S = T\n    .emit(x: f(xs))\n"
        );
        let mut program = Program::compile_with(&vpl, &options).unwrap();
        let emits = program
            .feed(event(&format!("T {{\"xs\": {xs}}}"), 0))
            .unwrap();
        assert_eq!(given(&emits), gives, "{ty}");
        assert_eq!(program.losses().calls_cut, cut, "{ty}");
    }
}

/// The type of a `let` in a lambda's block is read each time the block runs,
/// a step for each type written in it.
#[test]
fn a_type_in_a_block_is_paid_for_by_its_size() {
    let options = CompileOptions::new().eval_budget(EvalBudget::new(3_000, 1 << 20));
    let xs = json!(vec![1; 100]);
    let one = vec![("S".to_string(), json!({"x": 100}))];
    let wide = format!("({})", ["int"; 40].join(", "));
    for (ty, gives, cut) in [("int", one, 0), (&*wide, Vec::new(), 1)] {
        let vpl = format!(
            "stream S = T\n    .emit(x: len(xs.map(x => {{\n        let y: {ty} = x\n        \
             y\n    }})))\n"
        );
        let mut program = Program::compile_with(&vpl, &options).unwrap();
        let emits = program
            .feed(event(&format!("T {{\"xs\": {xs}}}"), 0))
            .unwrap();
        assert_eq!(given(&emits), gives, "{ty}");
        assert_eq!(program.losses().calls_cut, cut, "{ty}");
    }
}

/// What a snapshot holds is as it was saved: the events of a window that an
/// engine saved before the program declared the field keep their integers.
#[test]
fn what_a_snapshot_holds_is_not_converted() {
    let stream = "stream S = Quote\n    .window(2)\n    .aggregate(low: first(price), high: last(price))\n    \
                  .emit(low: low, high: high)\n";
    let mut before = compile(stream);
    assert!(before
        .feed(event("Quote {\"price\": 5}", 0))
        .unwrap()
        .is_empty());
    let mut after = compile(&format!("event Quote:\n    price: float\n\n{stream}"));
    after.restore(&before.snapshot().unwrap()).unwrap();
    let emits = after.feed(event("Quote {\"price\": 7}", 1)).unwrap();
    assert_eq!(
        given(&emits),
        [("S".to_string(), json!({"low": 5, "high": 7.0}))]
    );
}
