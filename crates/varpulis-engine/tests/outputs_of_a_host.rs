//! What a host gets of a program's `.to()`s: one `Emit` for each `.to()` and
//! each event that reaches it, the event as it is there, with the topic of
//! that event, and the stream's results once
//! (`docs/language/syntax.md`, Output Routing).
//!
//! The tables are written by hand from the page. A row is a program, what it
//! is fed, and under each event what the host gets for it:
//!
//! ```text
//! # what the row is about
//! stream S = T
//!     .to(Bus, topic: "all")
//!     .where(n > 1)
//! --
//! T@1000 n=2
//!   S@1000 > Bus:all n=2
//!   S@1000 n=2
//! ```
//!
//! - `T@1000 n=2` is an event of type `T` at 1000 ms with the field `n`. A
//!   value is JSON, or the text as written when it is not.
//! - `S@1000 > Bus:all n=2` is an `Emit` of the stream `S` by its `.to(Bus)`
//!   to the topic `all`; `> Bus` alone names no topic, and an `Emit` without
//!   `>` goes by no `.to()`. `S(X)` is an event of type `X`.
//! - `end` is the end of the input.
//! - `shows: a b` compares these fields only. Fields whose name starts with
//!   `_` are the engine's own, and not in a row.
//! - `without topic: 2` is what `outputs_without_topic` counts in all, 0
//!   without one. A row loses nothing else.
//!
//! Each row runs one event at a time, one at a time with a restore into a
//! new program before each event, as one batch, and in batches of two: a
//! batch gives what its events give one at a time, in the same order.

use std::fmt::Write as _;

use chrono::{DateTime, TimeZone, Utc};
use varpulis_engine::{
    CompileOptions, Emit, EvalBudget, Event, LossCounters, Program, TimerClock, Value,
};

/// What every row of the tables declares.
const HEAD: &str = r#"connector Bus = nats(url: "nats://localhost:4222")
connector Log = console()
connector Alerts = kafka(brokers: ["k1:9092", "k2:9092"], topic: "alerts")

fn again(n: int):
    emit X(n: n)

"#;

/// Where a `.to()` stands, and how many there are.
const PLACES: &str = r#"
# one at the end
stream S = T
    .where(n > 1)
    .emit(n: n)
    .to(Bus, topic: "high")
--
T@0 n=1 region=eu
T@1000 n=2 region=eu
  S@1000 > Bus:high n=2

# one at the end, that names no topic
stream S = T
    .emit(n: n)
    .to(Bus)
--
T@0 n=1
  S@0 > Bus n=1

# none
stream S = T
    .emit(n: n)
--
T@0 n=1
  S@0 n=1

# none, and no operator that gives the host the stream's results
stream S = T
    .where(n > 1)

stream R = S
    .emit(m: n)
--
T@0 n=1
T@1000 n=2
  R@1000 m=2

# one at the end, without an `.emit()`
stream S = T
    .where(n > 1)
    .to(Bus)
--
T@0 n=1 region=eu
T@1000 n=2 region=eu
  S@1000 > Bus n=2 region=eu

# two at the end, on two connectors
stream S = T
    .emit(n: n)
    .to(Bus, topic: "a")
    .to(Log)
--
T@0 n=1
  S@0 > Bus:a n=1
  S@0 > Log n=1
T@1000 n=2
  S@1000 > Bus:a n=2
  S@1000 > Log n=2

# three at the end, two on one connector, without an `.emit()`
stream S = T
    .to(Bus, topic: "a")
    .to(Log)
    .to(Bus, topic: "b")
--
T@0 n=1
  S@0 > Bus:a n=1
  S@0 > Log n=1
  S@0 > Bus:b n=1

# before a `.where()`: what passes it is a result by no `.to()`
stream S = T
    .to(Bus, topic: "all")
    .where(n > 1)
--
T@0 n=1
  S@0 > Bus:all n=1
T@1000 n=2
  S@1000 > Bus:all n=2
  S@1000 n=2

# between two filters, and at the end
stream S = T
    .where(n > 1)
    .to(Bus)
    .where(n > 2)
    .to(Log)
--
T@0 n=1
T@1000 n=2
  S@1000 > Bus n=2
T@2000 n=3
  S@2000 > Bus n=3
  S@2000 > Log n=3

# before a `.select()`
stream S = T
    .to(Bus)
    .select(n: n)
    .to(Log)
--
T@0 n=1 region=eu
  S@0 > Bus n=1 region=eu
  S@0 > Log n=1

# before the `.emit()`, and none after it
stream S = T
    .to(Bus)
    .emit(twice: n * 2)
--
T@0 n=1 region=eu
  S@0 > Bus n=1 region=eu
  S@0 twice=2

# before the `.emit()` and after it
stream S = T
    .to(Bus)
    .emit(twice: n * 2)
    .to(Log)
--
T@0 n=1 region=eu
  S@0 > Bus n=1 region=eu
  S@0 > Log twice=2

# followed by what changes nothing: the results go by it, once
stream S = T
    .emit(n: n)
    .to(Bus)
    .print(n)
    .log(level: "debug", message: "seen")
    .alert(message: "n is {n}")
--
T@0 n=1
  S@0 > Bus n=1

# with a `.print()` between two
stream S = T
    .to(Bus)
    .print(n)
    .to(Log)
--
T@0 n=1
  S@0 > Bus n=1
  S@0 > Log n=1

# around an `.emit as`
event T:
    n: int
    region: str

event Alarm:
    n: int

stream S = T
    .to(Bus)
    .emit as Alarm(n: n)
    .to(Log)
    .to(Alerts)
--
T@0 n=1 region=eu
  S@0 > Bus n=1 region=eu
  S(Alarm)@0 > Log n=1
  S(Alarm)@0 > Alerts:alerts n=1

# around a `.process()`
stream S = T
    .to(Bus)
    .process(again(n))
    .to(Log)
--
T@0 n=1 region=eu
  S@0 > Bus n=1 region=eu
  S(X)@0 > Log n=1

# between a `.process()` and an `.emit()`
stream S = T
    .process(again(n))
    .to(Bus)
    .emit(m: n)
--
T@0 n=1
  S(X)@0 > Bus n=1
  S@0 m=1

# between a `.process()` and an `.aggregate()`
stream S = T
    .process(again(n))
    .to(Bus)
    .window(2)
    .aggregate(c: count())
    .to(Log)
--
T@0 n=1
  S(X)@0 > Bus n=1
T@1000 n=2
  S(X)@1000 > Bus n=2
  S@1000 > Log c=2

# several events at once, before a count window, after it, and after an
# `.aggregate()`, whose events carry the stream's name again
fn two(n: int):
    emit X(n: n)
    emit Y(n: n + 10)

stream S = T
    .process(two(n))
    .to(Log)
    .window(2)
    .to(Bus)
    .aggregate(total: sum(n))
    .to(Alerts)
    .having(total > 100)
--
T@0 n=1
  S(X)@0 > Log n=1
  S(Y)@0 > Log n=11
  S(X)@0 > Bus n=1
  S(Y)@0 > Bus n=11
  S@0 > Alerts:alerts total=12.0

# the matches that one event completes, before a count window and after it
stream S = A as a
    -> B as b
    .within(10s)
    .to(Log)
    .window(2)
    .to(Bus)
    .aggregate(total: sum(a_n))
    .to(Alerts)
--
shows: a_n b_n total
A@0 n=1
A@1000 n=2
B@2000 n=5
  S@2000 > Log a_n=1 b_n=5
  S@2000 > Log a_n=2 b_n=5
  S@2000 > Bus a_n=1 b_n=5
  S@2000 > Bus a_n=2 b_n=5
  S@2000 > Alerts:alerts total=3.0

# between an `.aggregate()` and its `.having()`
stream S = T
    .window(2)
    .aggregate(total: sum(n))
    .to(Bus)
    .having(total > 4)
    .to(Log)
--
T@0 n=1
T@1000 n=2
  S@1000 > Bus total=3.0
T@2000 n=3
T@3000 n=4
  S@3000 > Bus total=7.0
  S@3000 > Log total=7.0

# before a time window: a window closes before the event that passes its end
stream S = T
    .to(Bus)
    .window(5s)
    .aggregate(c: count())
    .to(Log)
--
T@0 n=1
  S@0 > Bus n=1
T@1000 n=2
  S@1000 > Bus n=2
T@6000 n=3
  S@4999 > Log c=2
  S@6000 > Bus n=3
end
  S@10999 > Log c=1

# below a time window, before its `.aggregate()` and after it
stream S = T
    .window(5s)
    .to(Bus)
    .aggregate(c: count())
    .to(Log)
--
T@0 n=1
T@1000 n=2
T@6000 n=3
  S@0 > Bus n=1
  S@1000 > Bus n=2
  S@4999 > Log c=2
end
  S@6000 > Bus n=3
  S@10999 > Log c=1

# below a time window by key, to a topic for each key
stream S = T
    .partition_by(region)
    .window(5s)
    .aggregate(c: count())
    .to(Bus, topic: region)
    .where(c > 1)
    .to(Log)
--
T@0 region=eu
T@1000 region=us
T@2000 region=eu
end
  S@4999 > Bus:eu c=2 region=eu
  S@4999 > Log c=2 region=eu
  S@5999 > Bus:us c=1 region=us

# in a pattern's stream, before its `.emit()` and after it
stream S = A as a
    -> B where k == a.k as b
    .within(10s)
    .to(Log)
    .emit(k: a.k, n: b.n)
    .to(Bus, topic: "matches." + k)
--
shows: a_k b_n k n
A@0 k=x
B@1000 k=y n=1
B@2000 k=x n=2
  S@2000 > Log a_k=x b_n=2
  S@2000 > Bus:matches.x k=x n=2

# in the stream of a pattern that time completes, at the end of the input too:
# B's clock passes x's deadline with B's own event, y's with the end
pattern Unanswered =
    A as a
    -> NOT B where k == a.k
    within 10s

stream S = Unanswered
    .to(Log, topic: a_k)
    .emit(k: a.k)
    .to(Bus)
--
shows: a_k k
A@0 k=x
A@11000 k=y
B@12000 k=z
  S@10000 > Log:x a_k=x
  S@10000 > Bus k=x
A@30000 k=w
end
  S@21000 > Log:y a_k=y
  S@21000 > Bus k=y

# in a stream that a timer feeds
stream Tick = timer(5s)
    .to(Log)
    .emit(kind: "tick")
    .to(Bus, topic: kind)

stream S = T
    .to(Bus)
--
shows: kind n
T@0 n=1
  S@0 > Bus n=1
T@5000 n=2
  Tick@5000 > Log
  Tick@5000 > Bus:tick kind=tick
  S@5000 > Bus n=2
T@11000 n=3
  Tick@10000 > Log
  Tick@10000 > Bus:tick kind=tick
  S@11000 > Bus n=3

# at the end of the input: everything in time order, the window due first
# before the other at one time
stream Late = T
    .window(20s)
    .to(Bus)
    .aggregate(c: count())
    .to(Log)

stream Early = T
    .window(5s)
    .to(Bus)
    .aggregate(c: count())
    .to(Log)
--
T@0 n=1
T@3000 n=2
end
  Early@0 > Bus n=1
  Late@0 > Bus n=1
  Early@3000 > Bus n=2
  Late@3000 > Bus n=2
  Early@4999 > Log c=2
  Late@19999 > Log c=2

# in a stream that merges two types
stream S = merge(T, U)
    .to(Bus)
    .where(n > 1)
    .to(Log)
--
T@0 n=1
  S@0 > Bus n=1
U@1000 n=2
  S@1000 > Bus n=2
  S@1000 > Log n=2

# read by another stream: it reads what the stream's operators make
stream S = T
    .to(Bus)
    .where(n > 1)

stream R = S
    .emit(m: n)
    .to(Log)
--
T@0 n=1
  S@0 > Bus n=1
T@1000 n=2
  S@1000 > Bus n=2
  S@1000 n=2
  R@1000 > Log m=2
"#;

/// The topic of a `.to()`.
const TOPICS: &str = r#"
# a field, whatever it holds
stream S = T
    .to(Bus, topic: v)
--
T@0 v=eu
  S@0 > Bus:eu v=eu
T@1000 v=3
  S@1000 > Bus:3 v=3
T@2000 v=2.5
  S@2000 > Bus:2.5 v=2.5
T@3000 v=true
  S@3000 > Bus:true v=true
T@4000 v="4"
  S@4000 > Bus:4 v=4
T@5000 v=null
T@6000 v=[1,2]
T@7000 v={"a":1}
T@8000 w=1
without topic: 4

# a string and a field
stream S = T
    .to(Bus, topic: "events-" + region)
--
T@0 region=eu
  S@0 > Bus:events-eu region=eu
T@1000 region=3
T@2000 n=1
T@3000 region=null
without topic: 3

# two fields and a string
stream S = T
    .to(Bus, topic: region + "." + kind)
--
T@0 region=eu kind=sale
  S@0 > Bus:eu.sale kind=sale region=eu
T@1000 region=eu
T@2000 kind=sale
without topic: 2

# two fields: a concatenation joins strings
stream S = T
    .to(Bus, topic: a + b)
--
T@0 a=1 b=2
T@1000 a=x b=y
  S@1000 > Bus:xy a=x b=y
without topic: 1

# a value of a nested object, and the fields of the event by its type and
# by the alias of the source
stream S = T as t
    .to(Bus, topic: meta.site)
    .to(Bus, topic: "at." + t.meta.site)
    .to(Bus, topic: T.region + "." + t.region)
    .to(Bus, topic: t.timestamp)
--
shows: n
T@0 n=1 region=eu meta={"site":"par"}
  S@0 > Bus:par n=1
  S@0 > Bus:at.par n=1
  S@0 > Bus:eu.eu n=1
  S@0 > Bus:1796115600000 n=1
T@1000 n=2 region=us meta={"site":7}
  S@1000 > Bus:7 n=2
  S@1000 > Bus:us.us n=2
  S@1000 > Bus:1796115601000 n=2
T@2000 n=3 meta=par
  S@2000 > Bus:1796115602000 n=3
without topic: 4

# the fields of a branch of a merge, by its name
stream S = merge(T, U)
    .to(Bus, topic: "t." + T.region)
    .to(Log, topic: U.region)
    .emit(n: n)
    .to(Bus, topic: "of." + event_type)
--
shows: n
T@0 n=1 region=eu
  S@0 > Bus:t.eu n=1
  S@0 > Bus:of.S n=1
U@1000 n=2 region=us
  S@1000 > Log:us n=2
  S@1000 > Bus:of.S n=2
without topic: 2

# the fields of each step, the last event of one that takes several, in a
# topic at the end and in one before other operators; `a` is the step there
const a = {host: "h0"}

stream S = A as a
    -> all B as b
    -> C as c
    .within(10s)
    .to(Bus, topic: "from." + a.host)
    .where(count(b) > 1)
    .to(Log, topic: b.host + "." + c.event_type)
    .to(Bus, topic: b.meta.site)
--
shows: c_n
A@0 host=h1
B@1000 host=h2 meta={"site":"par"}
C@2000 n=1
  S@2000 > Bus:from.h1 c_n=1
B@3000 host=h3 meta={"site":"lon"}
C@4000 n=2

# a match read by its stream's name, with the alias of the source and without
stream M = A as a
    -> B as b
    .within(10s)

stream S = M as m
    .to(Bus, topic: "from." + m.a.host)
    .to(Log, topic: b.host)
--
shows: b_n
A@0 host=h1
B@1000 host=h2 n=1
  S@1000 > Bus:from.h1 b_n=1
  S@1000 > Log:h2 b_n=1

# the same names, after a constant and beside an entry of one
const FROM = "from."
const BETWEEN = {hosts: ".to."}

stream M = A as a
    -> B as b
    .within(10s)

stream S = M as m
    .to(Bus, topic: FROM + m.a.host + BETWEEN.hosts + m.b.host)
--
shows: b_n
A@0 host=h1
B@1000 host=h2 n=1
  S@1000 > Bus:from.h1.to.h2 b_n=1

# the entries of a constant
const SITES = {"eu": "par", "us": "nyc", "shard": 3}

stream S = T
    .to(Bus, topic: SITES.eu)
    .to(Bus, topic: "at." + SITES.us + "." + meta.site)
    .to(Bus, topic: SITES.shard)
--
shows: n
T@0 n=1 meta={"site":"a1"}
  S@0 > Bus:par n=1
  S@0 > Bus:at.nyc.a1 n=1
  S@0 > Bus:3 n=1

# from the event as each `.to()` takes it
stream S = T
    .to(Bus, topic: region)
    .emit(region: "all")
    .to(Log, topic: region)
--
T@0 region=eu
  S@0 > Bus:eu region=eu
  S@0 > Log:all region=all

# without a value: the operators after the `.to()` and the streams that
# read this one get the event
stream S = T
    .to(Bus, topic: region)
    .where(n > 1)
    .to(Log)

stream R = S
    .emit(m: n)
--
T@0 n=1
T@1000 n=2
  S@1000 > Log n=2
  R@1000 m=2
without topic: 2

# without a value at the last `.to()`: the streams that read this one get
# the event
stream S = T
    .where(n > 0)
    .to(Bus, topic: region)

stream R = S
    .emit(m: n)
--
T@0 n=1
  R@0 m=1
T@1000 n=2 region=eu
  S@1000 > Bus:eu n=2 region=eu
  R@1000 m=2
without topic: 1

# without a value at one `.to()` of two
stream S = T
    .to(Bus, topic: region)
    .to(Log)
--
T@0 n=1
  S@0 > Log n=1
without topic: 1

# top-level constants, which a field of the same name does not change
const TOPIC = "alerts.high"
let PREFIX = "alerts."
const SHARD = 3

stream S = T
    .to(Bus, topic: TOPIC)
    .to(Bus, topic: PREFIX + region)
    .to(Bus, topic: PREFIX + "low")
    .to(Bus, topic: SHARD)
--
shows: n
T@0 n=1 region=eu TOPIC=mine PREFIX=my
  S@0 > Bus:alerts.high n=1
  S@0 > Bus:alerts.eu n=1
  S@0 > Bus:alerts.low n=1
  S@0 > Bus:3 n=1

# a number and a boolean written as the topic
stream S = T
    .to(Bus, topic: 3)
    .to(Bus, topic: 2.5)
    .to(Bus, topic: true)
--
T@0 n=1
  S@0 > Bus:3 n=1
  S@0 > Bus:2.5 n=1
  S@0 > Bus:true n=1

# strings joined
stream S = T
    .to(Bus, topic: "p." + "q")
--
T@0 n=1
  S@0 > Bus:p.q n=1

# declared by the connector alone
stream S = T
    .emit(n: n)
    .to(Alerts)
--
T@0 n=1
  S@0 > Alerts:alerts n=1

# declared by the connector, and named by the `.to()`
stream S = T
    .emit(n: n)
    .to(Alerts, topic: "own")
--
T@0 n=1
  S@0 > Alerts:own n=1

# named by the `.to()` alone
stream S = T
    .emit(n: n)
    .to(Bus, topic: "own")
--
T@0 n=1
  S@0 > Bus:own n=1

# computed over a declared one
stream S = T
    .to(Alerts, topic: region)
--
T@0 region=eu
  S@0 > Alerts:eu region=eu

# computed without a value over a declared one
stream S = T
    .to(Alerts, topic: region)
--
T@0 n=1
without topic: 1

# two on two connectors, one of which declares one
stream S = T
    .emit(n: n)
    .to(Alerts)
    .to(Bus)
    .to(Bus, topic: "own")
    .to(Alerts, topic: "own")
--
T@0 n=1
  S@0 > Alerts:alerts n=1
  S@0 > Bus n=1
  S@0 > Bus:own n=1
  S@0 > Alerts:own n=1

# the key of a pattern: one for each
stream S = A as a
    -> B as b
    .within(10s)
    .partition_by(k)
    .to(Bus, topic: "a." + k)
    .emit(n: b.n)
    .to(Log)
--
shows: k n
A@0 k=x
A@500 k=y
B@1000 k=y n=1
  S@1000 > Bus:a.y k=y
  S@1000 > Log n=1
B@2000 k=x n=2
  S@2000 > Bus:a.x k=x
  S@2000 > Log n=2

# the key of a pattern, below a window on its matches and below the
# `.aggregate()` of the window
stream S = A as a
    -> B as b
    .within(10s)
    .partition_by(k)
    .window(5s)
    .to(Bus, topic: "in." + k)
    .aggregate(n: count())
    .to(Log, topic: "a." + k)
--
shows: b_n k n
A@0 k=x
A@500 k=y
B@1000 k=y n=1
B@2000 k=x n=2
end
  S@1000 > Bus:in.y b_n=1 k=y
  S@2000 > Bus:in.x b_n=2 k=x
  S@5999 > Log:a.y k=y n=1
  S@6999 > Log:a.x k=x n=1

# the key of a named pattern, below a session of its matches
pattern P =
    A as a
    -> B as b
    within 10s partition by k

stream S = P
    .window(session: 3s)
    .to(Bus, topic: "in." + k)
    .aggregate(n: count())
    .to(Log, topic: "a." + k)
--
shows: b_n k n
A@0 k=x
A@500 k=y
B@1000 k=y n=1
B@2000 k=x n=2
A@2500 k=x
B@3000 k=x n=3
end
  S@1000 > Bus:in.y b_n=1 k=y
  S@2000 > Bus:in.x b_n=2 k=x
  S@3000 > Bus:in.x b_n=3 k=x
  S@4000 > Log:a.y k=y n=1
  S@6000 > Log:a.x k=x n=2

# the type of the event, as each `.to()` takes it
stream S = merge(T, U)
    .to(Bus, topic: "in." + event_type)
    .where(n > 1)
    .to(Log, topic: event_type)
    .emit(n: n)
    .to(Alerts, topic: event_type)
--
T@0 n=1
  S@0 > Bus:in.T n=1
U@1000 n=2
  S@1000 > Bus:in.U n=2
  S@1000 > Log:U n=2
  S@1000 > Alerts:S n=2

# the type of the event, at the end of a stream that others read
stream S = merge(T, U)
    .where(n > 1)
    .to(Bus, topic: "in." + event_type)
    .print()

stream R = S
    .emit(m: n, of: event_type)
--
T@0 n=1
U@1000 n=2
  S@1000 > Bus:in.U n=2
  R@1000 m=2 of=S

# the type of a result, and the field of that name that one holds
stream S = T
    .window(2)
    .aggregate(n: count())
    .to(Bus, topic: event_type)

stream R = T
    .select(event_type: "own", n)
    .to(Log, topic: event_type)
--
T@0 n=1
  R@0 > Log:own n=1
T@1000 n=2
  S@1000 > Bus:S n=2
  R@1000 > Log:own n=2
"#;

/// The `.to()`s of a join, among its operators.
const JOINS: &str = r#"
# before the `.where()`, after it and at the end: the match as the next
# operator reads it, each topic by a field of one source
stream S = join(T, U)
    .on(T.k == U.k)
    .window(10s)
    .to(Bus, topic: "all." + region)
    .where(U.v > T.v)
    .to(Bus, topic: "up." + rate)
    .emit(k: T.k, was: T.v, now: U.v, took: U.timestamp - T.timestamp)
    .to(Log)
--
T@0 k=a v=1 region=eu
U@1000 k=a v=1 rate=low
  S@1000 > Bus:all.eu T.k=a T.region=eu T.v=1 U.k=a U.rate=low U.v=1 k=a rate=low region=eu v=1
U@2500 k=a v=3 rate=high
  S@2500 > Bus:all.eu T.k=a T.region=eu T.v=1 U.k=a U.rate=high U.v=3 k=a rate=high region=eu v=1
  S@2500 > Bus:up.high T.k=a T.region=eu T.v=1 U.k=a U.rate=high U.v=3 k=a rate=high region=eu v=1
  S@2500 > Log k=a now=3 took=2500 was=1

# in the middle of a join without an `.emit()`, that a stream below reads by
# the names and the times of its sources
stream S = join(T, U)
    .on(T.k == U.k)
    .window(10s)
    .to(Bus)
    .where(U.v > 1)

stream R = S
    .emit(now: U.v, took: U.timestamp - T.timestamp)
--
T@0 k=a v=1
U@1000 k=a v=1
  S@1000 > Bus T.k=a T.v=1 U.k=a U.v=1 k=a v=1
U@2000 k=a v=2
  S@2000 > Bus T.k=a T.v=1 U.k=a U.v=2 k=a v=1
  S@2000 T.k=a T.v=1 U.k=a U.v=2 k=a v=1
  R@2000 now=2 took=2000

# by a field that both sources carry, which is the first one's, and by the
# other's, named in a `.select()`
stream S = join(T, U)
    .on(T.k == U.k)
    .window(10s)
    .to(Bus, topic: "of." + region)
    .select(there: U.region)
    .to(Bus, topic: "of." + there)
--
T@0 k=a region=eu
U@1000 k=a region=us
  S@1000 > Bus:of.eu T.k=a T.region=eu U.k=a U.region=us k=a region=eu
  S@1000 > Bus:of.us there=us

# by the fields of each source, its type and its time
stream S = join(T, U)
    .on(T.k == U.k)
    .window(10s)
    .to(Bus, topic: "of." + U.region)
    .to(Bus, topic: T.region + "." + U.region)
    .to(Bus, topic: U.event_type)
    .to(Log, topic: T.timestamp)
--
shows: k
T@0 k=a region=eu
U@1000 k=a region=us
  S@1000 > Bus:of.us k=a
  S@1000 > Bus:eu.us k=a
  S@1000 > Bus:U k=a
  S@1000 > Log:1796115600000 k=a

# in an outer join, by a field of the side that has no event: for an event
# that comes out alone, that topic has no value, and what follows gets it
stream S = left_join(T, U)
    .on(T.k == U.k)
    .window(10s)
    .to(Bus, topic: "rate." + rate)
    .where(U.k is null)
    .to(Log)
--
T@0 k=a
T@500 k=b
U@1000 k=b rate=low
  S@1000 > Bus:rate.low T.k=b U.k=b U.rate=low k=b rate=low
U@10001 k=c rate=high
  S@10000 > Log T.k=a U.k=null k=a
without topic: 1
"#;

// --- The tables, read and run -------------------------------------------

/// An event fed, and what the host gets for it.
type Step = (Event, Vec<String>);

struct Row {
    of: String,
    vpl: String,
    steps: Vec<Step>,
    end: Vec<String>,
    shows: Vec<String>,
    without_topic: u64,
}

/// The time the rows count from.
fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, 9, 0, 0).unwrap()
}

/// `T@1000 n=2 region=eu`.
fn event(line: &str) -> Event {
    let mut words = line.split(' ');
    let (ty, ms) = words.next().unwrap().split_once('@').unwrap();
    let at = start() + chrono::Duration::milliseconds(ms.parse().unwrap());
    let mut json = format!(r#"{{"timestamp": "{}""#, at.to_rfc3339());
    for word in words {
        let (name, value) = word.split_once('=').unwrap();
        let value: serde_json::Value =
            serde_json::from_str(value).unwrap_or_else(|_| value.to_string().into());
        write!(json, r#", "{name}": {value}"#).unwrap();
    }
    json.push('}');
    varpulis_engine::event_from_json(ty, json.as_bytes()).unwrap()
}

fn rows(table: &str) -> Vec<Row> {
    let mut rows = Vec::new();
    let table = table.trim().strip_prefix("# ").unwrap();
    for text in table.split("\n\n# ") {
        let (head, runs) = text.split_once("\n--\n").expect("a row has a `--`");
        let (mut of, mut vpl) = (String::new(), String::new());
        for (i, line) in head.lines().enumerate() {
            match line.strip_prefix("# ") {
                // What the row is about may run over several lines.
                Some(more) => write!(of, " {more}").unwrap(),
                None if i == 0 => of.push_str(line),
                None => writeln!(vpl, "{line}").unwrap(),
            }
        }
        let mut row = Row {
            of,
            vpl,
            steps: Vec::new(),
            end: Vec::new(),
            shows: Vec::new(),
            without_topic: 0,
        };
        let mut ended = false;
        for line in runs.lines().filter(|line| !line.is_empty()) {
            if let Some(gives) = line.strip_prefix("  ") {
                let to = if ended {
                    &mut row.end
                } else {
                    &mut row.steps.last_mut().unwrap().1
                };
                to.push(gives.to_string());
            } else if line == "end" {
                ended = true;
            } else if let Some(n) = line.strip_prefix("without topic: ") {
                row.without_topic = n.parse().unwrap();
            } else if let Some(names) = line.strip_prefix("shows: ") {
                row.shows = names.split(' ').map(str::to_string).collect();
            } else {
                row.steps.push((event(line), Vec::new()));
            }
        }
        assert!(!row.steps.is_empty(), "{}", row.of);
        rows.push(row);
    }
    rows
}

/// `emit` as a row writes it.
fn shown(emit: &Emit, shows: &[String]) -> String {
    let mut line = emit.stream.clone();
    if *emit.event.event_type != *emit.stream {
        write!(line, "({})", emit.event.event_type).unwrap();
    }
    let ms = (emit.event.timestamp - start()).num_milliseconds();
    write!(line, "@{ms}").unwrap();
    if let Some(sink) = &emit.sink {
        assert_eq!(sink.stream, emit.stream);
        write!(line, " > {}", sink.connector_name).unwrap();
        if let Some(topic) = &sink.topic {
            write!(line, ":{topic}").unwrap();
        }
    }
    let payload = emit.to_json();
    let mut fields: Vec<_> = payload.as_object().unwrap().iter().collect();
    fields.sort_by_key(|(name, _)| *name);
    for (name, value) in fields {
        let own = name.starts_with('_') || name == "event_type" || name == "timestamp";
        if own || !(shows.is_empty() || shows.contains(name)) {
            continue;
        }
        match value.as_str() {
            Some(text) => write!(line, " {name}={text}"),
            None => write!(line, " {name}={value}"),
        }
        .unwrap();
    }
    line
}

fn compile(vpl: &str) -> Program {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{e}\n{vpl}"))
}

/// How a row is run: the events of a batch, and whether a new program,
/// restored from the last one's snapshot, takes each.
#[derive(Debug, Clone, Copy)]
struct Path {
    batch: usize,
    restored: bool,
}

const PATHS: [Path; 5] = [
    Path {
        batch: 0,
        restored: false,
    },
    Path {
        batch: 0,
        restored: true,
    },
    Path {
        batch: usize::MAX,
        restored: false,
    },
    Path {
        batch: 2,
        restored: false,
    },
    Path {
        batch: 2,
        restored: true,
    },
];

/// What `vpl` gives for each batch of `events` on `path`, then at the end
/// of the input, and what it lost.
fn run(vpl: &str, events: &[Event], path: Path) -> (Vec<Vec<Emit>>, LossCounters) {
    let mut program = compile(vpl);
    let mut lost = LossCounters::default();
    let mut given = Vec::new();
    for batch in events.chunks(path.batch.clamp(1, events.len())) {
        if path.restored {
            let mut next = compile(vpl);
            next.restore(&program.snapshot().unwrap()).unwrap();
            lost = lost.zip_with(program.losses(), |a, b| a + b);
            program = next;
        }
        given.push(match batch {
            [one] if path.batch == 0 => program.feed(one.clone()).unwrap(),
            _ => program.feed_batch(batch.to_vec()).unwrap(),
        });
    }
    given.push(program.end_of_input().unwrap());
    (given, lost.zip_with(program.losses(), |a, b| a + b))
}

/// Run each row of `table` on every path. The differences of all of them
/// come out at once.
fn holds(table: &str) {
    let rows = rows(table);
    assert_eq!(rows.len(), table.matches("\n--\n").count(), "rows read");
    let mut wrong = String::new();
    for row in &rows {
        let vpl = format!("{HEAD}{}", row.vpl);
        let events: Vec<Event> = row.steps.iter().map(|(event, _)| event.clone()).collect();
        for path in PATHS {
            let mut wanted: Vec<Vec<&str>> = row
                .steps
                .chunks(path.batch.clamp(1, events.len()))
                .map(|batch| {
                    batch
                        .iter()
                        .flat_map(|(_, w)| w)
                        .map(String::as_str)
                        .collect()
                })
                .collect();
            wanted.push(row.end.iter().map(String::as_str).collect());
            let (given, lost) = run(&vpl, &events, path);
            let given: Vec<Vec<String>> = given
                .iter()
                .map(|call| call.iter().map(|emit| shown(emit, &row.shows)).collect())
                .collect();
            let mut losses = LossCounters::default();
            losses.outputs_without_topic = row.without_topic;
            if given != wanted || lost != losses {
                writeln!(
                    wrong,
                    "# {}\n{}{path:?}\nwanted {wanted:#?}\n{losses:?}\ngiven {given:#?}\n{lost:?}\n",
                    row.of, row.vpl
                )
                .unwrap();
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
}

/// Each `.to()` of a stream gives the host the events that reach it, as they
/// are there, and the stream's results go out once: by its last `.to()` when
/// nothing after it changes them, by none otherwise.
#[test]
fn each_to_gives_what_reaches_it() {
    holds(PLACES);
}

/// The topic of an `Emit` is the one its `.to()` names, or computes for that
/// event, else the one its connector declares. An event whose topic has no
/// value is not given by that `.to()`, and counts in `outputs_without_topic`
/// alone.
#[test]
fn a_topic_is_that_of_the_event() {
    holds(TOPICS);
}

/// A `.to()` among the operators of a join takes its match as the operator
/// after it reads it, by the names of its sources. Its topic reads the match
/// so too: `U.region`, and under a bare name the field of the first source
/// that carries it.
#[test]
fn a_to_of_a_join_takes_its_matches() {
    holds(JOINS);
}

/// What the streams of [`ABOVE`] declare.
const TYPES: &str = r"event Order:
    id: int
    region: str
    meta: {str: str}

event Failed:
    reason: str
    tries: int

";

/// What it declares beside its types.
const VALUES: &str = r#"const ZONE = "eu"
const SITES = {"eu": "par", "us": "nyc"}
var live = "a"

"#;

/// What can stand above a `.to()`: the source of its stream and its
/// operators, and what the program is fed.
const ABOVE: &[(&str, &[&str])] = &[
    // An event of a declared type, after a filter.
    (
        "stream S = Order\n    .where(id > 0)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"} nope=x meta.site.deep=flat"#,
            r#"Order@1000 id=2 region=us meta={"site":"nyc"}"#,
            r#"Order@2000 id=3 Order={"region":"of-an-object"}"#,
        ],
    ),
    // The same, read by an alias.
    (
        "stream S = Order as o\n    .where(o.id > 0)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"} o=1 a=x"#,
            r#"Order@1000 id=2 meta={"other":"nyc"}"#,
        ],
    ),
    // One of a type that nothing declares, in a program that declares none.
    (
        "stream S = Thing\n    .where(id > 0)",
        &[
            r#"Thing@0 id=1 region=eu meta={"site":"par"} live={"x":"y"} o={"region":"o"}"#,
            r#"Thing@1000 id=2 n=2 zone=z f={"reason":"f"} Order={"region":"m"} x={"y":true}"#,
        ],
    ),
    (
        "stream S = merge(Order, Failed)\n    .where(id > 0 or tries > 0)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3",
        ],
    ),
    (
        "stream S = Order as a\n    -> all Failed as f\n    -> Order as c\n    .within(1h)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3",
            "Failed@2000 reason=late tries=4",
            r#"Order@3000 id=2 region=us meta={"site":"nyc"}"#,
        ],
    ),
    // The match of another stream, by its name.
    (
        "stream M = Order as a\n    -> Failed as f\n    .within(1h)\n\n\
         stream S = M as o\n    .where(o.a.id > 0)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3",
        ],
    ),
    (
        "stream S = join(Order, Failed)\n    .on(Order.id == Failed.tries)\n    .window(1m)",
        &[
            r#"Order@0 id=3 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3 region=us",
        ],
    ),
    // The matches of two joins: a name is read on the first that gives it a
    // value.
    (
        "event Paid:\n    id: int\n    zone: str\n\n\
         stream I = join(Order, Failed)\n    .on(Order.id == Failed.tries)\n    .window(1s)\n\n\
         stream K = join(Order, Paid)\n    .on(Order.id == Paid.id)\n    .window(1m)\n\n\
         stream S = join(I, K)\n    .on(I.id == K.id)\n    .window(1m)",
        &[
            r#"Order@0 id=3 meta={"site":"par"}"#,
            "Failed@500 reason=denied tries=3",
            "Order@1800 id=3 region=eu",
            "Paid@2000 id=3 zone=z",
        ],
    ),
    // The matches of a join, read by the stream below it, and by a step.
    (
        "stream J = join(Order, Failed)\n    .on(Order.id == Failed.tries)\n    .window(1m)\n\n\
         stream S = J as m\n    .where(m.id > 0)",
        &[
            r#"Order@0 id=3 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3",
        ],
    ),
    (
        "stream J = join(Order, Failed)\n    .on(Order.id == Failed.tries)\n    .window(1m)\n\n\
         stream S = J as m\n    -> Order as a\n    .within(1h)",
        &[
            r#"Order@0 id=3 region=eu meta={"site":"par"}"#,
            "Failed@1000 reason=denied tries=3",
            "Order@2000 id=4 region=us",
        ],
    ),
    (
        "stream S = Order\n    .window(2)\n    .aggregate(n: count(), region: last(region))",
        &["Order@0 id=1 region=eu", "Order@1000 id=2 region=us"],
    ),
    (
        "stream S = Order as o\n    .select(id, zone: region)",
        &["Order@0 id=1 region=eu", "Order@1000 id=2"],
    ),
    (
        "stream S = Order\n    .process(again(id))",
        &["Order@0 id=1 region=eu"],
    ),
    // Constants of the names that the event has: a stream reads none that a
    // call gives.
    (
        "const o = upper(\"x\")\nconst Order = upper(\"y\")\nlet region = upper(\"z\")\n\
         let meta = upper(\"w\")\n\n\
         stream S = Order as o\n    .where(o.id > 0)",
        &[
            r#"Order@0 id=1 region=eu meta={"site":"par"}"#,
            "Order@1000 id=2",
        ],
    ),
];

/// The forms of a name.
const NAMES: &[&str] = &[
    "region",
    "id",
    "nope",
    "timestamp",
    "event_type",
    "meta",
    "meta.site",
    "meta?.site",
    "meta.site.deep",
    "zone",
    "n",
    "match_count",
    "live",
    "live.x",
    "x.y",
    "x.y.z",
    "ZONE",
    "SITES.us",
    "`cs-uri`",
    "None",
    "true",
    "Order",
    "Order.region",
    "Order.id",
    "Order.timestamp",
    "Order.event_type",
    "Order.nope",
    "Order.meta.site",
    "Failed.reason",
    "Failed.region",
    "Failed.timestamp",
    "S.id",
    "I.region",
    "K.region",
    "K.Order.region",
    "Paymnt.region",
    "m",
    "m.region",
    "m.Order.region",
    "m.`Order.region`",
    "`Order.region`",
    "m_region",
    "M.a.region",
    "o",
    "o.region",
    "o.nope",
    "o.timestamp",
    "o.event_type",
    "o.meta.site",
    "o.a.region",
    "o.f.LEN",
    "a",
    "a.region",
    "a.id",
    "a.nope",
    "a.timestamp",
    "a.event_type",
    "a.meta.site",
    "a_region",
    "f",
    "f.reason",
    "f.LEN",
    "f_reason",
];

/// Whether `vpl` loads, and what `check` says of it, `op` being written as
/// any operator.
fn said(vpl: &str, op: &str) -> (bool, String) {
    let (loads, said) = match Program::check_with_warnings(vpl) {
        Ok(warnings) => (true, warnings.join("\n")),
        Err(refused) => (false, refused.to_string()),
    };
    (loads, said.replace(op, "the operator"))
}

/// A name in a topic reads what it reads in an `.emit()` written there: the
/// same value or none, and `check` says of it the same thing. Joined to a
/// string by `+`, one that can be no string is refused in the topic, where
/// the `.emit()` has no value.
#[test]
fn a_topic_reads_a_name_as_an_emit_does() {
    let (mut values, mut missing, mut refused) = (0, 0, 0);
    let mut wrong = String::new();
    for (above, fed) in ABOVE {
        let types = if above.contains("Thing") { "" } else { TYPES };
        let head = format!("{HEAD}{types}{VALUES}");
        let before = values;
        let fed: Vec<Event> = fed.iter().map(|line| event(line)).collect();
        for (name, join) in NAMES
            .iter()
            .flat_map(|name| [(name, ""), (name, "\"t-\" + ")])
        {
            let emit = format!("{head}{above}\n    .emit(x: {join}{name}, one: 1)\n");
            let to = format!("{above}\n    .to(Bus, topic: {join}{name})\n");
            let topic = format!("{head}{to}");
            let [of_the_emit, of_the_topic] = [said(&emit, ".emit()"), said(&topic, ".to()")];
            let wanted: Vec<Option<String>> = if of_the_emit.0 {
                let (given, _) = run(&emit, &fed, PATHS[0]);
                let given = given.concat();
                let of_s = given.iter().filter(|given| given.stream == "S");
                of_s.map(|given| Some(given.event.get("x")?.key_text()?.into_owned()))
                    .collect()
            } else {
                vec![]
            };
            let with_one: Vec<_> = wanted.iter().filter(|text| text.is_some()).collect();
            let no_string = with_one.is_empty()
                && !of_the_emit.1.contains("error[E055]")
                && of_the_topic.1.contains("`+` joins strings, and");
            // An event whole is a value to give, and no topic.
            let is_whole = with_one.is_empty() && of_the_topic.1.contains("it stands for an event");
            if of_the_emit != of_the_topic && !no_string && !is_whole {
                writeln!(
                    wrong,
                    "{to}said {of_the_topic:?}\nof the emit {of_the_emit:?}, {wanted:?}\n"
                )
                .unwrap();
                continue;
            }
            if !of_the_topic.0 {
                refused += 1;
                continue;
            }
            let (given, lost) = run(&topic, &fed, PATHS[0]);
            let topics: Vec<Option<String>> = given
                .concat()
                .into_iter()
                .filter_map(|given| Some(given.sink?.topic))
                .collect();
            let without = wanted.len() - with_one.len();
            if topics.iter().collect::<Vec<_>>() != with_one
                || lost.outputs_without_topic != without as u64
            {
                writeln!(
                    wrong,
                    "{to}gives {topics:?}, {lost:?}\nthe emit {wanted:?}\n"
                )
                .unwrap();
            }
            values += with_one.len();
            missing += without;
        }
        assert!(values > before, "no name has a value\n{above}");
    }
    assert!(wrong.is_empty(), "{wrong}");
    assert_eq!((values, missing, refused), (488, 1451, 578));
}

/// After an `.emit()`, the topic of a `.to()` reads the event that it made,
/// and `check` says of a name what it says of it in a `.print()` there.
#[test]
fn a_topic_after_an_emit_reads_the_event_it_made() {
    let above = "stream S = Order as o\n    .emit(id: id, zone: region, meta: meta)";
    let fed = [
        r#"Order@0 id=1 region=eu meta={"site":"par"}"#,
        "Order@1000 id=2",
    ]
    .map(event);
    for (name, topics) in [
        ("id", Some([Some("1"), Some("2")])),
        ("o.id", Some([Some("1"), Some("2")])),
        ("S.id", Some([Some("1"), Some("2")])),
        ("zone", Some([Some("eu"), None])),
        ("\"t-\" + S.zone", Some([Some("t-eu"), None])),
        ("meta.site", Some([Some("par"), None])),
        ("S.meta.site", Some([Some("par"), None])),
        ("\"t-\" + meta.other", Some([None, None])),
        ("event_type", Some([Some("S"), Some("S")])),
        (
            "timestamp",
            Some([Some("1796115600000"), Some("1796115601000")]),
        ),
        ("region", None),
        ("o.region", None),
        ("o.nope", None),
        ("Order.id", None),
        ("S.region", None),
        ("S", None),
        ("o", None),
    ] {
        let above = format!("{HEAD}{TYPES}{VALUES}{above}");
        let to = format!("{above}\n    .to(Bus, topic: {name})\n");
        let print = format!("{above}\n    .print({name})\n");
        let of_the_topic = said(&to, ".to()");
        assert_eq!(of_the_topic, said(&print, ".print()"), "{name}");
        assert_eq!(of_the_topic.0, topics.is_some(), "{name}: {of_the_topic:?}");
        let Some(topics) = topics else {
            continue;
        };
        for path in PATHS {
            let (given, lost) = run(&to, &fed, path);
            let sent = given.concat().into_iter().filter_map(|given| given.sink);
            let sent: Vec<String> = sent.filter_map(|sink| sink.topic).collect();
            let wanted: Vec<&str> = topics.into_iter().flatten().collect();
            assert_eq!(sent, wanted, "{name}, {path:?}");
            let without = topics.len() - wanted.len();
            assert_eq!(lost.outputs_without_topic, without as u64, "{name}");
        }
    }
}

/// What time alone gives, by a timer the host fires or in a window an idle
/// grace closes, goes by the `.to()`s of its stream as what an event gives.
#[test]
fn what_time_gives_goes_by_the_tos_of_its_stream() {
    let vpl = format!(
        "{HEAD}stream Tick = timer(5s)\n    .to(Log)\n    .emit(kind: \"tick\")\n    \
         .to(Bus, topic: kind)\n\n\
         stream S = T\n    .window(5s)\n    .to(Bus, topic: region)\n    \
         .aggregate(c: count())\n    .to(Log)\n    .where(c > 1)\n"
    );
    let options = CompileOptions::new().timer_clock(TimerClock::Host);
    let mut program = Program::compile_with(&vpl, &options).unwrap();
    let shows = ["kind", "c", "n"].map(String::from);
    let show = |given: Vec<Emit>| -> Vec<String> {
        given.iter().map(|emit| shown(emit, &shows)).collect()
    };
    assert!(program.fire_due(start()).unwrap().is_empty());
    let due = start() + chrono::Duration::seconds(5);
    assert_eq!(
        show(program.fire_due(due).unwrap()),
        ["Tick@5000 > Log", "Tick@5000 > Bus:tick kind=tick"]
    );
    program.set_idle_grace(Some(std::time::Duration::from_secs(1)));
    for fed in ["T@6000 n=1 region=eu", "T@7000 n=2 region=us"] {
        assert!(program.feed(event(fed)).unwrap().is_empty());
    }
    let quiet = std::time::Instant::now() + std::time::Duration::from_mins(1);
    assert_eq!(
        show(program.tick_at(quiet).unwrap()),
        [
            "S@6000 > Bus:eu n=1",
            "S@7000 > Bus:us n=2",
            "S@10999 > Log c=2",
            "S@10999 c=2",
        ]
    );
}

// --- Every place of a chain ----------------------------------------------

/// Chains of operators, each a stream's source, with what it declares, then
/// its operators.
const CHAINS: &[&[&str]] = &[
    &[
        "stream S = T",
        ".where(n > 1)",
        ".select(n: n, region: region)",
        ".emit(n: n)",
    ],
    &[
        "stream S = T\n    .partition_by(region)",
        ".window(3)",
        ".aggregate(total: sum(n))",
        ".having(total > 6)",
        ".emit(region: region, total: total)",
    ],
    &[
        "event T:\n    n: int\n    region: str\n\nevent Fives:\n    c: int\n    last_n: int\n\nstream S = T",
        ".where(n > 1)",
        ".window(5s)",
        ".where(n > 2)",
        ".aggregate(c: count(), last_n: last(n))",
        ".emit as Fives(c: c, last_n: last_n)",
    ],
    &[
        "stream S = T\n    .partition_by(region)",
        ".window(10s, sliding: 5s)",
        ".aggregate(c: count())",
        ".where(c > 1)",
        ".select(c: c + 1)",
    ],
    &[
        "stream S = T",
        ".window(session: 3s)",
        ".aggregate(c: count())",
        ".emit(c: c)",
    ],
    &[
        "stream S = T",
        ".process(again(n))",
        ".where(n > 1)",
        ".window(2)",
        ".select(m: n)",
        ".emit(m: m)",
    ],
    &[
        "stream S = T as a\n    -> T where region == a.region as b\n    .within(20s)",
        ".where(b.n > 1)",
        ".select(region: a.region, n: b.n, took: b.timestamp - a.timestamp)",
        ".emit(region: region, n: n, took: took)",
    ],
    &[
        "stream S = T as a\n    -> all T where region == a.region as b\n    -> T where region != a.region and n > 5 as c\n    .within(20s)",
        ".where(count(b) > 1)",
        ".emit(first: a.n, all: collect(b.n), second: b[1].n, total: sum(b.n))",
    ],
    &[
        "stream S = T as a\n    -> all T where region == a.region as b\n    -> T where region != a.region and n > 5 as c\n    .within(20s)",
        ".where(sum(b.n) > 4)",
        ".where(b[1].n > 0)",
        ".emit(mean: avg(b.n), all: collect(b.n), last: c.n)",
    ],
    &[
        "stream Big = T\n    .where(n > 3)\n\nstream S = join(T, Big)\n    .on(T.region == Big.region)\n    .window(5s)",
        ".where(T.n > 5)",
        ".where(waited() > -5000)",
        ".select(region: T.region, n: Big.n, took: waited())",
        ".emit(region: region, n: n, took: took)",
    ],
    &[
        "pattern P =\n    T as a\n    -> NOT T where region == a.region\n    within 4s\n\nstream S = P",
        ".emit(region: a.region)",
    ],
    &[
        "stream S = T",
        ".window(3)",
        ".pattern(later: events => events[0].n > 1)",
        ".where(n > 4)",
        ".emit(n: n)",
    ],
    &[
        "stream S = timer(2s)",
        ".select(kind: \"tick\")",
        ".emit(kind: kind)",
    ],
];

/// The chain, with what `with` gives after each of its operators.
fn put(chain: &[&str], with: impl Fn(usize) -> String) -> String {
    let mut vpl = HEAD.to_string();
    for (i, op) in chain.iter().enumerate() {
        let new_line = if i > 0 { "\n    " } else { "" };
        write!(vpl, "{new_line}{op}{}", with(i)).unwrap();
    }
    // What reads `T` alone, for a chain that starts from a timer; and what a
    // join's operators call.
    vpl.push_str("\n\nstream Clock = T\n    .emit(n: n)\n");
    vpl.push_str("\nfn waited():\n    return Big.timestamp - T.timestamp\n");
    vpl
}

/// What `S` gives of `given`, in order, by its `.to(Bus)` to `topic`, or with
/// `None` by all but `Bus`: each event whole, the engine's own fields
/// included, without its connector.
fn of_s(given: &[Vec<Emit>], topic: Option<&str>) -> Vec<Vec<String>> {
    let by_bus = |emit: &Emit| {
        let sink = emit.sink.clone()?;
        (sink.connector_name == "Bus").then_some(sink.topic?)
    };
    let of = |call: &Vec<Emit>| {
        call.iter()
            .filter(|emit| emit.stream == "S" && by_bus(emit).as_deref() == topic)
            .map(|emit| {
                let payload = String::from_utf8(emit.to_payload()).unwrap();
                let event = &emit.event;
                format!("{} {} {payload}", event.event_type, event.timestamp)
            })
            .collect()
    };
    given.iter().map(of).collect()
}

/// A `.to()` at any place of a chain takes what the chain cut there gives by
/// a `.to()` at its end: the same events, with the same fields, at the same
/// calls, alone in the chain or with one at every other place. The rest of
/// the chain gives what it gives without them.
#[test]
fn a_to_takes_what_the_chain_cut_there_gives() {
    let fed: Vec<Event> = [
        "T@0 n=1 region=eu",
        "T@1000 n=2 region=eu",
        "T@1500 n=3 region=us",
        "T@2500 n=4 region=eu",
        "T@6000 n=5 region=us",
        "T@7000 n=6 region=eu",
        "T@7000 n=7 region=us",
        "T@12000 n=8 region=us",
        "T@19000 n=9 region=eu",
    ]
    .map(event)
    .into();
    let bus = |at: usize| format!("\n    .to(Bus, topic: \"p{at}\")");
    for chain in CHAINS {
        let last = chain.len() - 1;
        // The results of a chain without an `.emit()` or a `.process()` go
        // out by a `.to()`.
        let end = |i: usize| if i == last { "\n    .to(Log)" } else { "" };
        let only = |at: usize, i: usize| if i == at { bus(i) } else { String::new() };
        let whole = put(chain, |i| end(i).to_string());
        let every = put(chain, |i| bus(i) + end(i));
        for path in PATHS {
            let rest = of_s(&run(&whole, &fed, path).0, None);
            let all = run(&every, &fed, path).0;
            assert_eq!(of_s(&all, None), rest, "{path:?}\n{every}");
            for at in 0..=last {
                let topic = format!("p{at}");
                let cut = put(&chain[..=at], |i| only(at, i));
                let wanted = of_s(&run(&cut, &fed, path).0, Some(&topic));
                assert!(wanted.concat().len() > 1, "{path:?}\n{cut}");
                assert_eq!(of_s(&all, Some(&topic)), wanted, "{path:?}\n{every}");
                let one = put(chain, |i| only(at, i) + end(i));
                let given = run(&one, &fed, path).0;
                assert_eq!(of_s(&given, Some(&topic)), wanted, "{path:?}\n{one}");
                assert_eq!(of_s(&given, None), rest, "{path:?}\n{one}");
            }
        }
    }
}

/// A pattern whose closure takes several events, with `ops` after it, and
/// functions that read what it took.
fn closure(ops: &str) -> String {
    format!(
        "{HEAD}stream S = A as a\n    -> all B where k == a.k as b\n    -> C where k == a.k as c\n    \
         .within(20s){ops}\n\nfn taken():\n    return collect(b.n)\n\nfn summed():\n    \
         return sum(b.n)\n"
    )
}

/// What `.to(Bus)` gives of `fed`, each event whole, as the bytes a host
/// publishes, and what the others give. None holds the events of a match.
fn by_bus_and_others(vpl: &str, fed: &[Event]) -> (Vec<String>, Vec<Emit>) {
    let mut program = compile(vpl);
    let mut given = program.feed_batch(fed.to_vec()).unwrap();
    given.extend(program.end_of_input().unwrap());
    let held = given.iter().find(|emit| !emit.event.parts().is_empty());
    assert!(held.is_none(), "{held:?}\n{vpl}");
    let to_bus = |emit: &Emit| {
        let sink = emit.sink.as_ref();
        sink.is_some_and(|sink| sink.connector_name == "Bus")
    };
    let (bus, others) = given.into_iter().partition::<Vec<_>, _>(to_bus);
    let bus = bus.iter().map(|emit| {
        assert_eq!(&*emit.event.event_type, "S");
        String::from_utf8(emit.to_payload()).unwrap()
    });
    (bus.collect(), others)
}

/// What a `.to()` takes of a match does not depend on what stands after it,
/// nor on what the operators before it read: the fields of the match, and
/// nothing of the events a closure took beside those of the last one.
#[test]
fn what_stands_after_a_to_changes_nothing_it_takes() {
    let fed = [
        "A@0 k=x n=1",
        "B@1000 k=x n=2",
        "B@2000 k=x n=3",
        "C@3000 k=x n=4",
    ]
    .map(event);
    let (alone, _) = by_bus_and_others(&closure("\n    .to(Bus)"), &fed);
    assert_eq!(alone.len(), 2, "{alone:?}");
    for before in [
        "",
        "\n    .where(sum(b.n) > 0)",
        "\n    .where(summed() > 0)",
        "\n    .where(b[0].n > 0)",
    ] {
        for (after, others) in [
            // The match goes on to the `.emit()` alone, and is the `.to()`'s.
            (
                ".to(Bus)\n    .emit(l: collect(b.n), i: b[0].n, s: sum(b.n), d: distinct_count(b.n))",
                2,
            ),
            // Another `.to()` takes it too, so one of them takes a copy.
            (".to(Bus)\n    .to(Log)\n    .emit(l: collect(b.n), s: sum(b.n))", 4),
            (".to(Log)\n    .to(Bus)\n    .emit(l: collect(b.n), s: sum(b.n))", 4),
            (".to(Bus)\n    .where(sum(b.n) > 2)\n    .where(b[1].n > 1)", 1),
            // A window holds it.
            (".to(Bus)\n    .window(5)\n    .where(avg(b.n) > 2)", 0),
            (".to(Bus)\n    .select(l: collect(b), m: max(b.n))\n    .emit(m: m)", 2),
            (".to(Bus)\n    .process(again(b[0].n + distinct_count(b.n)))", 2),
            // A function they call reads it.
            (".to(Bus)\n    .emit(l: taken(), s: summed())", 2),
            (".to(Bus)\n    .to(Log)\n    .where(summed() > 2)", 3),
            // Nothing changes the results after it: they go by it.
            (".to(Bus)\n    .print(b[0], sum(b.n))", 0),
            (".where(count(b) > 0)\n    .to(Bus)\n    .print(b[0], sum(b.n))", 0),
        ] {
            let vpl = closure(&format!("{before}\n    {after}"));
            let (bus, rest) = by_bus_and_others(&vpl, &fed);
            assert_eq!(bus, alone, "{vpl}");
            assert_eq!(rest.len(), others, "{vpl}");
        }
    }
    // The operators after it read them all the same.
    let after = ".to(Bus)\n    .emit(l: collect(b.n), i: b[1].n, s: sum(b.n), \
                 d: distinct_count(b.n), t: taken())";
    let (_, others) = by_bus_and_others(&closure(&format!("\n    {after}")), &fed);
    let others: Vec<_> = others.iter().map(|emit| shown(emit, &[])).collect();
    assert_eq!(
        others,
        [
            "S@3000 d=1 l=[2] s=2.0 t=[2]",
            "S@3000 d=2 i=3 l=[2,3] s=5.0 t=[2,3]"
        ]
    );
}

// --- The bindings ----------------------------------------------------------

/// The parameters `extra` holds, in name order, as `name=text`.
fn texts(extra: &std::collections::HashMap<String, String>) -> Vec<String> {
    let mut texts: Vec<_> = extra
        .iter()
        .map(|(name, text)| format!("{name}={text}"))
        .collect();
    texts.sort();
    texts
}

/// Streams declared out of name order, whose `.to()`s name parameters of
/// every type.
const SINKS: &str = r#"
const QOS = 1

connector Hook = http(url: "https://hooks.example/")

stream Z = T
    .to(Hook, method: "PUT")
    .where(n > 1)
    .to(Bus, topic: "z", qos: QOS, retain: true, ratio: 0.5, keep: 90s, tags: ["a", "b"], mode: fast)

stream A = T
    .to(Alerts)
    .to(Bus, topic: region)
    .to(Alerts, topic: "p." + region)
    .to(Alerts, topic: "p." + "q")
"#;

/// `Program::sinks` lists every `.to()` in the order written, with its
/// topic, or that it is computed, and its other parameters as text.
#[test]
fn the_sinks_are_in_the_order_written_with_their_parameters() {
    let program = compile(&format!("{HEAD}{SINKS}"));
    let sinks: Vec<_> = program
        .sinks()
        .iter()
        .map(|s| {
            let topic = s.topic.as_deref();
            let to = (s.stream.as_str(), s.connector_name.as_str());
            (to, topic, s.dynamic_topic, texts(&s.extra_params))
        })
        .collect();
    let z = [
        "keep=90s",
        "mode=fast",
        "qos=1",
        "ratio=0.5",
        "retain=true",
        "tags=[\"a\", \"b\"]",
    ];
    let texts = |texts: &[&str]| texts.iter().map(ToString::to_string).collect::<Vec<_>>();
    assert_eq!(
        sinks,
        [
            (("Z", "Hook"), None, false, texts(&["method=PUT"])),
            (("Z", "Bus"), Some("z"), false, texts(&z)),
            (("A", "Alerts"), Some("alerts"), false, texts(&[])),
            (("A", "Bus"), None, true, texts(&[])),
            (("A", "Alerts"), None, true, texts(&[])),
            // Strings joined are the topic of every event.
            (("A", "Alerts"), Some("p.q"), false, texts(&[])),
        ]
    );
}

/// The binding of an `Emit` is the one `Program::sinks` lists for its
/// `.to()`, with the topic of the event when it is computed.
#[test]
fn an_emit_has_the_binding_of_its_to() {
    let mut program = compile(&format!("{HEAD}{SINKS}"));
    let mut wanted = program.sinks().to_vec();
    wanted[3].topic = Some("eu".to_string());
    wanted[4].topic = Some("p.eu".to_string());
    let given = program.feed(event("T@0 n=2 region=eu")).unwrap();
    let given: Vec<_> = given.into_iter().map(|emit| emit.sink.unwrap()).collect();
    assert_eq!(given, wanted);
}

/// A parameter the load warns about is given like the others: the host
/// decides what it does with it.
#[test]
fn a_parameter_the_load_warns_about_is_given() {
    let vpl = "connector Hook = http(url: \"https://hooks.example/\", color: \"red\")\n\n\
               stream S = T\n    .to(Hook, method: 3, colour: \"blue\")\n";
    let warnings = Program::check_with_warnings(vpl).unwrap().join("\n");
    for warning in ["W080", "'color'", "'colour'", "W081", "'method'"] {
        assert!(warnings.contains(warning), "{warning}: {warnings}");
    }
    let program = Program::compile(vpl).unwrap();
    let extra = &program.sinks()[0].extra_params;
    assert_eq!(texts(extra), ["colour=blue", "method=3"]);
    let hook = &program.connectors()[0];
    let color = ("color".to_string(), Value::from("red"));
    assert_eq!(hook.params[1], color);
}

/// A parameter that is an integer takes a float that equals one.
#[test]
fn an_integer_parameter_takes_a_constant_declared_float() {
    for (port, warned) in [("1883", false), ("1883.0", false), ("1883.5", true)] {
        let vpl = format!(
            "const PORT: float = {port}\nconnector Bus = mqtt(host: \"h\", port: PORT)\n\n\
             stream S = T\n    .to(Bus, topic: \"t\")\n"
        );
        let warnings = Program::check_with_warnings(&vpl).unwrap().join("\n");
        assert_eq!(warnings.contains("W081"), warned, "{port}: {warnings}");
    }
}

/// What `+` joins to a text is a text, and the sum of two numbers a number: the
/// host has it so, and the type of the parameter is held to it.
#[test]
fn a_parameter_is_what_its_sum_is() {
    for (param, value, warned) in [
        ("client_id: \"edge-\" + N", Value::from("edge-3"), false),
        ("client_id: N + 1", Value::Int(4), true),
        ("port: 1880 + N", Value::Int(1883), false),
        ("port: \"188\" + N", Value::from("1883"), true),
    ] {
        let vpl = format!(
            "const N = 3\nconnector Bus = mqtt(host: \"h\", {param})\n\nstream S = T\n    \
             .to(Bus, topic: \"t\")\n"
        );
        let warnings = Program::check_with_warnings(&vpl).unwrap().join("\n");
        assert_eq!(warnings.contains("W081"), warned, "{param}: {warnings}");
        let program = Program::compile(&vpl).unwrap();
        assert_eq!(program.connectors()[0].params[1].1, value, "{param}");
    }
}

/// A topic that no event could have is refused where it is written, in a
/// `connector`, a `.from()` and a `.to()`, and a constant that is computed at
/// its declaration: `check` says it, and `compile` with the same words.
#[test]
fn a_topic_no_event_could_have_is_refused_at_load() {
    const PER_TO: &str = "a topic is a string, a number or a boolean, a name read on the event \
                          (`topic: region`, `topic: Order.region`), or strings and names joined \
                          by `+` (`topic: \"events-\" + region`); compute another value in a \
                          `.select()` or an `.emit()` before the `.to()`, and write its name";
    const PER_PARAMETER: &str = "a parameter holds a string, a number, a boolean, a duration, or \
                                 a list or a map of them, written there, or worked out from them, \
                                 from a constant (`URL`) or from its entry (`URLS.eu`)";
    const PER_CONNECTOR: &str =
        "a topic is a string, a number or a boolean, or strings joined by `+`";
    for (vpl, place, why, hint) in [
        (
            "connector Bus = nats(url: \"nats://h\")\nstream S = T\n    .to(Bus, topic: null)\n",
            "3:14",
            "`topic: null`: null is not a topic",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\nconst N = 3\n\n\
             stream S = T\n    .to(Bus, qos: 1, topic: \"shard-\" + N)\n    .emit(n: n)\n",
            "5:22",
            "`topic: \"shard-\" + N`: `+` joins strings, and `N` is not one",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             stream S = T.from(Bus, topic: [\"a\", \"b\"])\n    .emit(n: n)\n",
            "2:24",
            "`topic: [\"a\", \"b\"]`: a list is not a topic",
            PER_CONNECTOR,
        ),
        (
            "connector Files = file(path: \"f\", topic: 5s)\nstream S = T\n    .to(Files)\n",
            "1:35",
            "`topic: 5s`: a duration is not a topic",
            PER_CONNECTOR,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\nconst SITES = [\"eu\"] \n\
             stream S = T\n    .to(Bus, topic: \"in.\" + SITES)\n",
            "4:14",
            "`topic: \"in.\" + SITES`: `+` joins strings, and `SITES` is not one",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             stream S = T\n    .to(Bus, topic: upper(region))\n",
            "3:14",
            "`topic: upper(region)`: a topic reads names, and does not compute `upper(region)`",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\nconst P = \"in.\"\n\
             stream S = T\n    .to(Bus, topic: P + T.region + \"-\" + (n + 1))\n",
            "4:14",
            "`topic: P + T.region + \"-\" + (n + 1)`: `+` joins strings, and `1` is not one",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\nconst SITES = {\"eu\": \"par\"}\n\
             stream S = T\n    .to(Bus, topic: \"in.\" + SITES.us)\n",
            "4:14",
            "`topic: \"in.\" + SITES.us`: the constant `SITES` has no value under `us`",
            PER_TO,
        ),
        (
            "connector Bus = nats(url: \"nats://h\", topic: T.region)\n\
             stream S = T\n    .to(Bus)\n",
            "1:39",
            "`topic: T.region`: `T.region` is read on an event, and there is none here",
            PER_CONNECTOR,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             stream S = T\n    .to(Bus, topic: \"in\", qos: max(1, 2))\n",
            "3:27",
            "`qos`: a parameter is worked out when the program loads: it calls no function and \
             reads no event",
            PER_PARAMETER,
        ),
        // The value of such a parameter may be a credential: it is not said.
        (
            "const URLS = {\"eu\": \"nats://ann:pw@h\"}\n\
             connector Bus = nats(url: URLS.us, topic: \"in\")\nstream S = T\n    .to(Bus)\n",
            "2:22",
            "`url`: the constant `URLS` has no value under `us`",
            PER_PARAMETER,
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\nevent T:\n    n: int?\n\
             stream S = T\n    .to(Bus, topic: \"shard-\" + n)\n",
            "5:14",
            "`topic: \"shard-\" + n`: `+` joins strings, and `n` is declared `int?`",
            "a topic calls no function: give its text a name in the operator before the `.to()`, \
             `n_text: to_string(n)`, and join that name",
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             stream S = T\n    .to(Bus, qos: 1, topic: \"at.\" + timestamp)\n    .emit(n: n)\n",
            "3:22",
            "`topic: \"at.\" + timestamp`: `+` joins strings, and `timestamp` is the time of the \
             event, an integer",
            "a topic calls no function: give its text a name in the operator before the `.to()`, \
             `timestamp_text: to_string(timestamp)`, and join that name",
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             event A:\n    n: int\nevent B:\n    n: int\n\
             stream S = A as a\n    -> B as b\n    .to(Bus, topic: \"shard-\" + b.n)\n",
            "8:14",
            "`topic: \"shard-\" + b.n`: `+` joins strings, and `b.n` is declared `int`",
            "a topic calls no function: give its text a name in the operator before the `.to()`, \
             `n_text: to_string(b.n)`, and join that name",
        ),
        (
            "connector Bus = nats(url: \"nats://h\")\n\
             stream S = T\n    .window(5)\n    .aggregate(c: count())\n    \
             .to(Bus, topic: \"by-\" + c)\n",
            "5:14",
            "`topic: \"by-\" + c`: `+` joins strings, and `c` is a number",
            "a topic calls no function: give its text a name in the operator before the `.to()`, \
             `c_text: to_string(c)`, and join that name",
        ),
    ] {
        let said = format!("{place}: error[E061] {why}\n  hint: {hint}");
        for refused in [
            Program::compile(vpl).map(|_| ()),
            Program::check(vpl),
            Program::check_with_warnings(vpl).map(|_| ()),
        ] {
            let error = refused.unwrap_err().to_string();
            assert!(error.contains(&said), "{vpl}wanted {said}\ngot {error}");
        }
    }
    let site = "const SITE = upper(\"eu\")\nconnector Bus = nats(url: \"nats://h\")\n";
    for reads in [
        "stream S = T\n    .to(Bus, topic: \"in.\" + SITE)\n",
        "stream S = T\n    .to(Bus, topic: SITE)\n",
        "stream S = T.from(Bus, topic: SITE)\n    .emit(n: n)\n",
        "connector In = nats(url: SITE)\nstream S = T.from(In)\n    .emit(n: n)\n",
    ] {
        let vpl = format!("{site}{reads}");
        let error = Program::check(&vpl).unwrap_err().to_string();
        let said = "1:1: error[E055] `SITE` has no value where it is read: it is computed by \
                    `upper(\"eu\")`";
        assert!(error.contains(said), "{vpl}{error}");
        assert_eq!(error.matches("error[").count(), 1, "{vpl}{error}");
    }
}

/// A field that may hold a string is joined, and one alone is the topic
/// whatever number it is declared: JSON writes a timestamp and a duration as
/// strings, and one of the types of a merge may declare one.
#[test]
fn a_topic_joins_the_fields_that_may_be_strings() {
    let types = "type Name = str\nevent A:\n    s: str\n    o: str?\n    t: timestamp\n    \
                 d: duration\n    a: Name\n    n: int\n    b: str\nevent B:\n    b: bool\n";
    for (source, topic, given) in [
        ("A", "\"x.\" + s", "x.v"),
        ("A", "\"x.\" + o", "x.v"),
        ("A", "\"x.\" + t", "x.v"),
        ("A", "\"x.\" + d", "x.v"),
        ("A", "\"x.\" + a", "x.v"),
        ("A", "\"x.\" + other", "x.v"),
        ("merge(A, B)", "\"x.\" + b", "x.v"),
        ("A", "n", "7"),
    ] {
        let vpl = format!("{HEAD}{types}stream S = {source}\n    .to(Bus, topic: {topic})\n");
        let event = event("A@1000 s=v o=v t=v d=v a=v b=v other=v n=7");
        let emits = compile(&vpl).feed(event).unwrap();
        let sinks = emits.iter().map(|emit| emit.sink.as_ref().unwrap());
        let topics: Vec<_> = sinks.map(|sink| sink.topic.as_deref()).collect();
        assert_eq!(topics, [Some(given)], "{vpl}");
    }
}

/// `{program:?}` writes each source and each sink with its connector and its
/// topic, and no other parameter a `connector`, a `.from()` or a `.to()` has:
/// one can be a credential.
#[test]
fn the_debug_text_of_a_program_writes_no_parameter() {
    let vpl = "connector Bus = nats(url: \"nats://h\", token: \"secret-1\")\n\n\
               stream S = T.from(Bus, topic: \"in.t\", password: \"secret-2\")\n    \
               .to(Bus, topic: region, token: \"secret-3\")\n    \
               .to(Bus, topic: \"out.s\", token: \"secret-4\")\n";
    let program = Program::compile(vpl).unwrap();
    // The host has them all the same.
    assert_eq!(
        texts(&program.sources()[0].extra_params),
        ["password=secret-2"]
    );
    assert_eq!(texts(&program.sinks()[1].extra_params), ["token=secret-4"]);
    assert_eq!(
        format!("{program:?}"),
        format!(
            "Program {{ sources: [(\"T\", \"Bus\", Some(\"in.t\"))], sinks: [(\"S\", \"Bus\", None), \
             (\"S\", \"Bus\", Some(\"out.s\"))], vpl_bytes: {}, .. }}",
            vpl.len()
        )
    );
    assert!(!format!("{program:#?}").contains("secret"), "{program:#?}");
}

/// The topic of a `.from()` is the one it names, by a string, a constant or
/// strings joined, else the one its connector declares, written above it or
/// below; none when neither names one.
#[test]
fn the_topic_of_a_source_is_its_own_or_the_one_its_connector_declares() {
    let program = compile(&format!(
        "{HEAD}const IN = \"in.w\"\n\n\
         stream S = T.from(Alerts)\n    .emit(n: n)\n\n\
         stream R = U.from(Alerts, topic: \"own\")\n    .emit(n: n)\n\n\
         stream Q = V.from(Bus, queue_group: \"g\", batch: 10)\n    .emit(n: n)\n\n\
         stream P = W.from(Bus, topic: IN)\n    .emit(n: n)\n\n\
         stream N = X.from(Bus, topic: \"in.\" + \"x\")\n    .emit(n: n)\n\n\
         stream O = Y.from(Below)\n    .emit(n: n)\n    .to(Below)\n\n\
         connector Below = mqtt(host: \"h\", topic: \"below\")\n"
    ));
    let sources: Vec<_> = program
        .sources()
        .iter()
        .map(|s| {
            let topic = s.topic_override.as_deref();
            let from = (s.event_type.as_str(), s.connector_name.as_str());
            (from, topic, texts(&s.extra_params))
        })
        .collect();
    let none = Vec::new();
    let q = vec!["batch=10".to_string(), "queue_group=g".to_string()];
    assert_eq!(
        sources,
        [
            (("T", "Alerts"), Some("alerts"), none.clone()),
            (("U", "Alerts"), Some("own"), none.clone()),
            (("V", "Bus"), None, q),
            (("W", "Bus"), Some("in.w"), none.clone()),
            (("X", "Bus"), Some("in.x"), none.clone()),
            (("Y", "Below"), Some("below"), none),
        ]
    );
    assert_eq!(program.sinks()[0].topic.as_deref(), Some("below"));
}

/// `Program::connectors` gives each declared connector in the order written,
/// used or not, with the parameters the program writes and their values: a
/// list is a list, a constant its value, and an entry of one that entry's.
#[test]
fn the_connectors_are_given_as_they_are_declared() {
    let program = Program::compile(
        "let URL = \"https://hooks.example/\"\nconst PORT = 1883\n\
         const HOSTS = {\"a\": \"k1:9092\", \"b\": {\"name\": \"k2\"}, \"port\": 9092}\n\n\
         connector Hook = http(url: URL, method: \"PUT\", timeout: 1500ms)\n\
         connector Bus = kafka(brokers: [\"k1:9092\", \"k2:9092\"], topic: \"alerts\")\n\
         connector Cells = mqtt(host: localhost, port: PORT, tls: true, ratio: 0.5, url: URL + \"cells\")\n\
         connector Log = console()\n\
         connector Own = kafka(brokers: [HOSTS.a, HOSTS.b.name + \":9092\"], at: HOSTS.port, \
         url: \"kafka://\" + HOSTS.a)\n\n\
         stream S = T\n    .to(Bus)\n",
    )
    .unwrap();
    let given: Vec<_> = program
        .connectors()
        .iter()
        .map(|c| (c.name.as_str(), c.connector_type.as_str(), c.params.clone()))
        .collect();
    let params = |params: Vec<(&str, Value)>| {
        let named = params
            .into_iter()
            .map(|(name, value)| (name.to_string(), value));
        named.collect::<Vec<_>>()
    };
    let brokers = Value::array(vec![Value::from("k1:9092"), Value::from("k2:9092")]);
    assert_eq!(
        given,
        [
            (
                "Hook",
                "http",
                params(vec![
                    ("url", "https://hooks.example/".into()),
                    ("method", "PUT".into()),
                    ("timeout", Value::Duration(1_500_000_000)),
                ])
            ),
            (
                "Bus",
                "kafka",
                params(vec![
                    ("brokers", brokers.clone()),
                    ("topic", "alerts".into())
                ])
            ),
            (
                "Cells",
                "mqtt",
                params(vec![
                    ("host", "localhost".into()),
                    ("port", Value::Int(1883)),
                    ("tls", Value::Bool(true)),
                    ("ratio", Value::Float(0.5)),
                    ("url", "https://hooks.example/cells".into()),
                ])
            ),
            ("Log", "console", Vec::new()),
            (
                "Own",
                "kafka",
                params(vec![
                    ("brokers", brokers),
                    ("at", Value::Int(9092)),
                    ("url", "kafka://k1:9092".into()),
                ])
            ),
        ]
    );
    // A declaration may hold a credential.
    assert!(!format!("{program:?}").contains("k1:9092"), "{program:?}");
}

/// A constant is its value wherever a parameter names it: alone, in a list or
/// a map, in one inside the other, and in what `+` joins there. So is an entry
/// of one. What stands beside it changes nothing, nor does where the constant
/// is declared, above or below.
#[test]
fn a_parameter_holds_the_value_of_a_constant_at_any_depth() {
    /// A parameter as a program writes it, as it would without a constant,
    /// and its value.
    #[derive(Clone)]
    struct Form {
        written: String,
        literal: String,
        value: Value,
    }
    let form = |written: &str, literal: &str, value: Value| Form {
        written: written.to_string(),
        literal: literal.to_string(),
        value,
    };
    let text = |written: &str, text: &str| form(written, &format!("\"{text}\""), text.into());
    let list = |a: &Form, b: &Form| Form {
        written: format!("[{}, {}]", a.written, b.written),
        literal: format!("[{}, {}]", a.literal, b.literal),
        value: Value::array(vec![a.value.clone(), b.value.clone()]),
    };
    let map = |a: &Form, b: &Form| Form {
        written: format!("{{\"a\": {}, \"b\": {}}}", a.written, b.written),
        literal: format!("{{\"a\": {}, \"b\": {}}}", a.literal, b.literal),
        value: Value::map(
            [("a".into(), a.value.clone()), ("b".into(), b.value.clone())]
                .into_iter()
                .collect(),
        ),
    };
    let mut forms = Vec::new();
    for name in ["HOST", "SITES.eu.host"] {
        for beside in [
            text("HOST", "h1"),
            text("SITES.eu.host", "h1"),
            text("fast", "fast"),
            form("7", "7", Value::Int(7)),
        ] {
            let mut inner = vec![
                text(name, "h1"),
                text(&format!("\"ws://\" + {name}"), "ws://h1"),
                text(&format!("{name} + \":80/\" + {name}"), "h1:80/h1"),
            ];
            for _ in 0..4 {
                forms.extend(inner.iter().cloned());
                inner = inner
                    .iter()
                    .flat_map(|form| [list(form, &beside), map(form, &beside)])
                    .collect();
            }
        }
    }
    assert_eq!(forms.len(), 2 * 4 * 3 * (1 + 2 + 4 + 8));

    let params: Vec<String> = forms
        .iter()
        .enumerate()
        .map(|(i, form)| format!("p{i}: {}", form.written))
        .collect();
    let params = params.join(", ");
    let constants = "const HOST = \"h1\"\nconst SITES = {\"eu\": {\"host\": \"h1\"}}\n\n";
    let rest = format!(
        "connector Own = file({params})\n\n\
         stream S = T.from(Own, {params})\n    .to(Own, {params})\n\n"
    );
    for (declared, vpl) in [
        ("above", format!("{constants}{rest}")),
        ("below", format!("{rest}{constants}")),
    ] {
        let program = compile(&vpl);
        let own = &program.connectors()[0].params;
        let (source, sink) = (&program.sources()[0], &program.sinks()[0]);
        for (i, form) in forms.iter().enumerate() {
            let at = format!("{}, declared {declared}", form.written);
            assert_eq!(own[i], (format!("p{i}"), form.value.clone()), "{at}");
            // A `.from()` and a `.to()` give a text: a string as it is, and a
            // list or a map as a program writes it.
            let given = form.value.as_str().unwrap_or(&form.literal);
            for extra in [&source.extra_params, &*sink.extra_params] {
                assert_eq!(extra[&format!("p{i}")], given, "{at}");
            }
        }
    }
}

// --- Topics a host's own values give, and what they may take ----------------

/// The text of a topic is the one `to_string` writes, and a timestamp or a
/// duration has none.
#[test]
fn a_topic_is_the_text_to_string_writes() {
    let mut program = compile(&format!(
        "{HEAD}stream S = T\n    .select(v: v, text: to_string(v))\n    .to(Bus, topic: v)\n"
    ));
    for value in [
        Value::Int(-7),
        Value::Int(i64::MAX),
        Value::Float(2.0),
        Value::Float(-0.125),
        Value::Float(1e300),
        Value::Bool(false),
        Value::from(""),
        Value::from("caf\u{e9}/x"),
    ] {
        let given = program
            .feed(Event::new("T").with_field("v", value.clone()))
            .unwrap();
        let topic = given[0].sink.as_ref().unwrap().topic.clone();
        assert_eq!(
            topic.map(Value::from),
            given[0].event.data.get("text").cloned(),
            "{value:?}"
        );
    }
    assert_eq!(program.losses(), LossCounters::default());
    for (n, value) in [Value::Timestamp(1), Value::Duration(5)]
        .into_iter()
        .enumerate()
    {
        let given = program
            .feed(Event::new("T").with_field("v", value.clone()))
            .unwrap();
        assert!(given.is_empty(), "{value:?}: {given:?}");
        let mut lost = LossCounters::default();
        lost.outputs_without_topic = n as u64 + 1;
        assert_eq!(program.losses(), lost);
    }
}

/// `topic: timestamp` is the event's time, as `timestamp` reads anywhere: in
/// milliseconds, whatever field of that name the event carries.
#[test]
fn a_topic_reads_the_time_of_the_event() {
    let mut program = compile(&format!(
        "{HEAD}stream S = T\n    .to(Bus, topic: timestamp)\n"
    ));
    for own in [None, Some(Value::Int(5)), Some(Value::from("noon"))] {
        let mut event = Event::new("T").with_field("n", 1);
        event.timestamp = start();
        if let Some(own) = &own {
            event = event.with_field("timestamp", own.clone());
        }
        let given = program.feed(event).unwrap();
        let topic = given[0].sink.as_ref().unwrap().topic.as_deref();
        assert_eq!(topic, Some("1796115600000"), "{own:?}");
    }
}

/// An event with a string of 1 000 bytes.
fn long() -> Event {
    let at = start();
    let mut event = Event::new("T").with_field("s", "x".repeat(1_000));
    event.timestamp = at;
    event
}

/// `S` passes its events to `n` `.to()`s, each with `params`.
fn to_many(n: usize, params: &str) -> String {
    format!(
        "{HEAD}stream S = T{}\n",
        format!("\n    .to(Bus{params})").repeat(n)
    )
}

/// Each `.to()` that needs its own copy of an event takes it from the bytes
/// of the input event, and a computed topic takes its text: past them, that
/// `.to()` does not give the event, and it counts in `calls_cut`.
#[test]
fn what_the_tos_give_comes_off_the_input_events_bytes() {
    let steps = EvalBudget::EVENT_DEFAULT.steps();
    // The topics are computed as the event passes, the copies made as it goes
    // out: with a budget this small, the topics take most of it.
    for (params, each, least) in [("", 1_000, 10), (", topic: \"p.\" + s", 2_000, 1)] {
        // The last one gives the event itself.
        let budget = EvalBudget::new(steps, 64 << 10);
        let options = CompileOptions::new().event_budget(budget);
        let mut few = Program::compile_with(&to_many(10, params), &options).unwrap();
        assert_eq!(few.feed(long()).unwrap().len(), 10, "{params}");
        assert_eq!(few.losses(), LossCounters::default(), "{params}");
        let mut many = Program::compile_with(&to_many(80, params), &options).unwrap();
        for fed in 1..=2 {
            let given = many.feed(long()).unwrap();
            let cut = many.losses().calls_cut;
            assert!(
                given.len() * each < 64 << 10,
                "{params}: {} given",
                given.len()
            );
            assert!(given.len() >= least, "{params}: {} given", given.len());
            assert_eq!(given.len() as u64 * fed + cut, 80 * fed, "{params}");
            let mut lost = LossCounters::default();
            lost.calls_cut = cut;
            assert_eq!(many.losses(), lost, "{params}");
        }
    }
}

/// A match that goes out is paid for the fields it holds, and so is the copy
/// that a second `.to()` takes: not for the events of the closure, which the
/// `.emit()` after them reads.
#[test]
fn a_copy_is_paid_for_the_fields_it_holds() {
    let long = |ty: &str, n: i64| {
        let text = Value::from("x".repeat(10_000));
        let mut event = Event::new(ty).with_field("s", text).with_field("n", n);
        event.timestamp = start() + chrono::Duration::seconds(n);
        event.with_field("k", "x")
    };
    // Ten events in the closure, so one match of ten events.
    let fed: Vec<Event> = (1..=10).map(|n| long("B", n)).collect();
    let fed = [vec![long("A", 0)], fed, vec![long("C", 11)]].concat();
    let vpl = closure(
        "\n    .where(count(b) > 9)\n    .to(Log)\n    .to(Bus)\n    .emit(second: b[1].n)",
    );
    let steps = EvalBudget::EVENT_DEFAULT.steps();
    // The match has three of the texts, one for each alias, and its copy too.
    // With the closure's ten events it would have twelve. Where the bytes hold
    // neither, each `.to()` gives nothing.
    for (bytes, given, cut) in [(80_000, 3, 0), (60_000, 2, 1), (20_000, 1, 2)] {
        let options = CompileOptions::new().event_budget(EvalBudget::new(steps, bytes));
        let mut program = Program::compile_with(&vpl, &options).unwrap();
        let mut all = Vec::new();
        for event in &fed {
            all.extend(program.feed(event.clone()).unwrap());
        }
        assert_eq!(all.len(), given, "{bytes}");
        assert_eq!(program.losses().calls_cut, cut, "{bytes}");
        assert_eq!(shown(all.last().unwrap(), &[]), "S@11000 second=2");
    }
}

/// A topic past what one evaluation may take is cut, by the bytes of its text
/// or by its steps, of which each name of a path is one: the `.to()` does not
/// give the event, which counts in `calls_cut` alone and goes on.
#[test]
fn a_topic_past_the_budget_of_an_evaluation_is_cut() {
    for (topic, steps, bytes) in [("s", 1_000, 900), ("meta.a.b.c", 4, 1_000)] {
        let options = CompileOptions::new().eval_budget(EvalBudget::new(steps, bytes));
        let vpl = format!("{HEAD}stream S = T\n    .to(Bus, topic: {topic})\n    .to(Log)\n");
        let mut program = Program::compile_with(&vpl, &options).unwrap();
        let given = program.feed(long()).unwrap();
        let to: Vec<_> = given
            .iter()
            .map(|e| &*e.sink.as_ref().unwrap().connector_name)
            .collect();
        assert_eq!(to, ["Log"], "{topic}");
        let mut wanted = LossCounters::default();
        wanted.calls_cut = 1;
        assert_eq!(program.losses(), wanted, "{topic}");
    }
}
