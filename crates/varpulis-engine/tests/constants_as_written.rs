//! A constant is its value written out, for the checker and for the engine: what a
//! program says where one stands, and what it gives. A row for each rule, which the
//! message of a failure names.

mod common;

use std::collections::BTreeSet;

use common::{refused, results, said_of, Events, EVENTS};
use serde_json::{json, Value};
use varpulis_engine::{CompileOptions, EvalBudget, Program};

/// Where an expression stands, at `{}`: in what a stream gives.
const IN_AN_EMIT: &str = "stream S = A\n    .emit(x: {})\n";
/// Below a closure.
const AFTER_A_CLOSURE: &str =
    "stream S = A as a -> all B as b -> C as c\n    .within(1m)\n    .emit(x: {})\n";
/// In the condition of a step.
const IN_A_STEP: &str =
    "stream S = A as a -> all B as b -> C where {} as c\n    .within(1m)\n    .emit(x: c.v)\n";
/// It is the program.
const ALONE: &str = "{}";

/// Expressions, each with literals for its `@`. With one of these there, and with
/// the name of a constant that holds it, a program says the same, but for the name,
/// and gives the same.
const PAIRS: &[(&str, &str, &str, &[&str])] = &[
    (
        "a duration, a date or a text that writes one, beside a number",
        IN_AN_EMIT,
        "[v < @, v == @, v + @, v in [7, @], 1ms + @]",
        &[
            "5ms",
            "@2026-01-01",
            "\"5ms\"",
            "\"2026-01-01T00:00:00Z\"",
            "5",
        ],
    ),
    (
        "a time read in the condition of a step",
        IN_A_STEP,
        "timestamp - a.timestamp < @ and v > a.v - @",
        &["1m", "60000", "\"soon\""],
    ),
    (
        "a time that is written in a string, beside a number",
        IN_A_STEP,
        "timestamp - a.timestamp < @",
        &["\"5s\"", "\"1970-01-02\"", "\"5\"", "5s"],
    ),
    (
        "a number of seconds beside a duration",
        IN_AN_EMIT,
        "timestamp / 1000 < @",
        &["5s", "5"],
    ),
    (
        "what a field declared a date is compared with",
        ALONE,
        "event A:\n    k: timestamp\nstream S = A\n    .where(k != @)\n    .emit(x: v)\n",
        &["@2026-01-01", "\"2026-01-01T00:00:00Z\"", "\"monday\"", "5"],
    ),
    (
        "a step read by a key",
        AFTER_A_CLOSURE,
        "b[@]",
        &["\"v\"", "0"],
    ),
    (
        "a step read by the key of `get()`",
        AFTER_A_CLOSURE,
        "b.get(@)",
        &["\"v\""],
    ),
    (
        "a key in the condition of a step",
        IN_A_STEP,
        "v > a[@]",
        &["\"v\"", "0"],
    ),
    (
        "a key inside an aggregate",
        AFTER_A_CLOSURE,
        "last(b[@].v)",
        &["\"k\"", "0"],
    ),
    (
        "a key in an operation that an aggregate reads",
        AFTER_A_CLOSURE,
        "sum(b[@].v * 2)",
        &["\"w\"", "0"],
    ),
    (
        "the key of `get()` on the alias of a source",
        ALONE,
        "stream S = A as a\n    .emit(x: a.get(@))\n",
        &["\"v\"", "1"],
    ),
    (
        "a side of an `or`",
        IN_AN_EMIT,
        "@ or ok",
        &["null", "true"],
    ),
    (
        "a side of an `or`, beside a comparison",
        IN_AN_EMIT,
        "v == 1 or @",
        &["null", "5"],
    ),
    (
        "what `not` reads",
        IN_AN_EMIT,
        "not @",
        &["null", "1..5", "5", "[1]", "\"a\""],
    ),
    (
        "what `in` looks in",
        IN_AN_EMIT,
        "v == 1 or v in @",
        &["1.5", "\"a\""],
    ),
    (
        "a list whose values are of another kind",
        ALONE,
        "stream S = A\n    .where(k.len() in @)\n    .emit(x: v)\n",
        &["[\"1\", \"2\"]", "[true]", "[1, 2]"],
    ),
    (
        "a range whose end is no integer",
        IN_AN_EMIT,
        "(v + 1) in @",
        &["1.5..3", "1..2.5"],
    ),
    (
        "a range among the items of a list",
        IN_AN_EMIT,
        "v in [2, @]",
        &["1..2.5", "1..3"],
    ),
    (
        "a factor of what is looked up in a range",
        IN_AN_EMIT,
        "(v * @) in 1..5",
        &["1.5", "1"],
    ),
    (
        "what an aggregate of a list reads",
        IN_AN_EMIT,
        "sum(@)",
        &["2.5", "\"a\""],
    ),
    (
        "an item of a list with a declared type",
        ALONE,
        "const B: [int] = [@]\nstream S = A\n    .emit(x: B)\n",
        &["1", "\"a\"", "null"],
    ),
    (
        "what an `if` tests",
        IN_AN_EMIT,
        "(if not @ then \"a\" * v else v) > 1",
        &["true", "false"],
    ),
    (
        "a test that decides an `and`",
        IN_AN_EMIT,
        "@ in [1, 2] and v > \"a\" * v",
        &["true", "1"],
    ),
    (
        "a call that decides an `and`",
        ALONE,
        "stream S = A\n    .where(is_null(@) and v > \"a\" * v)\n    .emit(x: v)\n",
        &["true", "null"],
    ),
    (
        "a divisor inside a quantile",
        ALONE,
        "stream S = A\n    .window(3)\n    .aggregate(x: percentile(v, 1 / (@ / 2)))\n    \
         .emit(x: x)\n",
        &["5", "4"],
    ),
    (
        "the event of a step compared",
        ALONE,
        "stream P = A as a -> B as b\n    .within(1m)\nstream S = P\n    .where(a == @)\n    \
         .emit(x: a.v)\n",
        &["null", "5"],
    ),
];

/// Programs, each with the codes of its errors, or of its warnings where it has no
/// error, and with pieces of the text.
const SAID: &[(&str, &str, &[&str], &[&str])] = &[
    (
        "the `else` that a constant leaves out is not judged",
        "const ON = true\nfn f(x: int) -> int:\n    var y = 0\n    if ON:\n        y := 1\n    \
         else:\n        y := \"a\" * x\n    return y\nstream S = A\n    .emit(x: f(v))\n",
        &[],
        &[],
    ),
    (
        "the `else` after an `elif` that a constant decides is not judged",
        "const ON = true\nfn f(x: int) -> int:\n    var y = 0\n    if x > 1:\n        \
         y := 1\n    elif ON:\n        y := 2\n    else:\n        y := \"a\" * x\n    \
         return y\nstream S = A\n    .emit(x: f(v))\n",
        &[],
        &[],
    ),
    (
        "what follows an `if` that a constant decides is judged",
        "const ON = true\nfn f(x: int) -> int:\n    var y = 0\n    if ON:\n        y := 1\n    \
         else:\n        y := 2\n    return \"a\" * x\nstream S = A\n    .emit(x: f(v))\n",
        &["E062"],
        &[],
    ),
    (
        "what follows an `if` that an event decides is judged",
        "fn f(x: int) -> int:\n    if x > 1:\n        return 1\n    else:\n        \
         return 2\n    return \"a\" * x\nstream S = A\n    .emit(x: f(v))\n",
        &["E062"],
        &[],
    ),
    (
        "a loop that a constant never enters is not judged",
        "const OFF = false\nfn f(x: int) -> int:\n    var y = 0\n    while OFF:\n        \
         y := \"a\" * x\n    return y\nstream S = A\n    .emit(x: f(v))\n",
        &[],
        &[],
    ),
    (
        "what follows a loop whose body a constant ends is judged",
        "const ON = true\nfn f(x: int) -> int:\n    for i in [1, 2]:\n        \
         if ON:\n            return 1\n    return \"a\" * x\nstream S = A\n    .emit(x: f(v))\n",
        &["E062"],
        &[],
    ),
    (
        "a stream that its `.having()` turns off is not judged",
        "const OFF = false\nstream S = A\n    .window(2)\n    .aggregate(v: sum(v))\n    \
         .having(OFF)\n    .emit(x: \"a\" * v)\n",
        &[],
        &[],
    ),
    (
        "a stream that a step turns off is not judged",
        "const OFF = false\nstream S = A as a -> B where OFF as b\n    .within(1m)\n    \
         .emit(x: \"a\" * b.v)\n",
        &[],
        &[],
    ),
    (
        "a stream is judged when the event that ends its closure never comes",
        "const OFF = false\nstream S = A as a -> all B as b until A where OFF\n    \
         .within(1m)\n    .emit(x: \"a\" * b.v)\n",
        &["E062"],
        &[],
    ),
    (
        "a stream is judged when the event that ends its first closure never comes",
        "const OFF = false\nstream S = all A as a until B where OFF -> B as b\n    \
         .within(1m)\n    .emit(x: \"a\" * b.v)\n",
        &["E062"],
        &[],
    ),
    (
        "a pattern is judged when the event that ends its closure never comes",
        "const OFF = false\n\
         pattern P = all A where \"a\" * v > 1 as a until B where OFF within 1m\n",
        &["E062"],
        &[],
    ),
    (
        "a stream is judged when one branch of its merge is off",
        "const OFF = false\nstream S = merge(stream X = A .where(OFF), stream Y = B)\n    \
         .emit(x: \"a\" * v)\n",
        &["E062"],
        &[],
    ),
    (
        "an `or` of patterns is judged when one side is off",
        "const OFF = false\n\
         pattern P = (A where OFF as a) or (B where \"a\" * v > 1 as b) within 1m\n",
        &["E062"],
        &[],
    ),
    (
        "an `and` of patterns is not judged when one side is off",
        "const OFF = false\n\
         pattern P = (A where OFF as a) and (B where \"a\" * v > 1 as b) within 1m\n",
        &[],
        &[],
    ),
    (
        "a side that a constant decides leaves out the other",
        "const ON = true\nconst OFF = false\nstream S = A\n    \
         .emit(x: (OFF and v > 1) and v > \"a\" * v, y: (v > 1 or ON) or v > \"a\" * v)\n",
        &[],
        &[],
    ),
    (
        "a call on a constant leaves out what stands before it and after it",
        "const K = 1\nstream S = A\n    .where(v > \"a\" * v and is_null(K))\n    \
         .emit(x: is_null(K) and v > \"a\" * v)\n",
        &[],
        &[],
    ),
    (
        "a call on a constant and a constant leave out what stands after them",
        "const ON = true\nconst K = 1\nstream S = A\n    \
         .where((is_null(K) and ON) and v > \"a\" * v)\n    .emit(x: v)\n",
        &[],
        &[],
    ),
    (
        "an entry that a constant does not hold leaves out nothing",
        "const M = {a: 1}\nstream S = A\n    .where(M.x == 1 and v > \"a\" * v)\n    \
         .emit(x: v)\n",
        &["E062"],
        &["`M.x` has no value", "`\"a\" * v` has no value"],
    ),
    (
        "a function with the name of a builtin leaves out nothing",
        "const NONE = null\nfn is_null(x: int) -> bool:\n    return false\nstream S = A\n    \
         .where(is_null(NONE) or \"a\" * v > 1)\n    .emit(x: 1)\n",
        &["E062"],
        &[],
    ),
    (
        "each list is judged by its own values",
        "const L = [1, 2]\nconst T = [\"a\", \"b\"]\nstream P = A\n    \
         .where(k.len() in L)\n    .emit(x: v)\nstream S = A\n    .where(k.len() in T)\n    \
         .emit(x: v)\n",
        &["E062"],
        &["each value of `T` is a string"],
    ),
    (
        "a number of workers is one that a pool has",
        "const N = 0\nstream S = A\n    .concurrent(workers: N)\n    .emit(x: v)\n",
        &["E090", "E091"],
        &["out of range"],
    ),
    (
        "a type is compared with a type that the step takes",
        "const T = \"C\"\nevent A:\n    v: int\nevent B:\n    v: int\n\
         stream S = A as a -> B where a.event_type == T as b\n    .within(1m)\n    \
         .emit(x: b.v)\n",
        &["W065"],
        &[],
    ),
    (
        "a position reads the first event of an alias that two steps have",
        "const FIRST = 0\nstream P = A\n    .select(p: v)\nstream Q = B\n    .select(q: v)\n\
         stream S = P as x -> Q as x\n    .within(1m)\n    .emit(y: x[FIRST].q)\n",
        &["E055"],
        &["has no value here"],
    ),
    (
        "a key is a field that the events of the closure have",
        "const F = \"w\"\nstream P = A\n    .select(p: v)\nstream Q = B\n    .select(q: v)\n\
         stream S = A as a -> all P as b -> C as c\n    .within(1m)\n    .emit(y: b[0][F])\n",
        &["E055"],
        &["has no value here"],
    ),
    (
        "an aggregate adds no text",
        "const T = \"a\"\nstream S = A\n    .window(1)\n    .aggregate(x: sum(v) + T)\n    \
         .emit(x: x)\n",
        &[],
        &["cannot compute `x`"],
    ),
    (
        "an operation on constants is quoted as one operand",
        "const A1 = 1\nconst B1 = 2\nstream S = A\n    .where((A1 + B1) * \"x\" > 1)\n    \
         .emit(x: v)\n",
        &["E062"],
        &["(A1 + B1) * "],
    ),
    (
        "a default is quoted beside another",
        "const A1 = 5\nconst B1 = 2\nstream S = A\n    \
         .emit(x: (v ?? (A1 ?? B1)) * \"x\", y: ((A1 ?? B1) ?? v) * \"x\")\n",
        &["E062"],
        &["`(v ?? (A1 ?? B1)) * \"x\"`", "`(A1 ?? B1 ?? v) * \"x\"`"],
    ),
    (
        "a constant has a name that no `var` has",
        "const K = 1\nvar K = 2\nstream S = A\n    .emit(x: K)\n",
        &["E018"],
        &["a stream reads no `var`"],
    ),
    (
        "the greatest of a list is another value than the list",
        "const limit = [1, 2, 3]\nstream P = A\n    .emit(limit: max(limit))\n\
         stream S = P\n    .emit(x: limit)\n",
        &["E018"],
        &[],
    ),
    (
        "a source of a join has its name in what reads the match",
        "const Left = 5\nstream Left = A\nstream Right = B\nstream J = join(Left, Right)\n    \
         .on(Left.k == Right.k)\n    .window(1m)\nstream S = J\n    .where(Left > 3)\n    \
         .emit(x: Right.v)\n",
        &["E018"],
        &[],
    ),
    (
        "a step without an alias has the name of its type",
        "const B = 5\nstream P = A as a -> B\n    .within(1m)\nstream S = P\n    \
         .where(B > 3)\n    .emit(x: a.v)\n",
        &["E018"],
        &[],
    ),
    (
        "a step that is to be missing gives no name",
        "const C = 5\npattern P = A as a -> NOT C -> B where v > C as b within 1m\n\
         stream S = P\n    .emit(x: b.v)\n",
        &[],
        &[],
    ),
    (
        "a name in the text of a constant is that of a result",
        "const total = 100\nconst NOTE = \"it is {total}\"\nstream S = A\n    .window(2)\n    \
         .aggregate(total: sum(v))\n    .alert(message: NOTE)\n    .emit(x: 1)\n",
        &["E018"],
        &[],
    ),
    (
        "a name in a parameter of an `.alert()` is that of a result",
        "const total = \"a\"\nstream S = A\n    .window(2)\n    \
         .aggregate(total: last(k))\n    .alert(message: \"a\", webhook: total)\n    \
         .emit(x: 1)\n",
        &["E018", "E104"],
        &["a constant"],
    ),
    (
        "a field that an `.emit as` alone gives is kept by its name",
        "const total = 100\nevent A:\n    v: int\n    k: str\nevent B:\n    v: int\n    \
         k: str\nevent T:\n    v: int\nstream P = A\n    .emit as T(total: v)\n\
         stream S = T\n    .select(total)\n    .emit(x: 1)\n",
        &["E018"],
        &[],
    ),
    (
        "a result kept by its name is one for each that reads it",
        "const total = 100\nevent X:\n    total: int\nevent A:\n    v: int\nstream P = A\n    \
         .window(1)\n    .aggregate(total: sum(v), v: last(v))\nstream Q = P\n    \
         .select(v, total)\nstream S = Q\n    .where(total > 5)\n    .emit(x: 1)\n\
         stream T = Q\n    .where(total > 6)\n    .emit(x: 1)\n",
        &["E018"],
        &["12:5: error", "15:5: error"],
    ),
    (
        "a result is one though an `event` has the name of its stream",
        "const total = 100\nevent S:\n    total: int\nevent A:\n    v: int\nstream S = A\n    \
         .window(2)\n    .aggregate(total: sum(v))\n    .having(total > 5)\n    .emit(x: 1)\n",
        &["E018"],
        &[],
    ),
    (
        "a field that an `event` declares is told from the constant",
        "const total = 100\nevent T:\n    total: int\nevent A:\n    v: int\nstream P = A\n    \
         .emit as T(total: v)\nstream Q = T\n    .where(1 < 2)\nstream S = Q\n    \
         .where(total > 5)\n    .emit(x: 1)\n",
        &["W018"],
        &[],
    ),
    (
        "the condition of a `.pattern()` reads its events alone",
        "const timestamp = 5\nstream S = A\n    .window(3)\n    \
         .pattern(p: events => len(events) > timestamp)\n    .emit(x: 1)\n",
        &[],
        &[],
    ),
    (
        "a parameter read at load names no step",
        "const a = \"p\"\nconnector C = kafka(brokers: [\"b:9092\"])\n\
         stream S = A as a -> B as b\n    .within(1m)\n    .emit(x: a.v)\n    \
         .to(C, topic: \"t\", group_id: a)\n",
        &[],
        &[],
    ),
    (
        "lists nest 64 deep through constants",
        "const D0 = [[[[[[[[1]]]]]]]]\nconst D1 = [[[[[[[[D0]]]]]]]]\n\
         const D2 = [[[[[[[[D1]]]]]]]]\nconst D3 = [[[[[[[[D2]]]]]]]]\n\
         const D4 = [[[[[[[[D3]]]]]]]]\nconst D5 = [[[[[[[[D4]]]]]]]]\n\
         const D6 = [[[[[[[[D5]]]]]]]]\nconst D7 = [[[[[[[[D6]]]]]]]]\nstream S = A\n    \
         .emit(x: 1)\n",
        &[],
        &[],
    ),
    (
        "lists nest no deeper through constants",
        "const D0 = [[[[[[[[1]]]]]]]]\nconst D1 = [[[[[[[[D0]]]]]]]]\n\
         const D2 = [[[[[[[[D1]]]]]]]]\nconst D3 = [[[[[[[[D2]]]]]]]]\n\
         const D4 = [[[[[[[[D3]]]]]]]]\nconst D5 = [[[[[[[[D4]]]]]]]]\n\
         const D6 = [[[[[[[[D5]]]]]]]]\nconst D7 = [[[[[[[[D6]]]]]]]]\nconst D8 = [D7]\n\
         stream S = A\n    .emit(x: 1)\n",
        &[],
        &["nests lists or maps deeper than 64"],
    ),
];

/// Programs, each with events and what its stream `S` gives for them.
const GIVEN: &[(&str, &str, Events<'_>, &str)] = &[
    (
        "a long range is looked up by its ends",
        "const R = 1..5000000\nconst W = {b: 1..5000000}\nstream S = A\n    \
         .where(v in R and v in W.b and v not in (6..9))\n    .emit(x: v)\n",
        &[("A", r#""v": 3"#), ("A", r#""v": 9000000"#)],
        r#"[{"x": 3}]"#,
    ),
    (
        "a step looks a value up in a long range by its ends",
        "const R = 1..5000000\nstream S = A as a -> B where v in R as b\n    .within(1m)\n    \
         .emit(x: b.v)\n",
        &[("A", r#""v": 3"#), ("B", r#""v": 7"#)],
        r#"[{"x": 7}]"#,
    ),
    (
        "a constant looks a value up in a long range by its ends",
        "const R = 1..5000000\nconst C = 7 in R\nstream S = A\n    .where(C)\n    .emit(x: v)\n",
        &[("A", r#""v": 1"#)],
        r#"[{"x": 1}]"#,
    ),
    (
        "a constant that holds a null is one in `is`",
        "const NONE = null\nstream S = A\n    .where(v is NONE)\n    .emit(x: 1)\n",
        &[("A", r#""v": 1"#), ("A", r#""k": "a""#)],
        r#"[{"x": 1}]"#,
    ),
    (
        "a constant that holds a null is one in `is not`",
        "const NONE = null\nstream S = A\n    .emit(x: v is not NONE)\n",
        &[("A", r#""v": 1"#), ("A", r#""k": "a""#)],
        r#"[{"x": true}, {"x": false}]"#,
    ),
    (
        "a constant is tested for the null that another holds",
        "const N = null\nconst C = 5 is N\nstream S = A\n    .emit(x: C)\n",
        &[("A", r#""k": "a""#)],
        r#"[{"x": false}]"#,
    ),
    (
        "what is declared a float holds one, from another constant",
        "const A = 5\nconst B: float = A\nconst M = {a: 5}\nconst C: {str: float} = M\n\
         const L = [1, 2]\nconst D: [float] = L\nstream S = A\n    .emit(x: [B, C.a, D[1]])\n",
        &[("A", r#""k": "a""#)],
        r#"[{"x": [5.0, 5.0, 2.0]}]"#,
    ),
    (
        "a range declared a list of floats holds floats",
        "const L: [float] = 1..4\nstream S = A\n    .emit(x: L)\n",
        &[("A", r#""k": "a""#)],
        r#"[{"x": [1.0, 2.0, 3.0]}]"#,
    ),
    (
        "a list declared of floats holds floats, from another constant",
        "const K = [1, 2]\nconst L: [[float]] = [K, [3]]\nstream S = A\n    .emit(x: L)\n",
        &[("A", r#""k": "a""#)],
        r#"[{"x": [[1.0, 2.0], [3.0]]}]"#,
    ),
    (
        "the parameter of a lambda has its name in one that it holds",
        "const i = 50\nstream S = A\n    .emit(x: [1, 2].map(i => [10].map(j => i + j)))\n",
        &[("A", r#""k": "a""#)],
        r#"[{"x": [[11], [12]]}]"#,
    ),
    (
        "a `let` has its name from there on",
        "const K = 5\nstream S = A\n    .emit(x: [v].map(i => {\n        let a = K\n        \
         let K = i\n        a * 100 + K\n    }))\n",
        &[("A", r#""v": 7"#)],
        r#"[{"x": [507]}]"#,
    ),
    (
        "the alias of a step has its name in a named pattern",
        "const a = 5\npattern P = A as a -> B where v > a.v as b within 1m\nstream S = P\n    \
         .emit(x: b.v)\n",
        &[("A", r#""v": 6"#), ("B", r#""v": 7"#)],
        r#"[{"x": 7}]"#,
    ),
    (
        "a call calls what has the name of a constant",
        "const f = 1\nconst abs = 2\nfn f(x: int) -> int:\n    return x\nstream S = A\n    \
         .emit(x: f(v), y: abs(v), z: abs, w: f)\n",
        &[("A", r#""v": -3"#)],
        r#"[{"x": -3, "y": 3, "z": 2, "w": 1}]"#,
    ),
    (
        "a constant given on under its own name is that constant",
        "const total = 100\nevent X:\n    total: int\nevent A:\n    v: int\nstream P = A\n    \
         .select(v: v, total: total)\nstream Q = P\n    .select(v, total)\nstream S = Q\n    \
         .where(total > 5)\n    .emit(x: total + v)\n",
        &[("A", r#""v": 1"#)],
        r#"[{"x": 101}]"#,
    ),
    (
        "a constant kept by its name gives what it holds",
        "const LIMIT = 100\nconst total = LIMIT\nstream S = A\n    .window(1)\n    \
         .aggregate(LIMIT: sum(v), v: last(v))\n    .select(v, total)\n    \
         .emit(x: v, y: total)\n",
        &[("A", r#""v": 1"#)],
        r#"[{"x": 1, "y": 100}]"#,
    ),
    (
        "of a key that a map writes twice, the last is read",
        "stream S = A\n    .emit(x: {a: 1, a: 2}.a)\n",
        &[("A", r#""v": 1"#)],
        r#"[{"x": 2}]"#,
    ),
];

#[test]
fn a_name_says_and_gives_what_its_value_does() {
    for (rule, place, read, literals) in PAIRS {
        let program = place.replace("{}", read);
        for literal in *literals {
            let written = program.replace('@', literal);
            let named = program.replace('@', "HELD") + &format!("const HELD = {literal}\n");
            let said = said_of(&named).replace("HELD", literal);
            assert_eq!(said, said_of(&written), "{rule}\n{named}");
            if Program::compile(&written).is_ok() {
                let gives = results(&written, EVENTS);
                assert_eq!(results(&named, EVENTS), gives, "{rule}\n{named}");
            }
        }
    }
}

#[test]
fn a_program_says_this_of_its_constants() {
    for (rule, program, codes, texts) in SAID {
        let said = said_of(program);
        let is_refused = said.contains(": error[");
        let mark = if is_refused { ": error[" } else { ": warning[" };
        let coded = said.lines().filter_map(|line| {
            let (_, coded) = line.split_once(mark)?;
            coded.split(']').next()
        });
        let codes: BTreeSet<_> = codes.iter().copied().collect();
        assert_eq!(
            coded.collect::<BTreeSet<_>>(),
            codes,
            "{rule}\n{program}\n{said}"
        );
        for text in *texts {
            assert!(said.contains(text), "{rule}: {text}\n{program}\n{said}");
        }
        assert_eq!(
            said.is_empty(),
            codes.is_empty() && texts.is_empty(),
            "{rule}\n{said}"
        );
    }
}

#[test]
fn a_program_gives_this_with_its_constants() {
    for (rule, program, events, gives) in GIVEN {
        let gives: Vec<Value> = serde_json::from_str(gives).unwrap();
        assert_eq!(results(program, events), gives, "{rule}\n{program}");
    }
}

/// The fewest steps of an event's budget with which `program` gives all that it
/// gives for 300 events `A` and then a `B`, of which it gives `given`.
fn least_steps(program: &str, given: usize) -> u64 {
    let gives_all = |steps: u64| {
        let options = CompileOptions::new().event_budget(EvalBudget::new(steps, 1 << 30));
        let mut loaded = Program::compile_with(program, &options).unwrap();
        for i in 0..300 {
            let waits = json!({"v": 10 * i}).to_string();
            loaded.feed_json("A", waits.as_bytes()).unwrap();
        }
        let emits = loaded.feed_json("B", br#"{"v": 11}"#).unwrap();
        emits.len() == given && loaded.losses() == Default::default()
    };
    let (mut few, mut enough) = (0, 1 << 16);
    assert!(gives_all(enough), "{program}");
    while enough - few > 1 {
        let half = few + (enough - few) / 2;
        *(if gives_all(half) {
            &mut enough
        } else {
            &mut few
        }) = half;
    }
    enough
}

/// Where 300 matches wait, an event is held against the one that `a.v + K` points at,
/// and what reads the event and a constant alone is read once for all: the event
/// takes the steps that it takes with the value written out.
#[test]
fn matches_that_wait_are_found_with_a_constant() {
    for (condition, given) in [("v == a.v + @", 1), ("v * 2 > @", 300)] {
        let steps = |value: &str| {
            let condition = condition.replace('@', value);
            let program = format!(
                "const K = 1\nstream S = A as a -> B where {condition} as b\n    \
                 .within(1h)\n    .emit(x: b.v)\n"
            );
            least_steps(&program, given)
        };
        assert_eq!(steps("K"), steps("1"), "{condition}");
    }
}

/// What a stream gives is known by its name through the types that it is given on as,
/// from one to the next: a constant is read beside what has another name.
#[test]
fn a_result_is_known_through_the_types_it_is_given_on_as() {
    let given_on = |name: &str, types: usize| {
        let on = (0..types).map(|i| {
            let from = i
                .checked_sub(1)
                .map_or("R".to_string(), |i| format!("T{i}"));
            format!("event T{i}:\n    k: str?\nstream S{i} = {from}\n    .emit as T{i}()\n")
        });
        let on: String = on.collect();
        format!(
            "const total = 5\nevent A:\n    v: int\nstream R = A\n    .select({name}: v)\n{on}\
             stream S = T{}\n    .emit(x: total)\n",
            types - 1
        )
    };
    for types in [1, 2, 32] {
        let error = refused(&given_on("total", types));
        assert!(
            error.contains("error[E018] `total` says two things"),
            "{error}"
        );
        assert_eq!(said_of(&given_on("other", types)), "");
    }
}

/// The values that constants read in each other count together, however few they give:
/// those of a list that `in` looks through, and a text for its length.
#[test]
fn what_constants_read_in_each_other_is_bounded() {
    let program = |held: &str, reads: usize, read: &dyn Fn(usize) -> String| {
        let reads = (0..reads).map(|i| format!("const C{i} = {}\n", read(i)));
        let reads: String = reads.collect();
        format!("{held}{reads}stream S = A\n    .emit(x: C1)\n")
    };
    let list = "const L = 1..100001\nconst K = L[:]\n";
    let text = format!("const T = \"{}\"\n", "t".repeat(64_000));
    for (held, fits, read) in [
        (
            list,
            4,
            &(|i| format!("{i} in K")) as &dyn Fn(usize) -> String,
        ),
        (&text, 400, &|i| format!("T == \"{i}\"")),
    ] {
        assert_eq!(said_of(&program(held, fits, read)), "");
        let error = refused(&program(held, 3 * fits, read));
        assert!(error.contains("hold more than 1000000 values"), "{error}");
    }
}
