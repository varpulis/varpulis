//! What the engine reads once, at load, is honoured as written or refused
//! there, with a message that names it, gives its line and says what is
//! accepted. `varpulis check` and the load give the same verdict and the
//! same message: every program below goes through both.

use varpulis_engine::{CompileOptions, Program, TimerClock};

/// Programs the load refuses, each with the text its message must hold
/// (the line and column, then the construct as written).
const REFUSED: &[(&str, &str, &str)] = &[
    // H17: a number has no unit; `.within(5)` was five minutes.
    (
        "stream S = A as a -> B as b\n    .within(5)\n    .emit(x: b.x)\n",
        "2:5:",
        "`.within(5)`",
    ),
    // H17: a `var` can change; it was five minutes too.
    (
        "var w = 5s\nstream S = A as a -> B as b\n    .within(w)\n    .emit(x: b.x)\n",
        "3:5:",
        "`.within(w)`",
    ),
    // H16: was zero.
    (
        "stream S = A\n    .watermark(out_of_order: 3)\n    .window(5s)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.watermark(out_of_order: 3)`",
    ),
    (
        "stream S = A\n    .watermark(out_of_order: 1s)\n    .allowed_lateness(2)\n    \
         .window(5s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "3:5:",
        "`.allowed_lateness(2)`",
    ),
    // M5: was a one-minute slide.
    (
        "stream S = A\n    .window(5s, policy: \"watermark\")\n    .aggregate(n: count())\n    \
         .emit(n: n)\n",
        "2:5:",
        "`policy: \"watermark\"`",
    ),
    // M6: was five minutes, a one-minute slide, a five-minute gap.
    (
        "stream S = A\n    .window(2.5)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(2.5)`",
    ),
    (
        "stream S = A\n    .window(5s, sliding: 2)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(N, sliding: 2)`",
    ),
    (
        "stream S = A\n    .window(2, sliding: 1s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(N, sliding: 1s)`",
    ),
    (
        "stream S = A\n    .partition_by(k)\n    .window(session: 5)\n    \
         .aggregate(n: count())\n    .emit(n: n)\n",
        "3:5:",
        "`.window(session: 5)`",
    ),
    // A slide longer than its window left the events between two windows
    // out of every one.
    (
        "stream S = A\n    .window(2s, sliding: 5s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(2s, sliding: 5s)`: a slide longer than the window",
    ),
    // R8: `.allowed_lateness()` drops input events, and a stream that reads
    // a stream reads none: it was never applied.
    (
        "stream W = A\n    .window(1s)\n    .aggregate(n: count())\n    .emit(n: n)\n\
         stream D = W\n    .allowed_lateness(0s)\n    .emit(m: n)\n",
        "6:5:",
        "`.allowed_lateness()` would not apply here",
    ),
    (
        "stream W = A\n    .where(x > 0)\n\
         stream D = merge(B, W)\n    .allowed_lateness(1s)\n    .emit(x: x)\n",
        "4:5:",
        "the stream `W` emits",
    ),
    // L8: a join without a time window kept its events a minute, whatever
    // the program said, and read no count, slide or session gap.
    (
        "stream S = join(A, B)\n    .on(A.k == B.k)\n    .emit(k: A.k)\n",
        "1:1:",
        "a join needs a time window",
    ),
    (
        "stream S = join(A, B)\n    .on(A.k == B.k)\n    .window(5m, sliding: 1m)\n    \
         .emit(k: A.k)\n",
        "3:5:",
        "a join needs a time window",
    ),
    // A window of zero length loaded and closed on every event, a count of 1.
    (
        "stream S = A\n    .window(0s)\n    .aggregate(n: count())\n    .emit(n: n)\n",
        "2:5:",
        "`.window(0s)`: a window of zero length",
    ),
    // A pattern's `within` that was not a literal did not parse, or bounded
    // nothing.
    (
        "pattern P = A as a -> B as b within 5\nstream S = P\n    .emit(x: b.x)\n",
        "1:1:",
        "`pattern P = ... within 5`",
    ),
    // M10: `delay:` was dropped and the timer fired with no delay.
    (
        "stream T = timer(10s, delay: 25s)\n    .emit(t: 1)\n",
        "Line 1, column 23:",
        "`delay:`",
    ),
    // A timer's period that is not a duration was one second.
    (
        "stream T = timer(5)\n    .emit(t: 1)\n",
        "1:1:",
        "`timer(5)`",
    ),
    // M7: a named argument was dropped and the sum was 0.
    (
        "stream S = A\n    .window(5s)\n    .aggregate(s: sum(field: x))\n    .emit(s: s)\n",
        "3:5:",
        "`field:`",
    ),
    // H18: the B events were emitted as the stream's own.
    (
        "stream S = A\n    .not(B)\n    .emit(x: x)\n",
        "2:5:",
        "`.not(B)`",
    ),
    // L2: the last one won, or the mode was dropped.
    (
        "stream S = A as a -> B as b\n    .within(10s)\n    .strict()\n    .stam()\n    \
         .emit(x: b.x)\n",
        "4:5:",
        "`.stam()` after `.strict()`",
    ),
    (
        "stream S = A as a -> B as b\n    .within(10s)\n    .partition_by(k)\n    \
         .partition_by(x)\n    .emit(x: b.x)\n",
        "4:",
        "`.partition_by()` is written twice",
    ),
    (
        "stream S = A as a -> B where k == a.k as b\n    .within(5s)\n    .within(1h)\n    \
         .emit(x: b.x)\n",
        "3:5:",
        "`.within()` is written twice",
    ),
    (
        "stream S = A\n    .strict()\n    .emit(k: k)\n",
        "2:5:",
        "`.strict()` on a stream with no sequence",
    ),
    // M11: the step's bound was never read.
    (
        "stream S = sequence(a: A, b: B .within(2s))\n    .emit(ak: a.k, bk: b.k)\n",
        "1:1:",
        "the `.within()` of step `b`",
    ),
    // H11: the emit acted on the match, whose events had no fields.
    (
        "stream S = A\n    .emit(k: k)\n    -> B as b\n    .within(10s)\n    .emit(x: b.x)\n",
        "2:5:",
        "`.emit()` is written before `->`",
    ),
    // A `.where()` before a `->` is the condition of the step it follows,
    // and reads that step's fields and the aliases of the steps before it.
    // Reading an alias it never passed (its own), or it stopped firing (a
    // later one, which main read on the match), with `check` saying ok.
    (
        "stream S = A as a\n    .where(a.x > 5)\n    -> B as b\n    .within(10s)\n    \
         .emit(x: b.x)\n",
        "2:5:",
        "reads `a`, that step's own alias",
    ),
    (
        "stream S = A as a\n    .where(b.x > 5)\n    -> B as b\n    .within(10s)\n    \
         .emit(ak: a.k, bx: b.x)\n",
        "2:5:",
        "reads `b`, which a later step binds",
    ),
    (
        "stream S = merge(A, B)\n    .where(x > 5)\n    -> C as c\n    .within(10s)\n    \
         .emit(cx: c.x)\n",
        "2:5:",
        "`merge(...)` is not a step that takes a condition",
    ),
    // A pattern's stream reads the pattern's `within`, not its own.
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P\n    .within(1s)\n    \
         .emit(x: b.x)\n",
        "3:5:",
        "reads pattern 'P'",
    ),
    // M4: the pattern's key replaced the stream's, with no word.
    (
        "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
         .partition_by(account)\n    .emit(ak: a.k)\n",
        "3:5:",
        "`.partition_by(account)` on a stream that reads pattern 'P', which is partitioned by \
         `user`",
    ),
    // H13: a named pattern read as a step, with an alias or beside another
    // source was taken as an event type that never comes.
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P -> C as c\n    .emit(x: c.x)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = P as p\n    .emit(x: 1)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = C as c\n    -> P\n    .within(5s)\n    \
         .emit(x: c.x)\n",
        "3:5:",
        "pattern 'P' is read as an event type here",
    ),
    (
        "pattern P = A as a -> B as b within 5s\nstream S = merge(P, C)\n    .emit(x: 1)\n",
        "2:1:",
        "pattern 'P' is read as an event type here",
    ),
    // H19: a step's `where` that reads an alias it cannot have never
    // passed.
    (
        "stream S = A as a\n    -> B where k == b.k as b\n    .within(10s)\n    .emit(k: a.k)\n",
        "2:5:",
        "reads `b.`: `b` is its own alias",
    ),
    (
        "stream S = A where k == b.k as a\n    -> B as b\n    .within(10s)\n    .emit(k: a.k)\n",
        "1:1:",
        "reads `b.`: `b` is bound by a later step",
    ),
    (
        "stream S = A\n    -> B where k == A.k as b\n    .within(10s)\n    .emit(k: b.k)\n",
        "2:5:",
        "reads `A.`: `A` is an event type",
    ),
    // H9: streams that read each other went round until a cap of ten.
    (
        "stream S1 = S2\n    .where(x > 0)\nstream S2 = S1\n    .where(x > 0)\nstream Out = A\n    \
         .emit(x: x)\n",
        "1:1:",
        "streams read each other in a circle: S1 -> S2 -> S1",
    ),
    // M2: a `.not()` clause, and the operators after the steps, read the
    // steps through their aliases. These read nothing: the `.not()` never
    // cancelled, the `.where()` never passed, the field was never emitted.
    (
        "stream S = A as a\n    -> B where k == a.k as b\n    .not(C where k == A.k)\n    \
         .within(10s)\n    .emit(ak: a.k)\n",
        "3:5:",
        "the `where` of `.not(C)` reads `A.`: `A` is an event type",
    ),
    (
        "stream S = A as a\n    .not(C where k == b.k)\n    -> B as b\n    -> D as d\n    \
         .within(10s)\n    .emit(ak: a.k)\n",
        "2:5:",
        "the `where` of `.not(C)` reads `b.`: `b` is bound by a later step",
    ),
    // N1: a `.not()` cancels a run in flight, and the step that ends the
    // match binds its alias only as the run ends. A `.not()` that read it
    // never cancelled a run: inline, through `sequence(...)`, through a
    // pattern, in a final `or`, and written before that step.
    (
        "stream S = A as a -> B where k == a.k as b\n    .not(C where k == b.k)\n    \
         .within(10s)\n    .emit(ak: a.k)\n",
        "2:5:",
        "the `where` of `.not(C)` reads `b.`: `b` is bound by the last step, which ends the match",
    ),
    (
        "stream S = sequence(a: A, b: B where k == a.k)\n    .not(C where k == b.k)\n    \
         .within(10s)\n    .emit(ak: a.k)\n",
        "2:5:",
        "the `where` of `.not(C)` reads `b.`: `b` is bound by the last step, which ends the match",
    ),
    (
        "pattern P = A as a -> B where k == a.k as b within 10s\nstream S = P\n    \
         .not(C where k == b.k)\n    .emit(ak: a.k)\n",
        "3:5:",
        "the `where` of `.not(C)` reads `b.`: `b` is bound by the last step, which ends the match",
    ),
    (
        "pattern P = A as a -> (B as b or E as e) within 10s\nstream S = P\n    \
         .not(D where k == b.k)\n    .emit(ak: a.k)\n",
        "3:5:",
        "the `where` of `.not(D)` reads `b.`: `b` is bound by the last step, which ends the match",
    ),
    (
        "stream S = A as a\n    .not(C where k == b.k)\n    -> B as b\n    .within(10s)\n    \
         .emit(ak: a.k)\n",
        "2:5:",
        "the `where` of `.not(C)` reads `b.`: `b` is bound by the last step, which ends the match",
    ),
    (
        "stream S = A as a\n    -> B as b\n    .within(10s)\n    .where(A.x > 1)\n    \
         .emit(ak: a.k)\n",
        "4:5:",
        "`.where()` after the last step reads `A.`: `A` is an event type",
    ),
    (
        "pattern P = A as a -> B as b within 10s\nstream S = P\n    .emit(bx: B.x)\n",
        "3:5:",
        "`.emit()` after the last step reads `B.`: `B` is an event type",
    ),
    // M5: the sequence compiler takes no `merge()` as a first step, and
    // dropped the `->`: the stream never fired.
    (
        "stream S = merge(A, B)\n    -> C as c\n    .within(10s)\n    .emit(cx: c.x)\n",
        "1:1:",
        "`merge(...)` is read as the first step of a sequence here",
    ),
    // L2: a stream and a pattern of one name: a reader took the one or the
    // other.
    (
        "stream S = P\n    .emit(x: x)\nstream P = C\n    .where(x > 0)\n\
         pattern P = A as a -> B as b within 10s\n",
        "5:1:",
        "'P' is declared as a stream and as a pattern",
    ),
    // A stream named like the type it reads reads its own events.
    (
        "stream Login = Login\n    .where(x > 0)\n    .emit(x: x)\n",
        "1:1:",
        "stream 'Login' reads its own name",
    ),
    // M7: a second argument that was not the expected literal fell back,
    // and one too many was dropped.
    (
        "stream S = A\n    .window(5s)\n    .aggregate(p: percentile(x, 95))\n    .emit(p: p)\n",
        "3:5:",
        "`percentile(x, 95)`: the quantile is a number from 0 to 1",
    ),
    (
        "stream S = A\n    .window(5s)\n    .aggregate(e: ema(x, 2.5))\n    .emit(e: e)\n",
        "3:5:",
        "`ema(x, 2.5)`: the period is a whole number of events above zero",
    ),
    (
        "stream S = A\n    .window(5s)\n    .aggregate(s: sum(x, 5))\n    .emit(s: s)\n",
        "3:5:",
        "`sum(x, 5)` does not take 2 arguments",
    ),
    // M12: a stream that reads S when S's events are `Alert` events.
    (
        "event A:\n    k: str\nevent Alert:\n    k: str\nstream S = A\n    .emit as Alert(k: k)\n\
         stream T = S\n    .emit(k: k)\n",
        "7:1:",
        "stream 'T' reads 'S', whose events are `Alert` events",
    ),
    // The same read in a step of the named pattern a stream reads.
    (
        "event A:\n    k: str\nevent B:\n    k: str\nevent Alert:\n    k: str\nstream S = A\n    \
         .emit as Alert(k: k)\npattern P = S as s -> B as b within 1m\nstream T = P\n    \
         .emit(k: s.k)\n",
        "10:1:",
        "pattern 'P', which stream 'T' reads, has a step that reads 'S', whose events are \
         `Alert` events",
    ),
    // M12: an emitted type a host could not tell the stream of.
    (
        "event A:\n    k: str\nevent Alert:\n    k: str\nstream S1 = A\n    .emit as Alert(k: k)\n\
         stream S2 = A\n    .emit as Alert(k: k)\n",
        "7:1:",
        "stream 'S2' emits `as Alert`, as 'S1' does",
    ),
    (
        "event A:\n    k: str\nstream Alert = A\n    .emit(k: k)\nstream S = A\n    \
         .emit as Alert(k: k)\n",
        "5:1:",
        "stream 'S' emits `as Alert`, and 'Alert' is a stream",
    ),
    // A3p: a stream that reads by its name a `.process()` stream, whose
    // events are the types its functions emit.
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit X(n: n)\nstream S = T\n    \
         .process(f(n))\nstream R = S\n    .emit(n: n)\n",
        "7:1:",
        "stream 'R' reads 'S', whose events are `X` events, which function 'f' emits in its \
         `.process()`",
    ),
    // Two types, emitted by a function the one `.process()` calls reaches,
    // read in a step of a named pattern.
    (
        "event T:\n    n: int\nfn g(n: int):\n    emit X(n: n)\n    emit Y(n: n)\nfn f(n: int):\n    \
         g(n)\nstream S = T\n    .process(f(n))\npattern P = S as s -> T as t within 1m\n\
         stream R = P\n    .emit(n: s.n)\n",
        "11:1:",
        "pattern 'P', which stream 'R' reads, has a step that reads 'S', whose events are `X` \
         and `Y` events, which function 'g' emits in its `.process()`",
    ),
    // A `.process()` whose functions emit nothing gives no event.
    (
        "event T:\n    n: int\nfn h(n: int) -> int:\n    return n + 1\nstream S = T\n    \
         .process(h(n))\nstream R = S\n    .emit(n: n)\n",
        "7:1:",
        "stream 'R' reads 'S', which gives no event: no function its `.process()` calls emits one",
    ),
    // Two streams whose functions emit one type, or one that emits it `as`.
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit X(n: n)\nstream S1 = T\n    \
         .process(f(n))\nstream S2 = T\n    .where(n > 0)\n    .process(f(n))\n",
        "7:1:",
        "streams 'S1' and 'S2' both give `X` events (function 'f' emits `X` in the `.process()` \
         of 'S1', and function 'f' emits `X` in the `.process()` of 'S2')",
    ),
    (
        "event T:\n    n: int\nevent X:\n    n: int\nfn f(n: int):\n    emit X(n: n)\n\
         stream S1 = T\n    .emit as X(n: n)\nstream S2 = T\n    .process(f(n))\n",
        "9:1:",
        "streams 'S1' and 'S2' both give `X` events ('S1' emits `as X`, and function 'f' emits \
         `X` in the `.process()` of 'S2')",
    ),
    // A type a function emits that is another stream's name.
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit Other(n: n)\nstream Other = T\n    \
         .emit(n: n)\nstream S = T\n    .process(f(n))\n",
        "7:1:",
        "function 'f' emits `Other` in the `.process()` of 'S', and 'Other' is a stream",
    ),
    // A type a function emits, or an `.emit as` names, that is a named
    // pattern's name: a stream that reads that name reads the pattern.
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit P(n: n)\npattern P = T as a -> T as b within \
         5s\nstream S = T\n    .process(f(n))\nstream R = P\n    .emit(n: a.n)\n",
        "6:1:",
        "function 'f' emits `P` in the `.process()` of 'S', and 'P' is a pattern",
    ),
    (
        "event T:\n    n: int\npattern P = T as a -> T as b within 5s\nstream S = T\n    \
         .emit as P(n: n)\nstream R = P\n    .emit(n: a.n)\n",
        "4:1:",
        "stream 'S' emits `as P`, and 'P' is a pattern",
    ),
    // Streams that read each other in a circle through a function's `emit`:
    // one stream, then two.
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit X(n: n)\nstream S = X\n    \
         .process(f(n))\n",
        "5:1:",
        "stream 'S' reads `X`, which function 'f' emits in its `.process()`: its own events",
    ),
    (
        "event T:\n    n: int\nfn f(n: int):\n    emit X(n: n)\nfn g(n: int):\n    emit Y(n: n)\n\
         stream S = merge(T, Y)\n    .process(f(n))\nstream R = X\n    .process(g(n))\n",
        "9:1:",
        "streams read each other in a circle: R -> S -> R",
    ),
    // M15: a closure that ends the pattern, under `.longest()` or
    // `.subsets()`, gives its match when its `within` passes. With none,
    // nothing ends it: the stream never emitted.
    (
        "stream S = A as a -> all B as b\n    .longest()\n    .emit(n: count(b))\n",
        "2:5:",
        "`.longest()` on `all B`, which ends the pattern, with no `.within()`",
    ),
    (
        "pattern P = A as a -> all B as b\nstream S = P\n    .subsets()\n    .emit(x: a.x)\n",
        "3:5:",
        "`.subsets()` on `all B`, which ends the pattern, with no `within` in `pattern P = ...`",
    ),
    // The same closure under `.each()` or `.stnm()`: its runs never closed,
    // and past the run cap every new start was dropped.
    (
        "stream S = A as a\n    -> all B as b\n    .emit(n: count(b))\n",
        "2:5:",
        "`all B`, which ends the pattern, with no `.within()`: nothing ends the closure, so \
         its runs never close",
    ),
    (
        "stream S = A as a\n    -> all B as b\n    .stnm()\n    .emit(n: count(b))\n",
        "2:5:",
        "`all B`, which ends the pattern, with no `.within()`",
    ),
    (
        "pattern P = A as a -> all B as b\nstream S = P\n    .emit(x: a.x)\n",
        "2:1:",
        "`all B`, which ends the pattern, with no `within` in `pattern P = ...`",
    ),
    // Under `.strict()` a closure ends at the first event it refuses, and
    // refuses none with no condition when the pattern reads only its type.
    (
        "stream S = B as first -> all B as b\n    .strict()\n    .longest()\n    \
         .emit(n: count(b))\n",
        "3:5:",
        "it has no condition and the pattern reads no type but `B`",
    ),
    // A named pattern takes its `within` in its declaration: a `.within()`
    // on the stream that reads it is not read (E020), and ends nothing.
    (
        "pattern P = A as a -> all B as b\nstream S = P\n    .within(1m)\n    .emit(x: a.x)\n",
        "2:1:",
        "hint: add `within ...` to `pattern P = ...`: each run ends when it passes",
    ),
    // With no mode written, a pattern with a trend takes `.longest()`: the
    // closure that ends it would give its match when its `within` passes.
    (
        "stream S = A as a\n    -> all B where x > b.x as b\n    -> all C as c\n    \
         .emit(n: count(c))\n",
        "3:5:",
        "`all C`, which ends the pattern, with no `.within()`: nothing ends the closure, so \
         the stream never emits",
    ),
    // H28: the stream outputs each event `.emit()` makes, as it makes it.
    // What came after acted on nothing it output: `.where(p == 999)` let
    // every event through, and a second `.emit()` output a second event.
    (
        "stream S = A\n    .emit(p: x)\n    .where(p == 999)\n",
        "3:5:",
        "`.where()` after `.emit()` acts on nothing the stream outputs",
    ),
    (
        "stream S = A as a -> B as b\n    .within(1m)\n    .emit(p: a.x, q: b.x)\n    \
         .where(p == q)\n",
        "4:5:",
        "`.where()` after `.emit()`",
    ),
    (
        "stream S = A\n    .emit(p: x)\n    .emit(q: x)\n",
        "3:5:",
        "`.emit()` is written twice",
    ),
    (
        "stream S = A\n    .emit(p: x)\n    .window(5)\n    .aggregate(n: count())\n",
        "3:5:",
        "`.window()` after `.emit()`",
    ),
    // `first(b.x)` on a closure had no value: the field was dropped from
    // the emit. `first(b).x` reads the field of the closure's first event. So
    // it is where the field is declared as no list.
    (
        "event A:\n    x: int\nevent B:\n    x: int\nstream S = A as a -> all B as b\n    .within(10s)\n    .longest()\n    \
         .emit(n: count(b), f: first(b.x))\n",
        "8:5:",
        "reads `first(b.x)`, which has no value",
    ),
    (
        "event A:\n    x: int\nevent B:\n    x: int\nstream S = A as a -> all B as b\n    .within(10s)\n    .longest()\n    \
         .where(last(b.x) > 3)\n    .emit(n: count(b))\n",
        "8:5:",
        "reads `last(b.x)`, which has no value",
    ),
    (
        "event A:\n    x: int\nevent B:\n    x: int\npattern P = A as a -> all B as b within 10s\nstream S = P\n    .longest()\n    \
         .emit(l: last(b.x) + 1)\n",
        "8:5:",
        "hint: read the field of that event: `last(b).x`",
    ),
    // The same on a step that takes one event.
    (
        "event A:\n    x: int\nevent B:\n    x: int\nstream S = A as a -> B as b\n    .within(10s)\n    .emit(f: first(b.x))\n",
        "7:5:",
        "reads `first(b.x)`, which has no value",
    ),
    // What `check` refused and the load ran: a function the engine does not
    // know has no value.
    (
        "stream S = A\n    .emit(t: now())\n",
        "2:5:",
        "unknown function 'now'",
    ),
    // M3, L4: an operation on literals that has no value wrapped, or made
    // the constant folder panic in a debug build (E062).
    (
        "stream S = A\n    .emit(v: 9223372036854775807 + 1)\n",
        "2:5:",
        "`9223372036854775807 + 1` has no value: the result is past the 64-bit integers",
    ),
    (
        "stream S = A\n    .where(x > 2 ** 70)\n    .emit(x: x)\n",
        "2:5:",
        "`2 ** 70` has no value",
    ),
    (
        "stream S = A\n    .where(x > -(-9223372036854775807 - 1))\n    .emit(x: x)\n",
        "2:5:",
        "has no value: `-` negates an integer or a float",
    ),
    (
        "stream S = A\n    .emit(v: x + (1 << 64))\n",
        "2:5:",
        "`1 << 64` has no value: an integer shifts by 0 to 63 places",
    ),
    (
        "const D = 5s + 1\nstream S = A\n    .emit(v: D)\n",
        "1:1:",
        "`5s + 1` has no value",
    ),
    // H21: `is` compares with `null`, and nothing else (E063).
    (
        "stream S = A\n    .where(x is 3)\n    .emit(x: x)\n",
        "2:5:",
        "`x is 3`: `is` compares with `null` only",
    ),
    // L1: a match holds `a.b_x` and `a_b.x` under one name, and the one
    // written last was read for both (E047).
    (
        "stream M = A as a -> B as a_b\n    .within(10s)\n    .emit(v: a.b_x, w: a_b.x)\n",
        "1:1:",
        "aliases `a` and `a_b` collide: `a.b_x` and `a_b.x` are one field of the match",
    ),
    (
        "pattern P = A as x -> B as x_y within 10s\nstream S = P\n    .emit(v: x_y.z)\n",
        "1:1:",
        "aliases `x` and `x_y` collide",
    ),
    // H43: an output carries the event's time under `timestamp`, and left
    // out a field of that name (E048).
    (
        "stream S = A as a -> B as b\n    .within(1m)\n    .emit(timestamp: a.ts, y: b.x)\n",
        "3:11:",
        "`.emit()` names a field `timestamp`, which the output would leave out",
    ),
    (
        "stream S = A\n    .window(1m)\n    .aggregate(n: count(), timestamp: last(ts))\n    \
         .emit(n: n)\n",
        "3:28:",
        "`.aggregate()` names a field `timestamp`",
    ),
    // M39: of two output fields with one name, the last was kept (E049).
    (
        "stream S = A\n    .emit(y: x, y: 7)\n",
        "2:17:",
        "`.emit()` names two fields `y`: the output would keep the last",
    ),
    (
        "event Alert:\n    y: int\n\nstream S = A\n    .emit as Alert(y: x, `y`: 7)\n",
        "5:26:",
        "`.emit as Alert()` names two fields `y`",
    ),
    // A closure is a step of a sequence: `all A as b` with no `->` ran as
    // a plain stream, so `count(b)` and `b.x` had no value.
    (
        "stream T = all A as b\n    .emit(n: count(b), x: b.x)\n",
        "1:1:",
        "`all A` on a stream with no `->` has no meaning",
    ),
    // L9: E024 was decided on the stream's source alone, so a sequence that
    // reads in a later step a stream that emits, or a named pattern that
    // reads a stream, loaded and dropped nothing of what that stream sends.
    (
        "stream W = A\n    .where(x > 0)\n    .emit(x: x)\nstream S = B as b -> W as w\n    \
         .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n",
        "6:5:",
        "the stream `W` emits",
    ),
    (
        "stream W = A\n    .where(x > 0)\n    .emit(x: x)\npattern P = B as b -> W as w within 10s\n\
         stream S = P\n    .allowed_lateness(1s)\n    .emit(x: w.x)\n",
        "6:5:",
        "the stream `W` emits",
    ),
    // M8: a timestamp literal that is no time was moved to one:
    // `@2026-02-31` was 3 March, `@2026-13-01` December.
    (
        "stream S = A\n    .where(ts > @2026-02-31)\n    .emit(x: x)\n",
        "Line 2, column 17:",
        "`@2026-02-31` is not a time: 2026-02 has 28 days",
    ),
    (
        "stream S = A\n    .where(ts > @2026-13-01T10:00:00Z)\n    .emit(x: x)\n",
        "Line 2, column 17:",
        "month 13 is not one of the 12",
    ),
];

#[test]
fn check_and_load_refuse_the_same_programs_with_the_same_message() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    // Every program is tried, and every one that fails is listed.
    let mut failures = Vec::new();
    for (vpl, at, construct) in REFUSED {
        let checked = Program::check_with(vpl, &options)
            .err()
            .map(|e| e.to_string());
        let loaded = Program::compile_with(vpl, &options)
            .err()
            .map(|e| e.to_string());
        match (checked, loaded) {
            (None, _) => failures.push(format!("`check` accepts:\n{vpl}")),
            (_, None) => failures.push(format!("the load accepts:\n{vpl}")),
            (Some(checked), Some(loaded)) if checked != loaded => failures.push(format!(
                "`check` says\n{checked}\nthe load says\n{loaded}\n{vpl}"
            )),
            (_, Some(loaded)) if !(loaded.contains(at) && loaded.contains(construct)) => {
                failures.push(format!(
                    "the message does not say `{at}` and `{construct}`:\n{loaded}\n{vpl}"
                ));
            }
            _ => {}
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// What a `.process()` gives, read as it is given, loads: the types its
/// functions emit, which no event declares; the stream's name once an
/// operator after the `.process()` builds events under it; a function that
/// emits the stream's own name; one function shared by streams that end
/// with `.emit()`, and by such a stream and one whose results the function
/// makes, in either order; and a function that emits nothing, shared by
/// the functions of two streams.
#[test]
fn the_working_forms_of_what_a_process_refuses_load() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let head = "event T:\n    n: int\nevent Z:\n    n: int\nfn f(n: int):\n    emit X(n: n)\n    \
                emit Y(n: n)\n";
    for streams in [
        "stream S = T\n    .process(f(n))\nstream R = merge(X, Y)\n    .emit(n: n)\n",
        "stream S = T\n    .process(f(n))\n    .where(n > 0)\nstream R = X\n    .emit(n: n)\n",
        "stream S = T\n    .process(f(n))\n    .emit(n: n)\nstream R = S\n    .emit(n: n)\n",
        "stream S = T\n    .process(f(n))\n    .emit as Z(n: n)\nstream R = Z\n    .emit(n: n)\n",
        "stream S = T\n    .process(f(n))\n    .window(1m)\n    .aggregate(n: count())\n\
         stream R = S\n    .emit(n: n)\n",
        "stream S1 = T\n    .process(f(n))\n    .emit(n: n)\nstream S2 = T\n    .process(f(n))\n    \
         .emit(n: n)\n",
        "stream S1 = T\n    .process(f(n))\n    .emit(n: n)\nstream S2 = T\n    .process(f(n))\n\
         stream R = Y\n    .emit(n: n)\n",
        "stream S2 = T\n    .process(f(n))\nstream S1 = T\n    .process(f(n))\n    .emit(n: n)\n\
         stream R = Y\n    .emit(n: n)\n",
        "fn h(n: int) -> int:\n    return n + 1\nfn g1(n: int):\n    emit X1(n: h(n))\n\
         fn g2(n: int):\n    emit X2(n: h(n))\nstream S1 = T\n    .process(g1(n))\n\
         stream S2 = T\n    .process(g2(n))\nstream R = merge(X1, X2)\n    .emit(n: n)\n",
    ] {
        let vpl = format!("{head}{streams}");
        if let Err(e) = Program::compile_with(&vpl, &options) {
            panic!("{e}\n{vpl}");
        }
    }
    let own = "event T:\n    n: int\nfn f(n: int):\n    emit S(n: n)\nstream S = T\n    \
               .process(f(n))\nstream R = S\n    .emit(n: n)\n";
    if let Err(e) = Program::compile_with(own, &options) {
        panic!("{e}\n{own}");
    }
}

/// The hint for a stream that reads by its name a stream whose results do
/// not carry it says what to read where it reads that stream, and keeps
/// what else it reads: in a `merge()`, a `join()`, a sequence, a `.not()`
/// and a named pattern's step, for a `.process()` stream and an `.emit as`
/// stream alike. A stream that reads it as its whole source is told what to
/// read in its place.
#[test]
fn the_hint_keeps_the_readers_other_inputs() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let head = "event T:\n    n: int\nevent U:\n    n: int\nevent Z:\n    n: int\nfn f(n: int):\n    \
                emit X(n: n)\n    emit Y(n: n)\nstream S = T\n    .process(f(n))\nstream E = T\n    \
                .emit as Z(n: n)\n";
    let mut failures = Vec::new();
    for (reader, made, emitted) in [
        (
            "stream R = merge({read}, U)\n    .emit(n: n)\n",
            "in its `merge()`, read `X` and `Y` where it reads 'S'",
            "in its `merge()`, read `Z` where it reads 'E'",
        ),
        (
            "stream R = join({read}, U)\n    .on({read}.n == U.n)\n    .window(5s)\n    \
             .emit(a: U.n)\n",
            "in its `join()`, read `X` or `Y` where it reads 'S'",
            "in its `join()`, read `Z` where it reads 'E'",
        ),
        (
            "stream R = U as u\n    -> {read} as s\n    .within(5s)\n    .emit(a: u.n)\n",
            "in its sequence, read `X` or `Y` where it reads 'S'",
            "in its sequence, read `Z` where it reads 'E'",
        ),
        (
            "stream R = {read} as s\n    -> U as u\n    .within(5s)\n    .emit(a: u.n)\n",
            "in its sequence, read `X` or `Y` where it reads 'S'",
            "in its sequence, read `Z` where it reads 'E'",
        ),
        (
            "stream R = U as u\n    -> U as v\n    .within(5s)\n    .not({read})\n    \
             .emit(a: u.n)\n",
            "in its `.not()`, read `X` or `Y` where it reads 'S'",
            "in its `.not()`, read `Z` where it reads 'E'",
        ),
        (
            "pattern P = U as u -> {read} as s within 5s\nstream R = P\n    .emit(a: u.n)\n",
            "in pattern 'P', read `X` or `Y` where it reads 'S'",
            "in pattern 'P', read `Z` where it reads 'E'",
        ),
        (
            "stream R = {read}\n    .emit(n: n)\n",
            "read the types it gives: `stream R = merge(X, Y)`",
            "read `Z`: `stream R = Z`",
        ),
    ] {
        for (read, want) in [("S", made), ("E", emitted)] {
            let vpl = format!("{head}{}", reader.replace("{read}", read));
            let said = match Program::compile_with(&vpl, &options) {
                Ok(_) => {
                    failures.push(format!("loads:\n{vpl}"));
                    continue;
                }
                Err(e) => e.to_string(),
            };
            let hint = said
                .lines()
                .skip_while(|l| !l.contains("error[E043]"))
                .find_map(|l| l.trim_start().strip_prefix("hint: "))
                .unwrap_or("");
            if hint != want {
                failures.push(format!("hint `{hint}`, not `{want}`:\n{said}\n{vpl}"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// A stream that reads by its name a stream whose `.process()` reaches a
/// function another stream's `.process()` reaches too is told every type
/// the function may emit, directly or through the functions it calls, and
/// what to read in their place, whichever of the two streams is written
/// first. When the function emits the stream's own name too, the reader
/// reads those events, and is told nothing.
#[test]
fn a_reader_of_a_stream_that_shares_a_function_is_told_every_type() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let s1 = "stream S1 = T\n    .process(f(n))\n";
    let s2 = "stream S2 = T\n    .where(n > 0)\n    .process(f(n))\n";
    let hint = "read the types it gives: `stream R = merge(X, Y)`";
    let mut failures = Vec::new();
    for (functions, want) in [
        (
            "fn f(n: int):\n    emit X(n: n)\n    emit Y(n: n)\n",
            Some((
                "stream 'R' reads 'S2', whose events are `X` and `Y` events, which function 'f' \
                 emits in its `.process()`",
                hint,
            )),
        ),
        (
            "fn g(n: int):\n    emit X(n: n)\n    emit Y(n: n)\nfn f(n: int):\n    g(n)\n",
            Some((
                "stream 'R' reads 'S2', whose events are `X` and `Y` events, which function 'g' \
                 emits in its `.process()`",
                hint,
            )),
        ),
        ("fn f(n: int):\n    emit X(n: n)\n    emit S2(n: n)\n", None),
    ] {
        for (first, second) in [(s1, s2), (s2, s1)] {
            let vpl = format!(
                "event T:\n    n: int\n{functions}{first}{second}stream R = S2\n    .emit(n: n)\n"
            );
            let said = match Program::compile_with(&vpl, &options) {
                Ok(_) => {
                    failures.push(format!("loads:\n{vpl}"));
                    continue;
                }
                Err(e) => e.to_string(),
            };
            // R's message, and the hint that follows it.
            let mut lines = said
                .lines()
                .skip_while(|l| !l.contains("stream 'R' reads 'S2'"));
            let told = lines.next().map(|message| {
                let hint = lines
                    .find_map(|l| l.trim_start().strip_prefix("hint: "))
                    .unwrap_or("");
                (message, hint)
            });
            match (told, want) {
                (None, None) => {}
                (Some((message, hint)), Some((m, h))) if message.contains(m) && hint == h => {}
                _ => failures.push(format!("not told {want:?}:\n{said}\n{vpl}")),
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// What the checks of PR 5 refuse, written so that it has a value or a
/// meaning, loads.
#[test]
fn the_working_forms_of_what_pr_5_refuses_load() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    for vpl in [
        // An operation on a field has no value on an event, and is not
        // refused (E062 is for literals).
        "stream S = A\n    .emit(v: x + 9223372036854775807, w: x << 64, z: 7 / x)\n",
        "stream S = A\n    .where(x is not null and y is null)\n    .emit(x: x)\n",
        // `ab` and `b_a` are not an alias followed by `_` (E047).
        "stream M = A as a -> B as ab -> C as b_a\n    .within(10s)\n    .emit(v: ab.x)\n",
        // A closure between two steps.
        "stream T = X as x -> all A as b -> Y as y\n    .within(1m)\n    .emit(n: count(b))\n",
        // A sequence of input events may drop the late ones.
        "stream S = A as a -> B as b\n    .within(10s)\n    .allowed_lateness(1s)\n    .emit(x: b.x)\n",
        "stream S = A\n    .where(ts > @2024-02-29T23:59:59+05:30)\n    .emit(x: x)\n",
    ] {
        if let Err(e) = Program::compile_with(vpl, &options) {
            panic!("{e}\n{vpl}");
        }
    }
}

/// H43 and M39: a field named as E048's hint says carries its value next
/// to the output's `timestamp`, and `event_type:` still sets the output's
/// type.
#[test]
fn an_output_field_named_otherwise_than_timestamp_carries_its_value() {
    let out = emits(
        "stream S = A as a -> B as b\n    .within(1m)\n    .emit(event_time: a.at, y: b.x)\n",
        &[
            ("A", 0, r#""at":"2026-03-01T10:00:00Z""#),
            ("B", 5, r#""x":3"#),
        ],
    );
    assert_eq!(
        out,
        vec![serde_json::json!({"event_time": "2026-03-01T10:00:00Z", "y": 3})]
    );
    let mut program = Program::compile("stream S = A\n    .emit(event_type: \"Z\", y: x)\n")
        .unwrap_or_else(|e| panic!("{e}"));
    let out = program
        .feed_json("A", br#"{"ts":1700000000000,"x":1}"#)
        .unwrap();
    assert_eq!(
        out.iter()
            .map(|e| e.to_json()["event_type"].clone())
            .collect::<Vec<_>>(),
        vec![serde_json::json!("Z")]
    );
}

/// Review R4: every operator of E023's refused arm, written after
/// `.emit()`, is refused by `check` and the load alike. R5: so is
/// `.partition_by()` on a stream without a sequence, where it partitioned
/// nothing.
#[test]
fn every_operator_that_computes_is_refused_after_emit() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let mut failures = Vec::new();
    for (op, name) in [
        (".where(p > 1)", ".where()"),
        (".select(q: p)", ".select()"),
        (".window(5)", ".window()"),
        (".aggregate(n: count())", ".aggregate()"),
        (".having(p > 1)", ".having()"),
        (".process(f(p))", ".process()"),
        (".pattern(burst: events => events.len() > 5)", ".pattern()"),
        (".on(A.x == B.x)", ".on()"),
        (".partition_by(k)", ".partition_by()"),
    ] {
        let vpl = format!("stream S = A\n    .emit(p: x)\n    {op}\n");
        let said = format!("`{name}` after `.emit()` acts on nothing the stream outputs");
        let checked = Program::check_with(&vpl, &options)
            .err()
            .map(|e| e.to_string());
        let loaded = Program::compile_with(&vpl, &options)
            .err()
            .map(|e| e.to_string());
        for (who, refusal) in [("`check`", checked), ("the load", loaded)] {
            match refusal {
                None => failures.push(format!("{who} accepts:\n{vpl}")),
                Some(e) if !(e.contains("3:5:") && e.contains(&said)) => {
                    failures.push(format!("{who} does not say `{said}`:\n{e}\n{vpl}"));
                }
                Some(_) => {}
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n---\n"));
}

/// After `.emit()` come what acts on the emitted events, and what the
/// engine reads once wherever it is written: `.partition_by()` included in
/// a sequence, whose runs it partitions.
#[test]
fn what_acts_on_the_emitted_events_may_follow_emit() {
    for vpl in [
        "stream S = A\n    .emit(p: x)\n    .print()\n",
        "stream S = A\n    .emit(p: x)\n    .log(level: \"info\", message: \"s\")\n",
        "stream S = A\n    .emit(p: x)\n    .alert(message: \"p {p}\")\n",
        "connector Bus = nats (\n    url: \"nats://127.0.0.1:1\"\n)\n\
         stream S = A\n    .emit(p: x)\n    .print(\"got\", p)\n    .log(level: \"info\")\n    \
         .to(Bus, topic: \"t\")\n",
        "stream S = A as a -> B as b\n    .emit(x: b.x)\n    .within(5s)\n",
        "stream S = A as a -> B as b\n    .within(5s)\n    .emit(x: b.x)\n    .not(C)\n",
        "stream S = A as a -> B as b\n    .within(5s)\n    .emit(x: b.x)\n    .partition_by(k)\n",
    ] {
        if let Err(e) = Program::check(vpl) {
            panic!("`check` refuses: {e}\n{vpl}");
        }
        if let Err(e) = Program::compile(vpl) {
            panic!("the load refuses: {e}\n{vpl}");
        }
    }
}

/// E046 refuses `first(b.x)` alone: `first(b).x` reads the field of the
/// first event `b` took, and a window's `first(x)` over the matches is the
/// window's own.
#[test]
fn first_of_a_step_then_its_field_loads() {
    let vpl = "stream S = A as a -> all B as b\n    .within(10s)\n    .longest()\n    \
               .emit(f: first(b).x, l: last(b).x, m: max(b.x))\n";
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut out = Vec::new();
    for (ty, secs, x) in [("A", 0, 0), ("B", 1, 5), ("B", 2, 7), ("A", 20, 1)] {
        let json = format!(
            "{{\"ts\":{},\"x\":{x}}}",
            1_700_000_000_000_i64 + secs * 1000
        );
        out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    let out: Vec<serde_json::Value> = out.iter().map(|e| e.to_json()).collect();
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(
        (&out[0]["f"], &out[0]["l"]),
        (&serde_json::json!(5), &serde_json::json!(7)),
        "{out:?}"
    );
    let windowed = "stream M = A as a -> B as b\n    .within(10s)\n    .emit(bx: b.x)\n\
                    stream S = M\n    .window(1m)\n    .aggregate(f: first(bx))\n    .emit(f: f)\n";
    if let Err(e) = Program::compile(windowed) {
        panic!("the load refuses: {e}\n{windowed}");
    }
}

/// A closure that ends the pattern loads when something ends it: a
/// `.within()`, a trend, or under `.strict()` an event it refuses.
#[test]
fn a_closure_that_ends_the_pattern_loads_when_something_ends_it() {
    for vpl in [
        "stream S = A as a -> all B as b\n    .within(1s)\n    .emit(n: count(b))\n",
        "stream S = A as a -> all B.increasing(x) as b\n    .emit(n: count(b))\n",
        "stream S = A as a -> all B as b\n    .strict()\n    .emit(n: count(b))\n",
        "stream S = B as first -> all B where x > 0 as b\n    .strict()\n    \
         .emit(n: count(b))\n",
        "stream S = B as first -> all B as b\n    .strict()\n    .not(C)\n    \
         .emit(n: count(b))\n",
        "pattern P = A as a -> all B as b within 1s\nstream S = P\n    .emit(x: a.x)\n",
    ] {
        if let Err(e) = Program::check(vpl) {
            panic!("`check` refuses: {e}\n{vpl}");
        }
        if let Err(e) = Program::compile(vpl) {
            panic!("the load refuses: {e}\n{vpl}");
        }
    }
    // Under `.strict()` the next A ends the closure, with its two Bs.
    let strict = "stream S = A as a -> all B as b\n    .strict()\n    .longest()\n    \
                  .emit(ax: a.x, n: count(b))\n";
    let events = [
        ("A", 0, r#""x":1"#),
        ("B", 1, r#""x":5"#),
        ("B", 2, r#""x":6"#),
        ("A", 5, r#""x":2"#),
    ];
    assert_eq!(
        emits(strict, &events),
        vec![serde_json::json!({"ax": 1, "n": 2})]
    );
    // With a `.within()`, one match per pair: each run ends before the next.
    let bounded = "stream S = A as a -> all B as b\n    .within(1s)\n    \
                   .emit(ax: a.x, n: count(b))\n";
    let pairs: Vec<(&str, i64, String)> = (0..300_i64)
        .flat_map(|i| {
            [
                ("A", 2 * i, format!(r#""x":{i}"#)),
                ("B", 2 * i + 1, format!(r#""x":{i}"#)),
            ]
        })
        .collect();
    let events: Vec<(&str, i64, &str)> =
        pairs.iter().map(|(t, s, f)| (*t, *s, f.as_str())).collect();
    let out = emits(bounded, &events);
    assert_eq!(out.len(), 300);
    assert!(out
        .iter()
        .enumerate()
        .all(|(i, m)| *m == serde_json::json!({"ax": i, "n": 1})));
}

/// What the program emits over `events` (`(type, seconds, fields)`).
fn emits(vpl: &str, events: &[(&str, i64, &str)]) -> Vec<serde_json::Value> {
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    let mut out = Vec::new();
    for (ty, secs, fields) in events {
        let sep = if fields.is_empty() { "" } else { "," };
        let json = format!(
            "{{\"ts\":{}{sep}{fields}}}",
            1_700_000_000_000 + secs * 1000
        );
        out.extend(program.feed_json(ty, json.as_bytes()).unwrap());
    }
    out.extend(program.end_of_input().unwrap());
    out.iter()
        .map(|e| {
            let mut json = e.to_json();
            if let Some(map) = json.as_object_mut() {
                map.remove("timestamp");
                map.remove("event_type");
            }
            json
        })
        .collect()
}

/// `2 * 5s` is ten seconds: a pair nine seconds apart matches, one eleven
/// seconds apart does not.
#[test]
fn a_constant_duration_expression_is_honoured() {
    for bound in ["2 * 5s", "W + W", "2 * W"] {
        let vpl = format!(
            "const W = 5s\nstream S = A as a -> B as b\n    .within({bound})\n    .emit(x: b.x)\n"
        );
        let out = emits(
            &vpl,
            &[
                ("A", 0, ""),
                ("B", 9, r#""x":1"#),
                ("A", 100, ""),
                ("B", 111, r#""x":2"#),
            ],
        );
        assert_eq!(out, vec![serde_json::json!({"x": 1})], "{bound}");
    }
}

/// A pattern's `within` may be a constant, as a stream's may.
#[test]
fn a_pattern_within_may_be_a_constant() {
    let vpl =
        "const W = 5s\npattern P = A as a -> B as b within W\nstream S = P\n    .emit(x: b.x)\n";
    let out = emits(
        vpl,
        &[
            ("A", 0, ""),
            ("B", 4, r#""x":1"#),
            ("A", 100, ""),
            ("B", 106, r#""x":2"#),
        ],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 1})]);
}

/// A pattern's `within` that is an expression is evaluated at load, as a
/// stream's is: `2 * 5s` bounds the pattern at ten seconds.
#[test]
fn a_pattern_within_expression_is_evaluated() {
    let vpl = "pattern P = A as a -> B as b within 2 * 5s\nstream S = P\n    .emit(x: b.x)\n";
    let out = emits(
        vpl,
        &[
            ("A", 0, ""),
            ("B", 9, r#""x":1"#),
            ("A", 100, ""),
            ("B", 111, r#""x":2"#),
        ],
    );
    assert_eq!(out, vec![serde_json::json!({"x": 1})]);
}

/// M6: a constant that holds a duration expression, or arithmetic on
/// another constant, is that duration; it was refused as if it were a
/// `var`, and main ran it with a default.
#[test]
fn a_constant_that_holds_a_duration_expression_is_honoured() {
    for consts in ["const W = 2 * 5s", "const V = 5s\nconst W = V * 2"] {
        let vpl = format!(
            "{consts}\nstream S = A as a -> B where k == a.k as b\n    .within(W)\n    \
             .emit(x: b.x)\n"
        );
        let out = emits(
            &vpl,
            &[
                ("A", 0, r#""k":"u""#),
                ("B", 8, r#""k":"u","x":1"#),
                ("A", 100, r#""k":"w""#),
                ("B", 111, r#""k":"w","x":2"#),
            ],
        );
        assert_eq!(out, vec![serde_json::json!({"x": 1})], "{consts}");
    }
    // One that is computed by a call is refused where it is declared.
    let err = Program::check(
        "const W = max(5s, 10s)\nstream S = A as a -> B as b\n    \
                              .within(W)\n    .emit(x: b.x)\n",
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains(
            "1:1: error[E055] `W` has no value where it is read: it is computed by `max(5s, 10s)`"
        ),
        "{err}"
    );
    assert_eq!(err.matches("error[").count(), 1, "{err}");
}

/// M1: a `.where()` written after a step and before the next `->` is that
/// step's condition, the `all` first step's included. Both never passed.
#[test]
fn a_where_before_an_arrow_filters_the_step_it_follows() {
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u","x":10"#),
        ("B", 1, r#""k":"u","x":20"#),
        ("C", 2, r#""k":"u","x":30"#),
        ("A", 3, r#""k":"v","x":1"#),
        ("B", 4, r#""k":"v","x":2"#),
        ("C", 5, r#""k":"v","x":3"#),
    ];
    let later = "stream S = A as a -> B as b\n    .where(x > 5)\n    -> C as c\n    \
                 .within(10s)\n    .emit(ak: a.k, cx: c.x)\n";
    assert_eq!(
        emits(later, events),
        vec![serde_json::json!({"ak": "u", "cx": 30})]
    );
    let all = "stream S = all A as a\n    .where(x > 5)\n    -> C as c\n    .within(10s)\n    \
               .emit(cx: c.x)\n";
    let unfiltered = all.replace("    .where(x > 5)\n", "");
    assert_eq!(emits(&unfiltered, events).len(), 2);
    assert_eq!(emits(all, events), vec![serde_json::json!({"cx": 30})]);
    // With two steps before it, it filters the latest, C: the run whose C
    // passes emits, the one whose B passes does not.
    let third = "stream S = A as a -> B as b -> C as c\n    .where(x > 5)\n    -> D as d\n    \
                 .within(20s)\n    .emit(ak: a.k)\n";
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u","x":1"#),
        ("B", 1, r#""k":"u","x":1"#),
        ("C", 2, r#""k":"u","x":10"#),
        ("D", 3, r#""k":"u","x":1"#),
        ("A", 10, r#""k":"v","x":1"#),
        ("B", 11, r#""k":"v","x":10"#),
        ("C", 12, r#""k":"v","x":1"#),
        ("D", 13, r#""k":"v","x":1"#),
    ];
    assert_eq!(emits(third, events), vec![serde_json::json!({"ak": "u"})]);
}

/// N2: a `.where()` before a `->` reads the aliases of the steps before
/// the step it follows, as that step's own `where` does.
#[test]
fn a_where_before_an_arrow_reads_the_aliases_of_earlier_steps() {
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u","x":1"#),
        ("B", 1, r#""k":"v","x":2"#),
        ("B", 2, r#""k":"u","x":3"#),
        ("C", 3, r#""k":"u","x":4"#),
    ];
    let moved = "stream S = A as a -> B as b\n    .where(k == a.k)\n    -> C as c\n    \
                 .within(10s)\n    .emit(bx: b.x)\n";
    let written = "stream S = A as a -> B where k == a.k as b -> C as c\n    .within(10s)\n    \
                   .emit(bx: b.x)\n";
    assert_eq!(emits(moved, events), vec![serde_json::json!({"bx": 3})]);
    assert_eq!(emits(moved, events), emits(written, events));
}

/// H14: a partition key written with an alias is read on every step's
/// event (windows-aggregations.md, "Partition By"): a step whose declared
/// event has no such field joins no partition, and is warned about (W035).
#[test]
fn a_step_whose_event_lacks_the_partition_key_is_warned_about() {
    let vpl = "event A:\n    user: str\nevent B:\n    uid: str\nstream S = A as a\n    \
               -> B where uid == a.user as b\n    .within(10s)\n    .partition_by(a.user)\n    \
               .emit(u: a.user)\n";
    let program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let warned = program.warnings();
    assert!(
        warned.iter().any(|w| w.starts_with("8:5: warning[W035]")
            && w.contains("event 'B' has no field `user`: its events join no partition")),
        "{warned:?}"
    );
    let both = vpl.replace("    uid: str", "    uid: str\n    user: str");
    assert!(Program::compile(&both).unwrap().warnings().is_empty());
}

/// N4: after the last step, a bare name reads the match, which carries no
/// field of an event: refused (E055), as `q.x` is.
#[test]
fn a_bare_name_after_the_steps_is_refused() {
    let vpl = "stream S = A as a -> B as b\n    .within(10s)\n    .where(x > 1)\n    \
               .emit(ax: a.x, n: match_count)\n";
    let refused = Program::check(vpl).unwrap_err().to_string();
    assert!(
        refused.contains("3:5: error[E055] `x` has no value here: the match does not carry it"),
        "{refused}"
    );
    assert_eq!(
        refused.matches("error[").count(),
        1,
        "match_count is the match's own: {refused}"
    );
}

/// M4: a stream that reads a partitioned pattern may name the pattern's
/// key again, as `user` or as `a.user`.
#[test]
fn a_pattern_stream_may_repeat_the_pattern_key() {
    for key in ["user", "a.user"] {
        let vpl = format!(
            "pattern P = A as a -> B as b within 10s partition by user\nstream S = P\n    \
             .partition_by({key})\n    .emit(ak: a.k)\n"
        );
        Program::compile(&vpl).unwrap_or_else(|e| panic!("{e}\n{vpl}"));
    }
}

/// L3: `check` gives the warnings of a program it refuses, next to its
/// errors.
#[test]
fn a_refusal_keeps_the_warnings() {
    let vpl = "stream S = A as a\n    -> all B where k == a.k as b\n    -> C as c\n    \
               .within(10s)\n    .emit(n: nosuchfn(a.k))\n";
    let err = Program::check(vpl).unwrap_err().to_string();
    assert!(err.contains("warning[W003]"), "{err}");
    assert!(err.contains("error[E050]"), "{err}");
}

/// A timer's period may be a constant.
#[test]
fn a_timer_period_may_be_a_constant() {
    let options = CompileOptions::new().timer_clock(TimerClock::EventTime);
    let vpl = "const P = 10s\nstream T = timer(P, initial_delay: P / 2)\n    .emit(t: 1)\n";
    Program::compile_with(vpl, &options).unwrap_or_else(|e| panic!("{e}"));
}

/// Doc ambiguity 12: a stream whose results go nowhere loads, with a
/// warning `check` and the load both give.
#[test]
fn a_stream_whose_results_go_nowhere_is_warned_about() {
    let vpl = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\n";
    let program = Program::compile(vpl).unwrap();
    assert!(
        program.warnings().iter().any(|w| w.contains("W004")),
        "{:?}",
        program.warnings()
    );
    assert_eq!(
        Program::check_with_warnings(vpl).unwrap(),
        program.warnings()
    );
    let read = "stream S = A\n    .window(5s)\n    .aggregate(n: count())\nstream T = S\n    .emit(n: n)\n";
    assert!(Program::compile(read).unwrap().warnings().is_empty());
    // A stream that brings a connector's events in is read through their
    // type.
    let ingest =
        "connector Bus = http (\n    url: \"http://localhost:9000\"\n)\nevent A:\n    x: int\n\
                  stream In = A.from(Bus, path: \"/a\")\nstream Out = A\n    .emit(x: x)\n";
    assert_eq!(
        Program::check_with_warnings(ingest).unwrap(),
        Vec::<String>::new()
    );
}

/// H19: a step's `where` that reads `z.k`, where `z` is no alias and the
/// step's event is declared without `z`, loads with a warning: an event
/// carries fields its declaration does not list, and `z` may be a map.
#[test]
fn a_name_that_may_be_an_undeclared_field_is_warned_about() {
    let vpl = "event A:\n    k: str\nevent B:\n    k: str\nstream S = A as a\n    \
               -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    let program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let warned = program.warnings();
    assert!(
        warned.iter().any(|w| w.starts_with("6:5: warning[W034]")
            && w.contains(
                "reads `z.`: no step before it is named `z`, and 'B' declares no field `z`"
            )),
        "{warned:?}"
    );
    // Not declared, `B` says nothing of its fields.
    let open =
        "stream S = A as a\n    -> B where k == z.k as b\n    .within(10s)\n    .emit(k: a.k)\n";
    assert!(Program::compile(open).unwrap().warnings().is_empty());
}

/// M7: `percentile(x, 1)` is the largest value, `ema(x, 2.0)` is
/// `ema(x, 2)`, and `count(distinct(x + 1))` counts the values of `x + 1`.
#[test]
fn aggregate_arguments_are_read_as_written() {
    let events: Vec<(&str, i64, String)> = (1..=5)
        .map(|i| ("A", i, format!("\"x\":{}", i % 3)))
        .collect();
    let events: Vec<(&str, i64, &str)> = events
        .iter()
        .map(|(t, s, f)| (*t, *s, f.as_str()))
        .collect();
    let agg = |items: &str| {
        let vpl =
            format!("stream S = A\n    .window(1m)\n    .aggregate({items})\n    .emit(v: v)\n");
        emits(&vpl, &events)
    };
    assert_eq!(agg("v: percentile(x, 1)"), agg("v: max(x)"));
    assert_eq!(agg("v: ema(x, 2.0)"), agg("v: ema(x, 2)"));
    // x is 1, 2, 0, 1, 2: x + 1 takes 3 values.
    assert_eq!(
        agg("v: count(distinct(x + 1))"),
        vec![serde_json::json!({"v": 3})]
    );
}

/// M12: `.emit as Alert(...)` emits `Alert` events, which a stream that
/// reads `Alert` receives. The host is told the stream they came from, and
/// that stream's `.to()`.
#[test]
fn an_emit_as_a_type_emits_that_type() {
    let vpl = "connector Out = console()\nevent A:\n    k: str\nevent Alert:\n    k: str\n\
               stream S = A\n    .emit as Alert(k: k)\n    .to(Out)\n\
               stream T = Alert\n    .emit(seen: k)\n";
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let out = program
        .feed_json("A", br#"{"ts": 1700000000000, "k": "u"}"#)
        .unwrap();
    let seen: Vec<(String, String, bool)> = out
        .iter()
        .map(|e| {
            (
                e.stream.clone(),
                e.event.event_type.to_string(),
                e.sink.is_some(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        vec![
            ("S".to_string(), "Alert".to_string(), true),
            ("T".to_string(), "T".to_string(), false)
        ],
        "{out:?}"
    );
}

/// H2: the search for a circle explores each stream once. In a ladder of
/// diamonds, each level doubled the paths the search walked: eighteen
/// levels took a minute to load. This one has twenty-four, so a search
/// that walks the paths of one start alone takes minutes too. A circle
/// through the whole ladder is still found. With its event declared or not:
/// what a merge knows of its events is no longer than the program.
#[test]
fn a_ladder_of_diamonds_loads_at_once() {
    let ladder = |declared: bool, closed: bool| {
        let mut vpl = String::new();
        if declared {
            vpl += "event A:\n    x: int\n";
        }
        vpl += if closed {
            "stream S0 = merge(A, Out)\n    .where(x > 0)\n"
        } else {
            "stream S0 = A\n    .where(x > 0)\n"
        };
        for level in 1..=24 {
            let below = level - 1;
            vpl += &format!(
                "stream L{level} = S{below}\n    .where(x > 1)\nstream R{level} = S{below}\n    \
                 .where(x < 100)\nstream S{level} = merge(L{level}, R{level})\n"
            );
        }
        vpl + "stream Out = S24\n    .emit(x: x)\n"
    };
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for declared in [false, true] {
            let check =
                |closed| Program::check(&ladder(declared, closed)).map_err(|e| e.to_string());
            let _ = sent.send((check(false), check(true)));
        }
    });
    for _ in 0..2 {
        let (open, closed) = received
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("checking the ladder took more than ten seconds");
        assert_eq!(open, Ok(()));
        let closed = closed.unwrap_err();
        assert!(
            closed.contains("streams read each other in a circle: ")
                && closed.contains("S24 -> Out -> S0"),
            "{closed}"
        );
    }
}

/// M2: `q.k` where no step is `q`. After the steps it reads nothing, as the
/// match carries no field of its own: refused (E055). In a `.not()` clause,
/// as in a step's `where`, `q` may be a map field `C` carries: warned about
/// (W034).
#[test]
fn a_name_no_step_binds_is_refused_after_the_steps_and_warned_about_in_a_not() {
    let vpl = "event A:\n    k: str\nevent B:\n    k: str\nevent C:\n    k: str\n\
               stream S = A as a\n    -> B where k == a.k as b\n    .not(C where k == q.k)\n    \
               .within(10s)\n    .where(q.x > 1)\n    .emit(ak: a.k, qx: q.x)\n";
    let refused = Program::check(vpl).unwrap_err().to_string();
    for said in [
        "9:5: warning[W034] the `where` of `.not(C)` reads `q.`: no step before it is named `q`",
        "11:5: error[E055] `q.x` has no value here: the match does not carry it",
        "12:5: error[E055] `q.x` has no value here: the match does not carry it",
    ] {
        assert!(refused.contains(said), "{said}\n{refused}");
    }
}

/// M3: `count(x)` counts the events in which `x` has a value, as SQL's
/// `COUNT(x)`; it counted every event. `count()` counts the events, and an
/// expression is counted where it has a value.
#[test]
fn count_of_a_value_counts_the_events_in_which_it_has_one() {
    let events = [
        ("A", 0, "\"value\":1"),
        ("A", 1, "\"other\":2"),
        ("A", 2, "\"value\":null"),
        ("A", 3, "\"value\":4"),
    ];
    let vpl = "stream S = A\n    .window(1m)\n    \
               .aggregate(all: count(), n: count(value), big: count(value > 3))\n    \
               .emit(all: all, n: n, big: big)\n";
    assert_eq!(
        emits(vpl, &events),
        vec![serde_json::json!({"all": 4, "n": 2, "big": 2})]
    );
}

/// L1: a stream named like the type it emits is read by that name: its
/// readers get its events.
#[test]
fn a_stream_that_emits_its_own_name_is_read_by_it() {
    let vpl = "event A:\n    k: str\nevent Alert:\n    k: str\nstream Alert = A\n    \
               .emit as Alert(k: k)\nstream T = Alert\n    .emit(seen: k)\n";
    let mut program = Program::compile(vpl).unwrap_or_else(|e| panic!("{e}"));
    let out = program
        .feed_json("A", br#"{"ts": 1700000000000, "k": "u"}"#)
        .unwrap();
    let streams: Vec<&str> = out.iter().map(|e| e.stream.as_str()).collect();
    assert_eq!(streams, vec!["Alert", "T"], "{out:?}");
}

/// M5: a merge read as a stream of its own starts a sequence.
#[test]
fn a_merge_starts_a_sequence_through_a_stream_of_its_own() {
    let vpl = "stream AB = merge(A, B)\nstream S = AB as e\n    -> C as c\n    .within(10s)\n    \
               .emit(ex: e.x, cx: c.x)\n";
    let out = emits(
        vpl,
        &[
            ("A", 0, "\"x\":1"),
            ("B", 1, "\"x\":2"),
            ("C", 2, "\"x\":3"),
        ],
    );
    assert!(
        out.contains(&serde_json::json!({"ex": 1, "cx": 3})),
        "{out:?}"
    );
    assert!(
        out.contains(&serde_json::json!({"ex": 2, "cx": 3})),
        "{out:?}"
    );
}

/// L6: arithmetic on whole numbers is a count window, as `2 * 5s` is a
/// duration: `.window(5 * 2)` is `.window(10)`.
#[test]
fn a_count_window_may_be_arithmetic() {
    let events: Vec<(&str, i64, String)> =
        (1..=20).map(|i| ("A", i, format!("\"x\":{i}"))).collect();
    let events: Vec<(&str, i64, &str)> = events
        .iter()
        .map(|(t, s, f)| (*t, *s, f.as_str()))
        .collect();
    let count = |size: &str| {
        emits(
            &format!(
                "stream S = A\n    .window({size})\n    .aggregate(n: count())\n    .emit(n: n)\n"
            ),
            &events,
        )
    };
    assert_eq!(count("5 * 2"), count("10"));
    assert_eq!(count("5 * 2").len(), 2);
}

/// L6: one message for an aggregate short of its arguments, or given a
/// named one.
#[test]
fn an_aggregate_argument_is_refused_once() {
    for (items, code) in [
        ("v: sum(field: x)", "E080"),
        ("v: ema(x)", "E072"),
        ("v: sum()", "E071"),
    ] {
        let vpl =
            format!("stream S = A\n    .window(5s)\n    .aggregate({items})\n    .emit(v: v)\n");
        let refused = Program::check(&vpl).unwrap_err().to_string();
        assert_eq!(refused.matches("error[").count(), 1, "{refused}");
        assert!(refused.contains(&format!("error[{code}]")), "{refused}");
    }
}

/// N1: a `.not()` reads an alias bound while the run is in flight. After a
/// closure that ends the sequence (its run stays open), inline or in a
/// pattern, after an absence that ends a pattern, between two steps, and
/// in a final `and`, the alias of the step before it cancels the run as an
/// earlier alias does.
/// The refusal of the step that ends the match names the forms that work.
#[test]
fn a_not_reads_an_alias_bound_while_the_run_is_in_flight() {
    let closure =
        "stream S = A as a -> all B where k == a.k as bs\n    .not(C where k == bs.k)\n    \
                   .within(10s)\n    .emit(ak: a.k, n: count(bs))\n";
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u""#),
        ("B", 1, r#""k":"u""#),
        ("C", 2, r#""k":"u""#),
        ("B", 3, r#""k":"u""#),
        ("A", 20, r#""k":"v""#),
        ("B", 21, r#""k":"v""#),
        ("B", 23, r#""k":"v""#),
    ];
    let cancelled = vec![
        serde_json::json!({"ak": "u", "n": 1}),
        serde_json::json!({"ak": "v", "n": 1}),
        serde_json::json!({"ak": "v", "n": 2}),
    ];
    let in_pattern =
        "pattern P = A as a -> all B where k == a.k as bs within 10s\nstream S = P\n    \
                      .not(C where k == bs.k)\n    .emit(ak: a.k, n: count(bs))\n";
    for vpl in [closure, in_pattern] {
        assert_eq!(emits(vpl, events), cancelled, "{vpl}");
        assert_eq!(
            emits(&vpl.replace("bs.k)", "a.k)"), events),
            cancelled,
            "{vpl}"
        );
    }

    // The absence keeps the run open after B: a D for `b` cancels it.
    let absence =
        "pattern P = A as a -> B where k == a.k as b -> NOT C where k == b.k within 10s\n\
                   stream S = P\n    .not(D where k == b.k)\n    .emit(ak: a.k)\n";
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u""#),
        ("B", 1, r#""k":"u""#),
        ("D", 2, r#""k":"u""#),
        ("A", 3, r#""k":"v""#),
        ("B", 4, r#""k":"v""#),
        ("A", 30, r#""k":"w""#),
    ];
    assert_eq!(emits(absence, events), vec![serde_json::json!({"ak": "v"})]);

    // Between two steps, and in a final `and`, `b` is read from B on: a D
    // before B cancels nothing.
    let between = "stream S = A as a -> B where k == a.k as b\n    .not(D where k == b.k)\n    \
                   -> C where k == a.k as c\n    .within(10s)\n    .emit(ak: a.k)\n";
    let and =
        "pattern P = A as a -> (B where k == a.k as b and C where k == a.k as c) within 10s\n\
               stream S = P\n    .not(D where k == b.k)\n    .emit(ak: a.k)\n";
    let events: &[(&str, i64, &str)] = &[
        ("A", 0, r#""k":"u""#),
        ("B", 1, r#""k":"u""#),
        ("D", 2, r#""k":"u""#),
        ("C", 3, r#""k":"u""#),
        ("A", 4, r#""k":"v""#),
        ("D", 5, r#""k":"v""#),
        ("B", 6, r#""k":"v""#),
        ("C", 7, r#""k":"v""#),
    ];
    for vpl in [between, and] {
        assert_eq!(
            emits(vpl, events),
            vec![serde_json::json!({"ak": "v"})],
            "{vpl}"
        );
    }

    let refused = Program::check(
        "stream S = A as a -> B where k == a.k as b\n    .not(C where k == b.k)\n    \
         .within(10s)\n    .emit(ak: a.k)\n",
    )
    .unwrap_err()
    .to_string();
    for form in [
        "`.not(C where k == a.k)`",
        "`-> NOT C where k == b.k within 10s`",
    ] {
        assert!(refused.contains(form), "{refused}");
    }
}

/// H27: `.trend_aggregate()` is refused until it is rewritten (E090): what
/// it computed is not what trend-aggregation.md describes. The check still
/// says what it reads: a step by its alias or by its event type, and
/// another name reads nothing (W034).
#[test]
fn a_trend_aggregate_is_refused_and_still_reads_a_step_by_its_alias_or_type() {
    let vpl = |qualifier: &str| {
        format!(
            "stream S = Start as s\n    -> all Reading as r\n    -> End as e\n    .within(5m)\n    \
             .trend_aggregate(total: sum_trends({qualifier}.value))\n    .emit(total: total)\n"
        )
    };
    for qualifier in ["r", "Reading", "q"] {
        let err = Program::check(&vpl(qualifier)).unwrap_err().to_string();
        assert!(
            err.contains("5:5: error[E090] .trend_aggregate() is refused"),
            "{err}"
        );
        assert_eq!(
            err.contains("`.trend_aggregate()` after the last step reads `q.`"),
            qualifier == "q",
            "{err}"
        );
    }
}

/// `.forecast()` is refused until it is rewritten (E090), at its line, and
/// that is all `check` and the load say of the program, whatever the
/// arguments: none, each one it takes, a value none takes, a name it does
/// not know, one given twice, an expression, or lines of them.
#[test]
fn a_forecast_is_refused_at_its_line_whatever_its_arguments() {
    let refused = "4:5: error[E090] .forecast() is not available: it is refused until it is \
                   rewritten\n  hint: to be warned before a pattern ends, write a stream on its \
                   first steps: `A as a -> B as b` warns before the `C` of \
                   `A as a -> B as b -> C as c`";
    for args in [
        "",
        "mode: \"accurate\"",
        "confidence: 0.8",
        "horizon: 2m",
        "warmup: 500",
        "max_depth: 5",
        "hawkes: false",
        "conformal: true",
        "mode: \"fast\", confidence: 0.8, horizon: 2m, warmup: 0, max_depth: 0, hawkes: true, \
         conformal: false",
        "mode: \"fastest\"",
        "confidence: \"high\"",
        "confidence: 1.5",
        "horizon: 5",
        "max_depth: -1",
        "warmup: 9223372036854775807 + 1",
        "depth: 3",
        "warmup: 10, warmup: 20",
        "0.8",
        "nosuchfn(z.y), [x, 1, {\"k\": null}]",
        "\n        confidence: 0.8,\n        horizon: 2m\n    ",
    ] {
        let vpl = format!(
            "stream S = A as a\n    -> B as b\n    .within(5m)\n    .forecast({args})\n    \
             .where(forecast_probability > 0.8)\n    .emit(p: forecast_probability)\n"
        );
        for (who, said) in [
            ("`check`", Program::check(&vpl)),
            ("the load", Program::compile(&vpl).map(|_| ())),
        ] {
            let said = said.unwrap_err().to_string();
            assert_eq!(said, refused, "{who}:\n{vpl}");
        }
    }
}

/// `.latest()` is refused where time can complete the matches, where it would keep a
/// closure's last event alone, and beside a condition on the match (E094).
#[test]
fn latest_is_refused_where_it_keeps_nothing_of_use() {
    let by_time = |ends: &str| {
        format!(
            "error[E094] `.latest()` keeps one match for each event that completes some, and time \
             can complete those of a pattern that ends with `{ends}`, each at its own deadline"
        )
    };
    let starts = "error[E094] `.latest()` on a pattern that starts with `all A` would keep the \
                  last `A` alone: each begins a match of its own, with those that follow it";
    let named =
        |steps: &str| format!("pattern P = {steps} within 5s\n\nstream S = P\n    .latest()");
    for (stream, message) in [
        (named("A as a -> NOT B"), by_time("NOT B")),
        (
            named("A as a -> all B as b") + "\n    .longest()",
            by_time("all B"),
        ),
        (
            "stream S = A as a\n    -> all B as b\n    .within(5s)\n    .latest()\n    \
             .subsets()"
                .to_string(),
            by_time("all B"),
        ),
        // An event ends these too.
        (
            "stream S = A as a\n    -> all B where x > b.x as b\n    .within(5s)\n    .latest()"
                .to_string(),
            by_time("all B"),
        ),
        (
            named("A as a -> all B as b") + "\n    .longest()\n    .strict()",
            by_time("all B"),
        ),
        (
            named("A as a -> all strict B as b") + "\n    .longest()",
            by_time("all strict B"),
        ),
        (
            "stream S = all A as a\n    -> B as b\n    .within(5s)\n    .latest()".to_string(),
            starts.to_string(),
        ),
        (named("all A as a -> B as b"), starts.to_string()),
        (
            "stream S = A as a\n    -> all C as c\n    -> B as b\n    .within(5s)\n    \
             .where(b.x > a.x and count(c) > 3)\n    .latest()"
                .to_string(),
            "5:5: error[E094] this `.where()` filters the match, and under `.latest()` it would \
             judge the one that began last alone: that of a run that began before could have \
             passed"
                .to_string(),
        ),
        (
            "stream S = A as a\n    .latest()".to_string(),
            "error[E020] `.latest()` on a stream with no sequence has no meaning".to_string(),
        ),
        (
            "stream S = A as a\n    -> B as b\n    .within(5s)\n    .latest()\n    .latest()"
                .to_string(),
            "error[E015] `.latest()` is written twice on one stream".to_string(),
        ),
    ] {
        let vpl = format!("{stream}\n    .emit(x: a.x)\n");
        let refused = Program::check(&vpl).unwrap_err().to_string();
        assert!(refused.contains(&message), "{vpl}\n{refused}");
    }
    // A condition on what a `.select()` makes of the match filters it as well.
    let select = "    .select(x: a.x, more: b.x - a.x)";
    for (ops, at) in [
        (format!("{select}\n    .where(more > 0)\n    .latest()"), 5),
        (format!("    .latest()\n{select}\n    .where(more > 0)"), 6),
        (
            format!("    .latest()\n{select}\n    .print()\n    .where(more > 0)"),
            7,
        ),
        (
            format!("    .latest()\n{select}\n    .window(3)\n    .where(more > 0)"),
            7,
        ),
    ] {
        for pattern in [
            "stream S = A as a\n    -> B as b\n    .within(5s)\n",
            "pattern P = A as a -> B as b within 5s\n\nstream S = P\n",
        ] {
            let vpl = format!("{pattern}{ops}\n    .emit(x: x)\n");
            let refused = Program::check(&vpl).unwrap_err().to_string();
            let message = format!("{at}:5: error[E094] this `.where()` filters the match");
            assert!(refused.contains(&message), "{vpl}\n{refused}");
        }
        let without = ops.replace("\n    .where(more > 0)", "");
        let vpl = format!(
            "stream S = A as a\n    -> B as b\n    .within(5s)\n{without}\n    .emit(x: x)\n"
        );
        Program::check(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    }
    // So does one on a match that a window takes, or on what a function makes of it.
    let made = "fn made(x: int, more: int):\n    emit Made(x: x, more: more)\n\n";
    for (before, ops, at) in [
        (
            "",
            "    .window(3)\n    .where(b.x > a.x)\n    .aggregate(x: count())",
            6,
        ),
        (
            made,
            "    .process(made(a.x, b.x - a.x))\n    .where(more > 0)",
            9,
        ),
    ] {
        let vpl = format!(
            "{before}stream S = A as a\n    -> B as b\n    .within(5s)\n    .latest()\n{ops}\n    \
             .emit(x: x)\n"
        );
        let refused = Program::check(&vpl).unwrap_err().to_string();
        let message = format!("{at}:5: error[E094] this `.where()` filters the match");
        assert!(refused.contains(&message), "{vpl}\n{refused}");
        assert!(
            Program::check(&vpl.replace("    .latest()\n", "")).is_ok(),
            "{vpl}"
        );
    }
    // Where an event completes them, it is not.
    for stream in [
        named("A as a -> B as b"),
        named("A as a -> all B as b"),
        named("A as a -> NOT C -> B as b"),
        named("A as a and B as b"),
        named("A as a -> all C as c -> B as b") + "\n    .where(b.x > a.x)\n    .where(c.x > 3)",
        "stream S = A as a\n    -> all C as c\n    -> B as b\n    .within(5s)\n    .latest()\n    \
         .longest()"
            .to_string(),
        "stream S = A as a\n    -> B as b\n    .not(C)\n    .within(5s)\n    .stnm()\n    \
         .latest()"
            .to_string(),
        named("all A where x <= a.x as a -> B as b") + "\n    .stnm()",
        named("A as a -> all strict B as b"),
        named("A as a -> all strict C as c -> B as b") + "\n    .longest()",
    ] {
        let vpl = format!("{stream}\n    .emit(x: a.x)\n");
        Program::check(&vpl).unwrap_or_else(|e| panic!("{vpl}\n{e}"));
    }
    // Nor beside a condition on what several matches make.
    let of_many = "stream S = A as a\n    -> B as b\n    .within(5s)\n    .latest()\n    \
                   .select(x: a.x)\n    .window(3)\n    .aggregate(n: count())\n    .where(n > 1)\n    .emit(n: n)\n";
    Program::check(of_many).unwrap_or_else(|e| panic!("{of_many}\n{e}"));
}

/// L6: `Program` loads only what `check` accepts, with its message (#326).
/// `simulate` and `Program::compile` ran each of these: a stream or a
/// pattern declared twice, two windows on one stream, a `.within()` on a
/// stream that reads a pattern, an argument the operator does not take, and
/// an operator that does not run.
#[test]
fn the_load_refuses_what_check_refuses() {
    for (vpl, code) in [
        (
            "stream S = A\n    .where(x > 5)\n    .emit(k: k)\nstream S = A\n    .where(x < 5)\n    \
             .emit(k: k)\n",
            "E002",
        ),
        (
            "pattern P = A as a -> B as b within 5s\npattern P = A as a -> C as c within 5s\n\
             stream S = P\n    .emit(ak: a.k)\n",
            "E006",
        ),
        (
            "stream S = A\n    .window(5s)\n    .window(10s)\n    .aggregate(n: count())\n    \
             .emit(n: n)\n",
            "E012",
        ),
        (
            "pattern P = A as a -> B where k == a.k as b within 5s\nstream S = P\n    \
             .within(1s)\n    .emit(ak: a.k, bx: b.x)\n",
            "E020",
        ),
        (
            "stream S = A\n    .window(5s)\n    .aggregate(v: sum(field: x))\n    .emit(v: v)\n",
            "E080",
        ),
        ("stream S = A\n    .map(x)\n    .emit(x: x)\n", "E090"),
    ] {
        let refused = Program::compile(vpl).map(|_| ()).unwrap_err().to_string();
        assert!(refused.contains(&format!("error[{code}]")), "{code}: {refused}");
        let checked = Program::check(vpl).unwrap_err().to_string();
        assert_eq!(refused, checked, "{code}");
    }
}
