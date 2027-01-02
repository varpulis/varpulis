# SASE+ Pattern Matching Guide

Advanced guide to SASE+ pattern matching in Varpulis for detecting complex event sequences.

## Overview

SASE+ is a language of patterns over event streams, run by a finite automaton that keeps the events each partial match has taken. It comes from two papers: SASE (Wu, Diao and Rizvi, SIGMOD 2006) and SASE+ (Agrawal, Diao, Gyllstrom and Immerman, SIGMOD 2008), both listed [at the end](#see-also). Varpulis follows their model. One difference matters for what you get: Varpulis has no skip-till-any-match. Each step of a run takes [the next event that fits it](#the-default-skip-till-next-match).

### Key Features

- **NFA-based matching**: Efficient finite automaton execution
- **Kleene closures**: Match one or more events of a type (`all`)
- **Negation**: Detect absence of events within time windows
- **Logical operators**: AND (any order), OR (either)
- **Partition-by optimization**: Independent matching per partition key
- **Temporal constraints**: Patterns must complete within time bounds

---

## Pattern Syntax

Varpulis uses arrow (`->`) syntax for both **named patterns** and **inline stream expressions**. Both compile to the same NFA engine.

### Named Patterns

Use `pattern Name = ...` to declare a reusable named pattern:

```vpl
pattern BruteForce = AuthEvent where status == "failed" as first
    -> all AuthEvent where status == "failed" as fails
    -> AuthEvent where status == "success" as success
    within 30m partition by source_ip
```

Within an arrow item the order is: `[all] [NOT] EventType [where filter] [as alias]`. Use `all` for Kleene-plus accumulation.

### Inline Stream Patterns

Use `->` inside **stream expressions** for a chainable style:

```vpl
stream FraudAlert = login as l
    -> transfer as t .within(5m)
    .where(l.user_id == t.user_id and t.amount > 5000)
    .emit(alert: "Suspicious transfer", user: l.user_id)
```

For Kleene-plus inside stream expressions, use the `all` keyword:

```vpl
stream BruteForce = LoginFailed as f
    -> all LoginFailed where user_id == f.user_id as fails
    -> LoginSuccess where user_id == f.user_id as success
    .within(30m)
    .partition_by(user_id)
    .emit(failures: count(fails) + 1)
```

A condition after the last step says which event the run takes, as the
`where` of that step does. A run takes the first event that fits each step, and
closes with the one that completes it: judged on the match, the condition
of `FraudAlert` above would lose the user's transfer that follows another user's.
So a `.where()` there is split at its `and`s, and each part is judged on the
events of the last step it reads:

```vpl
fn is_large(amount: float) -> bool:
    return amount > 1000

stream Abroad = Login as l -> Purchase as p
    .within(1h)
    .where(p.user == l.user and is_large(p.amount))
    .where(p.card.country != l.country and match_duration_ms > 2s)
    .emit(user: l.user, amount: p.amount)
```

Here each purchase is judged on the four parts, and the run waits for the first
that passes them all. The form of a part does not matter: a comparison, a
function of the program or a method, the event of a step by its name
(`is_abroad(p, l)`), what a field holds (`p.card.country`, `p.tags[0]`), an `if`,
an `or`. One that compares two steps before the last is judged on the later of the
two, and one that reads the first step alone on that step: an event that it refuses
starts no run. `match_duration_ms` is the time from the first event to the one at
hand, when the first step takes one event and has a name; `p.timestamp` is the time
the engine placed the purchase at, as in the match.

Until a purchase passes, the run waits, up to its `within`. A pattern holds at most
[10,000 runs](../language/syntax.md#conditions-without-a-value): past that, a new
login opens none, and counts in `runs_dropped`. `p.user == l.user` keeps the
matches of two users apart, and the runs of all of them count towards the one
maximum. With `.partition_by(user)`, each user has a maximum of their own.

What no single event answers filters the match, and holds back no other part:

- the events of a step, all of them or one by its place: `count(b)`, `b.LEN`,
  `first(b)`, `last(b)`, `b[0]`, `sum(b.x)`;
- what the match alone has: `match_count`, `match_rate`, `timestamp`, the key of
  `.partition_by()`, and what a function reads of the match in its body
  (give it `p` or `p.amount` as an argument instead);
- the event of a step in an `and` or an `or`, and of the step that a trend goes
  from;
- the event of a closure that ends the pattern, of any closure under `.subsets()`,
  and the last event of a trend;
- everything after a `.print()`, `.log()`, `.alert()` or `.to()`, which act on
  each match, and after a `.select()`, where a `.where()` reads the values that it
  gives.

Under `.longest()` the match has the last event of each closure. The step after the
closure judges a part that reads `b.x`: the run closes when the last event passes.

Under `.each()`, the default, a part that reads the event of the closure is asked of
[each of its events](#each-event-waits-for-its-own), and those that fail it give no
match. They are still in the closure, and in `count(b)`: for a closure of the events
that pass alone, write the condition in its own step,
`all Transfer where amount > 1000 as b`.

A part that reads one event can lose a match, where the run took one that fails it
and could have taken one that passes. `check` warns about each such part (W039), and
says what to write. It says nothing of a count: the first event of the next step ends
the closure, whatever it has taken. With `.where(count(b) >= 3)`, two failures, a
success, a failure and a success raise no alert, since a success starts the count
again. Nor does it of a trend compared the way it goes, `b.temp > 80` where `b` rises
by `temp`: its last event is its highest, and the first fall ends it, whatever it has
reached.

The same holds after a `sequence(...)`, and after a named pattern in the stream
that reads it: `pattern P = Login as l -> Transfer as t within 5m` read by
`stream S = P .where(t.user_id == l.user_id)` judges the condition on each
transfer, for `S` only; another stream that reads `P` is not affected. A stream
that reads the matches of another filters them: `check` warns (W039) about a
condition that would choose an event in the stream above, when nothing else
reads that stream.

A `.where()`
written after a step and before the next `->` reads that step's events, and
filters it: `Login.where(country != "FR") -> Transfer as t` is
`Login where country != "FR" -> Transfer as t`, and
`-> Transfer as t .where(amount > 5000) -> Logout` is
`-> Transfer where amount > 5000 as t -> Logout`. It reads the step's own
fields bare, and the aliases of the steps before it, as the step's own
`where` does: `Login as l -> Transfer as t .where(user_id == l.user_id)` is
`Login as l -> Transfer where user_id == l.user_id as t`. Both read the event
that they judge by its type too, `Transfer.amount`, as the `.where()` of a stream
on `Transfer` does, where no other event that they can read is written with that
name. After a step on `Transfer`, and in a closure on it, which reads the last event
it took, the name is of two events and is refused (E039): there `amount` is of the
event judged, and an alias gives the other, `t.amount`. In a `.not()`, a step after
it counts too. The alias of a step comes before the type of another. In a
sequence, one that reads the type of the event of another step is refused (E039):
that event is read by the alias of its step. One that reads the
step's own alias, or a later step's, is refused (E022): the step is judged
before its event is bound to its alias, and before a later step binds its
event. A condition on a later step goes in that step's `where` or in a
`.where()` after the last step. Any other operator that acts on
events (`.emit()`, `.select()`, `.window()`, `.print()`, ...) written before
a `->` is refused (E022): it would act on the match. A stream takes one
`.within()`, one `.partition_by()`, one selection mode and one emission
mode; a second is refused (E015), and so is a `.partition_by()` on a stream
that reads a pattern with another `partition by`. `.not()` and the modes
have no meaning on a stream with no sequence, and are refused there (E020).

### When to Use Which

| | Named pattern | Inline stream expression |
|---|---|---|
| Reuse across multiple streams | Yes | No |
| Chaining `.emit()` | Via separate `stream X = Pattern.emit(...)` | Inline |
| Readability for complex logic | Good | Good for short pipelines |

### Steps That Name Streams

A step names an event type or a stream. A stream that only filters is read at
its source: the step takes the events of that source which the stream's
conditions let through, as if they were written in the step. This rule finds two
failed logins, then a success:

```vpl
stream Failed = Login.where(ok == false)

stream Guessed = Failed as f1
    -> Failed where user == f1.user as f2
    -> Login where user == f1.user and ok == true as won
    .within(5m)
    .emit(user: won.user)
```

It gives what the same rule gives with the filter in its steps:

```vpl
stream Guessed = Login where ok == false as f1
    -> Login where user == f1.user and ok == false as f2
    -> Login where user == f1.user and ok == true as won
    .within(5m)
    .emit(user: won.user)
```

- It is so for each step, the first included, inline, in a named pattern or in a
  `sequence()`, for a `NOT` and for a `.not()`, and whether the stream is
  declared above or below.
- A stream only filters when it reads an event type or another stream, and has
  `.where()`s, any number of them or none, and operators that pass each event
  on as it came: `.print()`, `.log()`, `.alert()` and `.to()`, which do their
  work once for each event. A `.partition_by()` changes nothing there. A filter
  of such a stream only filters too, and the step goes up to the first source
  that does more, or to the event type. Its settings hold for the step as well:
  a `.watermark()` holds the type back, and an event too late for its
  `.allowed_lateness()` is none of the step's.
- The stream says once of each event, as it comes, whether it lets it through,
  and every step that names it, in any rule, goes by that. Its conditions read
  the event by the names that they read in the stream: over `Failed`, the
  condition of `Failed.where(Failed.hour > 20)` reads the hour of the login, and
  `Login.hour` has no value there. The `where` of a step reads a field of the login
  by both names, `Failed where Failed.hour > 20 as f` or `Login.hour > 20`; where the
  stream filters matches, it reads a step `b` of the match as `b.x`.
- One event is then one event of the pattern: it takes one step of a match, and
  does not start a run and cancel it.
- The event a step took is the one of the source: `f1.event_type` is `Login`,
  not `Failed`. An event that a host feeds under the name of the stream, of
  type `Failed`, is read by the streams that read `Failed`, and by no step.
- Under `.strict()`, an event of the type that the stream refuses breaks
  contiguity, as one that the step's own `where` refuses does.

A stream that does anything else (a window, an aggregate, a `.select()`, an
`.emit()`) gives results, events of its own that have its name for type, and the
step takes those. So does one with a second `.where()`, or one of the four
operators above, whose `event` declares a
[`float`](../language/types.md#an-integer-in-a-float) that its source does not.
Two streams over one type then give two events for one of its events, and that
event can take two steps:

```vpl
stream Large = Payment.where(amount > 1000).select(id, account)
stream Abroad = Payment.where(country != "FR").select(id, account)

stream LargeThenAbroad = Large as a
    -> Abroad where account == a.account as b
    .within(1h)
    .emit(account: b.account, large: a.id, abroad: b.id)
```

One payment both large and abroad gives a match, with the same `id` twice. For
two payments, take the `.select()`s out, or add `and id != a.id` to the second
step.

---

## Selection and Emission Modes

Pattern matching has **two orthogonal axes** that control how matches are produced. Most users never need to think about them — the defaults match what practitioners expect — but understanding them is essential for advanced patterns.

### Quick Reference

```vpl
stream X = ... pattern ...
    .stnm()     # selection: which events open a run
    .longest()  # emission: how many matches a run gives
    .emit(...)
```

| Axis | Operators | Default |
|---|---|---|
| **Selection strategy** | `.strict()`, `.stnm()` | every event that can start opens a run, and each step takes the next event that fits it |
| **Emission mode** | `.each()`, `.longest()`, `.subsets()` | `.each()` (or `.longest()` for monotonic) |

### Selection Strategies

Selection controls **how runs are spawned and which events extend them** when multiple events of the same type arrive.

#### The default: skip-till-next-match

Every event that can start the pattern opens a run, in addition to extending the runs that are open. Each run then takes the **next event that fits its step**, and passes over the others:

```vpl
# Multiple overlapping runs, each anchored at a different Login
stream OverlappingFraud = Login as l -> Transaction as t
    .where(t.amount > 5000)
    .emit(...)
```

With events `Login1, Login2, Transaction1`, you get **two matches**: `(Login1, Transaction1)` and `(Login2, Transaction1)`. With `Login1, Transaction1, Transaction2`, you get **one**, `(Login1, Transaction1)`: a run never leaves out an event that fits to wait for a later one.

This is the *skip till next match* of the SASE+ paper (SIGMOD 2008, section 2). Under its *skip till any match*, a run may also leave out an event that fits, so the second case would give two matches, and a closure every subset of its events. Varpulis has no such mode. [`.subsets()`](#subsets-one-match-per-subset) gives the subsets of what the closures of a run took, and the other steps still take the next event.

A pattern with a trend keeps one run per group instead (see [One run per trend](#one-run-per-trend)).

`.stam()` writes the default out, and changes nothing. The word stands for skip-till-any-match, which the default is not. It is kept so that the programs that hold it still load.

#### `.strict()`: Strict Contiguity

Each step must take the **very next event the pattern receives**. A pattern receives only the event types it names, so contiguity is judged among those: in `A -> B`, a `C` between the A and the B does not break it, while a B that fails the step's condition does, written in the step or in [a stream that only filters](#steps-that-name-streams). Use for regex-like matching where order and adjacency both matter.

```vpl
# Match only when A is immediately followed by B (no events between)
pattern AdjacentAB = A -> B
stream Strict = AdjacentAB.strict().emit(...)
```

If events arrive `A, X, B` and `X` is of a type the pattern names but does not match the step, it breaks contiguity and the run fails. Useful for parsing log lines, network protocol parsing, DNA sequence matching.

An event that the run hides as [out of order](#sequence) breaks nothing. In an [`and`](#both-in-any-order-and) that starts the pattern, that is one stamped more than the `within` before those that the run holds. An event stamped past the run's `within` breaks nothing either: it is hidden from the run too.

In a closure, the event that breaks contiguity is the first that neither the closure nor the step after it takes. Where an absence ends the pattern after the closure (`A -> all B where v > 0 -> NOT C`), that event ends the closure alone: the run holds the Bs it took and waits for the deadline, as `A -> B -> NOT C` does. A closure that ends the pattern under `.longest()` or `.subsets()` gives its matches at the `within` once the clock of every type of the pattern has passed it, since an event of any of them ends the closure.

#### `.stnm()`: One Role per Event

An event that a run takes, to extend it or to complete it, does **not also open a new run**, whichever alternative of an `or` takes it. That is the only difference from the default. The rule is Varpulis's own: the word stands for skip-till-next-match, which the default already is. An event that [waits in an `and`](#both-in-any-order-and) is not taken yet, and opens one. Runs that were already open can still take the same later event: with `A -> B` and events A1, A2, B1, both runs complete with B1 and give two matches.

It matters when one event type both starts and extends a pattern, as failed logins do in a brute-force rule. Under the default every failure also opens a run of its own; under `.stnm()` a failure that a run takes does not, so with `.longest()` an attack gives one alert:

```vpl
# One alert per attack, carrying all its failures
stream BruteForce = LoginFailed as first
    -> all LoginFailed where user_id == first.user_id as fails
    -> LoginSuccess where user_id == first.user_id as success
    .within(10m)
    .partition_by(user_id)
    .stnm()
    .longest()
    .emit(user: first.user_id, failures: count(fails) + 1)
```

Four failures and a success give one alert with `failures: 4`; two attacks give two alerts. Without `.stnm()` each failure but the last also starts a run, and the same four failures and a success give three alerts, with 4, 3 and 2 failures.

The event that ends a trend is not in the trend, so under `.stnm()` it opens the next run, as under the default (see [One run per trend](#one-run-per-trend)).

### Emission Modes

Emission controls **how many `MatchResult`s a completed run produces**. In the SASE+ paper a run gives one match; these modes are Varpulis's own.

#### `.each()` — Fire on Each Kleene Event (default)

Emit **one match per Kleene event extension**. Linear in the size of the Kleene closure. Most ergonomic for "for each B captured, do something" patterns.

```vpl
# One alert each time the closure takes a failure
stream FailedAttempts = LoginFailed as first
    -> all LoginFailed where user_id == first.user_id as fail
    .within(5m)
    .each()    # default — can be omitted
    .emit(alert: "Login failed", user: fail.user_id)
```

For `Start -> all B as b -> End` with 5 Bs, `.each()` emits **5 matches** when `End` arrives, one per B: each binds `b` to its own B and holds the closure as it stood at that B. If `End` never arrives, there is no match. An absence completes a closure as a step does: `Start -> all B as b -> NOT End` gives the 5 matches when the `within` passes without an `End`, each dated at the deadline. In a pattern with two closures the matches are one per event of the second, each with the first closure whole. A closure that ends the pattern (`Start -> all B as b`, no step after it) is the case that emits as it grows: one match each time it takes a B. Like any step, it skips the Bs its condition refuses and the events of other types, a new `Start` included, so the run goes on until its `within` passes; under `.strict()` the first event it refuses ends it. Without a `.within()` such a run would never close, and past the run cap each new `Start` would be dropped: a program that writes one is refused at load (E045), in every emission mode, unless something else ends the closure (below, under `.longest()`). A closure written without an alias (`A -> all B -> C`) gives the same matches as one with an alias.

##### Each event waits for its own

What comes after the closure and reads `b` is asked of each B:

```vpl
# One alert per purchase, at the first refund of its order
stream Refunded = Login as l
    -> all Purchase as p
    -> Refund where order == p.order as r
    .within(1h)
    .emit(user: l.user, order: r.order, amount: p.amount)
```

The closure ends at the first event that the step takes for one of its events, and the others wait on for theirs, until the `within`: with purchases of orders 1 and 2, a refund of order 2 gives the match of the second purchase, and a later refund of order 1 that of the first. It is the same whether the condition stands in the step or in a `.where()` after the pattern (`.where(r.order == p.order)`).

- An absence is each event's own: `Login as l -> all Purchase as p -> NOT Refund where order == p.order` gives, when the `within` passes, the match of each purchase that no refund answered. So is a `.not()`. Before the closure has its first event, a `.not()` that reads `p` matches nothing: what comes then cancels nothing, and counts in `filters_without_value`. An event that both the absence and the closure name is asked of the absence first, for the events before it, then the closure takes it.
- An absence, or a `.not()`, that says the same of all the events of the closure ends the run, closure included. It reads none of them, or a field that has one value in all of them. The key of `partition by` has one. So has a field that an `==` holds equal to a constant, to a value of an earlier step or to itself in the event before, alone or joined by `and`, in the closure's own `where` or in the filter of the stream that it names. With `user in ["ann"]`, `not (user != l.user)` or a function, each event is asked. `Login as l -> all Fail where user == l.user as f -> NOT Ok where user == f.user` gives nothing once that user has an `Ok`.
- A field that an `==` holds to one time says the same of all the events too, however each writes that time, to a comparison that reads it alone: `start == f.start`. Declare the field `timestamp` or `duration` in each type that has it. Where the type of `f` does not declare it, and in a sum or a function, each event is asked by what it wrote.
- A `.not()` that fits whatever the closure takes ends the run too: `.not(Cancel where kind == "all" or order == p.order)`, at a `Cancel` of kind `all`, ends the purchases to come with those that wait, since it comes between their start and their end. An absence begins after the purchase: there the purchases to come go on.
- A closure that ends the pattern gives a match as each of its events comes, so none waits: there a `.not()` ends the run where it fits whatever the closure takes, or says the same of all its events. `Login as l -> all Purchase as p .within(1h).not(Refund where order == p.order)` gives every purchase, and `.not(Refund)` those that come before the refund.
- A `.where()` on the closure's event, `.where(p.amount > 100)`, says which purchases give a match. The others are in the closure, and in `count(p)`, and wait for nothing: a refund that no purchase waits for is not taken.
- A step that takes its event for some of the purchases leaves the others in a run of their own, which counts among the [10,000](../language/syntax.md#conditions-without-a-value) that a pattern holds open. When there is no place for it, those purchases wait no more, and `runs_dropped` counts it.
- The closure lists its first twenty events ([the Kleene event cap](../language/operators.md#the-kleene-event-cap)), and it is those that wait. One past them waits for nothing: the match that it would have given does not come, and the program counts it in `closure_events_unasked`.
- In a pattern with two closures it is each event of the second that waits. The first is over by then, and `b` alone names its last event.
- An `and` or an `or` after the closure reads one of its events, the last that waits, and `check` warns (W039) where another would have another answer. Compare with an event before the closure there, `l.user`, and write `where user == l.user` in the closure.

What asks each event costs by their number: an event of the step's type is compared with each event of each run that waits for one. Give the pattern a key (`partition by`), or write an equality with an earlier step beside the condition: with `user == l.user and order == p.order`, the runs of the other users are passed over before their events are asked.

The matches of one event come in the order their runs started, and so do, for each key, those of [one deadline](#timeout-handling). Of one run, the events that a step took for first come first, and those that went on together come in the order of the closure.

For one match, by the last event of the closure, write `.longest()`.

#### `.longest()`: Emit Once at Completion

Emit **one consolidated match** when the pattern completes: when the step after the closure arrives, when the deadline of an absence after it passes, or, for a closure that ends the pattern, when the closure ends (below). The match contains the longest captured sequence; the alias is bound to the **last** captured event of that sequence.

```vpl
# Brute force: alerts when the login finally succeeds, with the failure history
pattern BruteForce = LoginFailed as first
    -> all LoginFailed as fails
    -> LoginSuccess as success
    within 30m partition by user_id

stream Alert = BruteForce
    .longest()
    .emit(user: first.user_id, num_fails: count(fails) + 1)
```

For `Start -> all B as b -> End` with 5 Bs, `.longest()` emits **1 match** at `End` with `b` bound to B5. That is one match per run: in `BruteForce` every failure can start a run (the default), so three failures then a success give two alerts at the success, with `num_fails` 3 and 2, and failures with no success give none. Add `.stnm()` for one alert per attack: a failure that a run takes then opens no run of its own (see [Selection Strategies](#selection-strategies)).

A closure that ends the pattern has no step to complete it:

```vpl
# One alert per login, with the transfers of the ten minutes after it
stream Transfers = Login as l
    -> all Transfer where user_id == l.user_id as t
    .within(10m)
    .longest()
    .emit(user: l.user_id, transfers: count(t))
```

Its match comes out when the `within` passes, holding every transfer the run took, dated at the deadline. The `within` passes in event time, on the clock of the closure's type, since a transfer that comes late but stamped inside the `within` still extends the run: in a replay, with the first transfer stamped past the deadline. The end of the input releases the quiet types to the latest time read of the types feeding the pattern, or of the events and results it reads, those the end of the input gives included, as for an absence: a run whose deadline that time has passed completes, whatever `.watermark()` sits above or below the pattern, and one whose deadline is later does not. There, the streams below read the match before any result dated after it ([When windows close](../reference/windows-aggregations.md#when-windows-close)). Under `.strict()` the match also comes out at the first event the closure refuses, which can be of any type the pattern reads: there, the `within` passes on the slowest clock of all these types. With [`strict` after its `all`](#in-a-closure), the match also comes out at the first event that the closure does not take, and there too the `within` passes on the slowest clock of all these types. The match also comes out with `.increasing()` or `.decreasing()` at the first event of its type that breaks the trend. With none of these nothing would ever end the closure, so a program that writes one is refused at load (E045). So is a `.strict()` closure that can refuse nothing: one with no condition, in a pattern that reads no other type than the closure's (`B as first -> all B as b`).

> **Auto-resolved for monotonic patterns**: `.increasing()` and `.decreasing()` automatically use `.longest()` because users want one "rising sequence ended" alert, not one per data point. Override with `.increasing(temp).each()`.

#### `.subsets()`: One Match per Subset

Emit **one match per non-empty subset** of the Kleene capture. For N captured Kleene events, this produces **2^N − 1** matches. The subsets are of the events that the closure took: one that it passed over is in none of them.

```vpl
# Enumerate every subset of the captured Bs
stream EverySubset = A -> all B as b -> C
    .subsets()
    .emit(...)
```

For `A -> all B -> C` with 3 Bs, `.subsets()` produces **2³ − 1 = 7 matches**, one per non-empty subset of the Bs:
- `{B1}`, `{B2}`, `{B3}`
- `{B1, B2}`, `{B1, B3}`, `{B2, B3}`
- `{B1, B2, B3}`

Each match holds its own subset: `count(b)` is 1 in the match of `{B2}`
and 3 in the match of `{B1, B2, B3}`, and `sum(b.x)` adds the subset's
values. In `A -> all B -> NOT C` the same 7 come out at the deadline. A
pattern with two closures gives a match for each pair of subsets, one of each.

A step, an absence or a `.not()` that reads the event of a closure is refused under
`.subsets()` (E056): a subset has several events, and the step takes one. It may read a
field that has [one value in all of them](#each-event-waits-for-its-own). Write
`.each()`, `.longest()`, or the condition in a `.where()` after the last step, which
filters each match by the last event of its subset.

**Cost**: exponential in the number of Kleene events. Capped at `MAX_ENUMERATION_RESULTS = 10_000` to prevent memory blowup. Use it only when you need every subset.

> **Warning**: unless you need every subset, prefer `.each()` (linear) or `.longest()` (constant).

### `.latest()`: One Match per Event

Runs that wait for the same event each give a match with it: with `A -> B` and events A1, A2, B1, both complete with B1. Under `.latest()`, an event gives one match at most: of those that it completes, the one that began last, here (A2, B1).

```vpl
# One alert for each remote execution, with the last logon before it
stream RemoteExecution = Logon as logon
    -> ServiceInstall where host == logon.host as service
    .within(10m)
    .partition_by(host)
    .latest()
    .emit(host: logon.host, user: logon.user, service: service.name)
```

Three logons on a host and a service give one alert, with the user of the third; a logon more and another service give a second one. Without `.latest()` the first service gives three alerts.

It goes with every selection and emission mode. It chooses among the runs that one event completes, and the one that it keeps gives its matches as the emission mode tells. For `A -> all B as b -> C` with events A1, A2, B1, B2, C1, the run that began last is that of A2, and `.each()` gives its two matches, one per B. A step that reads the event of the closure, as `C where j == b.j` does, leaves the others to a run of their own: an event that completes both runs gives the matches of the one that was opened last. Of the copies that [`each`](#every-event-that-follows-each) makes of one run, the last one made gives.

The event that completes a match is the latest of its events, whichever was read last: in `A and B`, an A that comes behind a B gives the match that this B completes. Where an `and` ends a pattern that does not [keep what it reads](#timeout-handling), an operand that is read behind the event which completed a match can give that event a second one. A start whose time cannot be read gives way to the others.

Where the source of an earlier step lags, an event gives its match with the first run that takes it, as soon as it can, and none to those that come behind. So in a sequence whose steps each take one event, without [`each`](#every-event-that-follows-each) or [`strict`](#the-very-next-event-strict), or are an `and` of such steps, and that [keeps what it reads](#timeout-handling), the events that end a match are the same however late each source is, each once; which A the match shows can differ.

A flood of logons on one host opens a run for each, and a pattern holds 10,000 open runs for a key. At that number, under `.latest()`, the first to have begun make room, among those that wait for the same step: the event that completes them all is for the last. They count in `runs_evicted`. A match can be missing by it where a step asks something else of an earlier event than its key, as `B where user == a.user` does under `.partition_by(host)`, or where the source of a later step lags: the runs that wait for it past their end keep their place, and new ones are not opened (`runs_dropped`).

It is refused (E094) where it cannot keep the match that is meant:

- on a pattern that ends with an absence, or with a closure under `.longest()` or `.subsets()`: time can complete the matches, each at its own deadline, where there is nothing to choose from;
- on a pattern that starts with a closure (`all A as a -> B`), but under `.stnm()`, where an A that a match holds begins no other: each A begins a match, with those that follow it, and the last to begin has the last A alone;
- beside a `.where()` that filters the match, as `count(b) > 3` does, or one after a `.select()`, a `.window()` or a `.process()`: it would judge the match that began last alone. Write it in a stream that reads this one.

### Combining Modes

Modes are independent and can be combined:

```vpl
# One role per event, one match per event of the closure
stream X = A -> all B as b -> C
    .stnm()
    .each()
    .emit(...)
```

### Kleene-bound Variables as Arrays

Per the SASE+ paper, a Kleene-bound variable like `b` in `all B as b` is conceptually a **sequence/array** of captured events, not a single event. Varpulis supports this with the following syntax:

```vpl
stream X = Start -> all Reading as b -> End
    .longest()
    .within(1h)
    .emit(
        count:   b.LEN,            # number of captured Bs
        first_id: b[0].id,          # first captured B's id
        last_id:  b[b.LEN - 1].id,  # equivalent to b.id (shortcut)
        all_ids:  collect(b.id),    # array of all ids
        all_vals: collect(b.val)    # array of all values
    )
```

| Expression | Meaning |
|---|---|
| `b.id` | Field of the B of the match: each B in turn under `.each()`, the last one under `.longest()` (ergonomic shortcut) |
| `b.LEN` or `count(b)` | Number of captured Bs |
| `b[i].field` | Field of the i-th captured B (zero-indexed) |
| `b[0].field` / `first(b).field` | First captured B's field |
| `b[b.LEN - 1].field` / `last(b).field` | Last captured B's field (past twenty Bs they differ, below) |
| `collect(b.field)` | List of `field` values across all captured Bs (returns `Value::Array`) |
| `sum(b.field)`, `avg(b.field)`, `min(b.field)`, `max(b.field)` | Numeric aggregates over the captured Bs |
| `distinct_count(b.field)` | Number of distinct values for `field` |
| `stddev(b.field)`, `median(b.field)`, `count_distinct(b.field)`, the percentiles, `ema(b.field, n)` | The window aggregate of that name over the captured Bs |

**Note**: `b.field` (without `.LEN` or indexing) returns the field of the B that the match is for, the last that it holds. This is a Varpulis-specific ergonomic shortcut. To get a specific element, use `b[i].field`. To get a list, use `collect(b.field)`. `first()` and `last()` take the closure: write `first(b).field`. Of a field, `first(b.xs)` is the first element of the list that the last B holds in `xs`: it is refused where `xs` is declared as no list (E046), and warned about where nothing declares it (W055).

**Past twenty events.** The array holds the first twenty events a closure took ([the Kleene event cap](../language/operators.md#the-kleene-event-cap)), and the closure goes on. `b.LEN`, `count(b)`, `b[i]`, `collect()` and the aggregates read the array. `b.field` and `last(b).field` read the last event the closure took: after 25 Bs, `b.field` is the 25th's under `.longest()`, `count(b)` is 20 and `b[b.LEN - 1].field` is the 20th's. The match then carries `_kleene_truncated: 5`. `match_count` is the number of events of the match, which has the 25 Bs under `.longest()`, and `match_rate` is that number per second of `match_duration_ms`.

`b.LEN`, `b[0]`, `count(b)`, `first(b)`, `collect(b)` and `sum(b.field)`
read the whole match, in an operator after the last step and in a stream that
reads the matches. The `where` of a step is judged on one event while the
pattern still takes others, and so are a `.where()` written before a `->` and
the `where` of a `.not()`: there `b.field` reads the event of `b` that is asked,
[each in turn](#each-event-waits-for-its-own) under `.each()` and the last under
`.longest()`, and the others are refused (E054). Write the condition in a
`.where()` after the last step.

> **Paper reference**: SASE+ (SIGMOD 2008) Query 3 uses `a.LEN` for sequence length and `a[a.LEN]` for the last element. Varpulis uses zero-indexing (`b[0]`, `b[b.LEN - 1]`) following common programming conventions.

### Comparison Table

For pattern `A -> all B -> C` with events `A, B1, B2, B3, C`:

| Mode | # matches | Bindings |
|---|---|---|
| `.each()` (default) | **3** | `b=B1`, `b=B2`, `b=B3` (one per B, all emitted when C arrives) |
| `.longest()` | **1** | `b=B3` (last captured) |
| `.subsets()` | **7** | one per non-empty subset of `{B1,B2,B3}` |

For pattern `Start -> all B as b -> End` with 9 Bs and an `End` terminator:

| Mode | # matches |
|---|---|
| `.each()` | 9 |
| `.longest()` | 1 |
| `.subsets()` | 511 |

For pattern `A -> all B as b .within(1m)`, which the closure ends, with events `A, B1, B2, B3`:

| Mode | # matches | When |
|---|---|---|
| `.each()` | **3** | one as each B arrives |
| `.longest()` | **1** | when the minute has passed |
| `.subsets()` | **7** | when the minute has passed |

For pattern `A -> all B as b -> NOT C within 1m`, with the same events and no C:

| Mode | # matches | When |
|---|---|---|
| `.each()` | **3** | when the minute has passed, one per B |
| `.longest()` | **1** | when the minute has passed |
| `.subsets()` | **7** | when the minute has passed |

### Choosing the Right Mode

| Use case | Recommended | Why |
|---|---|---|
| "For each event, do X" | `.each()` (default) | One emit per Kleene step is most intuitive |
| "Alert when pattern completes, summarize" | `.longest()` | One consolidated emit with bound aggregates |
| "Detect rising/falling trends" | `.increasing()` / `.decreasing()` | Auto-resolves to `.longest()` |
| "Every subset of what the closure took" | `.subsets()` | 2^N − 1 matches for N events |
| "Strict log line parsing" | `.strict()` selection | No skipping allowed |
| "One alert per attack, not per event that could start one" | `.stnm().longest()` | An event a run takes opens no run of its own |

---

## Pattern Types

### Sequence

Events must occur in the specified order.

```vpl
pattern ThreeStep = A -> B -> C within 5m
```

Or equivalently in a stream expression, which outputs each match:

```vpl
stream ThreeStep = A -> B -> C
    .within(5m)
    .emit(matched: true)
```

**NFA Structure:**
```
[Start] -> [Match A] -> [Match B] -> [Match C] -> [Accept]
```

**In time order.** The order is the order of the events' times. A run
takes a step only with an event stamped at or after the latest event it
holds; two events at the same time follow each other in the order they
arrive. An event stamped earlier is hidden from the run: it does not take
the step, it does not end a `.strict()` run, it does not cancel an absence
it is stamped before, and the run's `within` does not judge it. It can
still open a run, and be taken by a run whose latest event is not later
than it, but it opens no run in the group of a run at a trend or waiting
for its first point, when that run's latest event is later (see
[One run per trend](#one-run-per-trend)). A closure takes its events in time order too, and the operands
of an `and` come in any order, all at or after the step before the `and`.
The step after a closure is not hidden by what the closure took after it. It ends the closure
at its own time, and those events leave the run. [Timeout Handling](#timeout-handling) has the
exceptions.
An absence after a closure is watched from the closure's first event, and
a `.not()` from the run's earliest event: a forbidden event stamped inside
the run cancels it, even when it arrives after a later step. One stamped
before the run's earliest event, one that waits in an `and` included, is let
pass, and cancels the run if an operand of an `and` that starts the pattern,
stamped at or before it, comes later. A forbidden event that arrives while the run is open, stamped
after the event that will end the run, still cancels it: that event has
not arrived to tell. An event whose time could not be read was placed at a
time already read and moves no clock: a run takes it, and a `.not()`
judges it, in the order it arrives.

An input event is read as it comes. Where the source of an earlier step lags, a
sequence whose steps each take one event, without `each` or `strict`, or are an `and` of such
steps, finds the steps that arrived before the run that needs them, and the events
that an absence at
its end forbids ([Timeout Handling](#timeout-handling)). Under
[`.latest()`](#latest-one-match-per-event), one that has completed a match completes
no other, but for one that the program has let go for want of room, which can
complete a second (`late_runs_cut` counts the run that reads on past it). In any other form, what arrives before that run is
opened is neither matched nor forbidden, and an absence the run has already passed
is not cancelled by an event that arrives after. The
results of a window, of an absence or of an outer join above the pattern take
their place among the events by their time: an event waits for the results due
before it, and what waits is read in time order, whatever order it came in
([What a stream reads
first](../reference/windows-aggregations.md#what-a-stream-reads-first)).
An event that a run hides,
and could have taken in a step, counts once in
`sequence_steps_out_of_order`, a sign that events came out of order: a match may be
missing where the pattern does not hold what it reads. One hidden only from an
absence is no step, and is not counted.

```vpl
stream LoginThenTransfer = Login as l
    -> Transfer where user == l.user as t
    .within(10m)
    .emit(user: l.user, amount: t.amount)
```

A transfer stamped 10:02 that arrives after a login stamped 10:05 is not
that login's transfer: nothing matches, and the counter is 1. Stamped
10:06, it matches.

The parts of a step's condition that read the event alone are read once
per event, before any run (see
[Conditions without a value](../language/syntax.md#conditions-without-a-value)).
The step reads them whenever a run waits there, even when every run
waiting hides the event: what they leave out counts once in
`values_left_out`, and an event they cannot judge counts once in
`filters_without_value`, though no run reads the rest of the condition.
An absence reads them whenever a run watches it, and a `.not()` whenever
the sequence holds a run. An operand of an `and` reads them as the event
comes, also when the rest of its condition waits for a sibling. In a
partitioned sequence, these are the runs of the event's partition. A run in a closure waits at the closure and at
the step after it, and a run before an `or` waits at each alternative it
is still open to (see [Either](#either-or)): each of these steps reads
its parts that read the event alone, and they count, even when another
of the steps takes the event. In
`A as a -> all B where k == 1 -> B where status == "x" and price > a.limit`,
a run that holds a B waits at both steps, and a B without `status` that
the closure takes counts once in `filters_without_value` at the step after
it. That step reads its other parts before the closure takes the event, so
a B whose `status` is `"x"` and that has no `price` counts there too. A
step after the first, an absence or a `.not()` that has no run to read for
reads nothing and counts nothing. The first step reads its condition for
each event that could open a run.

### Every Event That Follows (`each`)

`A -> B` goes on with the first B that follows. With `each` before the step, every B
that follows continues the match, by itself:

```vpl
# One alert for each large transfer in the ten minutes after a login
stream Outgoing = Login as l
    -> each Transfer where user == l.user and amount > 1000 as t
    .within(10m)
    .emit(user: l.user, amount: t.amount)
```

A login and three such transfers of its user in the ten minutes give three alerts, one as
each transfer comes. Without the word they give one, with the first transfer.

What follows the step waits for each by itself. Here a login and two downloads give one
alert, for the file that is sent out, whichever of the two it is:

```vpl
# A file downloaded after a login, then sent out
pattern SentOut =
    Login as l
    -> each Download where user == l.user as d
    -> Upload where file == d.file as u
    within 1h

stream Exfiltration = SentOut
    .emit(user: l.user, file: d.file, site: u.site)
```

| Written | A1, B1, B2, C1 give |
|---|---|
| `A -> B -> C` | (A1, B1, C1): the first B that follows |
| `A -> each B -> C` | (A1, B1, C1) and (A1, B2, C1): every B that follows |
| `A -> all B -> C` | one match for each B, which holds [the closure](#kleene-plus-all) up to it, or under `.longest()` one with the two Bs |
| `A -> B -> C` under `.strict()` | nothing: B2 comes between B1 and C1 |
| `A -> strict B -> C` | (A1, B1, C1): the event [right after](#the-very-next-event-strict) A1 is a B |
| `A -> B -> strict C` | nothing: the event right after B1 is not a C |

- **A copy goes on, the run stays.** An event that the step takes is taken by a copy of the
  run. The copy holds that event with those that the run had taken, and waits for the step
  that follows; the run stays where it was and waits for the next event. A copy ends as a run
  does: with its match, at an event that an absence forbids, or once the `within` has passed.
  The `within` is counted from the start, for the run and for its copies.
- **One match for each event that the step takes.** At the end of the pattern, the match comes
  with the event. Before other steps, each copy gives its own once they are complete: with
  `A -> each B -> C` and A1, B1, B2, C1, B3, C2, the two of B1 and B2 come at C1, and that of
  B3 at C2.
- **An absence before the step** is watched by the run that stays: in
  `A -> NOT X -> each B -> C`, an X ends that run, and not the copies that went on. So
  `A -> NOT B -> each B` takes the first B alone. An absence after the step, or at the end of
  the pattern, is watched by each copy.
- **After a closure**, `A -> all B -> each C`, the closure goes on past each C, and each C
  gives its matches with the Bs read before it. In the run that stays, an event that the step
  takes is still the closure's when its condition fits it.
- **In an alternative of an `or`**, the word goes past the first step:
  `A -> ((B -> each C) or D) -> E`. The first alternative to be complete ends the others, and
  every way through it goes on: with A1, B1, C1, C2, D1, E1, one match for C1 and one for C2.
- **Order.** The matches of one event come in the order the copies were made. With
  `A -> each B -> C` and A1, A2, B1, B2, C1, they are those of (A1, B1), (A2, B1), (A1, B2) and
  (A2, B2). Under [`.latest()`](#latest-one-match-per-event) a copy began when its run did: C1
  gives the match of the run that began last and, of its copies, the last one made, here
  (A2, B2).
- **Write a `within`.** But for an absence or a `.not()`, only the `within` ends the run that
  stays: `A -> each B` without one keeps every run open, and `varpulis check` says so (W045).
- **Each copy is an open run**, and counts among the
  [10,000](../language/syntax.md#conditions-without-a-value) that a pattern holds open for a
  key. It takes a free place, or that of a run that nothing can complete any more, and ends no
  other's wait. Where there is none, the run itself takes the event and goes on, as without
  the word: that start finds no later event of the step, and `runs_dropped` counts it. Under
  `.latest()` the runs that began first make room for a copy, as they do for a start.
- **Where a log lags**, a run takes what is read after the event that opened it. A B read
  before its A, by a source ahead of the other, is not found, and a B read after the C that
  follows it finds no C but a later one. No counter tells of it. Without the word, a sequence
  finds both ([Timeout Handling](#timeout-handling)).

The word stands before a step that takes an event after another. It is refused (E095) on the
first event of a pattern, on the first step of an alternative, on an operand of an `and`, on
an absence, a closure or a trend, in `.not()`, and under `.strict()` and `.stnm()`, where a
step takes one event. It stands before one event, and once: `A -> each (B -> C)` is written
`A -> each B -> C`, and `A -> each (B or C)` is two patterns, `A -> each B` and `A -> each C`.
An event type called `each` is still one.

### The Very Next Event (`strict`)

`->` waits for the next event that fits the step, and passes over the others. `strict` before
the step does not: the event that comes right after the one just taken fits the step, or the
match is over.

```vpl
# A sensor whose next reading is more than 20 degrees above the one before it
stream Jump = Reading as before
    -> strict Reading where celsius > before.celsius + 20.0 as after
    .partition_by(sensor)
    .within(10m)
    .emit(sensor: before.sensor, from: before.celsius, to: after.celsius)
```

Readings of 20, 25 and 50 give one alert, from 25 to 50. Without the word they give a second
one, from 20 to 50, which two readings that follow each other never made. The
[table of `each`](#every-event-that-follows-each) sets the word beside the other ways to write
three steps.

- **What comes next is counted among the events that the pattern reads**: the types that it
  names, those of its `.not()` too, in the run's own key. An event of another type, or of
  another key, passes unseen. To have one end the match, name it in an absence: in
  `A -> NOT X -> strict B`, neither an X nor anything else that the pattern names comes between.
  A B that the condition refuses ends the match, whether the condition is written in the step or
  in [a stream that only filters](#steps-that-name-streams).
- **A key keeps matches apart, a condition does not.** `A as a -> strict B where user == a.user`
  ends at a B of another user. Write `.partition_by(user)`.
- **An event that ends a run can open its own**: with `A -> strict B` and A1, A2, B1, the match
  is (A2, B1).
- **It is said of one step, or of one closure.** The others take the next event that fits them.
  [`.strict()`](#strict-strict-contiguity) says it of every step, of the events that a closure
  takes and of the operands of an `and` too.
- **After an `and`**, it is the event right after the one that completes it. **After a
  closure**, the one right after the last event that the closure took: an event that neither
  takes ends the run. **After `each B`**, the word binds each copy, and not the run that stays.
- **In an alternative of an `or`**, it stands past the first step.
- **The order is that of arrival**, as under `.strict()`: the pattern holds nothing for a source
  that lags. An event stamped before the last one that the run took, or past its `within`, is
  hidden from the run and is not the one that comes next. Write the word for events of one log,
  or of logs that keep the same pace.

#### In a closure

`A -> all B` takes each B that fits, whatever comes between two of them, and `strict` on either
side of its `all` says what must come without a gap:

| Written | What must come without a gap |
|---|---|
| `A -> strict all B` | the A and the first B |
| `A -> all strict B` | the Bs, one after the other; the first may come later |
| `A -> strict all strict B` | the A and all the Bs |

```vpl
# How many hot readings a machine gave between its start and its stop
stream Hot = Started as start
    -> all strict Reading where celsius > 90.0 as hot
    -> Stopped
    .partition_by(machine)
    .within(1h)
    .longest()
    .emit(readings: count(hot))
```

A machine starts, gives the readings below, in degrees Celsius, and stops. Each writing put
before `Reading` gives these `readings`:

| Written | 40, 95, 96, 80, 97 | 95, 96, 80, 97 |
|---|---|---|
| `all` | 3 | 3 |
| `all strict` | 2 | 2 |
| `strict all` | no match | 3 |
| `strict all strict` | no match | 2 |

- **After `all strict`, an event can end the closure without ending the match.** Once a B is
  taken, the first event that the closure does not take ends it: the run keeps its Bs, takes no
  more, and waits for what the pattern asks next. That event is offered to the next step first:
  `A -> all strict B -> C` gives its match at the next C, right after the Bs or later. An event
  that an `and` only keeps waiting ends the closure too. In `A -> all strict B -> each C`, the
  first C ends it: the run goes on past each C with the Bs that it has.
- **At the end of a pattern**, `all strict B` gives a match at each B under `.each()`, the
  default, as without the word. Under `.longest()` and `.subsets()` the closure gives its match
  as soon as an event ends it, and otherwise when the `within` passes.
- **Before an absence that ends the pattern**, `A -> all strict B -> NOT C`, a run whose
  closure has ended waits for the deadline. As without the word, the deadline has passed once
  both B and C have been read past it.
- **With `strict C` after `all strict B`**, the C comes right after the last B taken, or the
  match is over.

Before a step or before `all`, `strict` is refused (E095, or by the parser) on the first event
of a pattern, on the first step of an alternative, on an operand of an `and`, on an absence or a
trend, in `.not()` and `sequence(…)`, beside `each`, and under `.strict()`, which says it
already. After `all` it is refused under `.strict()`, beside `each` and on a trend, so
`all strict B -> C` may open a pattern, where `strict all B -> C` may not. A pattern that ends
with `all strict B` is refused (E045) when nothing could end the closure: no `within`, no
condition on B, and no other type than B read. `strict` stands before one event, and once on
each side of `all`: `A -> strict (B or C)` is written as two patterns,
`A -> NOT C -> strict B` and `A -> NOT B -> strict C`. An event type called `strict` is still
one.

### Kleene Plus (`all`)

One or more occurrences of an event type. `all X` is the only closure: there is
no postfix `X+` or `X*`. To ask for Bs in a row, write [`all strict B`](#in-a-closure).

```vpl
# Named pattern syntax
pattern BruteForce = all LoginFailed as fails
    -> LoginSuccess as success
    within 10m partition by user_id

# Stream expression syntax (same `all` keyword)
stream BruteForceAlerts = LoginFailed as first
    -> all LoginFailed as fails
    -> LoginSuccess as success
    .within(10m)
    .partition_by(user_id)
    .longest()
    .emit(user: first.user_id, failures: count(fails) + 1)
```

The first source of a stream takes `all X` or a `where`, not both: for
`all X where ... as a` there, name a `pattern`.

A closure that another step follows produces its matches when that step
arrives, and none if it never does: failed logins that no success follows raise
no alert. Under the default `.each()` the success brings one match per failure
in the closure; `.longest()` brings one per run, carrying the whole closure. See
[Emission Modes](#emission-modes) for both.

**Where a closure ends.** Once a closure has taken an event, the events after it
are offered to the next step first. The first one that step takes ends the
closure, also when the closure's own condition fits it. A closure without a
condition therefore holds every attempt up to the one that succeeds:

```vpl
# How many attempts it took a session to sign in
stream Told = Session as s
    -> all Auth where user == s.user as tries
    -> Auth where user == s.user and status == "ok" as ok
    .within(10m)
    .longest()
    .emit(user: s.user, failures: count(tries))
```

A session, then attempts that end in `failed`, `failed`, `ok` and `ok`, give one
result at the first `ok`, with `failures: 2`.

- The closure takes its first event whatever the next step says of it: in a
  session whose first attempt is `ok`, that one is in `tries`, and the next `ok`
  ends the closure.
- It is so under every selection and emission mode, and whatever comes next: a
  step, an `and`, an `or`, or a step past an absence (`A -> all B -> NOT C -> D`).
  An event that an `and` would only keep waiting for a sibling is not taken by it,
  and is the closure's when its condition fits it.
- For a next step that takes only what the closure refuses, write it in that
  step's condition: `all Reading where value > 10 as high`, then
  `Reading where alarm == true and value <= 10`.
- A next step that can take what the closure takes reads its condition for each of
  those events, in each run that waits there. A run reads an equality with an
  earlier step first, `user == s.user` above, and no more when it does not hold.
- A trend takes what continues it, before the next step: `.increasing()`,
  `.decreasing()`, or a condition that reads the closure's own alias
  (see [One run per trend](#one-run-per-trend)). The next step has what the trend
  refuses.

**Before an `and`, an event that waits ends nothing.** An operand that reads a sibling
holds its event until the sibling comes ([Both, in any order](#both-in-any-order-and)).
The closure goes on beside it, and in the end holds what came before the first event
that the `and` takes:

```vpl
# How many files a user read before an upload and its ticket, whichever comes first
pattern Covered = Login as l
    -> all FileRead where user == l.user as read
    -> (Ticket where user == l.user as t and Upload where ticket == t.number as up)
    within 1h

stream Exports = Covered
    .longest()
    .emit(user: l.user, files: count(read), ticket: t.number)
```

| Events, as they come | `files` |
|---|---|
| login, file, upload for ticket 7, file, ticket 7 | 1: the `and` began at the upload |
| login, file, upload for ticket 8, file, upload for ticket 7, file, ticket 7 | 2: the upload for ticket 8 waits, and is not taken |

- Under `.each()`, each event that the closure holds in the end gives its match: here one,
  then two.
- An operand can be of the closure's type, as `FileRead where ticket == t.number` would
  be. While nothing waits in the `and`, a file that it could take later is the closure's
  alone. Beside one that waits, that file waits too, and leaves the closure if the `and`
  takes it. Under `.stnm()` it opens a run of its own there, as any event that waits.
- A trend, `all strict B` and any closure under `.strict()` end at the first event that
  waits. So does a closure where a field that can [differ](#each-event-waits-for-its-own)
  from one of its events to the next is read by an operand, as in
  `Upload where size > read.size`, by an absence before the `and`, or by a `.not()`. Of
  two closures, the first does where one of these reads any field of its events but the
  key of `partition by`.

#### Until an event (`until`)

A closure takes every event that fits it until the next step comes. `until` names an event
after which it takes no more:

```vpl
# What a user read before the screen was locked, when an upload follows
stream Sent = Login as l
    -> all FileRead where user == l.user as read until ScreenLocked where user == l.user
    -> Upload where user == l.user as up
    .within(8h)
    .longest()
    .emit(user: l.user, files: count(read))
```

A user logs in, reads two files, locks the screen, comes back, reads a third file and
uploads. The result has `files: 2`. Without the `until`, it has 3.

- **After the event, the run goes on without the closure.** It keeps what it holds and waits
  for what the pattern asks next.
- **The next step is asked first.** An event that both the next step and the `until` name is
  taken by the step.
- **When it comes before the first B, there is no match**: a closure holds one event at least.
- **Its condition** reads the steps before the closure, and the closure's own event:
  `until Reading where celsius < hot.celsius - 20` reads the last one that the closure took.
  One that reads the closure is asked once it holds an event: what comes before the first B
  ends nothing then.
  The event of an `until` has no name of its own; to use its fields, write it as the next
  step: `-> C as c`.
- **At the end of a pattern**, `A -> all B until C` gives a match at each B under `.each()`,
  the default. Under `.longest()` and `.subsets()` it gives its match at the C, or when the
  `within` passes, whichever comes first. It needs no `within`. The `within` has passed once
  the Bs and the Cs are both read past it: a C that lags behind the Bs still ends the closure.
- **Before an absence that ends the pattern**, `A -> all B until C -> NOT D`, a run whose
  closure is over waits for the deadline. It has passed once the Bs, the Cs and the Ds are all
  read past it.
- **Two closures, each with its end, are two phases**: `A -> all P until S -> all Q until S`
  gives the Ps up to the first S and the Qs between it and the second. Nothing between the
  first S and the first Q may end the second phase: an S there ends the run. Where the second
  phase has another end, `all P until S -> all Q until T`, a T says nothing while the first
  lasts, and neither does one stamped before the S that is read later.
- **Before an `and`**, the event ends the closure while an operand waits for its sibling too,
  and what waits goes on waiting.
- **Beside `strict`**: `strict all B until C` asks that the first B come right after the A.
  `all strict B until C` ends at a C too, one between two Bs included, which `all strict B`
  alone does not see when no step of the pattern reads the Cs.
- **An event read late ends the closure at its own time**: the Bs stamped after it leave, and
  the run goes on from there. What `.each()` has given by then stays given. A B stamped
  before the C and read after it is not taken, and a C stamped before the first B, or read
  once the closure is over, changes nothing. Under `.stnm()` where the pattern begins with a
  B, and in a pattern that is one closure, the Bs that leave are in no run, and the run counts in
  [`late_runs_cut`](../language/syntax.md#conditions-without-a-value).
  [Past its twentieth B](../language/operators.md#the-kleene-event-cap) a closure knows the
  last alone, and that one leaves.

`until` is refused (E096, or by the parser) on a step that is no closure, on an absence, on a
trend, beside `each`, under `.strict()`, in a `.not()`, in `sequence(…)`, after a group, and
twice on one closure. So is `all B until B`, which every B ends, without a condition that says
which of them does. Each condition stands after its event, `all B where … until C where …`: a
`.where()` after the `until` and before the next step could be that of either, and is refused
too. Under `.subsets()` the condition of an `until` can read the closure that it ends, and no
other (E056). `until` stands before one event: to end a closure at whichever of several
comes first, name a stream of them, `stream End = merge(C, D)`, and write `until End`. An
event type, a field or an alias called `until` is still one.

**NFA Structure:**
```
[Start] -> [Match Event] -> [Accept]
              ^      |
              +------+  (self-loop)
```

**Implementation Notes:**
- Uses a stack to track Kleene state
- Each match pushes to the stack
- Each closure lists at most 20 events, and goes on past them (see [the Kleene event cap](../language/operators.md#the-kleene-event-cap))

### Zero or More

There is no `X*`. Under the default selection, a step skips whatever
comes before its event, so `SessionStart -> SessionEnd` already matches a
session with or without activity in between. Add `-> all Activity as acts` when
you need the activity itself, and then at least one is required.

```vpl
# Start then end, whatever came in between
pattern Session =
    SessionStart as start
    -> SessionEnd where user_id == start.user_id
    within 1h

# The same, with the activity captured: at least one Activity
pattern ActiveSession =
    SessionStart as start
    -> all Activity where user_id == start.user_id as acts
    -> SessionEnd where user_id == start.user_id
    within 1h

stream ActiveSessions = ActiveSession
    .longest()
    .emit(user: start.user_id, activities: count(acts))
```

A session with two activities matches both patterns; a session with none
matches only `Session`.

### Negation (`NOT`)

Detect the absence of an event within a time window. The step is `-> NOT X`,
uppercase and without parentheses, in a `pattern` declaration:

```vpl
# Order not confirmed within 1 hour
pattern UnconfirmedOrder =
    OrderPlaced as o
    -> NOT OrderConfirmed where order_id == o.order_id
    within 1h
    partition by order_id

# Payment started but never completed
pattern AbandonedPayment =
    PaymentStart as p
    -> NOT PaymentComplete where payment_id == p.payment_id
    within 5m
    partition by payment_id

stream Unconfirmed = UnconfirmedOrder
    .emit(order: o.order_id)
```

**How Negation Works:**

1. The NFA enters a "negation state" after matching the preceding pattern
2. A timeout is set based on the `within` clause
3. If the negated event occurs before timeout, the pattern fails
4. If timeout expires without the event, the pattern succeeds

A pattern that ends with `NOT X` and has no `within` would never succeed, and
is refused when the program loads (E045).

An event whose `where` runs out of [what an evaluation may
spend](../language/syntax.md#what-an-evaluation-may-spend) is one that the
`where` does not hold for, in a `NOT` as in a step or a `.where()`: the absence
holds, its match comes out, and `calls_cut` counts the event.

The timeout is judged in event time, on the clock of the type that can cancel
the run. Orders o1 at 10:00 and o2 at 10:05, a confirmation for o2 at 10:10,
another order at 11:30, then its confirmation at 11:31: the alert for o1 comes
out with that 11:31 event, and nothing comes out for the two others. The 11:30
order does not bring it out: a confirmation of o1 stamped before 11:00 can
still come. On a live stream that goes silent, a host with an idle grace raises
the alert without waiting for an event; see
[Absence](../language/operators.md#absence-not-b).

After a closure (`Login as l -> all Transfer as t -> NOT Logout within 1h`) the
deadline gives the matches a step after the closure would: one per transfer
under the default `.each()`, one per login under `.longest()`.

**Between two steps.** `A -> NOT B -> C` reads "A, then C, with no B in
between": a B matching the step's `where` that arrives after A and before
the run takes C invalidates the run, and C completes it at once. The
`within` bounds the whole run, as for any sequence. The event that takes
the step after the absence is not inside the gap, even when it fits the
forbidden filter: `A -> NOT B -> B where id == "k1"` is "the next B for k1,
with no other B in between".

```vpl
# Shipped before it was paid
pattern ShippedUnpaid =
    Order as o
    -> NOT Payment where order_id == o.order_id
    -> Shipment where order_id == o.order_id as s
    within 1d
```

Two absences in a row forbid both until the next step. After a closure
(`A -> all X -> NOT B -> C`) the absence is watched from the closure's
first event; before an `or` or an `and` it ends with the first event of
the alternative or operand the run takes. An event that an `and` holds until
a sibling comes ([below](#both-in-any-order-and)) ends it if an operand takes it
then: a B read after it cancels the run when none does. A pattern that starts
with `NOT B`, and `all NOT B`, are refused (E038). To keep Bs out of a closure once an event
has come, write [`until`](#until-an-event-until) on the closure.

**Implementation:** See `NegationInfo` in `crates/varpulis-sase/src/and_op.rs`
and `follow_past_negation` in `crates/varpulis-sase/src/advance.rs`

### Both, in any order (`and`)

`A and B` matches when both events have come, in either order, within the
pattern's `within`, and `A and B and C` when all three have, in any of the six
orders. It is written in a `pattern` declaration:

```vpl
# A login, a badge and a copy by one user within the hour, in any order
pattern CopyOnSite =
    Login as l
    and Badge where user == l.user as b
    and Copy where user == l.user as c
    within 1h

stream CopiesOnSite = CopyOnSite
    .emit(user: l.user, door: b.door, file: c.file)
```

In a `where`, `user` is a field of the event itself and `l.user` one of the
login. Three events of one user fire `CopiesOnSite` once, whichever comes last,
and events of several users never do. As in a sequence, every event opens a run,
and a run fires once at most. When one of the events comes twice, for one user:

| The events, as they come | `CopiesOnSite` fires |
|---|---|
| login 1, login 2, badge, copy | twice: with login 1, with login 2 |
| login, badge 1, badge 2, copy | once, with badge 1 |
| badge 1, login, badge 2, copy | twice: with badge 1, with badge 2 |

- **The operands are single events**, each with its own `where` and alias,
  or an `or` of single events: `(A as e or B as e) and C` waits for C and for
  either an A or a B, in any order. `NOT` and `all` are steps of their own
  and do not go inside an `and` (E035); neither does a sequence, nor an `or`
  with a sequence or an `and` among its alternatives: write
  `(A and B) -> C`, not `(A -> C) and B`.
- **A `where` may read a sibling's alias**, as those of the badge and the copy
  do above. Such an operand is judged once the sibling has its event: a badge
  that comes first waits, and is judged when a login comes. What its `where` says
  of the event alone is read as the event comes, as the filter of a stream is:
  with `where door == "lab" and user == l.user`, a badge at another door does not
  wait. Two operands that read each other cannot be judged in any order (E037).
  In a pattern that has a step before the `and` or after it, an operand can read
  only the siblings written before it (E039).
- **An event waits in the run it opens and in those already open**, so the
  three match also when the login, which the two others read, comes last. An
  event that waits is in no operand yet: an absence or a
  [closure](#kleene-plus-all) before the `and` goes on, and under `.stnm()` the
  event opens a run of its own.
- **A run holds at most 20 waiting events.** Past that the oldest leaves, but
  for the one that opened the run, and may miss its match. The log says so once
  for each `and`, and [`and_events_evicted`](../language/syntax.md#conditions-without-a-value)
  counts the events that come to a full run. An event that cannot be in the run's
  match takes no place: a run that a badge opened holds the events of its user
  alone. After a step, a run holds those of every user until an operand takes one:
  `partition by`, or a `where` that reads the step, keeps the others out from the
  start.
- **Each operand takes a different event.** `A as x and A as y` needs two As.
  An event takes the first operand, in source order, that it satisfies.
- **The window** counts from the earliest of the events, whichever came first.
  Under event time an operand may arrive after a later-stamped sibling and
  still match, as long as all the events fit in the `within`. Where one log
  lags behind another, an event stamped before the one that opened a run opens a
  run of its own, which finds the events after it that were read before it
  ([Timeout Handling](#timeout-handling)).
- **Each run completes once**, with the first partner read after it, and its
  match holds the event that opened it, as `A -> B` does: A1, A2, B gives two
  matches, (A1, B) and (A2, B); A, B1, B2 gives one, (A, B1). `.stnm()` and
  `.strict()` behave as they do for a sequence: under `.strict()`, an event that
  waited and that no operand takes ends the run.
- **A run leaves to the others an event that cannot be in its match**: one that
  makes a condition of an event it holds false, or that the equalities rule out,
  through any number of siblings. With `Badge where user == l.user` and
  `Copy where user == b.user`, a run that a copy opened takes the logins of its
  user alone. An event without a field that an equality reads is in no match, and
  counts in `filters_without_value`. An option of an `or` that does not bind the
  alias a sibling compares with takes no event.
- **Another comparison is not followed through a sibling still to come**, and a
  match can be lost. With `B where n > a.n` and `C where n > b.n`, a run that a
  C opened takes an A whose `n` is above the C's, and no B completes it. Write
  what follows from the two as well, `C where n > b.n and n > a.n`, and the run
  leaves that A to the others.

An `and` can sit anywhere in a sequence, and an absence can follow it. The
absence is watched from the moment the `and` completes to the pattern's
deadline, counted from its first event (the order, below):

```vpl
# Shipped and invoiced, then no complaint within the day
pattern Settled =
    Order as o
    -> (Shipment where order_id == o.order_id as s
        and Invoice where order_id == o.order_id as i)
    -> NOT Complaint where order_id == o.order_id
    within 1d
    partition by order_id

stream SettledOrders = Settled
    .emit(order: o.order_id)
```

**Implementation:** `StateType::And` with an `AndConfig` (one `AndBranch` per
operand, with one `AndOption` per event an `or` operand allows), in
`crates/varpulis-sase/src/and_op.rs`. A run inside an `and`
records which operands have matched; it is not filed in the predicate index,
and a checkpoint keeps what it has matched and what waits.

### Either (`or`)

`A or B` matches either event. It is a step like any other:

```vpl
# Paid by card or by transfer, then shipped
pattern Paid =
    Order as o
    -> (CardPayment where order_id == o.order_id as p
        or Transfer where order_id == o.order_id as p)
    -> Shipped where order_id == o.order_id
    within 1h

stream Delivered = Paid
    .emit(order: o.order_id, amount: p.amount)
```

- **An alternative can be a sequence or an `and`**, in parentheses:
  `A -> ((B -> C) or D) -> E` takes B then C, or D alone, before E. Without
  the inner parentheses, `A -> (B -> C or D) -> E` is `A -> B -> (C or D) -> E`.
  `NOT` and `all` are steps of their own, before the `or` or after it, and do
  not go in an alternative (E035).
- **Aliases**: only the alternative that matched binds its aliases. Give the
  alternatives the same alias, as `p` above, to read whichever came. A later
  step that reads an alias only some alternatives bind is flagged (W037): after
  the others it has no value and the comparison fails. In the stream that reads
  the pattern, the alias of an alternative that did not match is null: were the
  transfer above `as t`, `t is null` would say that the card paid.
- **Every alternative is followed at once.** When an event starts an
  alternative that needs more events, the run forks: a copy goes on in that
  alternative and the run stays open to the others. In
  `A -> ((B -> C) or D) -> E`, the events A, B, D, E match through D while
  the copy still waits for C. The first copy to complete its alternative ends
  the others, so a run gives at most one match through an `or`, but for one that holds
  [`each`](#every-event-that-follows-each); with
  `X -> ((B -> C) or (B -> D))`, X, B, D matches through the second. When
  one event completes several alternatives at once, the leftmost in the
  source wins. An `or` inside an `or` goes by the same two rules, and the
  outer one stays open: in `X -> (((B or (B -> C)) -> E) or D)`, a B ends the
  inner `or`, and an E or a D is next. After a closure (`X -> all B -> ((B where v > 5 -> C) or D)`),
  a B with `v: 7` starts the first alternative on the copy, and is in the
  closure of the run that waits for D.
- **After a closure, under `.each()`, an event that one alternative has let go goes
  on in the others**, until the `within` passes. The first alternative to complete
  ends the run before the `or`. It ends the other alternatives for the events that
  waited in it, and for those that the closure took after it began. In
  `A -> all B as b -> NOT X where v == b.v -> ((D -> E) or F)`, take an
  A, a B with `v: 1`, a B with `v: 2`, a D, an X with `v: 1`, then an F and an E.
  The F gives the second B its match. The X had forbidden the first B to the
  alternative of F, not to that of the D read before it: the E gives it its match.
  One event can complete two of them, the second for an event that the first had let
  go: both give their match. Which comes first is not promised, nor which one
  [`.latest()`](#latest-one-match-per-event) keeps.
- **Under `.strict()`** the event that forks the run is the run's next
  event: a later one cannot start another alternative.
  `X -> ((B -> C) or (D -> E))` matches X, B, C and X, D, E, not X, B, D, E.
  After a closure that takes that event too, the run goes on in the closure, for
  the alternatives it has not started.
- **At the run cap** a fork evicts another run if the backpressure setting
  evicts, never one of its own family. When it cannot, the run commits to the
  alternative the event started, as if there were no other, and the run cap
  counts a dropped run.

`pattern Either = A or B` matches each A and each B on its own; for a stream
of either type with nothing after it, `merge(A, B)` does the same without a
pattern.

### Precedence

Loosest first: `->`, then `or`, then `and`. Parentheses group.

| Written | Read as |
|---|---|
| `A -> B or C -> D` | `A -> (B or C) -> D` |
| `A and B or C` | `(A and B) or C` |
| `A or B and C` | `A or (B and C)` |
| `X -> A or B and C -> Y` | `X -> (A or (B and C)) -> Y` |

A step's `where` takes a whole expression, `and` and `or` included:
`A where x > 1 and B` filters A on `x > 1 and B`, and has no B step. To join a
filtered step, end it with its alias, `A where x > 1 as a and B`, or put it in
parentheses, `(A where x > 1) and B`. When `B` is a declared event type the
validator flags the first form (W038).

---

## Predicates

### Field Comparisons

A predicate follows its event type after `where`; there is no bracket form
(`Transaction[amount > 10000]`).

```vpl
pattern HighValue =
    Transaction where amount > 10000 as t

pattern SpecificUser =
    Login where user_id == "admin" and ip != "10.0.0.1" as login
```

**Operators:** `==`, `!=`, `<`, `<=`, `>`, `>=`

### Reference Comparisons

Reference fields from earlier events using aliases:

```vpl
pattern SameUser =
    Login as login
    -> Activity where user_id == login.user_id as activity
    -> Logout where user_id == login.user_id
    within 1h
```

A match holds the fields of each step's event under `alias_field`, so two
aliases one of which is the other followed by `_` are refused (E047): with
`a` and `a_b`, `a.b_x` and `a_b.x` are both `a_b_x`, and the one written last
was read for both. The key of the pattern has its own name on the match:
with `.partition_by(user_id)`, `user_id` is the key, and `user.id` the field
`id` of a step `user`. An object is read there as on its event: the `source.ip`
of a step `login` is `login_source.ip` on the match, and `p.login_source.ip` for
a step `p` that takes the match. Give each step an alias of its own: after
`A as a -> B as a`, `a.x` is the field of the last event taken under `a`, that
of `B`, which `varpulis check` warns about (W036). `first(a).x` is that of `A`,
and `count(a)` and `collect(a.x)` take both. Two closures under one alias are
refused (E057). Where one of the two is a closure,
each match has the events of both, and there is one for each event, or each
subset, of the closure alone. A step that compares its event with the one before
under the same alias is no such case:
`T as t -> T where x > t.x as t`. The alternatives of an `or` may share an
alias, which then stands for the event of the one that came: in
`(Card as p or Transfer as p)`, `p.x` is read where either has an `x`. In a
stream, a closure is a step of a sequence: `all A as b` on a stream with no
`->` is refused (E020). A closure on its own is a named pattern, which a stream
reads:

```vpl
pattern Burst = all A as b within 1m

stream T = Burst
    .emit(n: count(b))
```

Each `A` adds to the run and emits it (`n` is 1, 2, 3), until the minute
is out: the first `A` past it starts a new run. Such a pattern has one run
at a time (one per key under `.partition_by()`), and the next one starts
there even while the last stays open for events that come late, under a
`.watermark()` or while another type the pattern waits for lags. An `A`
that comes late, stamped before the open run's first event, starts a run
of its own, and an `A` that both cover goes into both.

### Compound Predicates

```vpl
pattern Complex =
    Event where (value > 100 and status == "active") or priority == "high" as e
```

---

## Temporal Constraints

### Pattern-Level Constraints

Apply to the entire pattern:

```vpl
pattern MustBeQuick =
    Start -> Middle -> End
    within 5m
```

### Per-Transition Constraints

Not available: a pattern takes one `within`, and it bounds the whole sequence,
counted from its first event. In `MustBeQuick` above, Start at 10:00, Middle at
10:04 and End at 10:06 do not match; the same three steps at 10:10, 10:12 and
10:14:30 do.

The bound is inclusive: an event stamped exactly `within` after the first one
is inside it, and End at 10:15 still matches the Start at 10:10. An event
stamped later never joins the run, however long the run stays open for the
others (below).

A sequence without a `within` keeps each start that no later step completes,
and once it holds as many runs as it may (10,000 by default), it opens no
other: `varpulis check` warns about one (W045). It is right on an input that
ends, such as a file. Neither a sequence under `.strict()`, whose run ends at
the first event that does not follow, nor a trend, which has
[one run per group](#one-run-per-trend), is warned about.

### Timeout Handling

A run that waits for a step ends, and emits nothing, once no event it still
needs can come inside its `within`: once the clock of a type it waits for has
passed its deadline. A type's clock is the latest time read of it. For a step
that reads a stream, it is the slowest clock of the input types feeding that
stream, less what the streams on the way hold back, as for an
[absence](../language/operators.md#absence-not-b). What is read of another type
alone does not end the run. So the events of a source that lags behind those of
the earlier steps find the runs that wait for them, however far behind they are,
while the pattern holds fewer runs than its maximum (below).

```vpl
stream Exfiltration = Login as l
    -> Upload where user == l.user as u
    .within(10m)
    .emit(user: l.user, bytes: u.bytes)
```

Where the uploads are read fifteen minutes behind the logins, a login stamped
10:00 waits for them. It ends once an upload stamped after 10:10 is read, though
a login stamped 10:25 has been read by then.

- In `A -> B -> C`, a run that holds its A ends once the clock of B has passed its
  deadline: the C that it needs can have been read before its B (below). Where
  nothing stays, as in `A -> B -> all C`, that run needs a C still to come, and
  ends once the clock of either has passed its deadline. One that waits for
  `B or C` ends once both clocks have, and so does one that holds one event of
  `B and C`. In `all A -> B` under `.stnm()`, an A that an open run takes opens
  none: the run ends once the clocks of B and of A both have, so an A that comes
  late, but inside its `within`, is still taken by it. In `A -> all A -> B` there,
  a run that holds its first A alone ends by the clock of A, whatever that of B.
- In a pattern with a trend that time completes, a run that no event of its
  [group](#one-run-per-trend) has come past stays open, whichever step it is at,
  until the clocks that its match waits for have passed its deadline too: in
  `A -> B -> all T.increasing(v) -> NOT Z`, those of T and of Z. A B or a T that
  comes late, but inside its `within`, is still taken.
- An event that comes behind another of its own type gives its run as much
  longer as it came late: what else the run needs can lag as much, where one
  key's events come behind another's. A login of a slow site, read eight minutes
  behind the latest login, keeps its run for eight more minutes by the clock of
  the uploads. Of the events a run holds, the one furthest behind decides. One
  that was read before the run began (below) gives it no more time.
  A match that time gives, that of an absence or of a closure that ends the
  pattern, comes as much later, and is dated at the deadline all the same.
  Whether an event is inside the `within` is still judged by its own time. What
  a window, an absence or a timer gives, and an event that an outer join gives
  alone, come behind nothing: a run that one of them starts waits no longer.
- Where a `.watermark()` holds back every type that a run of the pattern waits
  for, whatever step it is at (`Ack` alone in `Order -> NOT Ack`), it already
  covers as much of that lag, the least of them where they differ: only what the
  events of a run lag beyond it makes the run wait longer still.
- The lag of an event is counted from the latest event of its type that has been
  read, so it shows short by the time since the others' latest one. Where their
  logins come often, that is little. Where they come less often than a site is
  behind, a login of that site can show no lag at all, and its run end before its
  upload is read: `.watermark(out_of_order: 8m)` covers it whatever the rate.
- A run is given up at an event the pattern itself reads past that. An event
  that lags more than those its run holds, read after a later one of its type,
  may still find it when a stream on the way kept that later one from the
  pattern. How far behind events may come is what [`.watermark(out_of_order:
  ...)`](../reference/windows-aggregations.md#when-windows-close) declares.
- A type not read yet has no clock, and ends no run. On a live stream, the idle
  grace moves the clock of a quiet type on with the time that goes by, as for an
  absence.
- A step fed through a count window, or a session window, whose events go on
  without an `.aggregate()` goes by the latest time among the events that reach
  it, less what a `.watermark()` on the way holds back, and one of these events
  comes late by that time. Nothing bounds how far behind their sources those
  events are dated, so no source says when they have all come, and no idle grace
  moves that clock.
- Runs that wait for a source that lags, or for a rare type, stay open, and count
  against the pattern's maximum of
  [10,000](../language/syntax.md#conditions-without-a-value). Those that wait for a
  type never read do too, up to that maximum, on a live stream without an idle
  grace. In `A -> B -> C`, where the Bs lag or never come, the runs that the As
  start wait so: `.within()` with an idle grace, or `max_runs`, bounds what they
  hold. Where the uploads of the rule above are read fifteen minutes behind, a
  login that no upload follows keeps its run for twenty-five: at seven such logins
  a second, that is more than 10,000 runs.
- At its maximum a pattern lets go first of the runs that nothing can complete any
  more, then of those past their `within` whose next event is not on its way, an
  eighth of them at a time, the earliest deadlines first. Where none can go, it
  opens no new run. A run is past its `within` here once the latest time read of any
  type, less the pattern's `.watermark()`, has passed its deadline.
- The next event of such a run is on its way where its source lags, and has not been
  read over half of the `within` yet: the event that follows mostly comes soon. How
  far a source lags is what the last two events of it say that came in its own order,
  the smaller of the two. So the runs that wait for a source in time, or for one that
  was in time when it fell silent, make room. Of those that wait for the uploads read
  fifteen minutes behind, so does a login stamped more than twenty minutes before the
  latest.
- Each run that is not opened, and each that is let go of and whose source then gives
  an event from between its start and its end, counts in `runs_dropped`: the matches of
  those runs may be missing. For an `and` that opens the pattern and for which nothing
  stays, such an event can be stamped up to the `within` before the start. That
  event may have been for another run: this number can be far above that of the matches
  missed, and says that the pattern is at its maximum while a source lags. `max_runs`
  is what to raise.
- Before all these go the waits of an absence, or of a closure that ends the
  pattern, whose deadline the clock has passed and that wait on for a slow key:
  each gives its match then, though an event of that key still to come could have
  forbidden it, or gone into the closure, and counts in
  [`late_runs_cut`](../language/syntax.md#conditions-without-a-value).
- With `partition by`, each key has a maximum of its own. Over all the keys, the
  runs that wait for a step past their deadline are at most as many: they make
  room in the same way, and where more than that wait for an event on its way, those
  with the latest deadlines go too, and count at once. The waits that wait on past
  theirs are at most as many as well: beyond that, those with the earliest deadlines
  go, with their match, and count in `late_runs_cut`.

A sequence whose steps each take one event, without `each`, or are an
[`and`](#both-in-any-order-and) of such steps, gives the matches of time order
whichever source lags, where each source comes in its own order. What it reads
for a step stays until the clocks of the steps before have passed it, and for an
operand of an `and`, those of the other operands too, with that of its own type where
the `and` opens the pattern. In `A -> B` where the As lag
behind the Bs, an A takes the first B after it by their times, already read or
still to come. Where the logins of the rule above are read fifteen minutes behind
the uploads, each alert comes with its login. In `A and B` each A takes the first B
after it, and each B the first A after it, whichever of the two is read behind the
other. Here a failed logon and an alert of the antivirus on one host make a match, in
either order:

```vpl
pattern Infected = (Logon where ok == false as l and Virus as v)
    within 10m partition by host

stream Suspect = Infected
    .emit(host: l.host, user: l.user, file: v.file)
```

With the logons read an hour behind the alerts of the antivirus, a logon at 9:02
finds, as it is read, the alert of 9:05 that was read before it.

An absence at the end of such a sequence, or several in a row, is judged the same
way. What it forbids stays too, until the clocks of all the steps before have passed
it. `A -> NOT B` gives an alert for each A that `A -> B`, with the same condition,
gives no match for, and for no other. Where the As lag behind the Bs, an A that a B
follows is cancelled as it is read, and the alert of one that no B follows comes with
it if its deadline has passed.

- About 100,000 events are held for a program, and 10,000 for a step, an operand of an
  `and` or an absence, over all the keys. The bound is counted as each step takes an
  event, so where the types are read one after another a program can hold several
  times that: some three times for 100 rules, five and a half for a thousand. Past the
  bound, the earliest go. A run that comes from before one that has gone takes a later
  one, if any, or gives the alert of its absence if none of the rest cancels it, and
  counts in [`late_runs_cut`](../language/syntax.md#conditions-without-a-value). Under
  an idle grace, what waits for a type that is silent for longer goes too. An absence
  that forbids what a `merge()` gives keeps it until the slowest of its sources has
  passed it, so until the grace where one of them falls silent.
- An event that several patterns keep counts for each of them, and is in memory
  once.
- A pattern whose first type never comes, comes less than once in 256 of the
  events that it reads, or is read more than some 256 events behind the others,
  reads the condition of each later step or absence for each event of its type, as a
  run that waits there does: eighty rules whose first source is 2,000 events behind
  cost about 30 % more instructions an event than if nothing were held. A late
  event asks each event held where the condition has no equality: with 10,000
  held, up to some 20 million instructions.
- In one call, the event of a source that lagged can take as long as the kept
  events would have taken one by one.
- Time order is what you get where the type of each step after the first comes
  from one source. A later step on `merge(B, D)`, or on the results of another
  sequence without a key, can have another partner than in time order. The first
  step, and what an absence at the end forbids, can come from several.
- Each source is taken to be in its own order. An event that comes behind a later
  one of its own type finds what is still there, so it can have a later partner
  than in time order, and an absence that follows is judged from that one, or
  give the alert of an absence that was answered: nothing counts either. A
  `.watermark(out_of_order: ...)` as long as its delay, on the stream of the
  sequence or on the one that the step reads, keeps the right one for it. A run
  takes the first event after its last among those read, and does not go back for
  one that comes behind it. In an `and` that opens a pattern, a run whose first event
  has gone takes what comes from before that one, as the run of what comes no longer
  finds it.
- Where one type stands at several places of a pattern, as in `A -> A`,
  `A -> A -> B` or `A as p and A as q`, alone or before another step, its events
  are read as they come: a `.watermark()` does not put them in order for the later
  place.
- Nothing stays under `.strict()`, nor under `.stnm()` where a later step takes the
  type of the first or where an `and` starts the pattern, nor in a pattern with a
  `.not()`, an absence that a step follows, a step after `each` or `strict`, an `or` of
  steps or a closure. Nor where
  the type that comes first decides what an operand of an `and` takes: one that takes
  either of two types, `(B as b or C as c)`; two operands for one type, the first of
  which reads a sibling that the second does not wait for and does not wait for the
  second, as in `B as b and A where k == b.k as p and A as q`; or two such options
  of one operand.
  There only what is read after the event that opens a run counts for it. In
  `A -> NOT B -> C` where the As lag behind the Cs, the matches whose C is read first
  are missed. In `A -> all B -> NOT C` where the Bs lag behind the Cs, a C read before
  the first B cancels nothing. No counter tells of either. Nothing stays under
  `VARPULIS_SASE_TIME=processing`.

A program put back from a snapshot finds what the one that never stopped finds
while the program holds fewer than 100,000 events, and each pattern fewer runs than
its maximum.

Where one source lags behind another, six forms can also find other matches than
the same events in time order:

- A closure with an [`until`](#until-an-event-until) ends as the events are read. Where the
  Cs lag behind the Bs, a C read once the run has its D changes nothing, what `.each()` has
  given stays given, and a C stamped before the first B and read after it changes nothing.
  The Bs that leave for a C read late are not read again: in
  `A -> all B until C -> D -> B`, the last step takes a B read after the D.
  Where the Bs lag behind the Cs, a B stamped before the C and read after it is not taken.
- An absence between two steps is judged as the events come. In
  `A -> NOT B -> C`, where the Cs lag behind the Bs, a B stamped after a C cancels
  the run when it is read before that C.
- A closure ends at the step after it as the events are read. In `A -> all B -> C`,
  where the Cs lag behind the Bs, a C ends the closure at its own time: the Bs
  stamped after it leave, and the match is that of time order. What was read
  meanwhile is not read again. So the C stays hidden, and counts in
  `sequence_steps_out_of_order`, where the pattern makes something of those events:
  - past the C stands an absence, the event of an `until`, or a step that takes Bs
    again, as in `A -> all B -> C -> NOT X -> D` and `A -> all B -> C -> B`;
  - the closure is `all strict`, or the C or a step past it is to take the next event, by
    `strict`, `all strict` or `.strict()`: what is hidden breaks nothing;
  - the step is for more than one event and takes Bs itself, as `each B`, `(C or B)` and
    `(C or (D -> B))`;
  - an absence before the C, or a `.not()`, reads the last B. Under `.each()`, one that
    asks each B of the last closure has asked those that stay, and hides nothing;
  - a `.not()` reads the C, or an event past it.

  It stays hidden too after a trend; under `.stnm()` where the pattern begins with a B,
  as `all B -> C` does; and once the closure is over, by the event of its `until`, or by
  another operand where the C is one of an `and`.
  That count also takes an event that came behind where no match is lost for it.
  Where the Bs lag behind the Cs, a B stamped before the C and read after it is not
  taken. In `A -> all B -> C -> D`, where the Cs lag behind the Ds too, a D read
  before the C that it follows is passed over. No counter tells of these two.
- A trend after a step rises from the last event of that step read before its
  first point ([One run per trend](#one-run-per-trend)). Where the step's log is
  ahead, that event can be stamped after the trend's first points, and hides
  them. Where an absence comes before the step, an event that it forbids, stamped
  after the step before the absence, holds the base as soon as it is read, though
  it may be stamped before that base or after the next event of the step.
- An `and` that starts the pattern, where nothing stays, takes the first partner
  read, though it may be stamped before the run's own first event, and has no room
  for the next one.
- Under `.stnm()`, a pattern that starts with a closure holds one run at a time,
  and beside it, with `all strict`, those whose closure has ended. An event of the
  closure that lags behind others of its own type, read once the run it belongs to
  takes no more, opens the next one, sooner than in time order. In `all B -> NOT X`,
  an X read late ends the run, and the Bs stamped after it are in no run. No counter
  tells of either.

Two runs are matches when their `within` passes:

- a run in a closure that ends the pattern. Under `.each()` it has already
  emitted one match per event it took; under `.longest()` and `.subsets()`
  its match comes out now (see [`.longest()`](#longest-emit-once-at-completion));
- a run waiting out an absence (`-> NOT B`), which the deadline completes. A run
  that holds a closure gives the matches of its emission mode, as at a step after
  the closure.

Their deadline is judged on the clock of what can still cancel or extend them
(see [Absence](../language/operators.md#absence-not-b)). When it passes
several deadlines at once, their matches come out in the order of the
deadlines; those of one deadline by partition key, as windows that end at
one instant do, and those of one key, or with no `partition by`, in the
order their runs started. A run that completed or was cancelled before its
deadline holds none, and a window below the pattern does not wait for it.

Under processing time (`VARPULIS_SASE_TIME=processing`), the match of an absence
comes out at the first event the pattern reads after the deadline. With
`partition by`, events of other keys can leave it up to 100 ms more.

---

## Rising & Monotonic Patterns (v0.10.0)

Self-referencing Kleene predicates let you detect **strictly monotonic trends** — rising temperatures, escalating prices, increasing severity — where each event must compare against the previous captured event.

For convenience, Varpulis provides `.increasing(field)` and `.decreasing(field)` operators that generate the self-referencing predicate automatically.

### Using `.increasing()` / `.decreasing()` (recommended)

```vpl
# Strictly increasing temperature
stream RisingTemp = TempReading -> all TempReading.increasing(temperature) as rising
    .partition_by(sensor_id)
    .emit(sensor: rising.sensor_id, max: rising.temperature, count: count(rising))

# Strictly decreasing pressure
stream DropPressure = Sensor -> all Sensor.decreasing(pressure) as falling
    .partition_by(sensor_id)
    .emit(sensor: falling.sensor_id, min: falling.pressure)
```

The alias is there to be read: `all TempReading.increasing(temperature)`, without one, finds the same trends.

**Default emission**: `.increasing()` / `.decreasing()` automatically use `.longest()` mode — one alert when the trend ends. Override with `.each()` for per-event emissions:

```vpl
stream EachRise = TempReading -> all TempReading.increasing(temperature) as rising
    .partition_by(sensor_id)
    .each()    # one emit per rising event instead of one at break
    .emit(...)
```

### One run per trend

A trend has one run per group: it starts at the last event before the trend's first point, and while the trend lasts an event that does not continue it opens no other run. Under `.longest()`, a trend's default, each trend gives one match.

```vpl
stream Warming = TempReading as first
    -> all TempReading.increasing(temperature) as rising
    .partition_by(sensor_id)
    .emit(sensor: first.sensor_id, start: first.temperature, peak: rising.temperature, steps: count(rising))
```

Readings 10, 9, 8, 9, 12, then 11, of one sensor, give one alert, at the 11: `start: 8.0, peak: 12.0, steps: 2`. The 10 opens a run. The 9 cannot be the trend's first point, since it is not above the 10, so it opens a run that takes the place of the 10's; the 8 does the same. The 9 and the 12 are the trend's points: they open no run. The 11 ends the trend and opens the next run.

A trend lasts to its own first fall, however many points it has. Past the twenty events a closure lists, `peak` is still its last point, and `steps` stays at 20, with the rest counted in `_kleene_truncated` ([the Kleene event cap](../language/operators.md#the-kleene-event-cap)).

1. **A group is written.** A trend's group is its partition (`.partition_by()`), its run of the steps before the anchor step, and its keys: each field or field path that a part of the trend's condition, among the parts joined by `and` at its top, compares with `==` to the same field or path of the closure's own alias, of the anchor, or of a step before the anchor (`sensor_id == first.sensor_id`, `meta.site == first.meta.site`, either side). The key's value is the base's (below), or that step's; events without a value there, or with `null`, are one more group. Nothing else makes a group: a key inside a function, under `or` or `not`, between two different fields or paths, or reached through a place in a list (`tags[0]`) is a condition like any other, and so is one of `timestamp` or `event_type`, which are no fields. The group's run is its run past the anchor step: waiting for the trend's first point, or in the trend.
2. **Until the trend's first point, the base moves where the anchor step completes.** A run holds the trend's base, the event its rise is measured from: the last event of the anchor step (`first`), or, in a pattern that starts with the trend and has a step after it, the trend's first event. The anchor step completes at the step itself, at either alternative of an `or`, at the second half of an `and`, or at the last step of a sequence inside them. An event that completes it for a run of the group, and that the trend does not take as its first point, becomes the base, whatever part of the trend's condition refuses it. An event that only starts a part of the anchor step (the first step of a sequence in an `or`, one half of an `and`), or that the anchor's own condition refuses, moves no base: the runs it opens inside the anchor step follow the selection, as in a pattern without a trend. At the pattern's first step, the run that completes the anchor step takes the place of the group's waiting run, and when several do at one event, the one the selection opened last stays; under `.stnm()`, an event another run takes opens no run, and moves no base there. Past it, when the anchor step is one step or an `or` of single steps, the waiting run takes in place an event of its group that the step, or either alternative, takes: it keeps its earlier steps and its `within`, and the other alternative's alias no longer holds an event. Past an absence, as in `A -> NOT X -> B -> all C.increasing(v)`, a B completes the anchor step only when no X that the absence forbids has come since the A: from the first such X on, the base stays where it is, and the run goes on. Absences between the anchor and the trend, one or several, change nothing, and are watched from the new anchor; but where one of them forbids an event that would take the anchor step, that event cancels the run instead of moving its base. Under `where temperature > rising.temperature and temperature < first.temperature + 10`, after readings 10 and 5, a 12 rises from the 5, not from the 10, and a 16, too far above the 5, becomes the base. In a pattern that is only a trend, the trend's first event is a point: each reading is in one trend, which may hold that reading alone.
3. **While the trend lasts,** an event of its type and group that does not continue it ends a trend that ends the pattern: the match comes out, and the event, which is not in the trend, opens the next run, under `.stnm()` as under the default. A reading of another sensor is such an event unless a key or `.partition_by()` sets the sensors apart. In a trend followed by another step, an event of its group that the next step does not take is a dip: the trend skips it, and it opens no run in the group. For the trend, so is one that the next step takes beside it, after [`each`](#every-event-that-follows-each) or to begin an alternative of an [`or`](#either-or) that needs others: a copy of the run goes on with it, and the trend goes on, until each alternative has begun. A run of the group that completes the anchor step while the trend lasts leaves, with the events it holds. In `(T as s and U as u) -> all T.increasing(v) as t`, a `U` completes the runs of the `T`s before it, and opens a run that waits for a `T`. When the next `T` starts or continues the trend, that run completes the `and` while the trend lasts, and leaves: a second rise after the first, with no `U` between them, gives no match, since the `U` went with the run that left.
4. **An event that says nothing about the trend** opens no run in a group that has one, and neither moves the base, continues, ends nor dips the trend: an event of the trend's type that its condition does not take and that lacks a value the trend compares through the closure's own alias (no such field, or `null` there: the field of `.increasing()` and `.decreasing()` among them), and, on the events' time, an event stamped before the latest event of the group's run, which is hidden from that run (see [Sequence](#sequence)), though one that an absence before the anchor step forbids holds the base (point 2). An event the condition takes is in the trend, whatever it lacks: `where temperature > rising.temperature or alarm == true` takes a reading without `temperature` whose `alarm` is `true`. Under `.strict()`, an event of the trend's type that the condition does not take ends the trend whatever it lacks, unless it is hidden from the run. In a group that has no run, such an event is read as any other.
5. **An event of another group** goes to its group's run, or opens one.
6. **At most one run per group waits for its trend or is in it, inside its `within`,** and it keeps the group until the step after the trend takes it on, it completes, its `within` passes or the run cap drops it. Runs inside the anchor step and in the steps before it follow the selection and its bounds (`within`, the clock, the run cap), as in a pattern without a trend. A run's `within` starts at its first event: a run that takes another's place starts its own.
7. **A run past its `within` ends at its group's next event.** An event stamped past the `within` of its group's run counts as if the group had no run, and may open the next one; so does an event so stamped that completes the anchor step for a run of the group. A trend that ends the pattern gives its match at such an event of the trend's type, dated at the end of the `within`, or once the clock of that type has passed it. An event of another type does not end it: a login, say, can be read before the readings that precede it, and a reading that comes late, but inside the `within`, goes on with the trend. A match that an event completes comes at once, and a forbidden event read after it cancels nothing; one that time completes waits for the clock of each type that can still cancel it or cut the trend short (that of a `.not()`, or under `.strict()` any the pattern reads). A trend that an absence follows waits for time, and for the clock of the type that the absence forbids. A run waiting for its trend, or a trend followed by a step, is over for that event in the same way, but stays open for the events it still needs, while they can come ([Timeout Handling](#timeout-handling)). Under a `.watermark()` that lets events arrive late, an event that comes after, stamped inside the ended run's window, is stamped before the group's new run, which hides it (point 4).

A step before the anchor step follows the selection. In `Start -> TempReading as first -> all TempReading.increasing(temperature) as rising`, each `Start` opens a run, as under the default selection: each such run is a group of its own, and moves its anchor in place until its trend's first point.

With [`each`](#every-event-that-follows-each) before the step that begins a trend, each event that the step takes begins one: in `Start -> each TempReading as first -> all TempReading.increasing(temperature) as rising`, every reading is the base of a trend of its own. After a `Start`, readings 10, 9, 12, then 11 give two matches at the 11, the rises from 10 and from 9 to 12.

Past the pattern's first step, an anchor step that is an `and`, or that holds a sequence, keeps the event that completed it first as the base: an event that completes it again moves nothing. In `A as a -> (B as p or (C as q -> D as r)) -> all T.increasing(v) as t`, over an A, a B whose `v` is 10, a C, a D whose `v` is 5, then T readings 7 and 0, the B completes the anchor step first and stays the base: the 7 is not above its 10, and there is no match, though the D completes the step after it. In `A as a -> (B as p and C as s) -> all T.increasing(v) as t`, over an A, a B at 10, a C at 1, a B at 4, a C at 5, then T readings 6 and 0, the first B and C complete the `and`, and the C at 1 stays the base: the match holds the first B as `p`, the first C as `s`, and the 6 as `t`.

Each event passes every run of its partition. Without `.partition_by()`, a key in the condition keeps one run per sensor, all in one partition, and the cost of an event grows with the number of sensors. What the run of another sensor adds to it depends on how the key is written. When the key compares a field with the same field of an earlier event, the reading's own side first (`sensor_id == first.sensor_id`), and no other `==` with an earlier event is written before it, the engine tells the run apart by a hash of its key and does not read the condition for it. The condition is read for every run when the key is on a path (`meta.site == first.meta.site`), when it is written the other way round (`first.sensor_id == sensor_id`), or when the event holds no value for it, or `null`, a list, a map, a timestamp or a duration. It is also read for every run, whatever the key, when another step the run can take, an absence it watches, or one before the anchor step while the run waits for its trend, reads events of the same type, under `.strict()`, and in a trend that a `strict` step follows. To have many groups, use `.partition_by()` on the key's field: it takes each event to its sensor's runs alone, when every event the pattern reads carries that field.

A key inside a function (`where same_sensor(sensor_id, first.sensor_id) and temperature > rising.temperature`) makes no group: while a run waits for its trend, a reading of another sensor that the condition refuses becomes the base, as any refused reading does. Write the key at the top of the condition, or use `.partition_by()`.

### Manual Self-Reference (advanced)

If you need finer control over the predicate, you can write the self-reference explicitly:

```vpl
pattern StrictlyRising = SensorReading as first
    -> all SensorReading where temperature > rising.temperature as rising
    -> SensorReading where temperature < first.temperature as drop
    within 5m partition by sensor_id
```

**How it works:** The predicate `temperature > rising.temperature` compares each new event against the **last captured Kleene event** (not the first). The alias `rising` refers to itself — the engine:

1. **First Kleene event**: Compares against the previous step's event (the anchor `first`) when the anchor carries the field ([One run per trend](#one-run-per-trend) says which event that is). When it does not, `rising.temperature` is unknown, and the event is taken when it carries a `temperature` that is not `null`: a closure's first event is taken unless its condition is false whatever its alias would hold, and `temperature > rising.temperature` has no value for an event without `temperature` or whose `temperature` is `null`. A key on the closure's own alias (`sensor_id == rising.sensor_id`) still reads the anchor: a reading of another sensor is not the first event
2. **Subsequent events**: Evaluates `temperature > rising.temperature` against the previously captured event
3. **Terminator**: The final `SensorReading where temperature < first.temperature` closes the pattern

### Strictly Decreasing Values

```vpl
pattern CoolingDown = SensorReading as first
    -> all SensorReading where temperature < cooling.temperature as cooling
    within 10m partition by sensor_id
```

### Escalating Severity

```vpl
pattern Escalation = Alert as first
    -> all Alert where severity > escalating.severity as escalating
    within 1h partition by host

stream EscalationAlert = Escalation
    .where(count(escalating) >= 3)
    .emit(
        host: first.host,
        initial_severity: first.severity,
        final_severity: escalating.severity,
        steps: count(escalating)
    )
```

### Aggregating Over Trends

When you need **statistics** (count, average) over rising trends rather than individual matches, use `.trend_aggregate()` with the Hamlet engine for O(n) performance:

> `varpulis check` and the load refuse `.trend_aggregate()` (E090) until it
> is rewritten: the counts it gave ignored the closure's predicate and the
> partition. See the
> [trend aggregation tutorial](../tutorials/trend-aggregation-tutorial.md).

<!-- engine-refuses: E090 -->
```vpl
stream TrendStats = StockTick as first
    -> all StockTick where price > first.price as rising
    .within(60s)
    .partition_by(symbol)
    .trend_aggregate(count: count_trends())
    .emit(symbol: first.symbol, trends: count)
```

> **Note:** Self-referencing predicates (`rising.temperature`) compare against the **previous** Kleene event. Cross-referencing predicates (`first.temperature`) compare against a **fixed** earlier event.

---

## Partition Strategies

### Partition-By Attribute

Process patterns independently per key:

```vpl
pattern PerUser =
    all Login as logins
    -> Logout
    within 1h
    partition by user_id
```

The match carries the key under its name, so what comes after the pattern
reads it, and a window over the matches is by that key too:

```vpl
# How many times an hour each host fails, then succeeds within a minute.
stream PairsPerHost = Fail as f -> Ok as o
    .within(1m)
    .partition_by(host)
    .window(1h)
    .aggregate(pairs: count())
    .emit(host: host, pairs: pairs)
```

**Benefits:**
- Less work per event, which visits the runs of its own partition only
- Memory isolation (one partition doesn't affect others)
- Natural grouping for user/device/session patterns

**Memory Impact:**
- Each partition maintains its own NFA state
- N partitions = N × base memory

**Many runs in one partition:** an event visits only the runs of its own
partition. When one partition holds many waiting runs (a key of low
cardinality, or many orders waiting under the same key), that partition files
them in its own predicate index once it holds 8 runs, and lets them go under
4, as the non-partitioned runs do: an event then visits the runs it can
advance, and those for which one of the step's comparisons with an earlier
event has no value, not every run of its partition. It finds them by a field
written alone, `order_id == a.order_id`: written `Refund.order_id == a.order_id`,
the comparison is read by
[each run](../language/syntax.md#conditions-without-a-value). A partition of a run or
two never builds one. A snapshot records which indexes were on, and a restore
puts them back. In event time, a program restored from a snapshot this
version writes gives what the program that never stopped gives, under any
budget: the same matches, in the same order, and the same counts, whether
it was just compiled or went on past the snapshot, while the pattern holds fewer
runs than [its maximum](../language/syntax.md#conditions-without-a-value). Under
processing time (`VARPULIS_SASE_TIME=processing`), deadlines follow the wall
clock, and a restore can give other matches. `VARPULIS_SASE_INDEX=1` forces
the index, `0` disables it.

### Without Partitioning

Global pattern matching across all events:

```vpl
pattern GlobalPattern =
    SystemAlert -> AdminResponse
    within 30m
```

---

## Event Selection Strategies

SASE+ supports different strategies for selecting events when multiple matches are possible.

### Skip-Till-Next-Match (Default)

Every event that can start the pattern opens a run, including one that an open run also takes. Each step takes the next event that fits it. A run that has completed is closed. A pattern with a trend keeps one run per group instead (see [One run per trend](#one-run-per-trend)).

```vpl
# Given events: A1, B1, A2, B2
# Pattern: A -> B
# Matches: (A1, B1), (A2, B2)
#   B2 does not also complete (A1, B2): that run closed with B1

# Given events: A1, A2, B1
# Matches: (A1, B1), (A2, B1)

# Given events: A1, B1, B2
# Matches: (A1, B1)
#   skip-till-any-match, which Varpulis does not have, would add (A1, B2)
```

### One Role per Event (`.stnm()`)

An event that a run takes does not open a new run. With `A -> B` that changes nothing, since a B never starts the pattern and an A is never taken by a run waiting for a B:

```vpl
# Given events: A1, A2, B1
# Pattern: A -> B, with .stnm()
# Matches: (A1, B1), (A2, B1): both runs were open, and both take B1
```

The difference shows when one event type starts and extends the pattern; see [Selection Strategies](#selection-strategies).

### Strict Contiguity

Each step takes the very next event of the types the pattern names.

```vpl
# Given events: A1, B0, B1
# Pattern: A -> B where id != "B0" (strict)
# Matches: none: B0, a B that fails the condition, breaks contiguity

# Given events: A1, C1, B1
# Pattern: A -> B (strict)
# Matches: (A1, B1): the pattern never receives C events
```

---

## Debugging Patterns

### Verbose Output

`--verbose` prints each event on standard error as it is fed. In a
terminal, an emit then follows the event that completed its pattern:

```bash
varpulis simulate -p rules.vpl -e events.evt --verbose
```

The end of the run says what was lost: events a condition had no value for
(`filters_without_value`), events that came too late or out of a sequence's
order, runs that were not opened. See
[`varpulis simulate`](../reference/cli-reference.md).

### Seeing What a Step Receives

A stream that reads the same event type and prints it shows what the step
can take. It has no `.emit()`, so it adds nothing to the results:

```vpl
stream SeenLogins = Login
    .print("login:", user_id, status)
```

### Common Issues

#### 1. Pattern Never Matches

**Possible causes:**
- Event types don't match exactly (case-sensitive)
- Predicates are too restrictive
- Timeout is too short

**Debug steps:**
```vpl
# Remove predicates to test basic matching
pattern Debug1 = A -> B within 1h

# Add predicates back one at a time
pattern Debug2 = A where field > 0 -> B within 1h
```

#### 2. Too Many Matches

**Possible causes:**
- Missing predicates to constrain matches
- Every event that can start the pattern opens a run, so matches overlap ([`.stnm()`](#stnm-one-role-per-event) keeps an event that a run takes from opening another)
- Missing `partition by` causing cross-user matches

**Solution:**
```vpl
# Add partition to isolate matches
pattern Isolated =
    Login -> Action -> Logout
    within 1h
    partition by user_id
```

#### 3. Memory Growth

**Possible causes:**
- Kleene closures (`all`) over busy streams: each holds up to 20 events
- Too many partitions
- Timeout too long

**Solutions:**
```vpl
# Bound a closure in time
pattern Limited =
    all Event as events
    within 5m

# Partition on a low-cardinality field
pattern PerCategory =
    all Event as events
    within 5m
    partition by category
```

#### 4. Negation Not Triggering

**Possible causes:**
- Event type mismatch in NOT clause
- Timeout too short (event arrives just after)
- Negated event arriving before pattern start
- A step after the `NOT` whose event never comes: `A -> NOT B -> C` needs
  the C, within the `within`

**Debug:**
```vpl
# Ensure event types match exactly
pattern Debug =
    Start as s
    -> NOT Exactly_This_Type
    within 10m
```

---

## Performance Considerations

### NFA Complexity

| Pattern | States | Transitions |
|---------|--------|-------------|
| `A -> B` | 3 | 2 |
| `A -> B -> C` | 4 | 3 |
| `all A` | 2 | 2 (with self-loop) |
| `A -> all B -> C` | 4 | 4 |

### Memory Usage

```
Memory = O(partitions × active_runs × events_per_run)
```

**Recommendations:**
- Use short timeouts to limit active runs
- Partition by low-cardinality fields
- Avoid unbounded Kleene without timeout

### Throughput

Typical throughput on modern hardware:
- Simple patterns: 500K+ events/sec
- Complex patterns with Kleene: 100K+ events/sec

---

## What the Matches of a Closure Cost

A run holds the events that its closures took, the first twenty of each, and
nothing for the matches it will give. When it completes, its matches are made one
at a time: each goes through the operators after the pattern, `.where()`,
`.emit()`, `.to()`, before the next one is made.

| Mode | Matches of a closure of n events listed |
|---|---|
| `.each()` | n, one for each event |
| `.longest()` | 1 |
| `.subsets()` | 2^n - 1, the first 10,000 of them |

A match takes a few dozen steps of the budget of the event that completes it, and
its bytes for as long as something holds it: until a `.where()` drops it, until
the `.emit()` has made its event, or until the streams that read it have done so.
One that the budget has no room for is not given and counts in `calls_cut` (see
[What an evaluation may spend](../language/syntax.md#what-an-evaluation-may-spend)).

To have fewer matches made, put what tells them apart in the pattern rather than
after it: a condition on a step, a key in `.partition_by()`, a short `.within()`,
`.longest()` where one match a run is enough.

---

## Examples

### Fraud Detection

```vpl
# Multiple small transactions followed by large withdrawal
pattern SmurfingPattern = all Transaction where amount < 1000 as small
    -> Transaction where amount > 9000 as large
    within 1h partition by account_id

stream FraudAlerts = SmurfingPattern
    .emit(
        alert: "Smurfing",
        account: large.account_id,
        num_small: count(small)
    )
```

### SLA Monitoring

```vpl
# Request without response within SLA
pattern SLABreach = Request as req
    -> NOT Response where request_id == req.id
    within 5s

stream SLAAlerts = SLABreach
    .emit(alert: "SLA breach", request_id: req.id)
```

### IoT Device Monitoring

```vpl
# Device going offline (no heartbeat within 1m)
pattern DeviceOffline = Heartbeat as last_beat
    -> NOT Heartbeat
    within 1m partition by device_id

stream OfflineAlerts = DeviceOffline
    .emit(alert: "Device offline", device: last_beat.device_id)
```

---

## Trend Aggregation Mode

For patterns where you need **statistics over trends** (COUNT, SUM, AVG) rather than individual matches, use `.trend_aggregate()` instead of the default detection mode:

> `varpulis check` and the load refuse `.trend_aggregate()` (E090) until it
> is rewritten: the counts it gave ignored the closure's predicate and the
> partition. See the
> [trend aggregation tutorial](../tutorials/trend-aggregation-tutorial.md).

```vpl
# Instead of detecting each rising price pattern individually...
# Count how many rising trends exist (without enumerating them)
stream TrendCount = StockTick as first
    -> all StockTick where price > first.price as rising
    .within(60s)
    .partition_by(symbol)
    .trend_aggregate(count: count_trends())
    .emit(symbol: first.symbol, trends: count)
```

This uses the **Hamlet engine** (SIGMOD 2021) for O(n) aggregation instead of explicit trend construction, which can be exponential. Multiple queries sharing Kleene sub-patterns are automatically optimized via shared aggregation.

See [Trend Aggregation Reference](../reference/trend-aggregation.md) and [Trend Aggregation Tutorial](../tutorials/trend-aggregation-tutorial.md) for details.

---

## See Also

- [Language Tutorial](../tutorials/language-tutorial.md) - VPL basics
- [Windows & Aggregations](../reference/windows-aggregations.md) - Windowed pattern matching
- [Trend Aggregation](../reference/trend-aggregation.md) - `.trend_aggregate()` reference
- SASE: Wu, Diao, Rizvi, [High-Performance Complex Event Processing over Streams](https://doi.org/10.1145/1142473.1142520), SIGMOD 2006
- SASE+: Agrawal, Diao, Gyllstrom, Immerman, [Efficient Pattern Matching over Event Streams](https://doi.org/10.1145/1376616.1376634), SIGMOD 2008. Its section 2 defines the selection strategies
