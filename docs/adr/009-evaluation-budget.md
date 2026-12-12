# ADR-009: A Budget for Each Evaluation of VPL

**Status:** Accepted
**Date:** 2026-12-11
**Authors:** Varpulis Team

## Context

A VPL program is code the engine runs on each event: a `.where()`
condition, the fields of an `.emit()`, a `.process()` function with its
loops and its recursion, the condition of a sequence step, and, when the
program loads, the initial values of its top-level variables. A host
loads programs its users write and runs them on threads it shares with
other programs. What one evaluation may spend, in time and in memory,
has to be bounded by the engine, whatever the program says.

Three bounds hold already. User-function calls nest at most
`MAX_CALL_DEPTH` deep (256, 64 in WebAssembly), and a call past it cuts the
evaluation that made it: it has no value, and it counts in
`LossCounters::calls_cut`. A decoded message holds at most 1 MiB, 1 024
fields, strings of 256 KiB, lists of 10 000 elements, and nests 32 levels.
These bound the input and the depth of the calls. A loop's passes, the
calls a recursion makes side by side, and the size and depth of the values
an evaluation builds need a bound of their own, and one that composes: two
loops nested, each under a cap, multiply their caps.

## Decision

### A budget per evaluation

An outermost evaluation is one expression or one call the engine
evaluates: a `.where()` on one event, one field of an `.emit()` or of a
`.select()`, the call of a `.process()` function, a sequence step's
condition, a top-level variable's initial value, an alert's message. Each
starts with a full `EvalBudget`, which the evaluations nested in it (the
calls it makes) share:

- **Steps.** A step is a unit of work bounded by a constant, whatever the
  size of the program and of its input: a node of an expression evaluated, a
  statement run, a condition of an `if` or of an `elif` evaluated, a loop
  pass, a user-function call, an element a built-in function or the nesting
  check works through (an element of a list or a map, a part `split` makes,
  a match `replace` replaces, a comparison `unique` makes), or 256 bytes
  read, hashed, compared or copied (a string, a name, a map key, the pattern
  of a search each time it is searched for). A node may pay for the nodes it
  reads at once, as a call does for its arguments. `filter`, `map`,
  `unique`, `sort`, `range`, `replace`, `split`, `join`, `to_string`,
  `contains`, `==` on lists, and the others all pay for the elements they go
  through. The one exception is matching a regular expression, which a later
  change prices.
- **Bytes.** Each value the evaluation builds pays what it allocates,
  before it is allocated: a string its bytes, a list its own allocation
  and a slot per element (the size of a `Value`, 24 bytes on 64-bit
  targets), a map its own allocation, its table and an entry per key with
  the key's bytes, an emitted event the size it takes once emitted. A
  list, a map or a text that grows pays for each allocation it grows
  into: `push` on a full list, `set` of a new key, the text `to_string`,
  `join`, `lower` and `upper` write. The text of a number, a time or a
  duration pays its length. The scratch space that `unique`, `sort`, the
  functions reading a list's numbers (`sum`, `avg`, `min`, `max`,
  `variance`) and the aggregates over a Kleene closure's events take is
  paid the same way. A list built from values the evaluation already
  holds (moved, not copied) pays its own allocation and its slots. A
  value the evaluation reads and keeps (a name bound to a list, a field of
  the event) is copied and pays for the copy; a name it only reads
  (`len(xs)`, the list in `xs[i]`, `a == b`, the receiver of a method) is
  borrowed: nothing is copied. What the evaluator allocates for its own
  work on a node, whose size follows the program and not its input (the
  arguments of a call, a function's table of bindings, a name it looks
  up), is freed when the node ends; the node's steps pay for it.

The defaults are one million steps and 64 MiB per evaluation
(`EvalBudget::DEFAULT`). They sit far above what the repository's rules
take on the inputs the repository gives them. Over the workspace's tests,
the examples and the documented programs, run on the inputs the tests and
the examples' event files give them, and leaving out the tests of the
limits themselves, the most one evaluation took was 10 045 steps and
468 946 bytes: a constant list of 10 000 strings that `in` reads, which
builds the list as a literal at each evaluation. Next came 1 680 steps, a
recursive Fibonacci, and 1 571 steps, a loop that computes a fractal tile.
The examples took at most 11 steps and 372 bytes, and the documented
programs at most 98 steps and 297 bytes. A rule may take more on other
input.

An embedding host sets the budget per engine: `Engine::set_eval_budget`
in `varpulis-runtime`, `CompileOptions::eval_budget` and
`Program::set_eval_budget` in `varpulis-engine`. An engine enters its
budget at each of its entry points (and, on the asynchronous path, each
time its future is polled), so two engines on one thread each evaluate
under theirs. An evaluation that unwinds, out of a host function that
fails inside it, puts its thread back as it found it: the next evaluation
there starts with its whole budget and counts its own cuts.

### Past the budget, the evaluation is cut

An evaluation that goes past its steps or its bytes is cut, as one whose
calls nest too deep is: it has no value, nothing in it turns it into one
(`coalesce`, `is_null`, `??`), the `.where()` and the `.select()` drop
their event, the `.emit()` emits nothing, a `.process()` call emits none
of what it had emitted, an alert whose message is cut is not sent, and it
counts in `LossCounters::calls_cut`. That counter is the
count of evaluations cut, for any of four reasons: calls nested too deep,
steps spent, bytes spent, a value nested too deep. The engine logs the
reason in words, at most once every ten seconds per thread, with the
number of evaluations cut since the previous line (WebAssembly, which has
no clock there, logs the 1st, 2nd, 4th, 8th...).

A loop has no bound of its own: `while`, like `for`, runs until it ends or
until the step budget is spent.

### Values nest 64 levels at most

The lists and maps an evaluation builds nest at most 64 levels
(`MAX_VALUE_DEPTH`; a list of numbers is one level). The check is made where
a list or a map is built, on what it takes in, never by walking the list it
extends: a value copied in is checked as it is copied, and a value the
evaluation built is walked down to the depth left. The walk pays a step for
each element and each entry it visits, before it visits them; a number, a
string or another scalar is not walked. Past 64 levels, the evaluation is
cut. A decoded message nests 32 levels at most, so a message's values can be
wrapped in the lists and maps of a rule and still be carried.

### Values that outlive an evaluation

A top-level variable's initial value is an evaluation under the same
budget. When it is cut, the program is refused at load with an error that
names the variable and the reason; `Program::check` gives the same
verdict. A value a program keeps from one event to the next was built by an
evaluation, so it is bounded by the budget of the one that built it.

An emitted event goes to the engine's output as the evaluation built it:
it is moved to the output channel, or into what `Program::feed` returns,
and copied only when something else holds it, as when the stream also
forwards it to another.

### Ranges are counted through

`for i in 0..n`, `for i in 0..=n`, `for i in range(a, b)` and `for i in n`
run their passes without building a list. A range used as a value
(`len(range(0, n))`, `let xs = 0..n`) pays its steps and its bytes before
it is built, so one past the budget is cut before anything is allocated.

### Built-in functions pay for what they do

`filter` and `map` find the names their lambda reads in one walk of its
body, paid in steps, and copy those bindings once for the list, and none
it does not read. `unique` hashes the values it keeps: it keeps the first
of each group of equal values (`==` as VPL compares, `1` and `1.0` equal),
in order, and pays a step for each value it compares with among those of
the same hash. `substring`, slices and indexing count characters
without building an array of them. `replace`, `split`, `lower` and `upper`
work out the size of what they build, and pay it, before building it;
`join` and `to_string` pay for each allocation of their text before it is
made, and a step for each element of a list or a map they write.
`split` and `replace` search their string twice, to count what they build
and then to build it. Each search pays for the string and for the
pattern, which a search walks however short the string is; a pattern
longer than the string is not searched for.

### Alert messages

`.alert(message: "... {field} ...")` puts each field's text in place of its
`{field}` in one pass over the template: the text put in is not read again.
Building a message is an evaluation under the same budget. It pays its
bytes before it is built (the template, and one field's text per
placeholder), a step for each placeholder, a step for each element of a
list or a map it writes, and a step for each 256 bytes of the template
and of the text put in. A message past the budget is cut
and counted as an evaluation is, and the alert is not sent; the event
goes on down the stream. An alert with no template writes the event's
fields, paid for the same way.

## Alternatives Considered

- **A time limit per evaluation.** The same program on the same input
  would be cut on a loaded machine and not on an idle one, and a replay
  could differ from the run it replays. Reading a clock also costs more
  than decrementing a counter. Steps are deterministic.
- **Counting allocations in a global allocator.** It would see the
  engine's own allocations as well as the evaluation's, could not cut the
  evaluation that made them, and a failed allocation still ends the
  process.
- **One cap per construct**, as a loop count. Caps multiply when
  constructs nest, and each new construct needs its own. One budget per
  evaluation bounds them all, nested or not.
- **Bytes alive rather than bytes built.** A loop that copies a list on
  each pass (`xs := push(xs, v)`) frees what it built the pass before; its
  memory stays small while its work grows with the square of its passes.
  Bytes built bound the work as well as the memory.
- **A depth stored in each list and map.** It would make the nesting check
  constant, but it changes the layout of `Value`, which every crate shares
  and every snapshot holds. The check walks what a new list or map takes
  in, down to the depth left, and pays a step for each element and entry
  it visits.
- **Running each evaluation on its own thread under a watchdog.** A thread
  hop per evaluation costs more than most evaluations do.

## Consequences

### Positive

- An evaluation of any program the validator accepts takes at most a
  million steps and builds at most 64 MiB of values, by default, whatever
  its input.
- One counter and one log line tell a host that an evaluation was cut and
  why.
- Reading a name copies nothing: `len(xs)` and `xs[i]` in a loop over `xs`
  cost a step or two each, whatever the size of `xs`. `filter`, `map` and
  `unique` take time in proportion to their list.
- The work of one step is bounded by a constant, so the step budget bounds
  the time of an evaluation, regular expressions apart.

### Negative

- A rule that needs more than a million steps or 64 MiB in one evaluation
  is cut until its host raises the budget.
- A list or map nested past 64 levels cannot be built in VPL, although the
  parser accepts expressions nested up to 256 levels.
- A loop that copies a growing list on each pass (`xs := push(xs, v)`)
  pays a step for each element of each copy: under the default budget it
  is cut near 1 400 elements.
- Steps bound time without measuring it: a step that hashes 256 bytes
  takes longer than one that adds two numbers. Matching a regular
  expression is not bounded by a step yet.
- A host's scalar function pays a step for its call and one for each
  argument; the work it does inside is the host's to bound.
- Every node, statement, pass and call decrements a thread-local counter.
  The engine's benchmarks measure the cost (see the pull request that
  brought the budget in).

## References

- `crates/varpulis-runtime/src/engine/budget.rs`: `EvalBudget`,
  `MAX_VALUE_DEPTH`, the meters and the log line.
- `crates/varpulis-runtime/src/engine/evaluator.rs`: where steps and bytes
  are paid.
- `crates/varpulis-engine/tests/eval_budget.rs`: the budget, the nesting
  limit and the refused top-level variable, on a 2 MB thread.
- [Syntax: What an evaluation may spend](../language/syntax.md#what-an-evaluation-may-spend)
