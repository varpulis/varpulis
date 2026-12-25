# ADR-009: A Budget for Each Evaluation of VPL

**Status:** Accepted
**Date:** 2026-12-11
**Amended:** 2026-12-12, a budget per input event; 2026-12-23, what a
regular expression pays, values that are shared, the walks through them, and
what waits to be read; 2026-12-24, what a match pays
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
`LossCounters::calls_cut`. A decoded message holds at most 1 024 fields,
strings of 256 KiB and lists of 10 000 elements, and nests 32 levels.
These bound the input and the depth of the calls. A loop's passes, the
calls a recursion makes side by side, and the size and depth of the values
an evaluation builds need a bound of their own, and one that composes: two
loops nested, each under a cap, multiply their caps.

One input event may cause any number of evaluations: one in each stream
that reads it and in each stream below them, one for each event a stage
above emitted, one in each run of a pattern it is offered to. A bound on
each evaluation does not bound their sum.

## Decision

An evaluation pays for what it allocates, before it allocates it, and nothing
for a value that it shares; the events that it emits take at most its bytes all
together, written out in full, as if they shared nothing. An input event pays
for each event that the engine emits or copies while it handles it, at that
same size. It pays for each match too, of a pattern or of a join, for as long as
something holds it.

### A budget per evaluation

An outermost evaluation is what the engine evaluates for one operator on
one event, or once: a `.where()` on one event, the fields of an `.emit()`
or of a `.select()` on one event, the call of a `.process()` function, a
sequence step's condition, a top-level variable's initial value, an
alert's message, the line `.print()` writes for one event, the text
`.log()` writes, the topic a `.to()` computes for one event. Each starts
with a full `EvalBudget`, which the evaluations nested in it (the calls it
makes) share:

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
  through. `regex_match` pays for its search, and for the compile of a
  pattern the program does not write
  ([below](#a-regular-expression-pays-for-its-search)).
- **Bytes.** Each value the evaluation builds pays what it allocates, before
  it is allocated: a string its bytes, a list its own allocation and a slot
  per element (24 bytes, the size of a `Value`), a map its own allocation,
  its table and an entry per key with the key's bytes, an emitted event the
  size it takes once emitted. The sizes are those of a 64-bit machine, on
  any machine, so that an evaluation is cut at the same place in WebAssembly,
  where a value takes less. There are two exceptions. The hash by which
  `unique` finds an element is shorter there, so more elements share one, and
  each comparison between them is a step. The other is the
  [limit of a pattern](#a-regular-expression-pays-for-its-search) that an
  event carries. A list, a map or a text that
  grows pays for each allocation it grows into: `push` on a full list, `set`
  of a new key, the text `to_string`, `join`, `lower` and `upper` write, the
  line `.print()` writes and the text `.log()` writes. The text of a number,
  a time or a duration pays its length. The scratch space that `unique`,
  `sort`, the functions reading a list's numbers (`sum`, `avg`, `min`, `max`,
  `variance`) and the aggregates over a Kleene closure's events take is paid
  the same way. What the evaluator allocates for its own work on a node,
  whose size follows the program and not its input (the arguments of a call,
  a function's table of bindings, a name it looks up), is freed when the node
  ends; the node's steps pay for it.

A string, a list and a map are shared: to keep one is to count one more
holder of it. So a value the evaluation reads and keeps (a name bound to a
list, a field of the event, an element, a literal or a constant of the
program, an argument, what a function returns) is none that it builds, and a
list built of such values pays its own allocation and its slots. A function
that changes a list or a map in place (`push`, `pop`, `set`, `sort`, `reverse`,
`unique`) changes one that nothing else holds. When something does, the slots or
the entries are copied first, a step for each, and paid for as a new list or a
new map; the values in them are shared.

A string made of pieces (`a + b`, `replace`, `join`, the text of a list) is
written in a buffer of the thread, then placed in its one allocation. The
evaluation pays for that allocation, or for those that a text which grows
would make. The buffer is not counted: it is no longer than the string, and
the thread keeps at most 64 KiB of it.

The defaults are one million steps and 64 MiB per evaluation
(`EvalBudget::DEFAULT`). They sit above what the repository's rules
take on the inputs the repository gives them. Over the workspace's tests,
the examples and the documented programs, run on the inputs the tests and
the examples' event files give them, and leaving out the tests of the
limits themselves, the most one evaluation took was 247 911 steps, nearly
all for the compile of a pattern that an event brings,
`(?i)^[^\s,]+\s[\W_NAME]+$`. A line searched for each of 200 patterns that
a program writes took 163 197. Without a regular expression, the most was
57 855 steps and 520 136 bytes: an `.emit()` of 4 441 fields, each of which
looks a value up in a range. The program holds a constant, and each list and map
in it, and no evaluation builds one without a range: to look a value up in one of
10 000 strings takes a step for each that `in` compares with it, and no byte. A
range in a constant is made where it is read, and an entry beside it is read
without it. A recursive Fibonacci took 1 681 steps,
and a loop that computes a fractal tile 1 571. The examples took at most 76
steps and 2 056 bytes, and the documented programs at most 4 742 steps, a
pattern searched in a command line, and 2 864 bytes. A rule may take more on
other input.

No value takes more than `isize::MAX` bytes, the most one allocation may
take: a budget's bytes past it are taken as `isize::MAX`. A budget past
the memory the host has bounds nothing.

An embedding host sets the budget per engine: `Engine::set_eval_budget`
in `varpulis-runtime`, `CompileOptions::eval_budget` and
`Program::set_eval_budget` in `varpulis-engine`. An engine enters its
budget at each of its entry points, so two engines on one thread each
evaluate under theirs. An evaluation that unwinds, out of a host function
that fails inside it, puts its thread back as it found it: the next
evaluation there starts with its whole budget and counts its own cuts.

### A budget per input event

Each input event is handled under a budget of its own, an `EvalBudget`
too, on top of each evaluation's. Every evaluation it causes spends from
both:

- **Steps.** The steps each evaluation takes come off the input event's,
  in every stream and every stage it reaches and in every run of a
  pattern it is offered to. An evaluation cut on its own budget takes the
  steps it had taken; cut in a `regex_match`, it takes all it had left, so
  that the input event is charged the same whether the thread had the
  compiled form of the pattern or not.
- **Bytes.** An event emitted while the input event is handled, by an `emit`
  statement, an `.emit()` or a `.select()`, is held until the input event is
  done: in the lists between the stages, in the output, in what
  `Program::feed` returns. It comes off the input event's bytes at its size
  written out in full: the event and its table of fields, as an emitted event
  is paid for, and the names and the values in it as if it shared none of
  them. That is what it takes in every output and in every snapshot that has
  it, where each name and each value is written wherever it stands. So a name
  counts at its length in bytes wherever it is written: that of a field of the
  event, and that of an entry of a map, at any depth of its values. A list may
  hold another twice for a slot each: forty lists, each of which holds the
  next one twice, are 2^40 elements there. The evaluation that emits the
  event pays for the values that it builds as it builds them, and holds them
  all against the input event's bytes once they are built, a step for each
  element and entry of a list or a map among them. It stops as soon as they
  take more than the input event has left, or more than the evaluation's own
  bytes with those it emitted before: a loop that emits one string of 64 KiB
  with each number of a list is cut past 64 MiB of results, by default. An
  `emit` statement emits only in a `.process()` call, which collects its
  event: a program that reaches one from elsewhere is refused when it loads
  (E019). Each copy of an event that the engine makes while it handles the
  input event, and holds until the input event is done, comes off its bytes
  too, at the same size, before it is made: an event a stream passes on under
  its own name, the output's copy of an event that something else still holds
  when it goes out (the stream's input, a window, a pattern's run, another
  `.to()`), the copy a `.score()` adds its fields to, the copy of a late
  event a side output takes. So does the text of the topic a `.to()`
  computes, which goes out with its event. Every event emitted counts once
  until the input event is done, even if a later operator drops it; the
  events of an evaluation that is cut are not emitted and do not count. What
  an evaluation builds and frees along the way is bounded by its own bytes.

An evaluation starts with the lesser of its own budget and what the input
event has left. One that goes past what the input event has left is cut,
for the input event's budget, and emits nothing. An `.emit()` whose fields
are literals and field names computes nothing; its event is held all the
same, with its values, and one past the bytes the input event has left is not
emitted and counts as cut. A copy past the bytes the input event has left is
not made: the event goes no further, and counts as cut.

An input event is an event given to the engine (each event of a batch, each
event a `Program` is fed, each event a timer fires), or a result that time
gives: each window or session closed, by the clock, a flush or the end of
the input, is an input event of its own, however many close at once, and so
are the matches a pattern's absences complete at one deadline. Each starts
with its whole budget; two engines on one thread each handle theirs under
their own.

**A match pays for as long as it is held.** The matches that an event completes,
or that one deadline does, are made one at a time: each goes through the
operators after its pattern before the next one is made. What holds one soon
lets go of it: a `.where()` refuses it, an `.emit()` makes an event of its own
from it, the streams below have read it. So a match, of a pattern or of a join,
does not pay as an emitted event does, until the input event is done, and
neither does the event that an `.aggregate()` makes for a window or for a group:

- its **steps** do not come back: one for itself, one for each field that it can
  have, one for each event that it is made of. They bound how many matches one
  event gives. What an `.aggregate()` makes takes none: there is one at most for
  each event of the window, which brought its own steps (below), or is a match
  that paid for them;
- its **bytes** come back when nothing holds it any more: the event and its
  table of fields, as an emitted event is paid for, and the list of the events
  that it is made of. It shares its values with these events, and its names with
  the other matches of the input event. The result of a join, or of an
  `.aggregate()`, has its names to itself, and pays for them among its bytes;
- **a name** that the matches of an input event give to a field of the events
  that they took, `a_x` for the field `x` of `a`, is made once for all of them.
  The first that has it pays for it, its text and 176 bytes for what finds it
  again, and these bytes do not come back: another match may have the name when
  that one is gone. A stream keeps up to 64 KiB of names for each step of its
  pattern, for the input events to come; each of them pays all the same for
  those that its own matches have, so that what it pays does not depend on the
  ones before it;
- **all its names and its values, written out in full**, come beside, where it
  stays or goes out, which is how a snapshot and an output write it. In a run of
  the pattern of a stream below, in a join or in a window, it pays for them as
  long as it is held there. In the output, or where it waits for the turn of a
  stream (below), they do not come back, nor do its other bytes. To size it
  takes a step for each element of its lists and maps, and for each 256 bytes of
  its texts and names.

A match that finds too few bytes left is not made, or does not go to what would
hold it, and counts in `calls_cut`. The next one may be smaller, or find the
bytes that another gave back. Once the input event has no steps left, none is
made, and each match that it still completes counts. The pattern itself goes on
as after any other: a match that is cut changes nothing of what it gives of the
next events. A stream below that would have held the match does not have it.

So what one event holds follows what it gives, not how many matches it has. A
stream that ends in an `.emit()` holds one match at a time, and the events that
it emits. A stream that another reads gives it the matches of an event all
together, and they wait there until each has been read: about 3,200 bytes each for
a pattern of three steps whose events have seven fields, one of the steps a
closure that lists twenty events, so that 256 MiB hold 83,000 of them.

**What waits keeps the budget of its input event.** An event that a stream has
yet to read, because something due before it can still come
([What a stream reads first](../reference/windows-aggregations.md#what-a-stream-reads-first)),
waits with what its input event has left, and is read under that in a later
call, or after a restore: a snapshot keeps which events came of one input event,
and what it has left. An event that comes is read first by the streams that wait
for nothing, then by those that take turns to read in time order, under the same
budget. So one input event takes one budget at most, however many streams read
it and whenever they do, and where the input is cut into calls changes nothing.
A restore can move a cut, once an event has too few bytes left: the output's copy
of an event that something else holds is paid for, and that can be a run which is
over, and which a restore leaves behind.
A call can take more than one: the event that ends a wait has all that waited
read in its call, up to `Program::max_waiting` events for each stream, 10,000
unless the host sets another number, each under its own budget. A host whose
calls must stay short sets a lower number, or an idle grace.

**What a sequence has read ahead is asked at the price of no input event.** A
condition asked of an event that a sequence keeps for a source that lags
([Timeout Handling](../guides/sase-patterns.md#timeout-handling)) has the budget
of one evaluation, and takes nothing from the event at hand, so that its answer
is the same whenever it is asked: at the longest, the call of an event that comes
behind the others asks the last 319 events of each pattern, and offers each run
that it moves those kept after it, as so many events read one by one would have.

**The events a window gives bring their own budget.** They came one at a time,
and what reads them once the window gives them was counted when none of them
came: the operators between the window and its aggregate, the arguments of the
aggregate, a `.pattern()`, a stream below. So when a window gives its events,
because time or the end of the input closes it or because an event fills it, the
input event has 5 000 steps more for each of them, whoever reads them next, and
2 KiB more, for what comes of them: `.window(1h)` then `.partition_by(ip)` gives
a result for each address, and a window may hold one event of each. Those that
the input event put in the window itself bring neither: it pays for what reads
them as it does without a window, so that its budget bounds its matches where a
count window follows their pattern too. A session gives its events as a window
does. The matcher of a `.pattern()` after a window is one evaluation that reads
them all, and its own budget has 5 000 steps more for each.

What an input event may take then follows what its windows give: 128 000 000
steps and 256 MiB, and 5 000 steps and 2 KiB for each event of a window that it
closes, or that it fills and that came before it. A count window that slides by
one event gives all it holds at each: the events of `.window(1000, sliding: 1)`
may cost 132 995 000 steps each. An input event whose matches make such a window
slide several times is given the same events again: they bring their steps each
time, and their bytes once, so that what it may hold follows what the window
holds.

An evaluation that reads one event of a window and goes past its own budget is
cut and counted, and leaves that event out: of what an operator passes on, of
the value of an aggregate. Once the input event has nothing left, the events
that follow are not read at all. A field of an aggregate that would miss one,
because its argument is not evaluated on it or because an operator before the
aggregate dropped it, then has no value, rather than that of a part of the
window, and counts in `values_left_out`.

The defaults are 128 000 000 steps and 256 MiB per input event
(`EvalBudget::EVENT_DEFAULT`), more than a hundred times the steps, and
nearly forty times the bytes, that an input event of the repository's rules
takes. Measured as for an evaluation, over the workspace's tests (leaving out
the tests of the limits themselves), the examples and the documented
programs, on the inputs their tests and event files give them:

| programs | most steps | most bytes of emitted events and of the copies held, their values included |
|---|---:|---:|
| the workspace's tests | 247 911 | 6 800 000 |
| the examples | 117 | 20 955 |
| the documented programs | 4 742 | 7 582 |

The most steps are those of the one evaluation of 247 911 above. The most bytes
came from a deadline that completes 10 000 matches of a pattern, one for each
subset of a closure's events, the most that a run gives. What the matches take
themselves (above) is not in these figures: a few dozen steps each, and the
bytes of those held at once. A rule may take more on other input.

An embedding host sets it per engine: `Engine::set_event_budget` in
`varpulis-runtime`, `CompileOptions::event_budget` and
`Program::set_event_budget` in `varpulis-engine`.

### A walk through a value is paid for wherever it is made

To compare two values, or to hash one, is to walk through a list, a map or a
text to its end, or to where the two differ. A value that many hold takes its
memory once, and is walked for each run of a pattern and each event of a
window that asks. The engine makes such walks outside an expression too:

- a comparison that a sequence's step makes itself, of two fields or of a
  field and a literal, the one that tells whether an event is of the group of a
  trend, and the one that tells whether the operands of an `and` have equal what
  their `where`s say they have;
- the key of a `.partition_by()` and of a join's `.on()`, which is hashed to be
  found among the others, once: a list or a map of more than 256 elements keeps
  its hash, which also gives its place where the keys come in order;
- each value that `count_distinct` hashes, over a window or over a step;
- the list of maps that a `.pattern()` is given: a step for each event and for
  each of its fields. It takes about the bytes of the events, which the window
  holds already, and they are not counted.

Each takes what it takes in an expression, a step for each element and for
each 256 bytes of a text or of a name, in an evaluation of its own: off the
input event's steps, then. One `count_distinct` is one evaluation, with 5 000
steps more for each event, as the matcher of a `.pattern()` has. A number, a
time, a text of at most 256 bytes and any other value that is compared at once
take nothing.

What is cut has no value. A comparison does not hold then, and neither does the
`not` of it; an `or` goes by its other operand. An event whose key is cut is
dropped as one that has no such field. A `count_distinct` is left out of its
result, and so is each aggregate of a window when it is for want of the input
event's steps that a key was cut: it would be the number of some of the events.

### Past the budget, the evaluation is cut

An evaluation that goes past its steps or its bytes is cut, as one whose
calls nest too deep is: it has no value, nothing in it turns it into one
(`coalesce`, `is_null`, `??`), the `.where()` and the `.select()` drop
their event, the `.emit()` emits nothing, a `.process()` call emits none
of what it had emitted, an alert whose message is cut is not sent, a text
`.log()` writes is written as `null`, as are the value a `.print()` was
writing and each after it in its line, and it counts in
`LossCounters::calls_cut`. That counter is the count of evaluations cut,
for any of five reasons: calls nested too deep, steps spent, bytes spent,
a value nested too deep, the input event's budget spent; and of the matches
that their input event could not pay for (above). The engine logs
the reason in words, at most once every ten seconds per thread, with the
number of evaluations cut since the previous line (WebAssembly, which has
no clock there, logs the 1st, 2nd, 4th, 8th...).

A loop has no bound of its own: `while`, like `for`, runs until it ends or
until the step budget is spent.

### Values nest 64 levels at most

The lists and maps an evaluation builds nest at most 64 levels
(`MAX_VALUE_DEPTH`; a list of numbers is one level). The check is made where
a list or a map is built, on what it takes in, never by walking the list it
extends: a value put in it is walked down to the depth left. The walk pays a
step for each element and each entry it visits, before it visits them; a
number, a string or another scalar is not walked. Past 64 levels, the
evaluation is cut. A decoded message nests 32 levels at most, so a message's
values can be wrapped in the lists and maps of a rule and still be carried.

### Values that outlive an evaluation

A top-level variable's initial value is an evaluation under the same
budget. When it is cut, the program is refused at load with an error that
names the variable and the reason; `Program::check` gives the same
verdict. A value a program keeps from one event to the next was built by an
evaluation, so it is bounded by the budget of the one that built it. What it
shares is bounded too: a list or a map that an evaluation gives to a top-level
variable, or to an aggregate as its argument, takes at most the bytes of an
evaluation, written out in full, the names of its maps included, and the
evaluation takes at least a step for each element in it and for each 256 bytes
of a string or of a name, those it took to compute it among them. It is cut
otherwise.

An emitted event goes to the engine's output as the evaluation built it:
it is moved to the output channel, or into what `Program::feed` returns,
and copied only when something else holds it, as when the stream also
forwards it to another. The copy is of the event and its table of fields:
the values are shared.

A string, a list or a map is freed with the last value that holds it. A
snapshot writes each event once, whatever holds it, and those that held it
share it again after a restore. A value that two events hold is written whole
in each, and a restore reads each as its own, short texts apart: those that
come again are shared, as a decoder shares them.

### Ranges are counted through

`for i in 0..n`, `for i in 0..=n`, `for i in range(a, b)` and `for i in n`
run their passes without building a list. A range used as a value
(`len(range(0, n))`, `let xs = 0..n`) pays its steps and its bytes before
it is built, so one past the budget is cut before anything is allocated.

### Built-in functions pay for what they do

`filter` and `map` find the names their lambda reads in one walk of its
body, paid in steps, and give it those bindings, once for the list, and none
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

### A type that holds a `float` is paid for by the value

An integer bound to a parameter, a result or a variable declared `float`
becomes one. When the type holds the `float` further in, `[float]` or a
struct, the value is gone through: a step for every four elements, entries or
fields, and for each 256 bytes of a field's name, whatever the size of the
type. The types that a function declares are read once, when the program
loads, and one that holds no `float` costs nothing. That of a `let` or a `var`
in a lambda's block is read each time the block runs, a step for each type
written in it: one for `[float]`, two for `{str: int}`.

### A regular expression pays for its search

`regex_match` compiles its pattern to an NFA and walks it over the text, a
byte at a time. The bytes read so far put the walk in a *state*, the NFA
states they lead to; the next byte takes it to another, a *step of the walk*.
A table keeps the steps of the walk that the searches of a pattern took, so
that a later search finds them instead of walking them again. The answer is
the one the `regex` crate gives.

**What a search pays is a function of its pattern and its text**, and of who
writes the pattern: the program, or anyone else. A step of the walk that the
table has costs what finding it costs, so a search pays the same whatever the
searches before it left there: the first and the thousandth, on any thread, on
any processor, after a restore. An evaluation cut once is cut every time.

| a search pays | steps |
|---|---:|
| to start, whatever it reads | 8, and 1 for each 16 bytes of the pattern |
| for each byte it reads, and for the end of the text | 1 |
| for each step of the walk, the first time it takes it | 40, and 1 for each NFA state it looks at, each branch of one that has three or more, and each 16 bytes the table keeps of it |
| for each byte it walks without the table | 8, and 1 for each NFA state it looks at and each branch of one that has three or more |
| to come back to the table after that | 32, and 1 for each 16 bytes the table keeps of the state it is in |

A search walks without its table once it has paid 65 536 steps for what the
table keeps, about a megabyte, and beside a character that is not ASCII when
the pattern has a Unicode word boundary (`\b`). Between two searches, a table
keeps at most 64 KiB; one that holds more at the end of a search goes back to
what it held before any.

**A pattern the program writes is compiled once, and costs no evaluation its
compile**, wherever the program writes it: an argument of `regex_match`, a
constant, a list that `.filter()` or a `for` goes through, a value given to a
function. The load compiles those written as an argument, and refuses the
program for one that does not compile. When a call takes its pattern from a
value, any text of the program may be that pattern: each is compiled the first
time a call takes it, in the event that does, and no budget counts it. That is
some milliseconds for a list of usual patterns, and some seconds for a program
at the limit of all of them together (below). The load has compiled them to
hold that limit, and keeps none: most of the texts of a program are no pattern.

Its searches pay less too, for two things that the compile finds once:

- *The first steps of its table.* They are taken ahead, from the states nearest
  to the start, for the bytes of ASCII, in a fixed order, as many as 8 KiB
  hold. They follow from the pattern alone, and a search that finds one pays
  its byte. Taking them costs no more steps than the compile did: the limit on
  the compiles of a program bounds it as well.
- *Where a match may start*, when each starts with one of a few literals: one,
  or two or three of a byte each, or up to 16 of three bytes or more. The
  search jumps there, for 4 steps and 1 for each 16 bytes it jumps over, 2 past
  eight literals.

A pattern that the program does not write has neither. On a command line, a
search of it takes some 1 000 steps, and most of those of the program's
patterns fewer than 100.

**A pattern that comes from an event, or that the program builds, costs its
compile to each evaluation that takes it**, once, whether the thread has the
compiled form at hand or not. A thread keeps 4 MiB of those forms and their
tables, the last used, beside those that the evaluation under way has paid
for. A pattern that does not compile is kept as they are, for its price.

| a compile pays | steps |
|---|---:|
| to start, whatever the pattern | 4 096 |
| for each byte of the pattern | 256 |
| for each class by name (`\w`, `\d`, `\pL`) | 4 096 |
| for each class by name and value (`\p{script=Greek}`) | 65 536 |
| for each item of a class in brackets | 4 for each range the class holds with it, or 16 when the item does not come after the others |
| for each `&&`, `--` or `~~`, whose result is an item too | 16 for each range of its two sides |
| for each class that `(?i)` folds | 16 for each range it holds, and 4 for each character of those with letters that have another case |
| for each class that `^` negates | 4 for each range it holds |
| for each byte of the compiled form | 8 |

The parser puts a class in order again at each item it adds, and reads the
characters that `(?i)` folds one by one. Of a class by name that is negated
(`\P{Greek}`), it folds what the class leaves out. The bytes of a compiled form
are counted as a 64-bit machine holds them, whatever runs the engine: 24 for
each state of the NFA, and beside them 8 for each range of bytes in a state
that has several, 4 for each branch in one that has more than two.

The limits of a pattern:

| | written by the program | from an event, or built |
|---|---:|---:|
| its length | | 64 KiB |
| the nesting of its groups and classes | 250 | 250 |
| its compiled form | 10 MiB | 128 KiB |
| the compile of all of them together | 2³¹ steps | the evaluation's budget |

Past one of the first column, the program is refused (E052) for a pattern
written as an argument or as a constant. An element of a list, or any other
text that a call takes from a value, has no value then, as one that does not
compile; so has a pattern past one of the second column. The limit of all
together refuses the program wherever it writes them: when a call takes its
pattern from a value, it counts every text the program writes. A pattern that
costs more than its evaluation has left cuts it: under the default budget, any
past the 128 KiB does.

The limit of a compiled form is on what its compiler holds as it builds it:
from 1.2 to three times the form, and less in the browser, whose pointers are
half as large, so that it takes somewhat larger patterns there. What the
patterns of a program hold follows: 256 MiB of compiled forms at most, by their
limit together, and for each its table, 64 KiB at most between two searches,
and what is taken ahead of it, about 8 KiB.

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
- **A cap on the events one input event may cause, or on the stages it
  may go through.** It bounds neither what each of those events costs nor
  the runs of a pattern each is offered to. The steps of all the
  evaluations bound the work, whatever causes it.
- **A budget per stream, or per stage.** The sum over the streams, the
  stages and the runs is what grows with the program and its input.
- **The price of a search at its worst case**, the size of the pattern times
  that of the text. Of the patterns of 2 398 detection rules, half have more
  than 40 NFA states and one in ten more than 130. On a command line of 4 KiB,
  their worst case is a sixth of an evaluation's steps, and more than half,
  where a search takes less than a hundredth of them on average.
- **The `regex` crate's own search, priced by what its cache builds.** What it
  builds depends on what the searches before it left there, so an evaluation
  could be cut after a restore and not before it. The library gives neither
  the size of a state nor the work of building one, which a budget has to
  bound.

## Consequences

### Positive

- An evaluation of any program the validator accepts takes at most a
  million steps and builds at most 64 MiB of values, by default, whatever
  its input.
- The evaluations one input event causes take at most 128 million steps
  in all, by default, and 5 000 for each event of the windows it closes or
  fills, however many streams, stages and runs it reaches, and the events
  they emit, with the copies of events the engine holds until the input
  event is done, take at most 256 MiB, and 2 KiB for each of those events,
  their values included, whatever those share.
- One counter and one log line tell a host that an evaluation was cut and
  why.
- Reading a name copies nothing, whether its value is kept or not: `len(xs)`
  and `xs[i]` in a loop over `xs`, `let ys = xs` and a call that takes `xs`
  cost a step or two each, whatever the size of `xs`. `filter`, `map` and
  `unique` take time in proportion to their list.
- A match or a join of an event that carries a large value takes no more than
  one of an event that carries a small one: it shares the value. A result that
  gives the value is sized and written whole.
- The work of one step is bounded by a constant, so the step budget bounds
  the time of an evaluation, regular expressions included.

### Negative

- A rule that needs more than a million steps or 64 MiB in one evaluation
  is cut until its host raises the budget.
- Once an input event's budget is spent, each further evaluation it causes
  is cut and counted, so one input event may count several cuts. Which
  evaluations are cut follows the order the engine makes them in: the
  streams in the order they read the event, the runs of a pattern in the
  order they were opened.
- The input event's bytes count the events that an `emit` statement, an
  `.emit()` or a `.select()` emits, with their values, the copies of events
  the engine holds until the input event is done, and the matches and the
  results of joins and of aggregates held at once.
- What the runs of a pattern hold while they wait is no input event's, and has
  no budget of its own: up to `max_runs` of them (10,000 unless the host sets
  another number), each with the twenty events that a closure lists, for each
  closure, and one for each other step. The runs share the events that several
  took. When each has its own, as under a key, that is 10,000 times twenty
  events of a closure: 200 MB for events of a kilobyte.
- A list or map nested past 64 levels cannot be built in VPL, although the
  parser accepts expressions nested up to 256 levels.
- A loop that copies a growing list on each pass (`xs := push(xs, v)`)
  pays a step for each element of each copy: under the default budget it
  is cut near 1 400 elements.
- Steps bound time without measuring it: a step that hashes 256 bytes
  takes longer than one that adds two numbers. A node of an expression takes
  about 250 instructions. The most are taken by a search for a text over one
  that comes near it at every place: about 9 000 for a step of `contains`, 256
  bytes, and as many for a step of a jump of `regex_match`, 16 bytes for each
  of up to eight literals.
- An evaluation that takes many patterns from an event, or builds them, pays
  for each compile, and is cut past its budget. A program that writes those
  patterns pays for their searches alone.
- A host's scalar function pays a step for its call and one for each
  argument; the work it does inside is the host's to bound.
- Every node, statement, pass and call decrements a thread-local counter.
  The engine's benchmarks measure the cost (see the pull request that
  brought the budget in).

## References

- `crates/varpulis-runtime/src/engine/budget.rs`: `EvalBudget`,
  `MAX_VALUE_DEPTH`, the meters and the log line.
- `crates/varpulis-runtime/src/engine/evaluator.rs`: where steps and bytes
  are paid; `evaluator/matches.rs` beside it: what a match pays, and what
  gives its bytes back.
- `crates/varpulis-runtime/src/engine/evaluator/regex.rs`: the search of a
  regular expression, its table and what it pays;
  `crates/varpulis-core/src/regexes.rs`: what a pattern costs to compile, its
  limits, and the patterns a program writes.
- `crates/varpulis-engine/tests/eval_budget.rs`: the budget, the nesting
  limit and the refused top-level variable, on a 2 MB thread.
- `crates/varpulis-engine/tests/regex_match.rs`: the answers and the steps of
  `regex_match`, on the first event, after others, after a restore.
- `crates/varpulis-engine/tests/event_budget.rs` and
  `crates/varpulis-runtime/tests/event_budget.rs`: the input event's
  budget, across chained stages, open runs, windows closed at once, the
  copies of events, the evaluations cut, the points where an input event
  waits, a handling dropped where it waits, and the events of a batch.
- `crates/varpulis-engine/tests/matches_of_an_event.rs`: the matches of one
  event, given or cut, whatever reads them and however the events are fed.
- [Syntax: What an evaluation may spend](../language/syntax.md#what-an-evaluation-may-spend)
